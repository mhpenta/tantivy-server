use super::*;

#[tokio::test]
async fn malformed_query_parameters_return_es_json_errors() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);
    for path in [
        "/_search?size=bad",
        "/docs/_search?from=bad",
        "/_search/scroll?scroll_id=a&scroll_id=b",
        "/_count?q=a&q=b",
        "/docs/_count?q=a&q=b",
        "/_msearch?max_concurrent_searches=bad",
        "/docs/_msearch?max_concurrent_searches=bad",
        "/docs/_doc/1?refresh=true&refresh=false",
        "/docs/_bulk?refresh=true&refresh=false",
    ] {
        let (status, err, headers) = send_json(&app, Method::POST, path, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}: {err}");
        assert_eq!(headers["content-type"], "application/json", "{path}");
        assert_eq!(err["status"], 400, "{path}");
        assert_eq!(err["error"]["type"], "parsing_exception", "{path}: {err}");
    }
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn typed_request_bodies_preserve_json_errors_and_scroll_boundaries() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);
    let (status, _, _) = send_json(&app, Method::PUT, "/notes", None).await;
    assert_eq!(status, StatusCode::OK);

    for (method, path, body) in [
        (Method::POST, "/notes/_update/1", json!({})),
        (
            Method::POST,
            "/notes/_delete_by_query",
            json!([{"match_all": {}}]),
        ),
        (
            Method::POST,
            "/_aliases",
            json!({"actions": [{"add": {"index":"notes"}}]}),
        ),
        (
            Method::POST,
            "/_search/scroll",
            json!({"scroll_id":"a", "extra":1}),
        ),
        (
            Method::DELETE,
            "/_search/scroll",
            json!({"scroll_id": ["a", ""]}),
        ),
        (
            Method::PATCH,
            "/v1/indexes/notes/documents/1",
            json!({"doc": {}, "unknown": true}),
        ),
        (Method::POST, "/v1/search", json!({"indexes": "notes"})),
    ] {
        let (status, error, _) = send_json(&app, method, path, Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}: {error}");
        assert_eq!(
            error["error"]["type"], "parsing_exception",
            "{path}: {error}"
        );
    }

    let (status, _, _) = send_json(
        &app,
        Method::POST,
        "/_aliases",
        Some(json!({
            "actions": [{"add": {"index": "notes", "alias": "memo"}}]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) = send_json(
        &app,
        Method::POST,
        "/notes/_update/1?refresh=true",
        Some(json!({
            "doc": {"body":"hi", "tag":"private"}, "doc_as_upsert":true, "extra": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, res, _) = send_json(
        &app,
        Method::POST,
        "/memo/_search",
        Some(json!({
            "_scroll_ttl":"1m", "_source":{"excludes":"tag"}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(res["hits"]["hits"][0]["_source"], json!({"body":"hi"}));
    assert!(res.get("_scroll_id").is_none());
    assert_eq!(engine.active_scroll_count(), 0);
    let (status, first, _) = send_json(&app, Method::GET, "/notes/_search?scroll=1m", None).await;
    assert_eq!(status, StatusCode::OK);
    let (status, clear, _) = send_json(
        &app,
        Method::DELETE,
        "/_search/scroll",
        Some(json!({"scroll_id":[first["_scroll_id"]]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(clear["num_freed"], 1);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn auth_group_commit_lifecycle_and_track_total_hits_false() {
    let tmp = TempDir::new().unwrap();
    let mut cfg = Config {
        data: DataConfig {
            dir: tmp.path().to_path_buf(),
            required_file: None,
            expected_indexes: vec!["docs".to_string()],
        },
        writer: WriterConfig {
            heap_mb: 32,
            num_threads: 2,
            commit_interval_ms: 150,
            group_commit_window_ms: 5,
        },
        ..Default::default()
    };
    cfg.auth.enabled = true;
    cfg.auth.api_keys = vec!["secondary".to_string(), "secret-token".to_string()];

    let engine = Arc::new(Engine::open(cfg.data.clone(), cfg.writer.clone()).unwrap());
    let app = build_router(AppState {
        engine: Arc::clone(&engine),
        config: Arc::new(cfg),
        metrics: Arc::new(Metrics::new()),
        snapshots: None,
        version: "test".to_string(),
    });

    // Unauthorized request rejected with 401
    let (status, _, _) = send_json(&app, Method::GET, "/_health", None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    for (header, expected) in [
        ("ApiKey secondary", StatusCode::OK),
        ("Bearer secret-token", StatusCode::OK),
        ("ApiKey secret-tokeN", StatusCode::UNAUTHORIZED),
        ("Bearer secret", StatusCode::UNAUTHORIZED),
        ("Bearer ", StatusCode::UNAUTHORIZED),
        ("Basic secondary", StatusCode::UNAUTHORIZED),
    ] {
        let req = Request::get("/_live")
            .header("authorization", header)
            .body(Body::empty())
            .unwrap();
        assert_eq!(app.clone().oneshot(req).await.unwrap().status(), expected);
    }

    // Helper for authenticated requests
    let send_auth = |method: Method, uri: &'static str, body: Option<Value>| {
        let app = app.clone();
        async move {
            let req_body = match body {
                Some(v) => Body::from(serde_json::to_vec(&v).unwrap()),
                None => Body::empty(),
            };
            let req = Request::builder()
                .method(method)
                .uri(uri)
                .header("authorization", "Bearer secret-token")
                .header("content-type", "application/json")
                .body(req_body)
                .unwrap();
            let resp = app.oneshot(req).await.unwrap();
            let status = resp.status();
            let bytes = resp.into_body().collect().await.unwrap().to_bytes();
            let json: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
            (status, json)
        }
    };

    // Readiness fails while expected index "docs" is missing
    let (status, health) = send_auth(Method::GET, "/_ready", None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(health["ready"], false);

    // Create expected index
    let (status, _) = send_auth(
        Method::PUT,
        "/docs",
        Some(json!({ "mappings": { "properties": { "body": { "type": "text", "analyzer": "verbatim" } } } })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, health) = send_auth(Method::GET, "/_ready", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(health["ready"], true);

    // Fire 8 concurrent PUT /_doc?refresh=wait_for requests (coalesced by group-commit writer!)
    let mut joins = Vec::new();
    for i in 0..8 {
        let app_clone = app.clone();
        joins.push(tokio::spawn(async move {
            let req = Request::builder()
                .method(Method::PUT)
                .uri(format!("/docs/_doc/d-{i}?refresh=wait_for"))
                .header("authorization", "Bearer secret-token")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(
                        &json!({ "body": format!("concurrent revenue passage {i}") }),
                    )
                    .unwrap(),
                ))
                .unwrap();
            let resp = app_clone.oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::CREATED);
        }));
    }
    for j in joins {
        j.await.unwrap();
    }

    // Search with track_total_hits: false omits hits.total and returns top hits via Block-Max WAND
    let (status, res) = send_auth(
        Method::POST,
        "/docs/_search",
        Some(json!({
            "query": { "match": { "body": "revenue" } },
            "size": 3,
            "track_total_hits": false
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(res["hits"].get("total").is_none());
    assert_eq!(res["hits"]["hits"].as_array().unwrap().len(), 3);

    // Close index -> searching returns 400 index_closed_exception; reopen restores search
    let (status, _) = send_auth(Method::POST, "/docs/_close", None).await;
    assert_eq!(status, StatusCode::OK);

    let (status, err_body) = send_auth(
        Method::POST,
        "/docs/_search",
        Some(json!({ "query": { "match_all": {} } })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(err_body["error"]["type"], "index_closed_exception");
    assert_eq!(err_body["error"]["index"], "docs");

    let (status, _) = send_auth(Method::POST, "/docs/_open", None).await;
    assert_eq!(status, StatusCode::OK);

    let (status, cnt) = send_auth(Method::GET, "/docs/_count", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cnt["count"], 8);

    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn structured_json_http_request_logging_is_flat_and_correlated() {
    use std::io;
    use std::sync::{Arc, Mutex};
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::fmt::writer::MakeWriter;

    #[derive(Clone, Default)]
    struct Capture(Arc<Mutex<Vec<u8>>>);

    impl io::Write for Capture {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for Capture {
        type Writer = Capture;
        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    let capture = Capture::default();
    let subscriber = tantivy_server::logging::build_subscriber(
        "info",
        tantivy_server::config::LogFormat::Json,
        capture.clone(),
    );

    let req = Request::builder()
        .method(Method::GET)
        .uri("/_cluster/health")
        .header("x-request-id", "trace-req-42")
        .body(Body::empty())
        .unwrap();
    let resp = app
        .clone()
        .oneshot(req)
        .with_subscriber(subscriber)
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers().get("x-request-id").unwrap(), "trace-req-42");

    let output = String::from_utf8(capture.0.lock().unwrap().clone()).unwrap();
    let http_line = output
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .find(|v| v["message"] == "http request")
        .unwrap_or_else(|| panic!("expected http request log line, got:\n{output}"));

    assert_eq!(http_line["level"], "INFO");
    assert_eq!(http_line["request_id"], "trace-req-42");
    assert_eq!(http_line["method"], "GET");
    assert_eq!(http_line["route"], "/_cluster/health");
    assert_eq!(http_line["path"], "/_cluster/health");
    assert_eq!(http_line["status"], 200);
    assert!(http_line
        .get("duration_ms")
        .and_then(Value::as_u64)
        .is_some());
    assert!(http_line.get("fields").is_none());

    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn cors_allows_only_configured_origins() {
    use tantivy_server::config::{AuthConfig, CorsConfig};

    for (allowed, expected) in [
        (vec![], None),
        (vec!["https://app.example"], None),
        (vec!["https://other.example"], Some("https://other.example")),
        (vec!["*"], Some("*")),
    ] {
        let dir = TempDir::new().unwrap();
        let cfg = Config {
            data: DataConfig {
                dir: dir.path().to_path_buf(),
                ..Default::default()
            },
            auth: AuthConfig {
                enabled: true,
                api_keys: vec!["test-key".into()],
                ..Default::default()
            },
            cors: CorsConfig {
                allowed_origins: allowed.iter().map(|o| o.to_string()).collect(),
            },
            ..Default::default()
        };
        let engine = Arc::new(Engine::open(cfg.data.clone(), cfg.writer.clone()).unwrap());
        let app = build_router(AppState {
            engine: Arc::clone(&engine),
            config: Arc::new(cfg),
            metrics: Arc::new(Metrics::new()),
            snapshots: None,
            version: "test".to_string(),
        });
        let headers = "authorization,content-type,x-request-id";
        let preflight = Request::options("/")
            .header("access-control-request-method", "GET")
            .header("access-control-request-headers", headers);
        let authenticated = Request::get("/")
            .header("authorization", "Bearer test-key")
            .header("content-type", "application/json")
            .header("x-request-id", "cors-test");
        for (request, status) in [
            (preflight, StatusCode::OK),
            (authenticated, StatusCode::OK),
            (Request::get("/"), StatusCode::UNAUTHORIZED),
        ] {
            let req = request
                .header("origin", "https://other.example")
                .body(Body::empty())
                .unwrap();
            let method = req.method().clone();
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), status, "{method} with {allowed:?}");
            let origin = resp
                .headers()
                .get("access-control-allow-origin")
                .map(|v| v.to_str().unwrap());
            assert_eq!(origin, expected, "{method} with {allowed:?}");
            if method == Method::OPTIONS && expected.is_some() {
                assert_eq!(resp.headers()["access-control-allow-headers"], headers);
            }
        }
        engine.shutdown().await.unwrap();
    }
}
