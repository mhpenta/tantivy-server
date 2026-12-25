use super::*;
use axum::response::Response;
use axum::Router;

fn secured(dir: &TempDir, rps: u32, max: usize) -> (Router, Arc<Engine>) {
    let mut cfg = Config::default();
    cfg.data.dir = dir.path().to_owned();
    cfg.auth.enabled = true;
    cfg.auth.api_keys = vec!["admin".into()];
    cfg.auth.read_only_api_keys = vec!["reader".into(), "other".into()];
    cfg.server.requests_per_second = rps;
    cfg.server.max_concurrent_requests = max;
    cfg.validate().unwrap();
    let engine = Arc::new(Engine::open(cfg.data.clone(), cfg.writer.clone()).unwrap());
    let app = build_router(AppState {
        engine: engine.clone(),
        config: Arc::new(cfg),
        metrics: Arc::new(Metrics::new()),
        snapshots: None,
        version: "test".into(),
    });
    (app, engine)
}

async fn send(
    app: &Router,
    auth: &str,
    method: Method,
    uri: &str,
    body: impl Into<Body>,
) -> Response {
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", auth)
        .header("content-type", "application/json")
        .body(body.into())
        .unwrap();
    app.clone().oneshot(req).await.unwrap()
}

#[tokio::test]
async fn readers_can_query_both_apis_but_cannot_change_data_or_run_maintenance() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = secured(&dir, 0, 0);
    assert_eq!(
        send(&app, "ApiKey admin", Method::PUT, "/books", "{}")
            .await
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        send(
            &app,
            "Bearer admin",
            Method::PUT,
            "/books/_doc/1",
            r#"{"title":"Rust"}"#
        )
        .await
        .status(),
        StatusCode::CREATED
    );

    for (method, uri, body) in [
        (Method::GET, "/books/_doc/1", ""),
        (Method::HEAD, "/books", ""),
        (Method::GET, "/_live", ""),
        (Method::GET, "/_metrics", ""),
        (Method::GET, "/_aliases", ""),
        (Method::GET, "/v1/indexes/books/documents/1", ""),
        (Method::POST, "/v1/search", "{}"),
        (Method::POST, "/books/_search", "{}"),
        (Method::POST, "/_count", "{}"),
        (Method::POST, "/books/_msearch", "{}\n{}\n"),
        (Method::POST, "/_analyze", r#"{"text":"hello"}"#),
        (
            Method::POST,
            "/books/_validate/query",
            r#"{"query":{"match_all":{}}}"#,
        ),
    ] {
        let response = send(&app, "ApiKey reader", method, uri, body).await;
        assert_eq!(response.status(), StatusCode::OK, "{uri}");
    }

    for (method, uri) in [
        (Method::DELETE, "/books"),
        (Method::POST, "/books/_close"),
        (Method::POST, "/books/_refresh"),
        (Method::POST, "/books/_doc/1"),
        (Method::PUT, "/books/_doc/1/_search"),
        (Method::DELETE, "/books/_doc/1"),
        (Method::POST, "/books/_update/1"),
        (Method::POST, "/books/_delete_by_query"),
        (Method::POST, "/_bulk"),
        (Method::PUT, "/books/_bulk"),
        (Method::POST, "/_aliases"),
        (Method::PUT, "/books/_alias/alias"),
        (Method::GET, "/_disk_usage?flush=true"),
        (Method::POST, "/books/_disk_usage"),
        (Method::POST, "/_forcemerge"),
        (Method::POST, "/books/_forcemerge"),
        (Method::POST, "/_snapshot/test"),
        (Method::POST, "/_snapshot/test/_restore"),
        (Method::POST, "/v1/bulk"),
        (Method::PUT, "/v1/indexes/new"),
        (Method::DELETE, "/v1/indexes/books"),
        (Method::POST, "/v1/indexes/books/delete_by_query"),
        (Method::POST, "/v1/indexes/books/documents"),
        (Method::PATCH, "/v1/indexes/books/documents/1"),
    ] {
        let response = send(&app, "Bearer reader", method, uri, "malformed").await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{uri}");
        let data = response.into_body().collect().await.unwrap().to_bytes();
        let err: Value = serde_json::from_slice(&data).unwrap();
        assert_eq!(err["error"]["type"], "security_exception");
    }
    let ambiguous = Request::get("/")
        .header("authorization", "Bearer admin")
        .header("authorization", "ApiKey reader")
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        app.clone().oneshot(ambiguous).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        send(&app, "ApiKey admin", Method::DELETE, "/books", "")
            .await
            .status(),
        StatusCode::OK
    );
    engine.shutdown().await.unwrap();
}

async fn assert_throttled(response: Response) {
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(response.headers()["retry-after"], "1");
    assert!(response.headers().contains_key("x-request-id"));
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let err: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(err["error"]["type"], "too_many_requests");
}

async fn check_probes(app: &Router) {
    for path in ["/_live", "/_ready", "/_health", "/_metrics"] {
        assert_eq!(
            send(app, "Bearer bad", Method::GET, path, "")
                .await
                .status(),
            StatusCode::UNAUTHORIZED,
            "{path}"
        );
        for method in [Method::GET, Method::HEAD] {
            assert_eq!(
                send(app, "ApiKey reader", method, path, "").await.status(),
                StatusCode::OK,
                "{path}"
            );
        }
    }
}

#[tokio::test]
async fn shared_rate_budget_counts_authorized_requests_only() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = secured(&dir, 1, 0);
    check_probes(&app).await;
    assert_eq!(
        send(&app, "ApiKey bad", Method::GET, "/", "")
            .await
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        send(&app, "ApiKey reader", Method::PUT, "/books", "")
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        send(&app, "ApiKey reader", Method::GET, "/", "")
            .await
            .status(),
        StatusCode::OK
    );
    assert_throttled(send(&app, "Bearer admin", Method::POST, "/v1/search", "{}").await).await;
    check_probes(&app).await;
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn in_flight_limit_releases_on_cancellation_and_includes_untimed_routes() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = secured(&dir, 0, 1);
    let stream = futures_util::stream::pending::<std::io::Result<bytes::Bytes>>();
    let req = Request::post("/_search")
        .header("authorization", "Bearer reader")
        .header("content-type", "application/json")
        .body(Body::from_stream(stream))
        .unwrap();
    let mut blocked = Box::pin(app.clone().oneshot(req));
    assert!(futures_util::poll!(&mut blocked).is_pending());
    check_probes(&app).await;
    assert_throttled(send(&app, "ApiKey reader", Method::GET, "/books/_doc/_live", "").await).await;
    assert_throttled(send(&app, "Bearer admin", Method::POST, "/_forcemerge", "").await).await;
    drop(blocked);
    assert_eq!(
        send(&app, "ApiKey admin", Method::GET, "/", "")
            .await
            .status(),
        StatusCode::OK
    );
    engine.shutdown().await.unwrap();
}

async fn open_scroll(app: &Router, auth: &str, path: &str) -> String {
    let response = send(app, auth, Method::POST, path, r#"{"size":1}"#).await;
    assert_eq!(response.status(), StatusCode::OK);
    let data = response.into_body().collect().await.unwrap().to_bytes();
    let page: Value = serde_json::from_slice(&data).unwrap();
    page["_scroll_id"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn readers_can_only_advance_and_clear_their_own_scrolls() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = secured(&dir, 0, 0);
    engine
        .create_index("books", Default::default())
        .await
        .unwrap();
    let first = open_scroll(&app, "ApiKey reader", "/books/_search?scroll=1m").await;
    let second = open_scroll(&app, "Bearer reader", "/_search?scroll=1m").await;
    let other = open_scroll(&app, "Bearer other", "/_search?scroll=1m").await;
    let admin = open_scroll(&app, "ApiKey admin", "/books/_search?scroll=1m").await;
    let path = "/_search/scroll";
    let reader = "Bearer reader";

    for id in [&other, &admin] {
        let body = json!({"scroll_id":id}).to_string();
        for method in [Method::POST, Method::DELETE] {
            assert_eq!(
                send(&app, reader, method, path, body.clone())
                    .await
                    .status(),
                StatusCode::FORBIDDEN
            );
        }
        assert_eq!(
            send(
                &app,
                reader,
                Method::GET,
                &format!("{path}?scroll_id={id}"),
                ""
            )
            .await
            .status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            send(&app, reader, Method::DELETE, &format!("{path}/{id}"), "")
                .await
                .status(),
            StatusCode::FORBIDDEN
        );
    }
    for body in [
        json!({"scroll_id":[first,other]}),
        json!({"scroll_id":[first," _all "]}),
        json!({"scroll_id":"_all"}),
    ] {
        assert_eq!(
            send(&app, reader, Method::DELETE, path, body.to_string())
                .await
                .status(),
            StatusCode::FORBIDDEN
        );
    }
    for uri in [format!("{path}/_all"), format!("{path}/{first},{admin}")] {
        assert_eq!(
            send(&app, reader, Method::DELETE, &uri, "").await.status(),
            StatusCode::FORBIDDEN
        );
    }
    assert_eq!(engine.active_scroll_count(), 4);
    let body = json!({"scroll_id":first}).to_string();
    assert_eq!(
        send(&app, reader, Method::POST, path, body.clone())
            .await
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        send(&app, reader, Method::DELETE, path, body.clone())
            .await
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        send(&app, reader, Method::POST, path, body).await.status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        send(
            &app,
            reader,
            Method::DELETE,
            &format!("{path}/{second}"),
            ""
        )
        .await
        .status(),
        StatusCode::OK
    );
    assert_eq!(engine.active_scroll_count(), 2);
    assert_eq!(
        send(
            &app,
            "ApiKey admin",
            Method::DELETE,
            &format!("{path}/{other}"),
            ""
        )
        .await
        .status(),
        StatusCode::OK
    );
    assert_eq!(
        send(
            &app,
            "Bearer admin",
            Method::DELETE,
            path,
            r#"{"scroll_id":"_all"}"#
        )
        .await
        .status(),
        StatusCode::OK
    );
    assert_eq!(engine.active_scroll_count(), 0);
    engine.shutdown().await.unwrap();
}
