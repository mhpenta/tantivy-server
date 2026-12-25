use super::*;

#[tokio::test]
async fn malformed_index_paths_cannot_select_all_indexes() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    for index in ["a", "b"] {
        request_ok(&app, Method::PUT, &format!("/{index}"), None).await;
    }
    for (method, path) in [
        (Method::GET, "/,/_search"),
        (Method::GET, "/a,,b/_count"),
        (Method::POST, "/%20/_refresh"),
        (Method::POST, "/,/_forcemerge"),
        (Method::POST, "/a,/_disk_usage"),
        (Method::HEAD, "/,"),
        (Method::GET, "/,/_alias"),
        (Method::GET, "/,/_field_caps?fields=*"),
    ] {
        let (status, _, _) = send_json(&app, method, path, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
    }
    for path in ["/_search", "/_all/_search", "/*/_search", "/a,b,a/_search"] {
        let response = request_ok(&app, Method::GET, path, None).await;
        assert_eq!(response["_shards"]["total"], 2, "{path}");
    }
    for indexes in [json!([]), json!(null)] {
        let (status, _, _) = send_json(
            &app,
            Method::POST,
            "/v1/search",
            Some(json!({"indexes":indexes})),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
    request_ok(&app, Method::POST, "/v1/search", Some(json!({}))).await;
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn index_acknowledgements_preserve_alias_and_scroll_behavior() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    let (status, created, _) = send_json(
        &app,
        Method::PUT,
        "/docs",
        Some(json!({"aliases": {"live": {}}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        created,
        json!({"acknowledged": true, "shards_acknowledged": true, "index": "docs"})
    );

    let (status, page, _) = send_json(&app, Method::GET, "/live/_search?scroll=1m", None).await;
    assert_eq!(status, StatusCode::OK);
    let id = page["_scroll_id"].as_str().unwrap();
    for path in ["/live/_close", "/docs/_close", "/live/_open", "/docs/_open"] {
        let (status, body, _) = send_json(&app, Method::POST, path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!({"acknowledged": true}));
    }
    let (status, error, _) = send_json(
        &app,
        Method::POST,
        "/_search/scroll",
        Some(json!({"scroll_id": id})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(error["error"]["type"], "search_context_missing_exception");
    assert!(engine.get_index("live").await.unwrap().is_open().await);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn resolved_analyzers_and_index_states_keep_their_wire_names() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);
    let body = json!({
        "settings":{"analysis":{"analyzer":{"custom":{"tokenizer":"keyword", "filter":["lowercase"]}}}},
        "mappings":{"properties":{"title":{"type":"text", "analyzer":"custom"}}}
    });
    let (status, created, _) = send_json(&app, Method::PUT, "/v1/indexes/notes", Some(body)).await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(created["state"], "open");
    assert_eq!(created["format_version"], 1);
    assert!(created["disk_size_bytes"].as_u64().unwrap() > 0);
    assert!(created.get("aliases").is_none());
    let (status, _, _) = send_json(&app, Method::POST, "/notes/_close", None).await;
    assert_eq!(status, StatusCode::OK);
    let (_, closed, _) = send_json(&app, Method::GET, "/v1/indexes/notes", None).await;
    assert_eq!(closed["state"], "close");
    assert_eq!(closed["uuid"], created["uuid"]);
    assert!(closed["disk_size_bytes"].as_u64().unwrap() > 0);
    let (status, _, _) = send_json(&app, Method::POST, "/notes/_open", None).await;
    assert_eq!(status, StatusCode::OK);
    let metadata: Value = serde_json::from_slice(
        &std::fs::read(tmp.path().join("notes/tantivy_server_meta.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        metadata["schema_spec"]["fields"]["title"]["analyzer"],
        "keyword_lowercase"
    );
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn readiness_distinguishes_io_errors_from_a_missing_file() {
    let dir = TempDir::new().unwrap();
    let data = DataConfig {
        dir: dir.path().join("indexes"),
        // A NUL is an invalid path on every supported platform, even as root.
        required_file: Some(dir.path().join("invalid\0marker")),
        ..Default::default()
    };
    let (_app, engine) = test_app_with_data(data, None);
    let report = engine.health().await;
    assert!(!report.ready);
    assert!(
        matches!(report.issues.as_slice(), [issue] if issue.starts_with("failed to check required_file"))
    );
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn health_checks_concrete_names_and_counts_only_open_shards() {
    let dir = TempDir::new().unwrap();
    let marker = dir.path().join("ready");
    let data = DataConfig {
        dir: dir.path().join("indexes"),
        required_file: Some(marker.clone()),
        expected_indexes: ["current", "docs", "archive", "missing", "archive"]
            .map(String::from)
            .into(),
    };
    let (app, engine) = test_app_with_data(data, None);
    let (status, _, _) = send_json(
        &app,
        Method::PUT,
        "/docs",
        Some(json!({"aliases": {"current": {}}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    engine
        .create_index("archive", Default::default())
        .await
        .unwrap();
    engine.close_index("archive").await.unwrap();

    let expected = json!({
        "status": "red",
        "ready": false,
        "index_count": 2,
        "issues": [
            format!("required_file missing: {}", marker.display()),
            "expected index 'current' missing or closed",
            "expected index 'archive' missing or closed",
            "expected index 'missing' missing or closed",
            "expected index 'archive' missing or closed"
        ]
    });
    for path in ["/_health", "/_ready"] {
        let (status, body, _) = send_json(&app, Method::GET, path, None).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body, expected);
    }
    let report = engine.health().await;
    assert!(!report.ready);
    assert_eq!(report.index_count, 2);
    assert_eq!(report.open_count, 1);
    assert_eq!(serde_json::to_value(report).unwrap(), expected);
    let (status, cluster, _) = send_json(&app, Method::GET, "/_cluster/health", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cluster["status"], "red");
    assert_eq!(cluster["active_primary_shards"], 1);
    assert_eq!(cluster["active_shards"], 1);

    std::fs::write(marker, "ok").unwrap();
    engine.open_index("archive").await.unwrap();
    let (_, body, _) = send_json(&app, Method::GET, "/_ready", None).await;
    assert_eq!(
        body["issues"],
        json!([
            "expected index 'current' missing or closed",
            "expected index 'missing' missing or closed"
        ])
    );
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn get_index_preserves_closed_definitions_and_resolves_aliases() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    let mappings = json!({"properties": {"company_id": {"type": "long"}}});
    let (status, _, _) = send_json(
        &app,
        Method::PUT,
        "/docs",
        Some(json!({"mappings": mappings, "aliases": {"live": {}, "current": {}}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let info = engine.close_index("docs").await.unwrap();
    let expected = json!({"docs": {
        "aliases": {"live": {}, "current": {}},
        "mappings": mappings,
        "settings": {"index": {
            "uuid": info.uuid,
            "number_of_shards": "1",
            "number_of_replicas": "0",
            "creation_date": info.created_at.timestamp_millis().to_string()
        }}
    }});
    for path in ["/docs", "/live", "/current,docs", "/_all"] {
        let (status, body, _) = send_json(&app, Method::GET, path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, expected);
    }
    let (status, _, _) = send_json(&app, Method::GET, "/docs,missing", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (_, stats, _) = send_json(&app, Method::GET, "/docs/_stats", None).await;
    assert!(
        stats["indices"]["docs"]["total"]["store"]["size_in_bytes"]
            .as_u64()
            .unwrap()
            > 0
    );
    engine.shutdown().await.unwrap();
}
