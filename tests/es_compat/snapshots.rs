use super::*;

#[tokio::test]
async fn snapshot_and_restore_reject_empty_selections_before_starting_a_job() {
    let data = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let cfg = BackupConfig {
        store: backup.path().display().to_string(),
        ..Default::default()
    };
    let (app, engine) = test_app_with_backup(&data, Some(cfg));
    request_ok(&app, Method::PUT, "/docs", None).await;
    for path in ["/_snapshot/empty", "/_snapshot/empty/_restore"] {
        for indexes in [json!([]), json!([" "]), json!(null)] {
            let (status, _, _) =
                send_json(&app, Method::POST, path, Some(json!({"indexes":indexes}))).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
        }
    }
    let list = request_ok(&app, Method::GET, "/_snapshot", None).await;
    assert_eq!(list["snapshots"], json!([]));
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn snapshot_errors_distinguish_stored_manifests_from_request_bodies() {
    let data = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let cfg = BackupConfig {
        store: backup.path().display().to_string(),
        ..Default::default()
    };
    let (app, engine) = test_app_with_backup(&data, Some(cfg));
    let dir = backup.path().join("broken");
    std::fs::create_dir(&dir).unwrap();
    for manifest in [
        "{",
        r#"{"snapshot":"broken","timestamp":"2025-01-01T00:00:00Z","indexes":[]}"#,
    ] {
        std::fs::write(dir.join("manifest.json"), manifest).unwrap();
        for (method, uri) in [
            (Method::GET, "/_snapshot/broken/_status"),
            (Method::POST, "/_snapshot/broken/_restore"),
        ] {
            let (status, body, _) = send_json(&app, method, uri, None).await;
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{uri} {body}");
            assert_eq!(body["error"]["type"], "internal_server_error");
        }
    }

    let (status, body) = send_raw(&app, Method::POST, "/_snapshot/broken/_restore", "{").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["type"], "parsing_exception");
    let (status, _, _) = send_json(&app, Method::GET, "/_snapshot/absent/_status", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    engine.shutdown().await.unwrap();
}

async fn wait_snapshot(app: &axum::Router, name: &str, expected: &str) -> Value {
    let uri = format!("/_snapshot/{name}/_status");
    for _ in 0..100 {
        let body = request_ok(app, Method::GET, &uri, None).await;
        if body["status"] != "running" {
            assert_eq!(body["status"], expected, "{body}");
            return body;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("snapshot {name} timed out");
}

#[tokio::test]
async fn retention_validates_all_survivors_before_deleting_any_snapshot() {
    let data = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let cfg = BackupConfig {
        store: backup.path().display().to_string(),
        retention_count: 2,
        ..Default::default()
    };
    let (app, engine) = test_app_with_backup(&data, Some(cfg));
    request_ok(&app, Method::PUT, "/docs", None).await;
    for name in ["a", "b", "c"] {
        request_ok(&app, Method::POST, &format!("/_snapshot/{name}"), None).await;
        wait_snapshot(&app, name, "completed").await;
        if name == "b" {
            std::fs::write(backup.path().join("b/manifest.json"), "{").unwrap();
        }
    }
    // Even a snapshot without shared blobs needs a valid manifest.
    request_ok(&app, Method::POST, "/_snapshot/a/_restore", None).await;
    assert!(backup.path().join("b/manifest.json").is_file());

    // A readable manifest with a missing or truncated object is also unsafe.
    std::fs::remove_file(backup.path().join("c/docs/meta.json")).unwrap();
    request_ok(&app, Method::POST, "/_snapshot/d", None).await;
    wait_snapshot(&app, "d", "completed").await;
    assert!(backup.path().join("a/manifest.json").is_file());
    std::fs::write(backup.path().join("d/docs/meta.json"), "").unwrap();
    request_ok(&app, Method::POST, "/_snapshot/e", None).await;
    wait_snapshot(&app, "e", "completed").await;
    assert!(backup.path().join("a/manifest.json").is_file());

    // Once both retained snapshots are healthy, normal pruning resumes.
    request_ok(&app, Method::POST, "/_snapshot/f", None).await;
    wait_snapshot(&app, "f", "completed").await;
    let list = request_ok(&app, Method::GET, "/_snapshot", None).await;
    let kept: Vec<_> = list["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["name"].as_str().unwrap())
        .collect();
    assert_eq!(kept, ["f", "e"]);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn multi_index_restore_validates_the_last_index_before_replacing_the_first() {
    let data = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let downloads = TempDir::new().unwrap();
    let cfg = BackupConfig {
        store: backup.path().display().to_string(),
        temp_dir: downloads.path().display().to_string(),
        ..Default::default()
    };
    let (app, engine) = test_app_with_backup(&data, Some(cfg));
    for name in ["first", "second"] {
        request_ok(&app, Method::PUT, &format!("/{name}"), None).await;
        request_ok(
            &app,
            Method::PUT,
            &format!("/{name}/_doc/1?refresh=true"),
            Some(json!({"v":1})),
        )
        .await;
    }
    request_ok(&app, Method::POST, "/_snapshot/both", None).await;
    wait_snapshot(&app, "both", "completed").await;
    for name in ["first", "second"] {
        request_ok(
            &app,
            Method::PUT,
            &format!("/{name}/_doc/1?refresh=true"),
            Some(json!({"v":2})),
        )
        .await;
    }
    let path = backup.path().join("both/second/meta.json");
    let original = std::fs::read(&path).unwrap();
    std::fs::write(&path, "damaged").unwrap();
    for (expected_status, expected_version) in
        [(StatusCode::INTERNAL_SERVER_ERROR, 2), (StatusCode::OK, 1)]
    {
        let (status, body, _) =
            send_json(&app, Method::POST, "/_snapshot/both/_restore", None).await;
        assert_eq!(status, expected_status, "{body}");
        assert!(downloads.path().read_dir().unwrap().next().is_none());
        for entry in data.path().read_dir().unwrap() {
            let name = entry.unwrap().file_name();
            assert!(
                !name.to_string_lossy().starts_with(".creating-restore-"),
                "{name:?}"
            );
        }
        for name in ["first", "second"] {
            let doc = request_ok(&app, Method::GET, &format!("/{name}/_doc/1"), None).await;
            assert_eq!(doc["_source"]["v"], expected_version);
        }
        std::fs::write(&path, &original).unwrap();
    }
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn snapshot_retention_preserves_names_containing_the_temp_prefix() {
    let data = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let cfg = BackupConfig {
        store: backup.path().display().to_string(),
        ..Default::default()
    };
    let (app, engine) = test_app_with_backup(&data, Some(cfg));
    request_ok(&app, Method::PUT, "/docs", None).await;
    request_ok(&app, Method::PUT, "/docs/_doc/1", Some(json!({"value":1}))).await;
    request_ok(&app, Method::POST, "/_snapshot/daily.tmp-1", None).await;
    let snapshot = wait_snapshot(&app, "daily.tmp-1", "completed").await;
    let files = snapshot["manifest"]["indexes"][0]["files"]
        .as_array()
        .unwrap();
    assert!(files.iter().any(|file| file["shared"] == true));
    for file in files {
        assert!(
            backup
                .path()
                .join(file["object_path"].as_str().unwrap())
                .is_file(),
            "{file}"
        );
    }
    let list = request_ok(&app, Method::GET, "/_snapshot", None).await;
    assert_eq!(list["snapshots"][0]["name"], "daily.tmp-1");
    request_ok(&app, Method::DELETE, "/docs", None).await;
    request_ok(&app, Method::POST, "/_snapshot/daily.tmp-1/_restore", None).await;
    let doc = request_ok(&app, Method::GET, "/docs/_doc/1", None).await;
    assert_eq!(doc["_source"]["value"], 1);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn snapshot_names_can_be_retried_until_publication() {
    let data = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let cfg = BackupConfig {
        store: backup.path().display().to_string(),
        ..Default::default()
    };
    let (app, engine) = test_app_with_backup(&data, Some(cfg));
    let uri = "/_snapshot/retry";
    let req = Some(json!({"indexes":["docs"]}));
    request_ok(&app, Method::POST, uri, req.clone()).await;
    wait_snapshot(&app, "retry", "failed").await;

    // Fail after some private files have been uploaded. Only objects created
    // by this attempt should be removed, including when the failure is a conflict.
    request_ok(&app, Method::PUT, "/docs", None).await;
    let dir = backup.path().join("retry/docs");
    std::fs::create_dir_all(&dir).unwrap();
    let conflict = dir.join("tantivy_server_meta.json");
    std::fs::write(&conflict, "pre-existing").unwrap();
    request_ok(&app, Method::POST, uri, req.clone()).await;
    let failed = wait_snapshot(&app, "retry", "failed").await;
    assert!(failed["error"].as_str().unwrap().contains("already exists"));
    assert!(failed["completed_at"].is_string());
    assert!(failed.get("manifest").is_none());
    assert_eq!(std::fs::read_to_string(&conflict).unwrap(), "pre-existing");
    assert!(!dir.join("meta.json").exists());
    std::fs::remove_file(conflict).unwrap();

    request_ok(&app, Method::POST, uri, req.clone()).await;
    let completed = wait_snapshot(&app, "retry", "completed").await;
    assert!(completed["manifest"].is_object());
    assert!(completed.get("error").is_none());
    assert!(completed.get("completed_at").is_none());
    let (status, _, _) = send_json(&app, Method::POST, uri, req).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(wait_snapshot(&app, "retry", "completed").await, completed);
    let list = request_ok(&app, Method::GET, "/_snapshot", None).await;
    assert_eq!(list["snapshots"][0]["status"], "completed");
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn es_compat_snapshots_incremental_dedup_restore_retention_and_metrics() {
    let data_tmp = TempDir::new().unwrap();
    let backup_tmp = TempDir::new().unwrap();

    let backup_cfg = BackupConfig {
        store: format!("file://{}", backup_tmp.path().display()),
        retention_count: 2,
        ..Default::default()
    };
    let (app, engine) = test_app_with_backup(&data_tmp, Some(backup_cfg));

    // Create index & ingest docs
    let (status, _, _) = send_json(
        &app,
        Method::PUT,
        "/docs",
        Some(json!({ "mappings": { "properties": { "title": { "type": "text", "analyzer": "verbatim" } } } })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let bulk = concat!(
        r#"{"index":{"_id":"1"}}"#,
        "\n",
        r#"{"title":"quarterly revenue report"}"#,
        "\n",
        r#"{"index":{"_id":"2"}}"#,
        "\n",
        r#"{"title":"annual supply chain report"}"#,
        "\n"
    );
    let (status, _) = send_raw(&app, Method::POST, "/docs/_bulk?refresh=wait_for", bulk).await;
    assert_eq!(status, StatusCode::OK);

    // 1. Trigger snap1 (202 Accepted)
    let (status, acc, _) = send_json(&app, Method::POST, "/_snapshot/snap1", None).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(acc["accepted"], true);
    assert_eq!(acc["status_url"], "/_snapshot/snap1/_status");

    let s1 = wait_snapshot(&app, "snap1", "completed").await;
    assert_eq!(s1["manifest"]["format_version"], 2);
    assert_eq!(s1["manifest"]["indexes"][0]["document_count"], 2);
    assert!(
        s1["manifest"]["indexes"][0]["bytes_uploaded"]
            .as_u64()
            .unwrap()
            > 0
    );

    // 2. A second snapshot without changes must reuse immutable Tantivy segments.
    // The literal "%2F" in the name must survive create, status, and restore.
    let (status, accepted, _) = send_json(&app, Method::POST, "/_snapshot/snap%252F2", None).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(accepted["snapshot"], "snap%2F2");
    assert_eq!(accepted["status_url"], "/_snapshot/snap%252F2/_status");
    let s2 = wait_snapshot(&app, "snap%252F2", "completed").await;
    assert!(
        s2["manifest"]["indexes"][0]["bytes_reused"]
            .as_u64()
            .unwrap()
            > 0,
        "expected incremental segment dedup: {s2}"
    );

    // 3. Delete index completely, then restore from the second snapshot.
    let (status, _, _) = send_json(&app, Method::DELETE, "/docs", None).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) = send_json(&app, Method::GET, "/docs/_count", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, restored, _) =
        send_json(&app, Method::POST, "/_snapshot/snap%252F2/_restore", None).await;
    assert_eq!(status, StatusCode::OK, "restored={restored}");
    assert_eq!(restored["accepted"], true);

    let (status, cnt, _) = send_json(&app, Method::GET, "/docs/_count", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cnt["count"], 2);

    let (status, sr, _) = send_json(
        &app,
        Method::POST,
        "/docs/_search",
        Some(json!({ "query": { "match": { "title": "supply chain" } } })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(sr["hits"]["total"]["value"], 1);
    assert_eq!(sr["hits"]["hits"][0]["_id"], "2");

    // 4. Trigger snap3 -> retention_count=2 prunes oldest snapshot (snap1)
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let (status, _, _) = send_json(&app, Method::POST, "/_snapshot/snap3", None).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    wait_snapshot(&app, "snap3", "completed").await;

    let (status, list, _) = send_json(&app, Method::GET, "/_snapshot", None).await;
    assert_eq!(status, StatusCode::OK);
    let snaps = list["snapshots"].as_array().unwrap();
    assert_eq!(snaps.len(), 2, "snaps={snaps:?}");

    // 5. Verify full Prometheus metrics (HTTP requests, latency histograms, index ops, search, backups)
    let req = Request::builder()
        .method(Method::GET)
        .uri("/_metrics")
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let prom = String::from_utf8(
        resp.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        prom.contains("tantivy_server_http_requests_total{"),
        "prom={prom}"
    );
    assert!(
        prom.contains("tantivy_server_http_request_duration_seconds_bucket{"),
        "prom={prom}"
    );
    assert!(
        prom.contains("tantivy_server_index_operations_total{index=\"docs\""),
        "prom={prom}"
    );
    assert!(
        prom.contains("tantivy_server_search_total{index=\"docs\"}"),
        "prom={prom}"
    );
    assert!(
        prom.contains("tantivy_server_backup_runs_total{status=\"completed\"} 3"),
        "prom={prom}"
    );

    engine.shutdown().await.unwrap();
}
