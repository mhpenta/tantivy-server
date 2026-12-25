use super::*;

#[tokio::test]
async fn invalid_bulk_index_rejects_the_batch_before_any_write() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    engine
        .create_index("docs", Default::default())
        .await
        .unwrap();
    let index = engine.get_index("docs").await.unwrap();

    let first = json!({"index": {"_index": "docs", "_id": "first"}});
    for path in ["/docs/_bulk", "/_bulk"] {
        for invalid in [
            json!(7),
            json!(1.5),
            json!(true),
            Value::Null,
            json!([]),
            json!({}),
        ] {
            let second = json!({"index": {"_index": invalid, "_id": "second"}});
            let data = format!("{first}\n{{}}\n{second}\n{{}}\n");
            let (status, err) = send_raw(&app, Method::POST, path, &data).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path} {invalid}: {err}");
            assert_eq!(err["error"]["type"], "parsing_exception");
            let reason = err["error"]["reason"].as_str().unwrap();
            assert!(
                reason.contains("line 3") && reason.contains("_index"),
                "{err}"
            );
        }
    }
    assert_eq!(index.count(None).await.unwrap(), 0);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn bulk_accepts_payloads_larger_than_axum_2mb_default_limit() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    let (status, _, _) = send_json(
        &app,
        Method::PUT,
        "/bigbulk",
        Some(json!({ "mappings": { "properties": { "body": { "type": "text", "analyzer": "verbatim" } } } })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Build a ~3 MiB NDJSON bulk payload (exceeds Axum's default 2 MiB DefaultBodyLimit)
    let filler = "revenue ".repeat(8_000); // ~64 KiB per doc
    let mut payload = String::with_capacity(3_500_000);
    for i in 0..50 {
        payload.push_str(&format!("{{\"index\":{{\"_id\":\"d{i}\"}}}}\n"));
        payload.push_str(&format!("{{\"body\":\"{filler}\"}}\n"));
    }
    assert!(payload.len() > 2 * 1024 * 1024);

    let (status, resp) = send_raw(
        &app,
        Method::POST,
        "/bigbulk/_bulk?refresh=wait_for",
        &payload,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "expected 200 not 413: {resp}");
    assert_eq!(resp["errors"], false);
    assert_eq!(resp["items"].as_array().unwrap().len(), 50);

    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn closed_bulk_target_preserves_item_ids_and_actions() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    engine
        .create_index("docs", Default::default())
        .await
        .unwrap();
    engine.close_index("docs").await.unwrap();
    let payload = r#"{"index":{"_index":"docs","_id":"a"}}
{}
{"delete":{"_ind\u0065x":"docs","_i\u0064":2,"ignored":{"a":1}}}
"#;
    let (status, response) = send_raw(&app, Method::POST, "/_bulk", payload).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response["errors"], true);
    for (i, (action, id)) in [("index", "a"), ("delete", "2")].into_iter().enumerate() {
        let item = &response["items"][i][action];
        assert_eq!(item["_id"], id);
        assert_eq!(item["_index"], "docs");
        assert_eq!(item["error"]["type"], "index_closed_exception");
    }
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn single_index_bulk_reports_commit_failure_for_the_whole_request() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    engine
        .create_index("docs", Default::default())
        .await
        .unwrap();
    let url = "/docs/_bulk?refresh=wait_for";
    let (status, body) =
        send_raw(&app, Method::POST, url, "{\"index\":{\"_id\":\"a\"}}\n{}\n").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["errors"], false);
    // The writer accepts the delete but cannot publish its commit.
    let live = dir.path().join("docs");
    let offline = dir.path().join("offline");
    std::fs::rename(&live, &offline).unwrap();
    let (status, response) =
        send_raw(&app, Method::POST, url, "{\"delete\":{\"_id\":\"a\"}}\n").await;
    std::fs::rename(offline, live).unwrap();
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{response}");
    assert!(response.get("items").is_none());
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn bulk_updates_validate_upsert_before_applying_any_writes() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    engine
        .create_index("docs", Default::default())
        .await
        .unwrap();
    let index = engine.get_index("docs").await.unwrap();
    let path = "/docs/_bulk?refresh=wait_for";
    let payload = r#"{"index":{"_id":"first"}}
{}
{"upd\u0061te":{"_id":"second"}}
{"doc":{"n":2},"doc_as_upsert":"yes"}
"#;
    for invalid in [
        payload.to_owned(),
        payload.replace("\"yes\"", "null"),
        payload.replace("\"yes\"", "1"),
        payload.replace(
            r#"{"doc":{"n":2},"doc_as_upsert":"yes"}"#,
            r#"[{"n":2},true]"#,
        ),
    ] {
        let (status, _) = send_raw(&app, Method::POST, path, &invalid).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");
        assert_eq!(index.count(None).await.unwrap(), 0);
    }
    let unknown = payload.replace(r#"upd\u0061te"#, r#"merg\u0065"#);
    let (status, body) = send_raw(&app, Method::POST, path, &unknown).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["reason"], "unsupported bulk action 'merge'");
    assert_eq!(index.count(None).await.unwrap(), 0);

    let valid = payload.replace("\"yes\"", "true");
    let (status, body) = send_raw(&app, Method::POST, path, &valid).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["items"][1]["update"]["result"], "created");
    assert_eq!(index.count(None).await.unwrap(), 2);
    let omitted = payload.replace(r#","doc_as_upsert":"yes""#, "");
    let (status, body) = send_raw(&app, Method::POST, path, &omitted).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["items"][1]["update"]["result"], "updated");
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn bulk_responses_follow_input_order_across_indexes() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    for name in ["z", "a"] {
        engine.create_index(name, Default::default()).await.unwrap();
    }
    let payload = r#"{"index":{"_index":"z","_id":"first"}}
{}
{"index":{"_index":"a","_id":"second"}}
{}
{"index":{"_index":"z","_id":"third"}}
{}
"#;
    let (status, body) = send_raw(&app, Method::POST, "/_bulk", payload).await;
    assert_eq!(status, StatusCode::OK);
    let ids: Vec<_> = body["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["index"]["_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["first", "second", "third"]);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn bulk_actions_through_an_alias_share_the_concrete_index_order() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    engine.create_index("z", Default::default()).await.unwrap();
    let index = engine.get_index("z").await.unwrap();
    let (status, _, _) = send_json(&app, Method::PUT, "/z/_alias/a", None).await;
    assert_eq!(status, StatusCode::OK);
    let payload = r#"{"create":{"_index":"z","_id":"same"}}
{"a":1}
{"update":{"_index":"a","_id":"same"}}
{"doc":{"b":2}}
{"create":{"_index":"z","_id":"same"}}
{}
"#;
    let (status, body) = send_raw(&app, Method::POST, "/_bulk", payload).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body["took"].is_u64());
    assert_eq!(body["errors"], true);
    assert_eq!(
        body["items"],
        json!([
            {"create": {"_index":"z","_id":"same","status":201,"result":"created"}},
            {"update": {"_index":"z","_id":"same","status":200,"result":"updated"}},
            {"create": {"_index":"z","_id":"same","status":409,"error":{
                "type":"version_conflict_engine_exception","reason":"document already exists"
            }}}
        ])
    );
    let doc = index.get_document("same").await.unwrap();
    assert_eq!(doc, Some(json!({"a":1, "b":2})));
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn missing_bulk_delete_is_a_result_not_a_batch_error() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    engine
        .create_index("docs", Default::default())
        .await
        .unwrap();
    let payload = r#"{"index":{"_id":"x"}}
{}
{"delete":{"_id":"x"}}
{"delete":{"_id":"x"}}
"#;
    let (status, body) = send_raw(&app, Method::PUT, "/docs/_bulk", payload).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["errors"], false);
    assert_eq!(
        body["items"],
        json!([
            {"index": {"_index":"docs","_id":"x","status":201,"result":"created"}},
            {"delete": {"_index":"docs","_id":"x","status":200,"result":"deleted"}},
            {"delete": {"_index":"docs","_id":"x","status":404,"result":"not_found"}}
        ])
    );
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn boundary_ambiguous_writes_are_rejected_but_search_fans_out() {
    use tantivy_server::engine::AliasOp;
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    for index in ["one", "two"] {
        engine
            .create_index(index, Default::default())
            .await
            .unwrap();
        engine
            .update_aliases(vec![AliasOp::Add {
                index: index.into(),
                alias: "both".into(),
            }])
            .await
            .unwrap();
    }
    let (status, _, _) = send_json(&app, Method::PUT, "/both/_doc/x", Some(json!({}))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, body) = send_raw(
        &app,
        Method::POST,
        "/_bulk",
        "{\"index\":{\"_index\":\"both\",\"_id\":\"y\"}}\n{}\n",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["items"][0]["index"]["status"], 400);
    assert_eq!(
        body["items"][0]["index"]["error"]["type"],
        "illegal_argument_exception"
    );
    let (status, res, _) = send_json(&app, Method::POST, "/both/_search", Some(json!({}))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(res["_shards"]["total"], 2);
    assert_eq!(res["hits"]["total"]["value"], 0);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn boundary_missing_bulk_target_does_not_hide_completed_items() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    engine.create_index("a", Default::default()).await.unwrap();
    let payload = r#"{"index":{"_index":"a","_id":"x"}}
{}
{"create":{"_index":"missing","_id":"y"}}
{}
{"index":{"_index":"a","_id":"z"}}
{}
"#;
    let (status, response) = send_raw(&app, Method::POST, "/_bulk", payload).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response["errors"], true);
    let items = &response["items"];
    assert_eq!(items[0]["index"]["status"], 201);
    assert_eq!(items[1]["create"]["status"], 404);
    assert_eq!(
        items[1]["create"]["error"]["type"],
        "index_not_found_exception"
    );
    assert_eq!(items[2]["index"]["status"], 201);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn es_and_v1_bulk_metrics_count_only_items_without_errors() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    engine
        .create_index("docs", Default::default())
        .await
        .unwrap();
    let payload = r#"{"create":{"_id":"x"}}
{}
{"update":{"_id":"x"}}
{"doc":{"n":1}}
{"create":{"_id":"x"}}
{}
"#;
    let (status, es) = send_raw(&app, Method::POST, "/docs/_bulk", payload).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(es["errors"], true);

    let body = json!({"operations":[
        {"action":"index","index":"docs","id":"y","document":{}},
        {"action":"create","index":"docs","id":"y","document":{}},
        {"action":"delete","index":"docs","id":"missing"}
    ]});
    let (status, v1, _) = send_json(&app, Method::POST, "/v1/bulk", Some(body)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v1["errors"], true);
    assert!(v1["took_ms"].is_u64());
    assert_eq!(
        v1["items"],
        json!([
            {"action":"index","index":"docs","id":"y","status":201,"result":"created"},
            {"action":"create","index":"docs","id":"y","status":409,"error":{
                "type":"version_conflict_engine_exception","reason":"document already exists"
            }},
            {"action":"delete","index":"docs","id":"missing","status":404,"result":"not_found"}
        ])
    );

    let request = Request::get("/_metrics").body(Body::empty()).unwrap();
    let response = app.oneshot(request).await.unwrap();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let counters: Vec<_> = std::str::from_utf8(&bytes)
        .unwrap()
        .lines()
        .filter(|line| line.starts_with("tantivy_server_index_operations_total{"))
        .collect();
    assert_eq!(
        counters,
        [
            r#"tantivy_server_index_operations_total{index="docs",operation="bulk_create"} 1"#,
            r#"tantivy_server_index_operations_total{index="docs",operation="bulk_delete"} 1"#,
            r#"tantivy_server_index_operations_total{index="docs",operation="bulk_index"} 1"#,
            r#"tantivy_server_index_operations_total{index="docs",operation="bulk_update"} 1"#,
        ]
    );
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn v1_bulk_routes_aliases_once_and_preserves_item_results() {
    use tantivy_server::engine::AliasOp;
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    for name in ["a", "b", "closed"] {
        engine.create_index(name, Default::default()).await.unwrap();
    }
    engine.close_index("closed").await.unwrap();
    engine
        .update_aliases(vec![
            AliasOp::Add {
                index: "a".into(),
                alias: "live".into(),
            },
            AliasOp::Add {
                index: "a".into(),
                alias: "both".into(),
            },
            AliasOp::Add {
                index: "b".into(),
                alias: "both".into(),
            },
        ])
        .await
        .unwrap();
    let body = json!({"operations":[
        {"action":"create","index":"live","id":"x","document":{"n":1}},
        {"action":"index","index":"missing","id":"y","document":{}},
        {"action":"create","index":"b","id":"z","document":{}},
        {"action":"create","index":"a","id":"x","document":{"n":2}},
        {"action":"index","index":"closed","id":"w","document":{}},
        {"action":"delete","index":"both","id":"x"},
        {"action":"index","index":"live","id":"x","document":{"n":3}}
    ]});
    let (status, r, _) = send_json(&app, Method::POST, "/v1/bulk", Some(body)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(r["errors"], true);
    let items = r["items"].as_array().unwrap();
    assert_eq!(items.len(), 7);
    for (item, (index, status)) in items.iter().zip([
        ("a", 201),
        ("missing", 404),
        ("b", 201),
        ("a", 409),
        ("closed", 400),
        ("both", 400),
        ("a", 200),
    ]) {
        assert_eq!(item["index"], index);
        assert_eq!(item["status"], status, "{item}");
    }
    let (status, r, _) = send_json(&app, Method::GET, "/both,a/_count", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(r["count"], 2);
    assert_eq!(r["_shards"]["total"], 2);
    let (_, r, _) = send_json(&app, Method::GET, "/a/_doc/x", None).await;
    assert_eq!(r["_source"]["n"], 3);
    engine.shutdown().await.unwrap();
}
