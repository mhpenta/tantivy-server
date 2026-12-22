use super::*;

#[tokio::test]
async fn document_paths_decode_exactly_once_across_apis() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    engine
        .create_index("docs", Default::default())
        .await
        .unwrap();
    let literal = "/v1/indexes/docs/documents/a%252Fb";
    for (path, id) in [
        ("/docs/_doc/a%2Fb", "a/b"),
        ("/docs/_create/a%252Fb", "a%2Fb"),
    ] {
        let body = request_ok(&app, Method::PUT, path, Some(json!({"tag": id}))).await;
        assert_eq!(body["_id"], id);
        assert_eq!(body["result"], "created");
    }
    let patched = request_ok(&app, Method::PATCH, literal, Some(json!({"doc":{"v":1}}))).await;
    assert_eq!(patched["id"], "a%2Fb");
    request_ok(
        &app,
        Method::POST,
        "/docs/_update/a%252Fb",
        Some(json!({"doc":{"v":2}})),
    )
    .await;
    let doc = request_ok(&app, Method::GET, literal, None).await;
    assert_eq!(doc["source"], json!({"tag":"a%2Fb","v":2}));
    request_ok(&app, Method::DELETE, "/docs/_doc/a%252Fb", None).await;
    let created = request_ok(&app, Method::PUT, literal, Some(json!({"v":3}))).await;
    assert_eq!(created["result"], "created");
    assert_eq!(created["id"], "a%2Fb");
    let doc = request_ok(&app, Method::GET, "/docs/_doc/a%252Fb", None).await;
    assert_eq!(doc["_source"], json!({"v":3}));
    request_ok(&app, Method::DELETE, literal, None).await;
    let doc = request_ok(&app, Method::GET, "/docs/_doc/a%2Fb", None).await;
    assert_eq!(doc["_source"], json!({"tag":"a/b"}));
    engine.shutdown().await;
}

#[tokio::test]
async fn updates_merge_nested_objects_and_replace_arrays_and_nulls() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    engine
        .create_index("docs", Default::default())
        .await
        .unwrap();
    let data = r#"{"index":{"_id":"one"}}
{"company":{"name":"Old","ticker":"ACME","address":{"city":"NY","zip":"10001"}},"tags":[1,2],"other":1}
{"update":{"_id":"one"}}
{"doc":{"company":{"address":{"city":"LA"}},"tags":[3],"other":null}}
"#;
    let (status, bulk) = send_raw(&app, Method::POST, "/docs/_bulk", data).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bulk["errors"], false, "{bulk}");
    request_ok(
        &app,
        Method::POST,
        "/docs/_update/one",
        Some(json!({"doc":{"company":{"name":"New"}}})),
    )
    .await;
    let doc = request_ok(&app, Method::GET, "/docs/_doc/one", None).await;
    assert_eq!(
        doc["_source"],
        json!({
            "company":{"name":"New","ticker":"ACME","address":{"city":"LA","zip":"10001"}},
            "tags":[3],"other":null
        })
    );
    engine.shutdown().await;
}

#[tokio::test]
async fn bulk_integer_ids_address_the_same_document_as_strings() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    engine
        .create_index("docs", Default::default())
        .await
        .unwrap();
    let data = r#"{"index":{"_id":12345}}
{"v":1}
{"index":{"_id":12345}}
{"v":2}
{"update":{"_id":12345}}
{"doc":{"updated":true}}
{"create":{"_id":9007199254740993}}
{}
{"delete":{"_id":9007199254740993}}
{"index":{}}
{}
{"create":{}}
{}
"#;
    let (status, bulk) = send_raw(&app, Method::POST, "/docs/_bulk", data).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bulk["errors"], false, "{bulk}");
    let items = &bulk["items"];
    assert_eq!(items[0]["index"]["_id"], "12345");
    assert_eq!(items[1]["index"]["result"], "updated");
    assert_eq!(items[3]["create"]["_id"], "9007199254740993");
    assert_eq!(items[4]["delete"]["result"], "deleted");
    for id in [&items[5]["index"]["_id"], &items[6]["create"]["_id"]] {
        assert!(uuid::Uuid::parse_str(id.as_str().unwrap()).is_ok());
    }
    let doc = request_ok(&app, Method::GET, "/docs/_doc/12345", None).await;
    assert_eq!(doc["_source"], json!({"v":2,"updated":true}));
    let count = request_ok(&app, Method::GET, "/docs/_count", None).await;
    assert_eq!(count["count"], 3);
    engine.shutdown().await;
}

#[tokio::test]
async fn invalid_bulk_ids_fail_before_any_write() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    engine
        .create_index("docs", Default::default())
        .await
        .unwrap();
    for action in [
        json!({"delete":{}}),
        json!({"update":{}}),
        json!({"create":{"_id":true}}),
        json!({"index":{"_id":null}}),
        json!({"index":{"_id":""}}),
        json!({"index":{"_id":12.5}}),
        json!({"index":{"_id":{}}}),
    ] {
        let data = format!("{{\"index\":{{}}}}\n{{}}\n{action}\n{{}}\n");
        let (status, err) = send_raw(&app, Method::POST, "/docs/_bulk", &data).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{action}: {err}");
        assert!(
            err["error"]["reason"].as_str().unwrap().contains("_id"),
            "{err}"
        );
    }
    let count = request_ok(&app, Method::GET, "/docs/_count", None).await;
    assert_eq!(count["count"], 0);
    engine.shutdown().await;
}
