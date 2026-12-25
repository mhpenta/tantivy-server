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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn bulk_validates_all_source_fields_before_writing_any_document() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    let mapping = json!({"mappings":{"properties":{
        "n":{"type":"long"}, "nested":{"properties":{"n":{"type":"long"}}}
    }}});
    request_ok(&app, Method::PUT, "/mapped", Some(mapping)).await;
    engine
        .create_index("dynamic", Default::default())
        .await
        .unwrap();
    let deep = format!(r#"{{"ignored":{}0{}}}"#, "[".repeat(130), "]".repeat(130));
    // A bad source must invalidate the batch even if its own target is missing.
    let mixed = r#"{"index":{"_index":"mapped"}}
{"n":1}
{"create":{"_index":"absent"}}
{"n":1,"n":2}
"#;
    let (status, err) = send_raw(&app, Method::POST, "/_bulk", mixed).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{err}");
    for index in ["mapped", "dynamic"] {
        for bad in [
            r#"{"n":33,"ignored":1e999}"#,
            r#"{"ignored":[{"x":1e999}]}"#,
            r#"{"n":{"ignored":"\ud800"}}"#,
            &deep,
            r#"{"n":1,"n":2}"#,
            r#"{"n":1,"\u006e":2}"#,
            r#"{"nested":[{"n":1,"n":2}]}"#,
            r#"{"ignored":{"x":null,"x":2}}"#,
        ] {
            let lines = format!("{{\"index\":{{}}}}\n{{\"n\":1}}\n{{\"create\":{{}}}}\n{bad}\n");
            let (status, err) =
                send_raw(&app, Method::POST, &format!("/{index}/_bulk"), &lines).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{index} {bad} {err}");
            assert!(
                err["error"]["reason"]
                    .as_str()
                    .unwrap()
                    .contains("bulk doc line 4"),
                "{err}"
            );
        }
        request_ok(&app, Method::POST, &format!("/{index}/_refresh"), None).await;
        let count = request_ok(&app, Method::GET, &format!("/{index}/_count"), None).await;
        assert_eq!(count["count"], 0);
    }
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn numeric_keywords_use_the_same_json_spelling_in_bulk_and_put() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    let mapping = json!({"mappings":{"properties":{"k":{"type":"keyword"}}}});
    request_ok(&app, Method::PUT, "/docs", Some(mapping)).await;
    let source = json!({"k":[1.0,1e-8,-0.0]});
    let data = format!("{{\"index\":{{}}}}\n{source}\n");
    let (_, bulk) = send_raw(&app, Method::POST, "/docs/_bulk?refresh=true", &data).await;
    assert_eq!(bulk["errors"], false, "{bulk}");
    request_ok(
        &app,
        Method::PUT,
        "/docs/_doc/put?refresh=true",
        Some(source.clone()),
    )
    .await;
    let search = json!({"aggs":{"keys":{"terms":{"field":"k"}}}});
    let result = request_ok(&app, Method::POST, "/docs/_search", Some(search)).await;
    let buckets = result["aggregations"]["keys"]["buckets"]
        .as_array()
        .unwrap();
    assert_eq!(buckets.len(), 3, "{buckets:?}");
    for number in source["k"].as_array().unwrap() {
        assert!(
            buckets.contains(&json!({"key":number.to_string(),"doc_count":2})),
            "{buckets:?}"
        );
    }
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn document_write_responses_preserve_aliases_and_status_codes() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    engine
        .create_index("docs", Default::default())
        .await
        .unwrap();
    let (status, _, _) = send_json(&app, Method::PUT, "/docs/_alias/live", None).await;
    assert_eq!(status, StatusCode::OK);

    for (path, index_field, id_field, index) in [
        ("/live/_doc", "_index", "_id", "docs"),
        ("/v1/indexes/live/documents", "index", "id", "live"),
    ] {
        let (status, body, _) = send_json(&app, Method::POST, path, Some(json!({}))).await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(body[index_field], index);
        assert_eq!(body["result"], "created");
        uuid::Uuid::parse_str(body[id_field].as_str().unwrap()).unwrap();
    }

    let create = "/live/_create/x";
    let es = "/live/_doc/x";
    let update = "/live/_update/x";
    let v1 = "/v1/indexes/live/documents/x";
    let upsert = json!({"doc": {"n": 1}, "doc_as_upsert": true});
    let patch = json!({"doc": {"n": 2}, "upsert": true});
    for (method, path, body, status, result) in [
        (Method::PUT, create, Some(json!({})), 201, "created"),
        (Method::PUT, es, Some(json!({})), 200, "updated"),
        (Method::DELETE, es, None, 200, "deleted"),
        (Method::DELETE, es, None, 404, "not_found"),
        (Method::POST, update, Some(upsert), 200, "created"),
        (Method::PUT, v1, Some(json!({})), 200, "updated"),
        (Method::DELETE, v1, None, 200, "deleted"),
        (Method::DELETE, v1, None, 200, "not_found"),
        (Method::PATCH, v1, Some(patch), 200, "created"),
    ] {
        let (actual, response, _) = send_json(&app, method, path, body).await;
        assert_eq!(actual.as_u16(), status, "{path}: {response}");
        let expected = if path == v1 {
            json!({"index": "live", "id": "x", "result": result})
        } else {
            json!({"_index": "docs", "_id": "x", "result": result})
        };
        assert_eq!(response, expected, "{path}");
    }
    engine.shutdown().await.unwrap();
}
