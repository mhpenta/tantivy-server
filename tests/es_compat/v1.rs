use super::*;

#[tokio::test]
async fn native_v1_api_e2e() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    // Create & list index via /v1
    let (status, created, _) = send_json(
        &app,
        Method::PUT,
        "/v1/indexes/notes",
        Some(json!({ "mappings": { "properties": { "body": { "type": "text", "analyzer": "verbatim" }, "tag": { "type": "keyword" } } } })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(created["name"], "notes");

    let (status, list, _) = send_json(&app, Method::GET, "/v1/indexes", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(list.as_array().unwrap().len(), 1);

    // Put, get, patch document
    let (status, wr, _) = send_json(
        &app,
        Method::PUT,
        "/v1/indexes/notes/documents/n1",
        Some(json!({ "body": "initial draft", "tag": "v1" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(wr["result"], "created");

    let (status, up, _) = send_json(
        &app,
        Method::PATCH,
        "/v1/indexes/notes/documents/n1",
        Some(json!({ "doc": { "body": "revised final draft" } })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(up["result"], "updated");

    let (status, got, _) =
        send_json(&app, Method::GET, "/v1/indexes/notes/documents/n1", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(got["source"]["body"], "revised final draft");

    // Bulk & /v1/search
    let (status, br, _) = send_json(
        &app,
        Method::POST,
        "/v1/bulk",
        Some(json!({
            "operations": [
                { "action": "index", "index": "notes", "id": "n2", "document": { "body": "final summary", "tag": "v2" } }
            ]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(br["errors"], false);

    let (status, sr, _) = send_json(
        &app,
        Method::POST,
        "/v1/search",
        Some(json!({ "indexes": ["notes"], "query": { "match": { "body": "final" } } })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(sr["total"], 2);

    // Delete by query & delete index
    let (status, dbq, _) = send_json(
        &app,
        Method::POST,
        "/v1/indexes/notes/delete_by_query",
        Some(json!({ "query": { "term": { "tag": "v2" } } })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(dbq["deleted"], 1);

    let (status, _, _) = send_json(&app, Method::DELETE, "/v1/indexes/notes", None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn boundary_v1_omits_untracked_totals() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    engine.create_index("a", Default::default()).await.unwrap();
    let (status, _, _) = send_json(&app, Method::PUT, "/a/_doc/x", Some(json!({"a":1}))).await;
    assert_eq!(status, StatusCode::CREATED);
    let query = json!({"indexes":["a"],"track_total_hits":false});
    let (status, response, _) = send_json(&app, Method::POST, "/v1/search", Some(query)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response["hits"][0]["id"], "x");
    assert!(response.get("total").is_none(), "{response}");
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn v1_and_es_share_collapsed_hits_and_keep_their_response_formats() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    for (name, id) in [("one", "a"), ("two", "b")] {
        let mappings =
            json!({"mappings":{"properties":{"team":{"type":"keyword"},"rank":{"type":"long"}}}});
        let (status, _, _) =
            send_json(&app, Method::PUT, &format!("/{name}"), Some(mappings)).await;
        assert!(status.is_success());
        let document = json!({"team":"red","rank":1});
        let (status, _, _) = send_json(
            &app,
            Method::PUT,
            &format!("/{name}/_doc/{id}"),
            Some(document),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
    }
    let mut q = json!({"sort":["rank"],"track_total_hits":1,"collapse":{"field":"team","inner_hits":{"name":"members","size":2}}});
    let (status, es, _) = send_json(&app, Method::POST, "/one,two/_search", Some(q.clone())).await;
    assert_eq!(status, StatusCode::OK);
    q["indexes"] = json!(["two", "one"]);
    let (status, v1, _) = send_json(&app, Method::POST, "/v1/search", Some(q)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(es["hits"]["total"], json!({"value":1,"relation":"gte"}));
    assert_eq!(v1["total"], 1);
    let es_hit = &es["hits"]["hits"][0];
    let v1_hit = &v1["hits"][0];
    assert_eq!(v1_hit["id"], "a");
    assert_eq!(v1_hit["collapse_key"], "red");
    assert_eq!(es_hit["fields"]["team"], json!(["red"]));
    assert_eq!(v1_hit["inner_hits"], es_hit["inner_hits"]);
    assert_eq!(v1_hit["inner_hits"]["members"]["hits"]["total"]["value"], 2);
    assert_eq!(v1_hit["sort"], es_hit["sort"]);
    engine.shutdown().await.unwrap();
}
