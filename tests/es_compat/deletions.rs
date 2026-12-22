use super::search::seed;
use super::*;

const ES: &str = "/docs/_delete_by_query";
const V1: &str = "/v1/indexes/docs/delete_by_query";

async fn ids(app: &axum::Router, query: Value) -> Vec<String> {
    let body = json!({"query":query, "sort":["_id"], "_source":false});
    let result = request_ok(app, Method::POST, "/docs/_search", Some(body)).await;
    result["hits"]["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|hit| hit["_id"].as_str().unwrap().to_owned())
        .collect()
}

async fn remaining(app: &axum::Router) -> Vec<String> {
    ids(app, json!({"match_all":{}})).await
}

#[tokio::test]
async fn scored_deletes_remove_exactly_the_search_matches() {
    let scored = json!({"function_score":{"query":{"match":{"body":"risk"}},"min_score":0.6}});
    for (route, query, expected) in [
        (ES, scored.clone(), vec!["a"]),
        (V1, json!({"bool":{"filter":scored}}), vec!["a"]),
        (ES, json!({"bool":{"must_not":scored}}), vec!["b", "c"]),
    ] {
        let dir = TempDir::new().unwrap();
        let (app, engine) = test_app(&dir);
        seed(&app, "docs").await;
        let matches = ids(&app, query.clone()).await;
        assert_eq!(matches, expected, "{query}");
        let response = request_ok(&app, Method::POST, route, Some(json!({"query":query}))).await;
        assert_eq!(response["deleted"], matches.len());
        assert_eq!(response["total"], matches.len());
        let survivors: Vec<_> = ["a", "b", "c"]
            .into_iter()
            .filter(|id| !expected.contains(id))
            .collect();
        assert_eq!(remaining(&app).await, survivors);
        engine.shutdown().await;
    }
}

#[tokio::test]
async fn capped_deletes_bound_the_actual_selection_on_both_apis() {
    for route in [ES, V1] {
        let dir = TempDir::new().unwrap();
        let (app, engine) = test_app(&dir);
        seed(&app, "docs").await;
        let query = json!({"function_score":{"query":{"match":{"body":"risk"}},"min_score":0.1}});
        let limited = request_ok(
            &app,
            Method::POST,
            &format!("{route}?max_docs=1"),
            Some(json!({"query":query})),
        )
        .await;
        assert_eq!(limited["deleted"], 1);
        assert_eq!(limited["total"], 1);
        let survivors = remaining(&app).await;
        assert_eq!(survivors.len(), 2);
        assert!(survivors.iter().any(|id| id == "c"));

        let body = json!({"max_docs":1,"query":{"match_all":{}}});
        let deleted = request_ok(&app, Method::POST, route, Some(body)).await;
        assert_eq!(deleted["deleted"], 1);
        assert_eq!(remaining(&app).await.len(), 1);

        let body = json!({"max_docs":u64::MAX,"query":{"match_all":{}}});
        let deleted = request_ok(&app, Method::POST, route, Some(body.clone())).await;
        assert_eq!(deleted["deleted"], 1);
        let again = request_ok(&app, Method::POST, route, Some(body)).await;
        assert_eq!(again["deleted"], 0);
        assert!(remaining(&app).await.is_empty());
        engine.shutdown().await;
    }
}

#[tokio::test]
async fn limit_is_global_across_segments_and_skips_deleted_documents() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    seed(&app, "docs").await;
    request_ok(&app, Method::DELETE, "/docs/_doc/a", None).await;
    for id in ["d", "e"] {
        request_ok(
            &app,
            Method::PUT,
            &format!("/docs/_doc/{id}"),
            Some(json!({"company_id":2})),
        )
        .await;
    }
    let body = json!({"max_docs":2,"query":{"term":{"company_id":2}}});
    let result = request_ok(
        &app,
        Method::POST,
        "/docs/_delete_by_query?refresh=true&max_docs=2",
        Some(body),
    )
    .await;
    assert_eq!(result["deleted"], 2);
    let survivors = remaining(&app).await;
    assert_eq!(survivors.len(), 2);
    assert!(survivors.iter().any(|id| id == "c"));
    engine.shutdown().await;
}

#[tokio::test]
async fn invalid_limits_and_unsupported_delete_constraints_never_mutate() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    seed(&app, "docs").await;
    let all = json!({"query":{"match_all":{}}});
    for route in [ES, V1] {
        for (suffix, body) in [
            ("?max_docs=0", all.clone()),
            ("?max_docs=-1", all.clone()),
            ("?max_docs=abc", all.clone()),
            ("?max_docs=1&max_docs=2", all.clone()),
            (
                "?max_docs=2",
                json!({"query":{"match_all":{}},"max_docs":1}),
            ),
            ("", json!({"query":{"match_all":{}},"max_docs":null})),
            ("", json!({"query":{"match_all":{}},"max_docs":1.5})),
            ("", json!({"query":{"match_all":{}},"max_docs":0})),
            ("", json!({"query":{}})),
            ("?q=company_id:1", all.clone()),
            ("?routing=only", all.clone()),
            ("", json!({"query":{"match_all":{}},"min_score":10})),
            (
                "",
                json!({"query":{"match_all":{}},"slice":{"id":1,"max":2}}),
            ),
        ] {
            let uri = format!("{route}{suffix}");
            let (status, error, _) = send_json(&app, Method::POST, &uri, Some(body)).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {error}");
            assert_eq!(error["error"]["type"], "parsing_exception", "{error}");
        }
    }
    assert_eq!(remaining(&app).await, ["a", "b", "c"]);
    engine.shutdown().await;
}

#[tokio::test]
async fn scoring_error_after_a_match_does_not_queue_a_partial_delete() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    seed(&app, "docs").await;
    let data = r#"{"index":{"_id":"good"}}
{"company_id":10}
{"index":{"_id":"bad"}}
{"company_id":0}
"#;
    let (_, bulk) = send_raw(&app, Method::POST, "/docs/_bulk?refresh=true", data).await;
    assert_eq!(bulk["errors"], false);
    let body = json!({"query":{"function_score":{"field_value_factor":{"field":"company_id","modifier":"log"}}}});
    let (status, err, _) = send_json(&app, Method::POST, ES, Some(body)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{err}");
    assert!(err["error"]["reason"].as_str().unwrap().contains("log"));
    request_ok(&app, Method::POST, "/docs/_refresh", None).await;
    assert_eq!(remaining(&app).await, ["a", "b", "bad", "c", "good"]);
    engine.shutdown().await;
}

#[tokio::test]
async fn filtered_aliases_are_rejected_before_any_publication() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    seed(&app, "docs").await;
    let options = json!({"filter":{"term":{"company_id":1}}});
    for path in ["/new", "/v1/indexes/new"] {
        let body = json!({"aliases":{"plain":{},"one":options}});
        let (status, err, _) = send_json(&app, Method::PUT, path, Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{err}");
        assert!(err["error"]["reason"].as_str().unwrap().contains("filter"));
        assert!(!engine.index_exists(&["new".into()]).await);
    }
    for path in ["/docs/_alias/one", "/docs/_aliases/one"] {
        for method in [Method::PUT, Method::POST] {
            let (status, err, _) = send_json(&app, method, path, Some(options.clone())).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{err}");
            assert!(err["error"]["reason"].as_str().unwrap().contains("filter"));
        }
    }
    let (status, _, _) =
        send_json(&app, Method::PUT, "/docs/_alias/one?filter=ignored", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    request_ok(&app, Method::PUT, "/docs/_alias/live", Some(json!({}))).await;
    let batch = json!({"actions":[
        {"remove":{"index":"docs","alias":"live"}},
        {"add":{"index":"docs","alias":"plain"}},
        {"add":{"index":"docs","alias":"one","filter":options["filter"]}}
    ]});
    let (status, err, _) = send_json(&app, Method::POST, "/_aliases", Some(batch)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{err}");
    assert!(err["error"]["reason"].as_str().unwrap().contains("filter"));
    let aliases = request_ok(&app, Method::GET, "/docs/_alias", None).await;
    assert_eq!(aliases["docs"]["aliases"], json!({"live":{}}));
    let body = json!({"query":{"match_all":{}}});
    let (status, _, _) = send_json(&app, Method::POST, "/one/_delete_by_query", Some(body)).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(remaining(&app).await, ["a", "b", "c"]);
    engine.shutdown().await;
}
