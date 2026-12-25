use super::*;
use tantivy_server::engine::IndexSelection;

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

async fn tag_fixture() -> (TempDir, axum::Router, Arc<Engine>) {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    request_ok(
        &app,
        Method::PUT,
        "/docs",
        Some(json!({
            "mappings":{"properties":{
                "tag":{"type":"keyword"},
                "title":{"type":"text","index":false}
            }}
        })),
    )
    .await;
    let data = r#"{"index":{"_id":"a"}}
{"tag":"Acme"}
{"index":{"_id":"b"}}
{"tag":"ACME"}
{"index":{"_id":"c"}}
{"tag":"Ac*me"}
"#;
    let (_, bulk) = send_raw(&app, Method::POST, "/docs/_bulk?refresh=true", data).await;
    assert_eq!(bulk["errors"], false, "{bulk}");
    (dir, app, engine)
}

async fn assert_selection(app: &axum::Router, query: Value, expected: &[&str]) {
    assert_eq!(ids(app, query.clone()).await, expected, "{query}");
    let count = request_ok(
        app,
        Method::POST,
        "/docs/_count",
        Some(json!({"query":query})),
    )
    .await;
    assert_eq!(count["count"], expected.len(), "{query}");
}

async fn assert_invalid_text_clause(app: &axum::Router, clause: Value, reason: &str) {
    for query in [
        json!({"bool":{"must_not":clause}}),
        json!({"bool":{"must":[clause]}}),
        json!({"bool":{"filter":clause}}),
        // An optional clause must be validated even when it cannot restrict the result.
        json!({"bool":{"must":{"match_all":{}},"should":[clause]}}),
        clause,
    ] {
        for route in [ES, V1, "/docs/_search", "/docs/_count"] {
            let body = json!({"query":query});
            let (status, error, _) = send_json(app, Method::POST, route, Some(body)).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{route} {query} {error}");
            assert_eq!(error["error"]["type"], "parsing_exception", "{error}");
            assert!(
                error["error"]["reason"].as_str().unwrap().contains(reason),
                "{route} {query} {error}"
            );
            if matches!(route, ES | V1) {
                request_ok(app, Method::POST, "/docs/_refresh", None).await;
                assert_selection(app, json!({"match_all":{}}), &["a", "b", "c"]).await;
            }
        }
    }
}

#[tokio::test]
async fn explicit_display_only_fields_never_select_or_delete_documents() {
    let (_dir, app, engine) = tag_fixture().await;
    for clause in [
        json!({"query_string":{"query":"Acme","fields":["title"]}}),
        json!({"query_string":{"query":"Acme","default_field":"title"}}),
        json!({"query_string":{"query":"title:Acme","default_field":"tag"}}),
        json!({"multi_match":{"query":"Acme","fields":["title","tag"]}}),
    ] {
        assert_invalid_text_clause(&app, clause, "field [title] is not indexed").await;
    }
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn invalid_query_strings_never_select_or_delete_documents() {
    let (_dir, app, engine) = tag_fixture().await;
    for options in [
        json!({"query":12}),
        json!({}),
        json!({"query":null}),
        json!({"query":false}),
        json!({"query":["*"]}),
        json!({"query":{"value":"*"}}),
    ] {
        assert_invalid_text_clause(&app, json!({"query_string":options}), "query_string.query")
            .await;
    }
    for text in ["", "  ", "*", "*:*"] {
        let clause = json!({"query_string":{"query":text,"default_operator":"bad"}});
        assert_invalid_text_clause(&app, clause, "default_operator").await;
    }
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn malformed_patterns_never_select_or_delete_documents() {
    let (_dir, app, engine) = tag_fixture().await;
    for options in [
        json!({"value":"*","wildcard":"zzz"}),
        json!({"wildcard":"zzz","value":"*"}),
        json!({"wildcard":"*","value":"*"}),
        json!({"wildcard":null,"value":"*"}),
    ] {
        assert_invalid_text_clause(
            &app,
            json!({"wildcard":{"tag":options}}),
            "specify only one",
        )
        .await;
    }
    for kind in ["wildcard", "prefix"] {
        for clause in [
            json!({(kind):{"":"*"}}),
            json!({(kind):{" \t ":{"value":"Ac"}}}),
        ] {
            assert_invalid_text_clause(&app, clause, "field name").await;
        }
        for (options, reason) in [
            (json!({}), "value"),
            (
                json!({"value":"*","case_insensitiv":true}),
                "case_insensitiv",
            ),
            (json!({"value":"*","rewrite":"scoring_boolean"}), "rewrite"),
            (
                json!({"value":"*","case_insensitive":"true"}),
                "case_insensitive",
            ),
            (
                json!({"value":"*","case_insensitive":null}),
                "case_insensitive",
            ),
            (
                json!({"value":"*","case_insensitive":1}),
                "case_insensitive",
            ),
            (json!({"value":"*","boost":"2"}), "boost"),
            (json!({"value":"*","boost":false}), "boost"),
            (json!({"value":"*","boost":null}), "boost"),
            (json!({"value":"*","boost":-1}), "boost"),
            (json!({"value":"*","boost":1e100}), "boost"),
            (json!({"value":"*","_name":[]}), "_name"),
        ] {
            assert_invalid_text_clause(&app, json!({(kind):{"tag":options}}), reason).await;
        }
        for bad in [
            json!(null),
            json!(1),
            json!(true),
            json!(["*"]),
            json!({"pattern":"*"}),
        ] {
            let object = json!({(kind):{"tag":{"value":bad}}});
            assert_invalid_text_clause(&app, object, "value").await;
            if !bad.is_object() {
                assert_invalid_text_clause(&app, json!({(kind):{"tag":bad}}), kind).await;
            }
            if kind == "wildcard" {
                let alias = json!({"wildcard":{"tag":{"wildcard":bad}}});
                assert_invalid_text_clause(&app, alias, "wildcard").await;
            }
        }
    }
    let alias = json!({"prefix":{"tag":{"value":"Ac","wildcard":"*"}}});
    assert_invalid_text_clause(&app, alias, "wildcard").await;
    let unmapped = json!({"wildcard":{"unmapped":{"wildcard":"*","bogus":true}}});
    assert_invalid_text_clause(&app, unmapped, "bogus").await;
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn valid_text_queries_delete_exactly_the_search_and_count_matches() {
    for (query, matched) in [
        (json!({"query_string":{"query":""}}), vec![]),
        (json!({"query_string":{"query":"  \t "}}), vec![]),
        (json!({"query_string":{"query":"tag:Acme"}}), vec!["a"]),
        (json!({"wildcard":{"tag":"Ac*"}}), vec!["a", "c"]),
        (
            json!({"bool":{"must":{"wildcard":{"tag":{"value":"AC?E"}}}}}),
            vec!["b"],
        ),
        (
            json!({"bool":{"filter":{"wildcard":{"tag":{"wildcard":"aC?e","case_insensitive":true}}}}}),
            vec!["a", "b"],
        ),
        (
            json!({"bool":{"should":[{"wildcard":{"tag":r"Ac\*me"}}]}}),
            vec!["c"],
        ),
        (
            json!({"bool":{"must_not":{"query_string":{"query":"tag:ACME"}}}}),
            vec!["a", "c"],
        ),
        (
            json!({"prefix":{"tag":{"value":"acm","case_insensitive":true}}}),
            vec!["a", "b"],
        ),
        (json!({"prefix":{"tag":"Ac*"}}), vec!["c"]),
    ] {
        let survivors: Vec<_> = ["a", "b", "c"]
            .into_iter()
            .filter(|id| !matched.contains(id))
            .collect();
        for route in [ES, V1] {
            let (_dir, app, engine) = tag_fixture().await;
            assert_selection(&app, query.clone(), &matched).await;
            let result = request_ok(&app, Method::POST, route, Some(json!({"query":query}))).await;
            assert_eq!(result["deleted"], matched.len(), "{route} {query}");
            assert_selection(&app, json!({"match_all":{}}), &survivors).await;
            engine.shutdown().await.unwrap();
        }
    }
}

#[tokio::test]
async fn repeated_range_keys_are_rejected_before_json_can_overwrite_them() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    seed(&app, "docs").await;
    for route in [ES, V1, "/docs/_search", "/docs/_count", "/v1/search"] {
        // Use raw JSON because a Value would already have discarded the first upper bound.
        let body = r#"{"query":{"bool":{"filter":[{"range":{"company_id":{"lte":1,"lte":3}}}]}}}"#;
        let req = Request::builder()
            .method(Method::POST)
            .uri(route)
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap();
        let response = app.clone().oneshot(req).await.unwrap();
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let error: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(status, StatusCode::BAD_REQUEST, "{route} {error}");
        assert_eq!(error["error"]["type"], "parsing_exception", "{error}");
        let reason = error["error"]["reason"].as_str().unwrap();
        assert!(
            reason.contains("duplicate") && reason.contains("lte"),
            "{error}"
        );
        request_ok(&app, Method::POST, "/docs/_refresh", None).await;
        assert_eq!(remaining(&app).await, ["a", "b", "c"]);
        let count = request_ok(&app, Method::POST, "/docs/_count", None).await;
        assert_eq!(count["count"], 3);
    }
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn malformed_ranges_never_reach_the_delete_writer() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    seed(&app, "docs").await;
    let before = remaining(&app).await;
    assert_eq!(before, ["a", "b", "c"]);

    for (bounds, reason) in [
        (json!({"gtee":3}), "gtee"),
        (json!({"gte":1,"ltee":1}), "ltee"),
        (json!({"gt":0,"format":"yyyy"}), "format"),
        (json!({"time_zone":"+01:00"}), "time_zone"),
        (json!({"relation":"WITHIN"}), "relation"),
        (json!({"gte":1,"lt":[]}), "lt"),
        (json!({"from":1.5}), "i64"),
        (json!({"lte":"not-a-number"}), "i64"),
        (json!({"from":null}), "from"),
        (json!({"gte":1,"gt":2}), "gt"),
        (json!({"to":1,"lte":3}), "to"),
        (json!({"from":1,"include_lower":"false"}), "include_lower"),
        (json!({"include_upper":true}), "include_upper"),
        (json!({"gte":1,"boost":-1}), "boost"),
        (json!({"gte":1,"_name":{}}), "_name"),
    ] {
        let range = json!({"range":{"company_id":bounds}});
        let nested = json!({"bool":{"must":{"match_all":{}},"should":[
            {"bool":{"filter":[range]}}
        ]}});
        let excluded = json!({"bool":{"must_not":range}});
        for query in [range, nested, excluded] {
            for route in [ES, V1, "/docs/_search"] {
                let body = json!({"query":query});
                let (status, error, _) = send_json(&app, Method::POST, route, Some(body)).await;
                assert_eq!(status, StatusCode::BAD_REQUEST, "{route} {query} {error}");
                assert_eq!(error["error"]["type"], "parsing_exception", "{error}");
                assert!(
                    error["error"]["reason"].as_str().unwrap().contains(reason),
                    "{query} {error}"
                );
                if route != "/docs/_search" {
                    request_ok(&app, Method::POST, "/docs/_refresh", None).await;
                    assert_eq!(remaining(&app).await, before, "{route} {query}");
                    let count = request_ok(&app, Method::POST, "/docs/_count", None).await;
                    assert_eq!(count["count"], before.len(), "{route} {query}");
                }
            }
        }
    }
    // A valid, exclusive legacy bound must delete only the selected document.
    let body = json!({"query":{"range":{"company_id":{
        "include_lower":false,"from":1,"to":3,"include_upper":false
    }}}});
    let response = request_ok(&app, Method::POST, ES, Some(body)).await;
    assert_eq!(response["deleted"], 1);
    assert_eq!(remaining(&app).await, ["a", "c"]);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn scored_and_reader_dependent_deletes_remove_exactly_the_search_matches() {
    let similar = json!({"more_like_this":{
        "fields":["body"],"like":"risk","min_term_freq":1,"min_doc_freq":1
    }});
    let scored = json!({"function_score":{"query":{"match":{"body":"risk"}},"min_score":0.6}});
    for (route, query, expected) in [
        (ES, similar.clone(), vec!["a", "b"]),
        (V1, json!({"bool":{"filter":similar}}), vec!["a", "b"]),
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
        engine.shutdown().await.unwrap();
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
        engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn non_finite_boosted_scores_fail_search_count_and_delete_together() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    seed(&app, "docs").await;
    let overflow = json!({"query":{"bool":{
        "must":{"function_score":{"weight":1e30}},"boost":1e10
    }}});
    for route in ["/docs/_count", "/docs/_search", ES, V1] {
        let (status, err, _) = send_json(&app, Method::POST, route, Some(overflow.clone())).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{route} {err}");
        assert!(
            err["error"]["reason"]
                .as_str()
                .unwrap()
                .contains("non-finite"),
            "{route} {err}"
        );
    }
    request_ok(&app, Method::POST, "/docs/_refresh", None).await;
    assert_eq!(remaining(&app).await, ["a", "b", "c"]);
    engine.shutdown().await.unwrap();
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
        assert!(!engine.index_exists(IndexSelection::One("new")).await);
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
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn outer_range_boost_does_not_change_inner_threshold_or_deletion() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    seed(&app, "docs").await;
    // An outer zero boost may suppress the score, but only the function's
    // own boost can make its score of 1 pass this threshold.
    let zero = json!({"bool":{"boost":0,"filter":{"range":{"company_id":{"gte":2}}},
        "must":{"function_score":{"weight":1,"boost":2,"min_score":1.5}}}});
    assert_selection(&app, zero, &["b", "c"]).await;
    // Compare a standard Boolean query with whole-segment and partial ranges.
    let range = |lower| json!({"range":{"company_id":{"gte":lower}}});
    for (filter, min_score, boost, expected) in [
        (json!({"term":{"company_id":2}}), 1.5, 2.0, vec![]),
        (range(1), 1.5, 2.0, vec![]),
        (range(2), 1.5, 2.0, vec![]),
        (range(2), 0.75, 0.5, vec!["b", "c"]),
    ] {
        let query = json!({"bool":{
            "filter":filter,
            "must":{"function_score":{"query":{"match_all":{}},"min_score":min_score,"weight":1}},
            "boost":boost
        }});
        assert_selection(&app, query.clone(), &expected).await;
        for extra in [
            json!({}),
            json!({"collapse":{"field":"company_id"}}),
            json!({"aggs":{"groups":{"composite":{"sources":[{"id":{"terms":{"field":"company_id"}}}]}}}}),
        ] {
            let mut body = extra;
            body["query"] = query.clone();
            let result = request_ok(&app, Method::POST, "/docs/_search", Some(body)).await;
            assert_eq!(result["hits"]["total"]["value"], expected.len(), "{result}");
            let hits = result["hits"]["hits"].as_array().unwrap();
            assert_eq!(hits.len(), expected.len(), "{result}");
            for hit in hits {
                assert_eq!(hit["_score"], boost, "{result}");
            }
            if let Some(aggs) = result.get("aggregations") {
                assert_eq!(
                    aggs["groups"]["buckets"].as_array().unwrap().len(),
                    expected.len()
                );
            }
        }
        let response = request_ok(&app, Method::POST, ES, Some(json!({"query":query}))).await;
        assert_eq!(response["deleted"], expected.len());
        let survivors = if expected.is_empty() {
            vec!["a", "b", "c"]
        } else {
            vec!["a"]
        };
        assert_eq!(remaining(&app).await, survivors);
    }
    engine.shutdown().await.unwrap();
}
