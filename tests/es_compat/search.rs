use super::*;

#[tokio::test]
async fn highlighting_prefers_rare_terms_per_index_without_changing_hit_scores() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    let gap = "neutral ".repeat(15);
    let text = format!("Revenue revenue revenue. {gap} Cerebras. {gap} Cerebras.");
    for (index, common) in [("reports", "revenue"), ("other", "cerebras")] {
        request_ok(
            &app,
            Method::PUT,
            &format!("/{index}"),
            Some(json!({"mappings":{"properties":{"body":{"type":"text"}}}})),
        )
        .await;
        let payload = format!(
            "{{\"index\":{{\"_id\":\"target\"}}}}\n{{\"body\":\"{text}\"}}\n{{\"index\":{{\"_id\":\"other\"}}}}\n{{\"body\":\"{common}\"}}\n"
        );
        let (_, bulk) = send_raw(
            &app,
            Method::POST,
            &format!("/{index}/_bulk?refresh=true"),
            &payload,
        )
        .await;
        assert_eq!(bulk["errors"], false, "{bulk}");
    }
    let mut query =
        json!({"query":{"query_string":{"default_field":"body","query":"revenue OR Cerebras"}}});
    let original = request_ok(&app, Method::POST, "/_search", Some(query.clone())).await;
    query["highlight"] = json!({"fields":{"body":{"fragment_size":56,"number_of_fragments":1}}});
    let mut weighted = request_ok(&app, Method::POST, "/_search", Some(query.clone())).await;
    let mut checked = 0;
    for hit in weighted["hits"]["hits"].as_array_mut().unwrap() {
        let fragments = hit.as_object_mut().unwrap().remove("highlight").unwrap();
        if hit["_id"] == "target" {
            let expected = if hit["_index"] == "reports" {
                "<em>Cerebras</em>"
            } else {
                "<em>Revenue</em>"
            };
            let fragment = fragments["body"][0].as_str().unwrap();
            assert!(fragment.contains(expected), "{fragment}");
            checked += 1;
        }
    }
    assert_eq!(checked, 2);
    assert_eq!(original["hits"], weighted["hits"]);

    // Two rare mentions should leave room for the other query term. Return
    // the excerpts in reading order even when the later excerpt won first.
    query["highlight"]["fields"]["body"]["number_of_fragments"] = json!(2);
    let mut two = request_ok(&app, Method::POST, "/_search", Some(query)).await;
    for hit in two["hits"]["hits"].as_array_mut().unwrap() {
        let fragments = hit.as_object_mut().unwrap().remove("highlight").unwrap();
        if hit["_id"] == "target" {
            let body = fragments["body"].as_array().unwrap();
            assert_eq!(body.len(), 2);
            assert!(body[0].as_str().unwrap().contains("<em>Revenue</em>"));
            assert!(body[1].as_str().unwrap().contains("<em>Cerebras</em>"));
        }
    }
    assert_eq!(original["hits"], two["hits"]);
    engine.shutdown().await;
}

pub(super) async fn seed(app: &axum::Router, name: &str) {
    let mapping = json!({"mappings":{"properties":{
        "body":{"type":"text"}, "company_id":{"type":"long"},
        "company":{"properties":{"name":{"type":"keyword"}, "ticker":{"type":"keyword"}}}
    }}});
    request_ok(app, Method::PUT, &format!("/{name}"), Some(mapping)).await;
    let data = r#"{"index":{"_id":"a"}}
{"company_id":1,"body":"risk risk risk risk risk","company":{"name":"Acme","ticker":"ACME"},"owners":[{"name":"Nancy","other":1},{"name":"Sam","other":2}]}
{"index":{"_id":"b"}}
{"company_id":2,"body":"risk in the market outlook plus some more really long text with terms and earnings of the fiscal year"}
{"index":{"_id":"c"}}
{"company_id":3,"body":"market earnings"}
"#;
    let (s, bulk) = send_raw(
        app,
        Method::POST,
        &format!("/{name}/_bulk?refresh=true"),
        data,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(bulk["errors"], false, "{bulk}");
}

#[tokio::test]
async fn count_honors_url_query_and_search_precedence() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    seed(&app, "docs").await;
    seed(&app, "extra").await;
    for (scope, expected) in [("/docs", 1), ("", 2)] {
        for (method, body) in [
            (Method::GET, None),
            (Method::POST, Some(json!({"query":{"match_none":{}}}))),
        ] {
            let search = request_ok(
                &app,
                method.clone(),
                &format!("{scope}/_search?q=company_id%3A1"),
                body.clone(),
            )
            .await;
            let count = request_ok(
                &app,
                method,
                &format!("{scope}/_count?q=company_id%3A1"),
                body,
            )
            .await;
            assert_eq!(count["count"], expected);
            assert_eq!(count["count"], search["hits"]["total"]["value"]);
        }
    }
    let body = json!({"query":{"match_none":{}}});
    let count = request_ok(&app, Method::POST, "/docs/_count", Some(body)).await;
    assert_eq!(count["count"], 0);
    engine.shutdown().await;
}

#[tokio::test]
async fn post_filter_limits_hits_and_totals_without_changing_scores_or_aggregations() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    seed(&app, "docs").await;
    seed(&app, "extra").await;
    for (route, indexes) in [("/docs/_search", 1), ("/_search", 2)] {
        let mut body = json!({
            "query":{"match":{"body":"risk"}},
            "aggs":{"by_company":{"terms":{"field":"company_id"}}}
        });
        let base = request_ok(&app, Method::POST, route, Some(body.clone())).await;
        assert_eq!(base["hits"]["total"]["value"], 2 * indexes);
        assert_eq!(
            base["aggregations"]["by_company"]["buckets"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        let expected = base["hits"]["hits"]
            .as_array()
            .unwrap()
            .iter()
            .find(|h| h["_id"] == "b")
            .unwrap();
        body["post_filter"] = json!({"term":{"company_id":2}});
        for size in [0, 1] {
            body["size"] = json!(size);
            let resp = request_ok(&app, Method::POST, route, Some(body.clone())).await;
            assert_eq!(resp["hits"]["total"]["value"], indexes);
            assert_eq!(resp["aggregations"], base["aggregations"]);
            let hits = resp["hits"]["hits"].as_array().unwrap();
            assert_eq!(hits.len(), size);
            for hit in hits {
                assert_eq!(hit["_id"], "b");
                assert_eq!(hit["_score"], expected["_score"]);
            }
        }
    }
    engine.shutdown().await;
}

#[tokio::test]
async fn post_filter_applies_before_scrolling_and_collapse() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    seed(&app, "docs").await;
    let mut body =
        json!({"post_filter":{"range":{"company_id":{"gte":2}}},"sort":["company_id"],"size":1});
    let first = request_ok(
        &app,
        Method::POST,
        "/docs/_search?scroll=1m",
        Some(body.clone()),
    )
    .await;
    assert_eq!(first["hits"]["total"]["value"], 2);
    assert_eq!(first["hits"]["hits"][0]["_id"], "b");
    let second = request_ok(
        &app,
        Method::POST,
        "/_search/scroll",
        Some(json!({"scroll_id":first["_scroll_id"]})),
    )
    .await;
    assert_eq!(second["hits"]["hits"][0]["_id"], "c");

    body["indexes"] = json!(["docs"]);
    body["collapse"] = json!({"field":"company_id"});
    let collapsed = request_ok(&app, Method::POST, "/v1/search", Some(body)).await;
    assert_eq!(collapsed["total"], 2);
    assert_eq!(collapsed["hits"][0]["id"], "b");
    engine.shutdown().await;
}

#[tokio::test]
async fn post_filter_preserves_internal_scoring_and_reports_errors() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    seed(&app, "docs").await;
    let scored = json!({"function_score":{"query":{"match":{"body":"risk"}},"min_score":0.6}});
    for size in [0, 3] {
        let body = json!({"post_filter":scored, "size":size, "sort":["company_id"]});
        let result = request_ok(&app, Method::POST, "/docs/_search", Some(body)).await;
        assert_eq!(result["hits"]["total"]["value"], 1, "{result}");
        if size > 0 {
            assert_eq!(result["hits"]["hits"][0]["_id"], "a");
        }
    }
    for filter in [
        json!({"unknown":{}}),
        json!({"function_score":{"field_value_factor":{"field":"company_id","factor":0,"modifier":"log"}}}),
    ] {
        let body = json!({"post_filter":filter});
        let (status, err, _) = send_json(&app, Method::POST, "/docs/_search", Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{err}");
    }
    engine.shutdown().await;
}

#[tokio::test]
async fn source_filters_project_objects_and_arrays_with_and_without_highlighting() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    seed(&app, "docs").await;
    let expected = json!({"company":{"name":"Acme"},"owners":[{"name":"Nancy"},{"name":"Sam"}]});
    for source in [
        json!(["company.name", "owners.name"]),
        json!({"excludes":["company_id","body","company.ticker","owners.other"]}),
        json!({"includes":["company","owners.*"],"excludes":["*.ticker","owners.ot*"]}),
        json!("*.name"),
    ] {
        let mut body = json!({"query":{"match":{"body":"risk"}},"post_filter":{"term":{"company_id":1}},"_source":source});
        for highlight in [false, true] {
            if highlight {
                body["highlight"] = json!({"fields":{"body":{}}});
            }
            let result = request_ok(&app, Method::POST, "/docs/_search", Some(body.clone())).await;
            let hit = &result["hits"]["hits"][0];
            assert_eq!(hit["_source"], expected, "{body}");
            if highlight {
                assert!(hit["highlight"]["body"][0]
                    .as_str()
                    .unwrap()
                    .contains("<em>risk</em>"));
            }
        }
    }
    engine.shutdown().await;
}

async fn query_options_fixture() -> (TempDir, axum::Router, Arc<Engine>) {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    request_ok(&app, Method::PUT, "/reports", Some(json!({"mappings":{"properties":{
        "category":{"type":"text","include_term_vectors":false},
        "body":{"type":"text","analyzer":"verbatim"},
        "title":{"type":"text","index":false},
        "form":{"type":"text","index":false,"fields":{"keyword":{"type":"keyword","doc_values":false}}},
        "code":{"type":"keyword","index":false},
        "rank":{"type":"long"}
    }}}))).await;
    let docs = r#"{"index":{"_id":"a"}}
{"body":"Acme new capacity","category":"Financial","title":"Acme","form":"10-Q","rank":1}
{"index":{"_id":"b"}}
{"body":"warrant Acme","category":"Notes","form":"10-Q","rank":2}
{"index":{"_id":"c"}}
{"body":"capacity","category":"Acme","form":"10-K","rank":3}
{"index":{"_id":"d"}}
{"body":"Acme warrant capacity","category":"Acme","form":"10-Q/A","rank":4}
{"index":{"_id":"e"}}
{"body":"Acme","code":"Acme","rank":5}
"#;
    let (_, bulk) = send_raw(&app, Method::POST, "/reports/_bulk?refresh=true", docs).await;
    assert_eq!(bulk["errors"], false, "{bulk}");
    (dir, app, engine)
}

async fn assert_report_ids(app: &axum::Router, query: Value, expected: &[&str]) {
    let res = request_ok(
        app,
        Method::POST,
        "/reports/_search",
        Some(json!({"query":query})),
    )
    .await;
    let mut ids: Vec<_> = res["hits"]["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["_id"].as_str().unwrap())
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, expected, "{query}");
    assert_eq!(res["hits"]["total"]["value"], expected.len(), "{query}");
}

#[tokio::test]
async fn query_string_and_structured_queries_agree_on_admitted_values() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    request_ok(
        &app,
        Method::PUT,
        "/reports",
        Some(json!({"mappings":{"properties":{
            "body":{"type":"text","analyzer":"verbatim"},
            "form":{"type":"text","index":false,"fields":{
                "keyword":{"type":"keyword","ignore_above":4,"doc_values":false}
            }},
            "raw":{"type":"text","analyzer":"keyword"},
            "rank":{"type":"long"}
        }}})),
    )
    .await;
    let docs = r#"{"index":{"_id":"a"}}
{"body":"10 extra Q","form":"10-Q","raw":"Acme","rank":0}
{"index":{"_id":"b"}}
{"body":"Q bond","form":"10-K","raw":"ACME"}
{"index":{"_id":"c"}}
{"body":"bond","form":"10-Q/A"}
{"index":{"_id":"d"}}
{"body":"other","form":"10-K/A"}
{"index":{"_id":"e"}}
{"form":""}
{"index":{"_id":"f"}}
{"form":[null,"8-K"]}
"#;
    let (_, bulk) = send_raw(&app, Method::POST, "/reports/_bulk?refresh=true", docs).await;
    assert_eq!(bulk["errors"], false, "{bulk}");
    for query in ["10-Q bond", "10-Q bond -nonexistent"] {
        let clause = json!({"query_string":{
            "query":query,"default_field":"body","minimum_should_match":2
        }});
        assert_report_ids(&app, clause, &["a", "b"]).await;
    }
    for query in [
        json!({"query_string":{"query":"form.keyword:*"}}),
        json!({"query_string":{"query":"form.keyword:[* TO *]"}}),
        json!({"exists":{"field":"form.keyword"}}),
        json!({"range":{"form.keyword":{}}}),
    ] {
        assert_report_ids(&app, query, &["a", "b", "e", "f"]).await;
    }
    assert_report_ids(&app, json!({"range":{"rank":{}}}), &["a"]).await;
    for query in [
        json!({"query_string":{"query":"raw:Acme"}}),
        json!({"query_string":{"query":"raw:Acme*"}}),
        json!({"prefix":{"raw":"Acme"}}),
        json!({"wildcard":{"raw":"Ac?e"}}),
    ] {
        assert_report_ids(&app, query, &["a"]).await;
    }
    engine.shutdown().await;
}

#[tokio::test]
async fn display_only_fields_are_checked_when_used_for_search() {
    let (_dir, app, engine) = query_options_fixture().await;
    for clause in [
        json!({"query_string":{"fields":["body","title^2"],"query":"Acme warrant"}}),
        json!({"query_string":{"fields":["*","title"],"query":"Acme"}}),
        json!({"query_string":{"query":"title:(Acme OR warrant)"}}),
        json!({"query_string":{"query":"body:Acme -title:Acm*"}}),
        json!({"query_string":{"query":"title:\"Acme warrant\""}}),
        json!({"query_string":{"query":"title:[A TO Z]"}}),
        json!({"match":{"title":"Acme"}}),
        json!({"match_phrase":{"title":"Acme warrant"}}),
        json!({"term":{"title":"acme"}}),
        json!({"terms":{"title":["acme"]}}),
        json!({"prefix":{"title":"ac"}}),
        json!({"wildcard":{"title":"ac*"}}),
        json!({"range":{"title":{"gte":"a"}}}),
        json!({"intervals":{"title":{"match":{"query":"Acme"}}}}),
    ] {
        assert_query_error(&app, clause, "field [title] is not indexed").await;
    }
    for kind in ["best_fields", "most_fields", "phrase", "phrase_prefix"] {
        let query = json!({"multi_match":{"type":kind,"query":"Acme","fields":["body","title^3"]}});
        assert_query_error(&app, query, "field [title] is not indexed").await;
    }
    assert_query_error(
        &app,
        json!({"query_string":{"query":"form:10-Q"}}),
        "field [form] is not indexed",
    )
    .await;
    for (query, ids) in [
        (json!({"query_string":{"query":"title:*"}}), vec![]),
        (json!({"query_string":{"query":"title:(*)"}}), vec![]),
        (
            json!({"query_string":{"default_field":"title","query":""}}),
            vec![],
        ),
        (
            json!({"query_string":{"fields":["title"],"query":"body:warrant"}}),
            vec!["b", "d"],
        ),
        (
            json!({"query_string":{"query":"title:(body:warrant)"}}),
            vec!["b", "d"],
        ),
        (
            json!({"query_string":{"fields":["form*"],"query":"10-Q"}}),
            vec!["a", "b"],
        ),
        (json!({"query_string":{"query":"code:*"}}), vec!["e"]),
        (
            json!({"multi_match":{"fields":["missing","form.keyword"],"query":"10-Q"}}),
            vec!["a", "b"],
        ),
    ] {
        assert_report_ids(&app, query, &ids).await;
    }
    engine.shutdown().await;
}

#[tokio::test]
async fn query_string_scopes_terms_phrases_patterns_and_explicit_groups() {
    let (_dir, app, engine) = query_options_fixture().await;
    for (options, ids) in [
        (
            json!({"fields":["category"],"query":"Acme"}),
            vec!["c", "d"],
        ),
        (
            json!({"fields":["category^3"],"query":"Financial"}),
            vec!["a"],
        ),
        (
            json!({"fields":["category","missing"],"query":"Acm*"}),
            vec!["c", "d"],
        ),
        (
            json!({"fields":["tit*","code","unmapped*"],"query":"Acme"}),
            vec![],
        ),
        // "Acme" occurs only in category for c, only in body for a, b and e.
        (
            json!({"fields":["*"],"query":"Acm*"}),
            vec!["a", "b", "c", "d", "e"],
        ),
        (json!({"query":"Acm*"}), vec!["a", "b", "c", "d", "e"]),
        (json!({"fields":["missing"],"query":"*"}), vec![]),
        (
            json!({"fields":["category"],"query":"*"}),
            vec!["a", "b", "c", "d"],
        ),
        (
            json!({"fields":["category"],"query":"body:(Acme AND warrant)"}),
            vec!["b", "d"],
        ),
        (
            json!({"fields":["missing"],"query":"category:Financial"}),
            vec!["a"],
        ),
        (
            json!({"fields":["form.keyword"],"query":"10-Q"}),
            vec!["a", "b"],
        ),
        (
            json!({"default_field":"form.keyword","query":"10-Q"}),
            vec!["a", "b"],
        ),
        (
            json!({"fields":["*.keyword^2"],"query":"\"10-Q\""}),
            vec!["a", "b"],
        ),
        (
            json!({"default_field":"cat*","query":"Acme"}),
            vec!["c", "d"],
        ),
        (
            json!({"default_field":"*","query":"Acme"}),
            vec!["a", "b", "c", "d", "e"],
        ),
        (json!({"fields":["*"],"query":"10-Q"}), vec!["a", "b"]),
        (
            json!({"fields":["rank"],"query":"[2 TO 3]"}),
            vec!["b", "c"],
        ),
        (json!({"query":r"form.\*:10-Q"}), vec!["a", "b"]),
        (json!({"query":"form.keyword:*"}), vec!["a", "b", "c", "d"]),
    ] {
        assert_report_ids(&app, json!({"query_string":options}), &ids).await;
    }
    engine.shutdown().await;
}

#[tokio::test]
async fn query_string_minimum_counts_only_outer_optional_clauses() {
    let (_dir, app, engine) = query_options_fixture().await;
    for (query, minimum, ids) in [
        ("Acme warrant capacity", json!(2), vec!["a", "b", "d"]),
        (
            "Acme OR warrant OR capacity",
            json!("2"),
            vec!["a", "b", "d"],
        ),
        (
            "(Acme OR warrant OR capacity)",
            json!("75%"),
            vec!["a", "b", "d"],
        ),
        ("(Acme OR warrant) OR capacity", json!(2), vec!["a", "d"]),
        ("body:(Acme OR capacity)^2", json!(2), vec!["a", "d"]),
        (
            "Acme OR (warrant OR capacity)^2",
            json!(2),
            vec!["a", "b", "d"],
        ),
        ("+Acme warrant capacity", json!("100%"), vec!["d"]),
        ("+Acme warrant capacity", json!(1), vec!["a", "b", "d"]),
        ("Acme capacity -warrant", json!("100%"), vec!["a"]),
        ("Acme OR capacity", json!(3), vec![]),
        ("warrant capacity", json!(0), vec!["a", "b", "c", "d"]),
    ] {
        let clause = json!({"query_string":{
            "query":query,"fields":["body"],"minimum_should_match":minimum
        }});
        assert_report_ids(&app, clause, &ids).await;
    }
    // Implicit text is analyzed per field. An explicit OR creates two
    // optional clauses, even if both fields match the same word.
    for (query, ids) in [
        ("Acme capacity", vec!["a", "b", "c", "d", "e"]),
        ("Acme OR capacity", vec!["a", "c", "d"]),
        ("Acme OR absent", vec![]),
    ] {
        let clause = json!({"query_string":{
            "query":query,"fields":["body","category"],"minimum_should_match":2
        }});
        assert_report_ids(&app, clause, &ids).await;
    }
    let explicit_or = json!({"query_string":{
        "query":"Acme OR warrant OR capacity","fields":["body"],
        "default_operator":"AND","minimum_should_match":2
    }});
    assert_report_ids(&app, explicit_or, &["a", "b", "d"]).await;
    engine.shutdown().await;
}

#[tokio::test]
async fn query_string_phrase_slop_is_a_default_and_intervals_stay_ordered() {
    let (_dir, app, engine) = query_options_fixture().await;
    for (phrase, ids) in [
        (r#""Acme capacity""#, vec!["a", "d"]),
        (r#""Acme capacity"~0"#, vec![]),
        (r#""Acme warrant""#, vec!["b", "d"]),
        (r#""Acme warrant"~1"#, vec!["d"]),
    ] {
        assert_report_ids(
            &app,
            json!({"query_string":{"query":phrase,"fields":["body"],"phrase_slop":2}}),
            &ids,
        )
        .await;
    }
    assert_report_ids(
        &app,
        json!({"query_string":{"query":"\"Acme warrant\"","fields":["body"]}}),
        &["d"],
    )
    .await;
    let ordered = json!({"intervals":{"body":{"match":{
        "query":"Acme warrant","ordered":true,"max_gaps":2
    }}}});
    assert_report_ids(&app, ordered, &["d"]).await;
    engine.shutdown().await;
}

#[tokio::test]
async fn term_case_insensitive_is_opt_in_and_does_not_analyze() {
    let (_dir, app, engine) = query_options_fixture().await;
    for (field, value, enabled, ids) in [
        ("form.keyword", "10-q", false, vec![]),
        ("form.keyword", "10-q", true, vec!["a", "b"]),
        ("body", "AcMe", false, vec![]),
        ("body", "AcMe", true, vec!["a", "b", "d", "e"]),
        ("body", "Acme warrant", true, vec![]),
        ("body", "Acme!", true, vec![]),
    ] {
        assert_report_ids(
            &app,
            json!({"term":{(field):{"value":value,"case_insensitive":enabled}}}),
            &ids,
        )
        .await;
    }
    for literal in ["10-Q/A", r"10-Q\/A", r#""10-Q/A""#] {
        assert_report_ids(
            &app,
            json!({"query_string":{"fields":["form.keyword"],"query":literal}}),
            &["d"],
        )
        .await;
    }
    engine.shutdown().await;
}

#[tokio::test]
async fn supported_match_and_query_string_options_remain_usable() {
    let (_dir, app, engine) = query_options_fixture().await;
    for query in [
        json!({"match":{"body":{
            "query":"Acmee","operator":"OR","analyzer":"standard",
            "fuzziness":1,"fuzzy_transpositions":true,"prefix_length":0
        }}}),
        json!({"query_string":{
            "query":"Acmee~1","fields":["body"],"type":"best_fields",
            "analyze_wildcard":false,"allow_leading_wildcard":true,
            "fuzzy_prefix_length":0,"fuzzy_transpositions":true
        }}),
    ] {
        assert_report_ids(&app, query, &["a", "b", "d", "e"]).await;
    }
    assert_report_ids(
        &app,
        json!({"match":{"body":{"query":"Acme","analyzer":"keyword"}}}),
        &[],
    )
    .await;
    assert_report_ids(
        &app,
        json!({"match":{"form.keyword":{"query":"10-X","fuzziness":1}}}),
        &["a", "b", "c"],
    )
    .await;
    engine.shutdown().await;
}

#[tokio::test]
async fn long_fields_reject_overflow_in_documents_and_exact_queries() {
    let (_dir, app, engine) = query_options_fixture().await;
    for n in [
        json!(i64::MAX as u64 + 1),
        json!(u64::MAX),
        json!(i64::MAX as f64),
        json!(1e40),
        json!(-1e40),
    ] {
        let (status, body, _) = send_json(
            &app,
            Method::PUT,
            "/reports/_doc/overflow",
            Some(json!({"rank":n})),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{n}: {body}");
        for query in [json!({"term":{"rank":n}}), json!({"terms":{"rank":[1,n]}})] {
            assert_query_error(&app, query, "invalid integer term").await;
        }
    }

    let docs = r#"{"index":{"_id":"max"}}
{"rank":9223372036854775807}
{"index":{"_id":"too-large"}}
{"rank":9223372036854775808}
{"index":{"_id":"min"}}
{"rank":-9223372036854775808}
{"index":{"_id":"integral"}}
{"rank":42.0}
"#;
    let (status, bulk) = send_raw(&app, Method::POST, "/reports/_bulk?refresh=true", docs).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bulk["items"][1]["index"]["status"], 400, "{bulk}");
    for (n, id) in [(i64::MIN, "min"), (i64::MAX, "max"), (42, "integral")] {
        assert_report_ids(&app, json!({"term":{"rank":n}}), &[id]).await;
    }
    engine.shutdown().await;
}

#[tokio::test]
async fn dis_max_credits_the_best_clause_and_a_fraction_of_each_other_match() {
    let (_dir, app, engine) = query_options_fixture().await;
    // A scores 6 once. B scores 4, 3 and 1. D only matches the last clause.
    let queries = json!([
        {"terms":{"rank":[1],"boost":6}},
        {"terms":{"rank":[2],"boost":4,"_name":"rank"}},
        {"bool":{"must":{"terms":{"rank":[2],"boost":3}},
                 "filter":{"match":{"body":"warrant"}}}},
        {"ids":{"values":["b","d"],"_name":"id"}}
    ]);
    for (options, expected) in [
        (json!({}), [("a", 6.0), ("b", 4.0), ("d", 1.0)]),
        (
            json!({"tie_breaker":null,"boost":null}),
            [("a", 6.0), ("b", 4.0), ("d", 1.0)],
        ),
        (
            json!({"tie_breaker":null,"boost":2}),
            [("a", 12.0), ("b", 8.0), ("d", 2.0)],
        ),
        (
            json!({"tie_breaker":0.25,"boost":2}),
            [("a", 12.0), ("b", 10.0), ("d", 2.0)],
        ),
        (
            json!({"tie_breaker":1,"boost":null}),
            [("b", 8.0), ("a", 6.0), ("d", 1.0)],
        ),
    ] {
        let mut clause = options;
        clause["queries"] = queries.clone();
        clause["_name"] = json!("group");
        let result = request_ok(
            &app,
            Method::POST,
            "/reports/_search",
            Some(json!({"query":{"dis_max":clause}})),
        )
        .await;
        let hits = result["hits"]["hits"].as_array().unwrap();
        assert_eq!(hits.len(), expected.len(), "{result}");
        for (hit, (id, score)) in hits.iter().zip(expected) {
            assert_eq!(hit["_id"], id, "{result}");
            assert_eq!(hit["_score"], score, "{hit}");
            if id == "b" {
                assert_eq!(hit["matched_queries"], json!(["group", "id", "rank"]));
            }
        }
    }
    engine.shutdown().await;
}

#[tokio::test]
async fn dis_max_rejects_invalid_options_and_children() {
    let (_dir, app, engine) = query_options_fixture().await;
    for (clause, reason) in [
        (json!([]), "object"),
        (json!({}), "queries"),
        (json!({"queries":{}}), "queries"),
        (json!({"queries":[]}), "queries"),
        (json!({"queries":[{}]}), "queries"),
        (json!({"queries":[null]}), "object"),
        (json!({"queries":[{"match_all":{}},{"bogus":{}}]}), "bogus"),
        (
            json!({"queries":[{"match_all":{}}],"unknown":true}),
            "unknown",
        ),
        (json!({"queries":[{"match_all":{}}],"_name":2}), "_name"),
    ] {
        assert_query_error(&app, json!({"dis_max":clause}), reason).await;
    }
    for (key, value) in [
        ("boost", json!(-1)),
        ("boost", json!(1e50)),
        ("tie_breaker", json!(-0.01)),
        ("tie_breaker", json!(1.01)),
        ("tie_breaker", json!("0.25")),
    ] {
        let query = json!({"dis_max":{"queries":[{"match_all":{}}],(key):value}});
        assert_query_error(&app, query, key).await;
    }
    engine.shutdown().await;
}

#[tokio::test]
async fn multi_match_rejects_invalid_boosts_in_all_modes() {
    let (_dir, app, engine) = query_options_fixture().await;
    for kind in ["best_fields", "most_fields", "phrase", "phrase_prefix"] {
        for field in ["body^-2", "body^1e50", "body^NaN", "body^oops", "body^"] {
            assert_query_error(
                &app,
                json!({"multi_match":{
                    "query":"Acme", "fields":[field], "type":kind
                }}),
                "boost",
            )
            .await;
        }
        for boost in [json!(-1), json!(1e50), json!("invalid")] {
            assert_query_error(
                &app,
                json!({"multi_match":{
                    "query":"Acme", "fields":["body"], "type":kind, "boost":boost
                }}),
                "boost",
            )
            .await;
        }
        assert_query_error(
            &app,
            json!({"multi_match":{
                "query":"Acme", "fields":["body^1e30"], "type":kind, "boost":1e30
            }}),
            "boost",
        )
        .await;
    }
    engine.shutdown().await;
}

#[tokio::test]
async fn phrase_terms_and_intervals_validate_boosts_before_scoring() {
    let (_dir, app, engine) = query_options_fixture().await;
    for boost in [json!(-1), json!(1e50), json!("invalid")] {
        for query in [
            json!({"match_phrase":{"body":{"query":"Acme", "boost":boost}}}),
            json!({"match_phrase_prefix":{"body":{"query":"Acme", "boost":boost}}}),
            json!({"terms":{"rank":[1], "boost":boost}}),
            json!({"intervals":{"body":{"match":{"query":"Acme"}}, "boost":boost}}),
            json!({"intervals":{"body":{"match":{"query":"Acme"}, "boost":boost}}}),
        ] {
            assert_query_error(&app, query, "boost").await;
        }
    }
    assert_query_error(
        &app,
        json!({"intervals":{
            "body":{"match":{"query":"Acme"}, "boost":1e30}, "boost":1e30
        }}),
        "boost",
    )
    .await;
    engine.shutdown().await;
}

#[tokio::test]
async fn multi_match_phrase_limits_do_not_wrap() {
    let (_dir, app, engine) = query_options_fixture().await;
    for (kind, field) in [
        ("phrase", "slop"),
        ("phrase_prefix", "slop"),
        ("phrase_prefix", "max_expansions"),
    ] {
        for value in [u64::from(u32::MAX) + 1, u64::MAX] {
            assert_query_error(
                &app,
                json!({"multi_match":{
                    "query":"Acme new", "fields":["body"], "type":kind, (field):value
                }}),
                field,
            )
            .await;
        }
    }
    assert_report_ids(
        &app,
        json!({"multi_match":{
            "query":"Acme cap", "fields":["body"], "type":"phrase_prefix",
            "slop":1, "max_expansions":u32::MAX
        }}),
        &["a", "d"],
    )
    .await;
    engine.shutdown().await;
}

#[tokio::test]
async fn unsupported_query_options_are_actionable_bad_requests() {
    let (_dir, app, engine) = query_options_fixture().await;
    for (query, reason) in [
        (
            json!({"match":{"body":{"query":"Acme","operator":"xor"}}}),
            "operator",
        ),
        (
            json!({"match":{"body":{"query":"Acme","operator":1}}}),
            "operator",
        ),
        (
            json!({"match":{"body":{"query":"test","analyzer":"unknown"}}}),
            "analyzer",
        ),
        (
            json!({"match":{"rank":{"query":1,"fuzziness":1}}}),
            "fuzziness",
        ),
        (
            json!({"match":{"body":{"query":"test","fuzziness":1,"prefix_length":4}}}),
            "prefix_length",
        ),
        (
            json!({"match":{"body":{"query":"test","fuzziness":1,"max_expansions":1}}}),
            "max_expansions",
        ),
        (
            json!({"match":{"body":{"query":"test","fuzziness":1,"fuzzy_transpositions":false}}}),
            "fuzzy_transpositions",
        ),
        (
            json!({"match":{"body":{"query":"test","unknown_option":true}}}),
            "unknown_option",
        ),
        (
            json!({"term":{"body":{"value":"test","case_insensitive":"true"}}}),
            "case_insensitive",
        ),
        (
            json!({"term":{"rank":{"value":1,"case_insensitive":true}}}),
            "case_insensitive",
        ),
        (
            json!({"term":{"body":{"value":"test","analyzer":"standard"}}}),
            "analyzer",
        ),
    ] {
        assert_query_error(&app, query, reason).await;
    }
    for (options, reason) in [
        (json!({"fields":"body"}), "fields"),
        (json!({"fields":[]}), "fields"),
        (json!({"fields":["body",null]}), "fields"),
        (json!({"fields":[""]}), "field"),
        (json!({"fields":["body^-1"]}), "boost"),
        (json!({"fields":["body^abc"]}), "boost"),
        (json!({"fields":["body^1e50"]}), "boost"),
        (
            json!({"fields":["body"],"default_field":"category"}),
            "default_field",
        ),
        (json!({"default_field":false}), "default_field"),
        (json!({"phrase_slop":-1}), "phrase_slop"),
        (json!({"phrase_slop":4294967296_u64}), "phrase_slop"),
        (
            json!({"query":"*:*","minimum_should_match":false}),
            "minimum_should_match",
        ),
        (
            json!({"minimum_should_match":"bad"}),
            "minimum_should_match",
        ),
        (json!({"analyzer":"unknown"}), "analyzer"),
        (json!({"fuzzy_prefix_length":7}), "fuzzy_prefix_length"),
        (json!({"fuzzy_max_expansions":1}), "fuzzy_max_expansions"),
        (json!({"query":"category:\"two words\""}), "positions"),
        (json!({"query":"/acme|other/"}), "regex"),
        (json!({"query":"body:/acme.*/^2"}), "regex"),
        (json!({"query":"(body:/acm[e]/ OR Acme)"}), "regex"),
        (json!({"query":"/acme/"}), "regex"),
    ] {
        let mut clause = json!({"query":"Acme"});
        clause
            .as_object_mut()
            .unwrap()
            .extend(options.as_object().unwrap().clone());
        assert_query_error(&app, json!({"query_string":clause}), reason).await;
    }
    engine.shutdown().await;
}

async fn assert_query_error(app: &axum::Router, query: Value, reason: &str) {
    let (status, res, _) = send_json(
        app,
        Method::POST,
        "/reports/_search",
        Some(json!({"query":query})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{query}: {res}");
    assert_eq!(res["error"]["type"], "parsing_exception");
    assert!(
        res["error"]["reason"].as_str().unwrap().contains(reason),
        "{query}: {res}"
    );
}

#[tokio::test]
async fn collapse_keeps_raw_counts_and_only_expands_the_winning_documents() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    request_ok(
        &app,
        Method::PUT,
        "/evidence",
        Some(json!({"mappings":{"properties":{
            "cik":{"type":"long"},"doc":{"type":"keyword"},"rank":{"type":"long"},
            "lean":{"type":"keyword","doc_values":false},"fid":{"type":"long","doc_values":false}
        }}})),
    )
    .await;
    let mut payload = String::new();
    for i in 0..40 {
        // The eventual winner is initially below the first page. The first
        // passage still belongs in the inner hits when that group re-enters.
        let mut source = json!({"cik":10,"doc":format!("doc-{i}"),"rank":100-i});
        if i == 0 || i >= 36 {
            source["doc"] = json!("winner");
        }
        if i == 34 || i == 35 {
            source["doc"] = json!(format!("transcript-{i}"));
            source["fid"] = json!(0);
        }
        payload.push_str(&format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{source}\n"));
    }
    let (_, bulk) = send_raw(&app, Method::POST, "/evidence/_bulk?refresh=true", &payload).await;
    assert_eq!(bulk["errors"], false);
    let mut request = json!({"size":3,"sort":["rank"],"collapse":{"field":"doc","inner_hits":[
        {"name":"earliest","sort":[{"rank":"desc"}],"size":3},
        {"name":"support","from":1,"size":3,"sort":["rank"]},
        {"name":"counts","size":0}
    ]}});
    let result = request_ok(
        &app,
        Method::POST,
        "/evidence/_search",
        Some(request.clone()),
    )
    .await;
    assert_eq!(result["hits"]["total"]["value"], 40);
    let groups = &result["hits"]["hits"];
    assert_eq!(groups[0]["_id"], "39");
    assert_eq!(groups[1]["fields"]["doc"][0], "transcript-35");
    assert_eq!(groups[2]["fields"]["doc"][0], "transcript-34");
    let inners = &groups[0]["inner_hits"];
    assert_eq!(inners["earliest"]["hits"]["hits"][0]["_id"], "0");
    assert_eq!(inners["support"]["hits"]["hits"][0]["_id"], "38");
    assert_eq!(inners["support"]["hits"]["hits"][2]["_id"], "36");
    assert_eq!(inners["counts"]["hits"]["total"]["value"], 5);
    assert_eq!(inners["counts"]["hits"]["hits"], json!([]));
    request["collapse"] = json!({"field":"cik"});
    let result = request_ok(
        &app,
        Method::POST,
        "/evidence/_search",
        Some(request.clone()),
    )
    .await;
    assert_eq!(result["hits"]["hits"].as_array().unwrap().len(), 1);
    for field in ["lean", "fid"] {
        request["collapse"] = json!({"field":field});
        let (status, _, _) = send_json(
            &app,
            Method::POST,
            "/evidence/_search",
            Some(request.clone()),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
    let (_, bulk) = send_raw(
        &app,
        Method::POST,
        "/evidence/_bulk?refresh=true",
        concat!(
            "{\"index\":{\"_id\":\"multi\"}}\n{\"doc\":[\"x\",\"y\"],\"cik\":[1,2],\"rank\":110}\n",
            "{\"index\":{\"_id\":\"none\"}}\n{\"rank\":111}\n"
        ),
    )
    .await;
    assert_eq!(bulk["errors"], false);
    for field in ["doc", "cik"] {
        request["collapse"] = json!({"field":field});
        let (status, body, _) = send_json(
            &app,
            Method::POST,
            "/evidence/_search",
            Some(request.clone()),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(body["error"]["reason"]
            .as_str()
            .unwrap()
            .contains("single-valued"));
    }
    request["query"] = json!({"term":{"rank":111}});
    let missing = request_ok(&app, Method::POST, "/evidence/_search", Some(request)).await;
    assert_eq!(missing["hits"]["hits"][0]["_id"], "none");
    assert!(missing["hits"]["hits"][0].get("fields").is_none());
    engine.shutdown().await;
}

#[tokio::test]
async fn nested_intervals_preserve_child_boundaries_and_filters() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    request_ok(
        &app,
        Method::PUT,
        "/passages",
        Some(json!({"mappings":{"properties":{"body":{"type":"text"}}}})),
    )
    .await;
    let texts = [
        "largest customer faces termination",
        "largest customer non renewal",
        "largest single customer faces termination",
        "termination largest customer",
        "largest customer forecasts substantially lower revenue despite termination",
        "customer largest termination",
        "largest customer non late renewal",
        "largest customer",
        "capacity reservation agreement",
    ];
    let mut payload = String::new();
    for (i, text) in texts.iter().enumerate() {
        payload.push_str(&format!(
            "{{\"index\":{{\"_id\":\"{i}\"}}}}\n{{\"body\":\"{text}\"}}\n"
        ));
    }
    let (_, bulk) = send_raw(&app, Method::POST, "/passages/_bulk?refresh=true", &payload).await;
    assert_eq!(bulk["errors"], false);
    let customer = json!({"match":{"query":"largest customer","ordered":true,"max_gaps":0}});
    let event = json!({"any_of":{"intervals":[{"prefix":{"prefix":"TERMIN"}},{"match":{"query":"non renewal","ordered":true,"max_gaps":0}},{"match":{"query":"absent"}}]}});
    let near = |ordered: bool| json!({"all_of":{"intervals":[customer,event],"ordered":ordered,"max_gaps":1}});
    let nested = json!({"all_of":{"intervals":[{"all_of":{"ordered":true,"max_gaps":1,"intervals":[{"match":{"query":"largest"}},{"match":{"query":"customer"}}]}},event],"ordered":true,"max_gaps":1}});
    let relation = |mut rule: Value, key: &str, reference: Value| {
        rule["match"]["filter"] = json!({(key):reference});
        rule
    };
    let alternate = json!({"all_of":{"ordered":true,"max_gaps":0,"intervals":[{"any_of":{"intervals":[{"match":{"query":"capacity"}},{"match":{"query":"capacity reservation","ordered":true,"max_gaps":0}}]}},{"match":{"query":"agreement"}}]}});
    for (rule, expected) in [
        (near(true), vec!["0", "1"]),
        (near(false), vec!["0", "1", "3"]),
        (nested, vec!["0", "1", "2"]),
        (
            relation(customer.clone(), "before", event.clone()),
            vec!["0", "1", "4"],
        ),
        (
            relation(customer.clone(), "after", event.clone()),
            vec!["3"],
        ),
        (
            relation(
                customer.clone(),
                "containing",
                json!({"match":{"query":"non"}}),
            ),
            vec![],
        ),
        (
            relation(
                json!({"match":{"query":"customer"}}),
                "contained_by",
                customer.clone(),
            ),
            vec!["0", "1", "3", "4", "6", "7"],
        ),
        (
            relation(
                json!({"match":{"query":"customer"}}),
                "not_contained_by",
                customer.clone(),
            ),
            vec!["2", "5"],
        ),
        (alternate, vec!["8"]),
    ] {
        let body = json!({"query":{"intervals":{"body":rule}}});
        let result = request_ok(&app, Method::POST, "/passages/_search", Some(body)).await;
        let mut ids: Vec<_> = result["hits"]["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| h["_id"].as_str().unwrap())
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, expected, "{rule}");
    }
    let mut deep = customer.clone();
    for _ in 0..14 {
        deep = json!({"any_of":{"intervals":[deep]}});
    }
    let wide = json!({"any_of":{"intervals":vec![customer.clone();80]}});
    let explosive =
        json!({"all_of":{"ordered":true,"max_gaps":0,"intervals":vec![event.clone();5]}});
    for rule in [
        deep,
        wide,
        explosive,
        json!({"any_of":{"intervals":[{"wildcard":{"pattern":"term*"}}]}}),
        json!({"match":{"query":"risk","filter":{"script":{}}}}),
    ] {
        let body = json!({"query":{"intervals":{"body":rule}}});
        let (status, response, _) =
            send_json(&app, Method::POST, "/passages/_search", Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{response}");
    }
    engine.shutdown().await;
}

#[tokio::test]
async fn match_all_range_threshold_is_unchanged_by_an_absent_exclusion() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    seed(&app, "docs").await;
    let mut body = json!({"min_score":0.5,"query":{"bool":{
        "must":{"match_all":{}},"filter":{"range":{"company_id":{"gte":2}}}
    }}});
    let plain = request_ok(&app, Method::POST, "/docs/_search", Some(body.clone())).await;
    body["query"]["bool"]["must_not"] = json!({"term":{"body":"absent"}});
    let excluded = request_ok(&app, Method::POST, "/docs/_search", Some(body)).await;
    assert_eq!(plain["hits"]["total"]["value"], 0);
    assert_eq!(plain["hits"], excluded["hits"]);
    engine.shutdown().await;
}

#[tokio::test]
async fn invalid_bool_boosts_are_rejected_with_and_without_pruning() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    seed(&app, "docs").await;
    for boost in [json!(-1), json!(1e100), json!("invalid")] {
        for track in [true, false] {
            let body = json!({"track_total_hits":track,"query":{"bool":{
                "must":{"match":{"body":"risk"}},
                "filter":{"range":{"company_id":{"gte":2}}},"boost":boost
            }}});
            let (status, error, _) =
                send_json(&app, Method::POST, "/docs/_search", Some(body)).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
            assert!(error["error"]["reason"]
                .as_str()
                .unwrap()
                .contains("bool.boost"));
        }
    }
    engine.shutdown().await;
}
