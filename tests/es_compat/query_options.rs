use super::*;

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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
