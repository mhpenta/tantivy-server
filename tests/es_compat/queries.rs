use super::*;

#[tokio::test]
async fn company_index_nested_lowercase_normalizer_and_phrase_prefix() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    let company_mapping = json!({
        "settings": {
            "analysis": {
                "normalizer": {
                    "lowercase_normalizer": { "type": "custom", "filter": ["lowercase"] }
                }
            }
        },
        "mappings": {
            "properties": {
                "company_id": { "type": "long" },
                "name": {
                    "type": "text",
                    "fields": {
                        "keyword_case_insensitive": {
                            "type": "keyword",
                            "normalizer": "lowercase_normalizer"
                        }
                    }
                },
                "sub_industry": { "type": "text" },
                "tickers": {
                    "type": "nested",
                    "properties": {
                        "ticker": { "type": "keyword" }
                    }
                },
                "former_names": {
                    "type": "nested",
                    "properties": {
                        "name": { "type": "text" }
                    }
                }
            }
        }
    });
    let (status, _, _) = send_json(&app, Method::PUT, "/companies", Some(company_mapping)).await;
    assert_eq!(status, StatusCode::OK);

    let (status, _, _) = send_json(
        &app,
        Method::PUT,
        "/companies/_doc/320193",
        Some(json!({
            "company_id": 320193,
            "name": "Apple Inc.",
            "sub_industry": "Technology Hardware",
            "tickers": [{ "ticker": "AAPL" }],
            "former_names": [{ "name": "Apple Computer Inc." }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);

    // Multi-field company search combining nested tickers, lowercase normalizer, and phrase prefix
    let search_req = json!({
        "query": {
            "bool": {
                "should": [
                    {
                        "nested": {
                            "path": "tickers",
                            "query": { "bool": { "must": [{ "term": { "tickers.ticker": { "value": "AAPL", "boost": 10 } } }] } }
                        }
                    },
                    { "term": { "name.keyword_case_insensitive": { "value": "apple inc.", "boost": 15 } } },
                    { "match_phrase_prefix": { "name": { "query": "apple i", "boost": 2 } } },
                    {
                        "nested": {
                            "path": "former_names",
                            "query": { "bool": { "must": [{ "match": { "former_names.name": { "query": "apple computer", "boost": 2 } } }] } }
                        }
                    }
                ]
            }
        }
    });

    let (status, res, _) =
        send_json(&app, Method::POST, "/companies/_search", Some(search_req)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(res["hits"]["total"]["value"], 1);
    assert_eq!(res["hits"]["hits"][0]["_id"], "320193");

    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn es_compat_function_score_min_score_and_multi_match_dismax() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    let mapping = json!({
        "mappings": {
            "properties": {
                "title": { "type": "text", "analyzer": "verbatim" },
                "body": { "type": "text", "analyzer": "verbatim" },
                "tag": { "type": "keyword" },
                "popularity": { "type": "double" },
                "published": { "type": "date" }
            }
        }
    });
    let (status, _, _) = send_json(&app, Method::PUT, "/articles", Some(mapping)).await;
    assert_eq!(status, StatusCode::OK);

    let bulk = concat!(
        r#"{"index":{"_id":"old_popular"}}"#,
        "\n",
        r#"{"title":"search engine","body":"search engine architecture","tag":"featured","popularity":100.0,"published":"2020-01-01"}"#,
        "\n",
        r#"{"index":{"_id":"new_normal"}}"#,
        "\n",
        r#"{"title":"search engine","body":"search engine notes","tag":"normal","popularity":10.0,"published":"2025-12-01"}"#,
        "\n",
        r#"{"index":{"_id":"zero_pop"}}"#,
        "\n",
        r#"{"title":"other","body":"search","tag":"normal","popularity":0.0,"published":"2025-12-01"}"#,
        "\n"
    );
    let (status, b) = send_raw(&app, Method::POST, "/articles/_bulk?refresh=wait_for", bulk).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(b["errors"], false);

    for (mode, expected) in [
        ("first", 2.0),
        ("multiply", 60.0),
        ("sum", 32.0),
        ("min", 2.0),
        ("max", 30.0),
        ("avg", 8.0),
    ] {
        let request = json!({
            "query":{"function_score": {
                "query": {"ids": {"values": ["new_normal"]}},
                "functions": [
                    {"filter": {"term": {"tag": "featured"}}, "weight": 100.0},
                    {"weight": 2.0},
                    {"field_value_factor": {"field": "popularity"}, "weight": 3.0}
                ],
                "score_mode":mode, "boost_mode":"replace"
            }}
        });
        let (status, res, _) =
            send_json(&app, Method::POST, "/articles/_search", Some(request)).await;
        assert_eq!(status, StatusCode::OK, "{mode}: {res}");
        assert_eq!(res["hits"]["hits"][0]["_score"], expected, "{mode}: {res}");
    }

    let req = json!({"track_total_hits": 1, "timeout": 10000, "_source": false,
        "highlight": {"fields":{"body":{}}},
        "query":{"match_phrase":{"body":{"query":"search engine", "slop":0}}}});
    let (status, res, _) = send_json(&app, Method::POST, "/articles/_search", Some(req)).await;
    assert_eq!(status, StatusCode::OK, "{res}");
    assert_eq!(res["hits"]["total"], json!({"value":1, "relation":"gte"}));
    let hit = &res["hits"]["hits"][0];
    assert!(hit.get("_source").is_none());
    assert!(hit["highlight"]["body"][0].is_string(), "{hit}");

    // 1. function_score: filter + weight + field_value_factor (log1p) + boost_mode: replace
    let fs_fvf = json!({
        "query": {
            "function_score": {
                "query": { "match": { "body": "search" } },
                "functions": [
                    { "filter": { "term": { "tag": "featured" } }, "weight": 2.0 },
                    { "field_value_factor": { "field": "popularity", "factor": 1.0, "modifier": "log1p", "missing": 1.0 } }
                ],
                "score_mode": "multiply",
                "boost_mode": "replace"
            }
        }
    });
    let (status, res, _) = send_json(&app, Method::POST, "/articles/_search", Some(fs_fvf)).await;
    assert_eq!(status, StatusCode::OK, "res={res}");
    let hits = res["hits"]["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 3);
    assert_eq!(hits[0]["_id"], "old_popular");
    // 2.0 * log10(101.0) ~= 4.0086
    let s0 = hits[0]["_score"].as_f64().unwrap();
    assert!((s0 - 2.0 * 101.0_f64.log10()).abs() < 1e-3, "s0={s0}");
    assert_eq!(hits[1]["_id"], "new_normal");
    let s1 = hits[1]["_score"].as_f64().unwrap();
    assert!((s1 - 11.0_f64.log10()).abs() < 1e-3, "s1={s1}");
    assert_eq!(hits[2]["_id"], "zero_pop");
    assert!((hits[2]["_score"].as_f64().unwrap() - 0.0).abs() < 1e-5);

    // 2. field_value_factor domain error (log(0)) returns HTTP 400
    let fs_err = json!({
        "query": {
            "function_score": {
                "query": { "match": { "body": "search" } },
                "field_value_factor": { "field": "popularity", "modifier": "log" }
            }
        }
    });
    let (status, _, _) = send_json(&app, Method::POST, "/articles/_search", Some(fs_err)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // 3. function_score: gauss date decay favors newer document
    let fs_decay = json!({
        "query": {
            "function_score": {
                "query": { "match": { "title": "search" } },
                "gauss": {
                    "published": { "origin": "2025-12-01", "scale": "365d", "decay": 0.5 }
                },
                "boost_mode": "replace"
            }
        }
    });
    let (status, res, _) = send_json(&app, Method::POST, "/articles/_search", Some(fs_decay)).await;
    assert_eq!(status, StatusCode::OK, "res={res}");
    let hits = res["hits"]["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 2);
    assert_eq!(hits[0]["_id"], "new_normal");
    assert!((hits[0]["_score"].as_f64().unwrap() - 1.0).abs() < 1e-5);
    assert_eq!(hits[1]["_id"], "old_popular");
    assert!(hits[1]["_score"].as_f64().unwrap() < 0.1);

    // 4. Top-level min_score filters hits, total, AND aggs consistently!
    let min_score_req = json!({
        "min_score": 2.0,
        "query": {
            "function_score": {
                "query": { "match": { "body": "search" } },
                "functions": [
                    { "filter": { "term": { "tag": "featured" } }, "weight": 5.0 },
                    { "filter": { "term": { "tag": "normal" } }, "weight": 1.0 }
                ],
                "score_mode": "first",
                "boost_mode": "replace"
            }
        },
        "aggs": {
            "tags": { "terms": { "field": "tag", "size": 10 } }
        }
    });
    let (status, res, _) =
        send_json(&app, Method::POST, "/articles/_search", Some(min_score_req)).await;
    assert_eq!(status, StatusCode::OK, "res={res}");
    assert_eq!(res["hits"]["total"]["value"], 1);
    assert_eq!(res["hits"]["hits"][0]["_id"], "old_popular");
    assert_eq!(
        res["aggregations"]["tags"]["buckets"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(res["aggregations"]["tags"]["buckets"][0]["key"], "featured");

    // 5. multi_match DisMax (best_fields + tie_breaker) vs most_fields
    let dismax0 = json!({
        "query": {
            "multi_match": {
                "query": "search engine",
                "fields": ["title", "body"],
                "type": "best_fields",
                "tie_breaker": 0.0
            }
        }
    });
    let dismax_tie = json!({
        "query": {
            "multi_match": {
                "query": "search engine",
                "fields": ["title", "body"],
                "type": "best_fields",
                "tie_breaker": 0.5
            }
        }
    });
    let (_, r0, _) = send_json(&app, Method::POST, "/articles/_search", Some(dismax0)).await;
    let (_, r_tie, _) = send_json(&app, Method::POST, "/articles/_search", Some(dismax_tie)).await;
    let score0 = r0["hits"]["hits"][0]["_score"].as_f64().unwrap();
    let score_tie = r_tie["hits"]["hits"][0]["_score"].as_f64().unwrap();
    assert!(
        score_tie > score0,
        "tie_breaker=0.5 ({score_tie}) should exceed tie_breaker=0 ({score0})"
    );

    // A one-field multi_match must produce the same scores as the underlying
    // clause with both the field boost and the overall boost applied.
    for (mode, clause, text) in [
        ("best_fields", "match", "search engine"),
        ("most_fields", "match", "search engine"),
        ("phrase", "match_phrase", "search engine"),
        ("phrase_prefix", "match_phrase_prefix", "search eng"),
    ] {
        let multi = json!({"query":{"multi_match":{
            "type":mode,"query":text,"fields":["body^2"],"boost":3,
            "operator":"and","slop":1,"max_expansions":5
        }}});
        let single = json!({"query":{(clause):{"body":{
            "query":text,"boost":6,"operator":"and","slop":1,"max_expansions":5
        }}}});
        let (status, actual, _) =
            send_json(&app, Method::POST, "/articles/_search", Some(multi)).await;
        assert_eq!(status, StatusCode::OK, "{mode}: {actual}");
        let (_, expected, _) =
            send_json(&app, Method::POST, "/articles/_search", Some(single)).await;
        assert_eq!(actual["hits"]["total"]["value"], 2, "{mode}");
        assert_eq!(actual["hits"], expected["hits"], "{mode}");
    }

    // 6. intervals top-level boost & max_gaps > 50 rejection
    let iv_boost = json!({
        "query": {
            "intervals": {
                "body": { "match": { "query": "search engine", "ordered": true, "max_gaps": 0 } },
                "boost": 3.0
            }
        }
    });
    let (status, res, _) = send_json(&app, Method::POST, "/articles/_search", Some(iv_boost)).await;
    assert_eq!(status, StatusCode::OK, "res={res}");
    assert_eq!(res["hits"]["total"]["value"], 2);

    let iv_bad = json!({
        "query": {
            "intervals": {
                "body": { "match": { "query": "search engine", "max_gaps": 51 } }
            }
        }
    });
    let (status, _, _) = send_json(&app, Method::POST, "/articles/_search", Some(iv_bad)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn match_phrase_prefix_ranks_typed_company_first_over_sub_industry_boost() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    let company_mapping = json!({
        "settings": {
            "analysis": {
                "normalizer": {
                    "case_insensitive_normalizer": { "type": "custom", "filter": ["lowercase"] }
                }
            }
        },
        "mappings": {
            "properties": {
                "company_id": { "type": "keyword" },
                "name": {
                    "type": "text",
                    "fields": {
                        "keyword_case_insensitive": {
                            "type": "keyword",
                            "normalizer": "case_insensitive_normalizer"
                        }
                    }
                },
                "sub_industry": { "type": "text" },
                "tickers": {
                    "type": "nested",
                    "properties": { "ticker": { "type": "keyword" } }
                },
                "former_names": {
                    "type": "nested",
                    "properties": { "name": { "type": "text" } }
                }
            }
        }
    });
    let (st, _, _) = send_json(&app, Method::PUT, "/companies", Some(company_mapping)).await;
    assert_eq!(st, StatusCode::OK);

    // Seed companies for an autocomplete query: Digi Power X Inc. plus
    // electric/power utilities whose name, former_names, and sub_industry all match "power",
    // along with extra power* terms so prefix expansion mirrors Lucene MultiPhraseQuery IDF.
    let mut bulk = String::new();
    let companies = [
        (
            "1854368",
            "Digi Power X Inc.",
            "Bitcoin Mining and HPC Data Centers",
            "DGXX",
            "",
        ),
        (
            "1174169",
            "Algonquin Power & Utilities Corp.",
            "Power & Utilities",
            "AQN",
            "Algonquin Power Income Fund",
        ),
        (
            "1280452",
            "Monolithic Power Systems Inc",
            "power electronics",
            "MPWR",
            "Monolithic Power",
        ),
        (
            "887225",
            "Korea Electric Power Corporation",
            "Electric Power Generation",
            "KEP",
            "Korea Power",
        ),
        (
            "1828723",
            "Altus Power Inc",
            "Solar Power Generation",
            "AMPS",
            "Altus Power America",
        ),
        (
            "4904",
            "American Electric Power Company Inc.",
            "Electric Power Generation",
            "AEP",
            "American Power",
        ),
        (
            "100001",
            "Powerhouse Energy Group",
            "Clean Energy",
            "PHE",
            "",
        ),
        (
            "100002",
            "Powertech Industrial Systems",
            "Industrial",
            "PTI",
            "",
        ),
        (
            "100003",
            "Powerfleet Logistics Corp",
            "Telematics",
            "AIOT",
            "",
        ),
        ("100004", "Powerschool Holdings Inc", "EdTech", "PWSC", ""),
        ("100005", "Powerplay Gaming Ltd", "Gaming", "PPLY", ""),
        ("100006", "Powerdyne International", "Machinery", "PWDY", ""),
        ("100007", "Apple Inc.", "Consumer Electronics", "AAPL", ""),
        (
            "100008",
            "Microsoft Corporation",
            "Enterprise Software",
            "MSFT",
            "",
        ),
    ];
    for (company_id, name, sub, ticker, former) in companies {
        bulk.push_str(&format!("{{\"index\":{{\"_id\":\"{company_id}\"}}}}\n"));
        let former_arr = if former.is_empty() {
            json!([])
        } else {
            json!([{ "name": former }])
        };
        bulk.push_str(
            &json!({
                "company_id": company_id,
                "name": name,
                "sub_industry": sub,
                "tickers": [{ "ticker": ticker }],
                "former_names": former_arr
            })
            .to_string(),
        );
        bulk.push('\n');
    }
    let (st, _) = send_raw(&app, Method::POST, "/companies/_bulk?refresh=true", &bulk).await;
    assert_eq!(st, StatusCode::OK);

    // 1. Standalone match_phrase_prefix must score with BM25 (> 1.0) and honor boost.
    let (_, r1, _) = send_json(
        &app,
        Method::POST,
        "/companies/_search",
        Some(json!({
            "query": { "match_phrase_prefix": { "name": { "query": "digi power", "boost": 1 } } }
        })),
    )
    .await;
    let (_, r2, _) = send_json(
        &app,
        Method::POST,
        "/companies/_search",
        Some(json!({
            "query": { "match_phrase_prefix": { "name": { "query": "digi power", "boost": 2 } } }
        })),
    )
    .await;
    let s1 = r1["hits"]["hits"][0]["_score"].as_f64().unwrap();
    let s2 = r2["hits"]["hits"][0]["_score"].as_f64().unwrap();
    assert!(
        s1 > 5.0,
        "match_phrase_prefix should score via BM25, got {s1}"
    );
    assert!(
        (s2 - s1 * 2.0).abs() < 1e-3,
        "boost=2 should double match_phrase_prefix score: s1={s1}, s2={s2}"
    );

    // 2. Full company autocomplete query: "digi power" must rank Digi Power X Inc. #1.
    let autocomplete_query = json!({
        "query": {
            "bool": {
                "should": [
                    {
                        "nested": {
                            "path": "tickers",
                            "query": { "bool": { "must": [{ "term": { "tickers.ticker": { "value": "DIGI POWER", "boost": 10 } } }] } }
                        }
                    },
                    { "term": { "name.keyword_case_insensitive": { "value": "digi power", "boost": 15 } } },
                    { "match": { "name": { "query": "digi power", "boost": 2 } } },
                    { "match_phrase_prefix": { "name": { "query": "digi power", "boost": 2 } } },
                    {
                        "nested": {
                            "path": "former_names",
                            "query": { "bool": { "must": [{ "match": { "former_names.name": { "query": "digi power", "boost": 2 } } }] } }
                        }
                    },
                    { "match": { "sub_industry": { "query": "digi power", "boost": 6 } } }
                ]
            }
        },
        "size": 10
    });
    let (st, res, _) = send_json(
        &app,
        Method::POST,
        "/companies/_search",
        Some(autocomplete_query),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let hits = res["hits"]["hits"].as_array().unwrap();
    assert!(!hits.is_empty());
    assert_eq!(
        hits[0]["_id"], "1854368",
        "expected Digi Power X Inc. #1, got top hits: {hits:?}"
    );
    assert!(
        hits[0]["_score"].as_f64().unwrap() > hits[1]["_score"].as_f64().unwrap(),
        "Digi Power X Inc. should clearly outrank power-utility matches"
    );

    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn query_string_supports_wildcards_and_not_strict_errors_and_slop_highlights() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    let (st, _, _) = send_json(
        &app,
        Method::PUT,
        "/docsearch",
        Some(json!({
            "mappings": {
                "properties": {
                    "document_id": {
                        "type": "text",
                        "index": false,
                        "fields": { "keyword": { "type": "keyword" } }
                    },
                    "category": { "type": "text", "analyzer": "verbatim" },
                    "text_content": { "type": "text", "analyzer": "verbatim" }
                }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let docs = [
        ("1", "Financial", "AcmeAI committed to purchase 750MW of inference capacity under the MRA."),
        ("2", "Financial", "In addition to the Committed Capacity, AcmeAI has an option for 1.25GW."),
        ("3", "Financial", "The AcmeAI Warrant covers 33,445,026 shares; warrant exercises reduced dilution."),
        ("4", "Financial", "Warrants and warranties are governed by the agreement; uncured defaults accrue credits."),
        ("5", "Financial", "We may repay the loan early or make scheduled repayments and repaying offsets."),
        ("6", "Financial", "Only repayments and repaying obligations appear here without the base verb."),
        ("7", "Notes", "Refer to Note 8 - Balance Sheets Details for inventory balances."),
    ];
    for (id, cat, text) in docs {
        let (st, _, _) = send_json(
            &app,
            Method::PUT,
            &format!("/docsearch/_doc/{id}?refresh=true"),
            Some(json!({
                "document_id": "doc-1",
                "category": cat,
                "text_content": text
            })),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);
    }

    let search = |q: &str| {
        let app = app.clone();
        let q = q.to_string();
        async move {
            send_json(
                &app,
                Method::POST,
                "/docsearch/_search",
                Some(json!({
                    "query": {
                        "bool": {
                            "must": [
                                { "term": { "document_id.keyword": "doc-1" } },
                                { "query_string": { "default_field": "text_content", "query": q } }
                            ]
                        }
                    },
                    "highlight": {
                        "fields": {
                            "text_content": {
                                "pre_tags": ["<mark>"],
                                "post_tags": ["</mark>"]
                            }
                        }
                    },
                    "size": 10
                })),
            )
            .await
        }
    };

    // 1. Lowercase & mixed-case trailing prefixes
    let (st, res, _) = search("warran*").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(res["hits"]["total"]["value"], 2);
    let (st, res, _) = search("Warran*").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(res["hits"]["total"]["value"], 2);
    let (st, res, _) = search("AcmeA*").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(res["hits"]["total"]["value"], 3);
    let (st, res, _) = search("uncur*").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(res["hits"]["total"]["value"], 1);
    let (st, res, _) = search("repay*").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(res["hits"]["total"]["value"], 2);

    // 2. General wildcards (`*` infix and `?`) match and highlight
    let (st, res, _) = search("warr*t").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(res["hits"]["total"]["value"], 1);
    let hl = res["hits"]["hits"][0]["highlight"]["text_content"][0]
        .as_str()
        .unwrap();
    assert!(hl.contains("<mark>Warrant</mark>") || hl.contains("<mark>warrant</mark>"));

    let (st, res, _) = search("warran?").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(res["hits"]["total"]["value"], 1);

    // 3. Boolean AND NOT, NOT, -, AND -, +... -..., pure NOT
    for (q, expected) in [
        ("AcmeAI AND NOT warrant", 2),
        ("AcmeAI AND NOT zirconium", 3),
        ("AcmeAI NOT warrant", 2),
        ("AcmeAI -warrant", 2),
        ("AcmeAI AND -warrant", 2),
        ("+AcmeAI -warrant", 2),
        ("NOT warrant", 6),
        ("Note 8 - Balance", 1), // standalone hyphen does NOT exclude "Balance"
        ("category:Notes Balance", 1),
    ] {
        let (st, res, _) = search(q).await;
        assert_eq!(st, StatusCode::OK, "query={q} body={res}");
        assert_eq!(
            res["hits"]["total"]["value"], expected,
            "query={q} body={res}"
        );
    }

    // 4. Invalid bracket proximity & malformed syntax MUST return HTTP 400 (never silent "8" hits!)
    for bad in [
        "[AcmeAI capacity]~8",
        "[zirconium horseradish]~8",
        "[AcmeAI capacity]",
        "AcmeAI AND",
        "OR AcmeAI",
        "(AcmeAI",
        "AcmeAI)",
        "\"unterminated phrase",
        "category:",
        "()",
    ] {
        let (st, res, _) = search(bad).await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "expected 400 for {bad}, got {res}"
        );
        assert_eq!(res["error"]["type"], "parsing_exception");
    }

    // 5. Quoted phrase proximity highlights transposed matches (e.g. "Capacity, AcmeAI" for "AcmeAI capacity"~2)
    let (st, res, _) = search("\"AcmeAI capacity\"~2").await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(res["hits"]["total"]["value"], 1);
    let hl = res["hits"]["hits"][0]["highlight"]["text_content"][0]
        .as_str()
        .expect("transposed phrase-slop hit must include highlight");
    assert!(
        hl.contains("<mark>Capacity</mark>"),
        "missing Capacity mark in: {hl}"
    );
    assert!(
        hl.contains("<mark>AcmeAI</mark>"),
        "missing AcmeAI mark in: {hl}"
    );

    engine.shutdown().await.unwrap();
}
