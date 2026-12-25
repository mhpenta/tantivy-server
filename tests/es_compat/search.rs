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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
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
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn search_and_scroll_preserve_null_scores_omitted_fields_and_sort_keys() {
    let dir = TempDir::new().unwrap();
    let (app, engine) = test_app(&dir);
    let mapping = json!({"mappings": {"properties": {"rank": {"type": "long"}}}});
    let (status, _, _) = send_json(&app, Method::PUT, "/docs", Some(mapping)).await;
    assert_eq!(status, StatusCode::OK);
    let bulk = r#"{"index":{"_id":"a"}}
{"rank":9007199254740993}
{"index":{"_id":"b"}}
{}
"#;
    let (status, _) = send_raw(&app, Method::POST, "/docs/_bulk", bulk).await;
    assert_eq!(status, StatusCode::OK);

    let query = json!({"sort":["_id","rank"], "_source":false, "track_total_hits":false});
    let hits = json!([
        {"_index":"docs", "_id":"a", "_score":null, "sort":["a", 9007199254740993_i64]},
        {"_index":"docs", "_id":"b", "_score":null, "sort":["b", null]}
    ]);
    for path in ["/_search", "/docs/_search"] {
        let (status, page, _) = send_json(&app, Method::POST, path, Some(query.clone())).await;
        assert_eq!(status, StatusCode::OK, "{page}");
        assert!(page["took"].is_u64());
        assert_eq!(
            page,
            json!({
                "took": page["took"], "timed_out": false,
                "_shards": {"total":1, "successful":1, "skipped":0, "failed":0},
                "hits": {"max_score":null, "hits":hits}
            })
        );
    }

    let start = json!({"size":1, "sort":["_id","rank"], "_source":false});
    let (status, first, _) =
        send_json(&app, Method::POST, "/docs/_search?scroll=1m", Some(start)).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let id = first["_scroll_id"].as_str().unwrap();
    let next = json!({"scroll_id":id});
    let (status, second, _) = send_json(&app, Method::POST, "/_search/scroll", Some(next)).await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(second["_scroll_id"], id);
    for (i, page) in [&first, &second].into_iter().enumerate() {
        assert_eq!(
            page["hits"],
            json!({"total":{"value":2, "relation":"eq"}, "max_score":null, "hits":[hits[i]]})
        );
    }
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn es_compat_collapse_inner_hits_sort_missing_and_track_scores() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    let mapping = json!({
        "mappings": {
            "properties": {
                "company": { "type": "keyword" },
                "rank": { "type": "long" },
                "text": { "type": "text", "analyzer": "verbatim" }
            }
        }
    });
    let (status, _, _) = send_json(&app, Method::PUT, "/chunks", Some(mapping)).await;
    assert_eq!(status, StatusCode::OK);

    let bulk = concat!(
        r#"{"index":{"_id":"a1"}}"#,
        "\n",
        r#"{"company":"ACME","rank":10,"text":"supply chain disruption"}"#,
        "\n",
        r#"{"index":{"_id":"a2"}}"#,
        "\n",
        r#"{"company":"ACME","rank":20,"text":"supply chain resilience plan"}"#,
        "\n",
        r#"{"index":{"_id":"b1"}}"#,
        "\n",
        r#"{"company":"BETA","rank":5,"text":"supply chain costs"}"#,
        "\n",
        r#"{"index":{"_id":"c_missing_rank"}}"#,
        "\n",
        r#"{"company":"GAMMA","text":"supply chain overview"}"#,
        "\n"
    );
    let (status, _) = send_raw(&app, Method::POST, "/chunks/_bulk?refresh=wait_for", bulk).await;
    assert_eq!(status, StatusCode::OK);

    // 1. sort.missing: _first vs _last, track_scores: false vs true, and "-field" shorthand
    let sort_first = json!({
        "query": { "match": { "text": "supply" } },
        "sort": [{ "rank": { "order": "asc", "missing": "_first" } }],
        "track_scores": false
    });
    let (status, res, _) = send_json(&app, Method::POST, "/chunks/_search", Some(sort_first)).await;
    assert_eq!(status, StatusCode::OK, "res={res}");
    assert_eq!(res["hits"]["hits"][0]["_id"], "c_missing_rank");
    assert!(res["hits"]["max_score"].is_null());
    assert!(res["hits"]["hits"][0]["_score"].is_null());

    let sort_desc_tracked = json!({
        "query": { "match": { "text": "supply" } },
        "sort": ["-rank"],
        "track_scores": true
    });
    let (status, res, _) = send_json(
        &app,
        Method::POST,
        "/chunks/_search",
        Some(sort_desc_tracked),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "res={res}");
    assert_eq!(res["hits"]["hits"][0]["_id"], "a2");
    assert_eq!(res["hits"]["hits"][3]["_id"], "c_missing_rank");
    assert!(res["hits"]["max_score"].as_f64().unwrap() > 0.0);
    assert!(res["hits"]["hits"][0]["_score"].as_f64().unwrap() > 0.0);

    // 2. collapse by company with inner_hits + highlight + uncollapsed total & aggs
    let collapse_req = json!({
        "query": { "match": { "text": "supply" } },
        "sort": [{ "rank": { "order": "desc", "missing": "_last" } }],
        "collapse": {
            "field": "company",
            "inner_hits": {
                "name": "top_chunks",
                "size": 2,
                "sort": [{ "rank": "asc" }],
                "highlight": { "fields": { "text": {} } }
            }
        },
        "aggs": {
            "total_docs_per_company": { "terms": { "field": "company", "size": 10 } }
        }
    });
    let (status, res, _) =
        send_json(&app, Method::POST, "/chunks/_search", Some(collapse_req)).await;
    assert_eq!(status, StatusCode::OK, "res={res}");
    // Outer total & aggs remain uncollapsed (4 docs total, 2 for ACME)
    assert_eq!(res["hits"]["total"]["value"], 4);
    assert_eq!(
        res["aggregations"]["total_docs_per_company"]["buckets"][0]["doc_count"],
        2
    );
    // Collapsed hits has 3 groups: ACME (head=a2), BETA (b1), GAMMA (c_missing_rank)
    let hits = res["hits"]["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 3);
    assert_eq!(hits[0]["_id"], "a2");
    assert_eq!(hits[0]["fields"]["company"][0], "ACME");
    let ih = &hits[0]["inner_hits"]["top_chunks"]["hits"];
    assert_eq!(ih["total"]["value"], 2);
    assert_eq!(ih["hits"][0]["_id"], "a1");
    assert_eq!(ih["hits"][1]["_id"], "a2");
    assert!(ih["hits"][0]["highlight"]["text"][0]
        .as_str()
        .unwrap()
        .contains("<em>supply</em>"));

    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn doc_scoped_fast_field_sort_and_explicit_score_sort_parity() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    let (status, _, _) = send_json(
        &app,
        Method::PUT,
        "/reports_sort",
        Some(json!({
            "mappings": {
                "properties": {
                    "report_id": { "type": "long", "doc_values": false },
                    "document_id": {
                        "type": "text",
                        "index": false,
                        "fields": { "keyword": { "type": "keyword", "doc_values": false } }
                    },
                    "report_date": { "type": "date" },
                    "start_idx": { "type": "long" },
                    "title": { "type": "text", "index": false },
                    "text_content": { "type": "text" }
                }
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Index multiple refreshed batches so Tantivy creates multiple segments.
    for (batch_idx, report_id) in [32019325000079i64, 32019325000080i64, 32019325000081i64]
        .iter()
        .enumerate()
    {
        let mut ndjson = String::new();
        for (i, start_idx) in [400i64, 100, 300, 200].iter().enumerate() {
            ndjson.push_str(&format!(
                "{{\"index\":{{\"_id\":\"b{batch_idx}_d{i}\"}}}}\n"
            ));
            ndjson.push_str(&format!(
                "{{\"report_id\":{report_id},\"document_id\":\"doc-{report_id}\",\"report_date\":\"2025-10-31\",\"start_idx\":{start_idx},\"title\":\"10-X Chunk {i}\",\"text_content\":\"Apple reported strong gross margin expansion in Q4\"}}\n"
            ));
        }
        let (status, resp) = send_raw(
            &app,
            Method::POST,
            "/reports_sort/_bulk?refresh=wait_for",
            &ndjson,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "bulk failed: {resp}");
        assert_eq!(resp["errors"], false);
    }

    // 1. Exact doc_scoped shape sorted by start_idx asc
    let doc_scoped_req = json!({
        "size": 30,
        "from": 0,
        "_source": ["report_id", "document_id", "start_idx", "title"],
        "sort": [{"start_idx": {"order": "asc"}}],
        "query": {
            "bool": {
                "filter": [
                    {"term": {"report_id": 32019325000079i64}},
                    {"range": {"report_date": {"lte": "2099-01-02"}}}
                ],
                "must": [{"query_string": {"default_field": "text_content", "query": "\"gross margin\""}}]
            }
        }
    });
    let (status, res, _) = send_json(
        &app,
        Method::POST,
        "/reports_sort/_search",
        Some(doc_scoped_req.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(res["hits"]["total"]["value"], 4);
    assert!(res["hits"]["max_score"].is_null());
    let hits = res["hits"]["hits"].as_array().unwrap();
    let idxs: Vec<i64> = hits
        .iter()
        .map(|h| h["_source"]["start_idx"].as_i64().unwrap())
        .collect();
    assert_eq!(idxs, vec![100, 200, 300, 400]);
    let sort_vals: Vec<i64> = hits
        .iter()
        .map(|h| h["sort"][0].as_i64().unwrap())
        .collect();
    assert_eq!(sort_vals, vec![100, 200, 300, 400]);
    assert!(hits[0]["_score"].is_null());

    // 2. Explicit sort: [{"_score": {"order": "desc"}}] uses TopDocs fast path and still emits sort array
    let mut score_sort_req = doc_scoped_req.clone();
    score_sort_req["sort"] = json!([{"_score": {"order": "desc"}}]);
    let (status, res_score, _) = send_json(
        &app,
        Method::POST,
        "/reports_sort/_search",
        Some(score_sort_req),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(res_score["hits"]["total"]["value"], 4);
    assert!(res_score["hits"]["max_score"].as_f64().unwrap() > 0.0);
    let score_hits = res_score["hits"]["hits"].as_array().unwrap();
    assert_eq!(score_hits.len(), 4);
    let s0 = score_hits[0]["_score"].as_f64().unwrap();
    let sort0 = score_hits[0]["sort"][0].as_f64().unwrap();
    assert!((s0 - sort0).abs() < 1e-6);

    // 3. search_after with start_idx asc
    let mut after_req = doc_scoped_req.clone();
    after_req["size"] = json!(2);
    after_req["search_after"] = json!([200]);
    let (status, res_after, _) =
        send_json(&app, Method::POST, "/reports_sort/_search", Some(after_req)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(res_after["hits"]["total"]["value"], 4);
    let after_idxs: Vec<i64> = res_after["hits"]["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["_source"]["start_idx"].as_i64().unwrap())
        .collect();
    assert_eq!(after_idxs, vec![300, 400]);

    engine.shutdown().await.unwrap();
}
