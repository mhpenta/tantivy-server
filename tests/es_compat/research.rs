use super::*;

async fn research_app() -> (TempDir, axum::Router) {
    let dir = tempfile::tempdir().unwrap();
    let (app, _) = test_app(&dir);
    request_ok(
        &app,
        Method::PUT,
        "/research",
        Some(json!({"mappings":{"properties":{
            "body":{"type":"text"},"issuer":{"type":"keyword"},"group":{"type":"keyword"}
        }}})),
    )
    .await;
    let release = "syndicated release on immersion coolant and manifold patents";
    let rows = [
        ("A", "immersion manifold equipment coolant design"),
        ("A", "immersion manifold equipment coolant design amendment"),
        ("B", "coolant coolant immersion heat pump"),
        ("C", release),
        ("C", release),
        ("D", "air equipment"),
        ("E", "air fan"),
        ("F", "air income"),
    ];
    let mut ndjson = String::new();
    for (i, (issuer, body)) in rows.into_iter().enumerate() {
        ndjson += &format!(
            "{}\n{}\n",
            json!({"index":{"_id":i.to_string()}}),
            json!({"body":body,"issuer":issuer,"group":if i<5{"focus"}else{"other"}})
        );
    }
    let (status, body) =
        send_raw(&app, Method::POST, "/research/_bulk?refresh=true", &ndjson).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["errors"], false, "{body}");
    (dir, app)
}

#[tokio::test]
async fn msearch_keeps_order_failures_and_index_overrides() {
    let (_dir, app) = research_app().await;
    let payload = concat!(
        "{}\r\n{\"size\":0}\r\n",
        "{\"index\":\"absent\"}\n{}\n",
        "{}\n{\"query\":{\"bad\":{}}}\n",
        "{\"index\":[\"research\"]}\n{\"query\":{\"term\":{\"issuer\":\"B\"}}}\n",
        "{}\n{\"query\":{\"match_all\":{},\"match_all\":{}}}\n",
        "{\"index\":\"\"}\n{}\n",
        "{}\n{\"query\":{\"term\":{\"issuer\":\"C\"}}}\n"
    );
    for concurrency in [1, 4, 12] {
        let (status, body) = send_raw(
            &app,
            Method::POST,
            &format!("/research/_msearch?max_concurrent_searches={concurrency}"),
            payload,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let r = body["responses"].as_array().unwrap();
        assert_eq!(
            r.iter()
                .map(|v| v["status"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            [200, 404, 400, 200, 400, 400, 200]
        );
        assert_eq!(r[0]["hits"]["total"]["value"], 8);
        assert_eq!(r[1]["error"]["index"], "absent");
        assert_eq!(r[3]["hits"]["hits"][0]["_id"], "2");
        assert_eq!(r[6]["hits"]["total"]["value"], 2);
    }
    let (status, body) = send_raw(
        &app,
        Method::GET,
        "/_msearch",
        "{\"index\":\"research\"}\n{}\n",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["responses"][0]["hits"]["total"]["value"], 8);
    for bad in ["", "{}\n", "{}\n{}", "{}\n\n", &"{}\n{}\n".repeat(33)] {
        let (status, _) = send_raw(&app, Method::POST, "/_msearch", bad).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}");
    }
    let (status, _) = send_raw(
        &app,
        Method::POST,
        "/_msearch?max_concurrent_searches=0",
        "{}\n{}\n",
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn significant_text_counts_records_and_retains_novel_words() {
    let (_dir, app) = research_app().await;
    for dedup in [false, true] {
        let result = request_ok(
            &app,
            Method::POST,
            "/research/_search",
            Some(json!({
                "size":0,"query":{"term":{"group":"focus"}},"post_filter":{"term":{"issuer":"B"}},
                "aggs":{"topics":{"significant_text":{"field":"body","min_doc_count":1,"size":40,
                    "filter_duplicate_text":dedup,"exclude":["design"]}}}
            })),
        )
        .await;
        assert_eq!(result["hits"]["total"]["value"], 1);
        let topics = &result["aggregations"]["topics"];
        assert_eq!(topics["doc_count"], 5);
        assert_eq!(topics["bg_count"], 8);
        let bucket = |key: &str| {
            topics["buckets"]
                .as_array()
                .unwrap()
                .iter()
                .find(|b| b["key"] == key)
        };
        assert!(bucket("design").is_none());
        assert_eq!(bucket("amendment").unwrap()["doc_count"], 1);
        let coolant = bucket("coolant").unwrap();
        assert_eq!(coolant["bg_count"], 5);
        assert_eq!(coolant["doc_count"], if dedup { 4 } else { 5 });
        if dedup {
            assert!(bucket("syndicated").is_none());
        } else {
            assert_eq!(bucket("syndicated").unwrap()["doc_count"], 2);
            assert!((coolant["score"].as_f64().unwrap() - 0.6).abs() < 0.000001);
        }
    }
}

#[tokio::test]
async fn similar_passages_respect_frequency_quorum_exclusions_and_names() {
    let (_dir, app) = research_app().await;
    for (options, expected) in [
        (json!({}), 0),
        (
            json!({"min_term_freq":1,"min_doc_freq":1,"minimum_should_match":"100%"}),
            1,
        ),
        (
            json!({"min_term_freq":1,"min_doc_freq":1,"unlike":"heat"}),
            3,
        ),
        (
            json!({"min_term_freq":1,"min_doc_freq":1,"max_query_terms":1}),
            1,
        ),
        (
            json!({"min_term_freq":1,"min_doc_freq":1,"max_doc_freq":1}),
            1,
        ),
        (
            json!({"min_term_freq":1,"min_doc_freq":1,"stop_words":["heat"],"minimum_should_match":3}),
            0,
        ),
    ] {
        let mut mlt =
            json!({"fields":["body"],"like":["heat immersion","coolant"],"_name":"comparable"});
        mlt.as_object_mut()
            .unwrap()
            .extend(options.as_object().unwrap().clone());
        let r = request_ok(
            &app,
            Method::POST,
            "/research/_search",
            Some(json!({"query":{"bool":{
                "must":{"more_like_this":mlt},"must_not":{"term":{"issuer":"A"}}
            }}})),
        )
        .await;
        assert_eq!(r["hits"]["total"]["value"], expected, "{mlt}");
        for hit in r["hits"]["hits"].as_array().unwrap() {
            assert_eq!(hit["matched_queries"], json!(["comparable"]));
            assert_ne!(hit["_source"]["issuer"], "A");
        }
    }
}

#[tokio::test]
async fn discovery_rejects_unbounded_or_unsupported_options() {
    let (_dir, app) = research_app().await;
    for opts in [
        json!({"field":"issuer"}),
        json!({"field":"body","size":101}),
        json!({"field":"body","background_filter":{"match_all":{}}}),
    ] {
        let (status, _, _) = send_json(
            &app,
            Method::POST,
            "/research/_search",
            Some(json!({"aggs":{"s":{"significant_text":opts}}})),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{opts}");
    }
    for opts in [
        json!({"fields":["body"],"like":{"_id":"0"}}),
        json!({"fields":["body"],"like":"x","max_query_terms":129}),
        json!({"fields":["issuer"],"like":"A"}),
        json!({"fields":["body"],"like":"x".repeat(65537)}),
        json!({"fields":["body"],"like":"x","unknown":true}),
    ] {
        let (status, _, _) = send_json(
            &app,
            Method::POST,
            "/research/_search",
            Some(json!({"query":{"more_like_this":opts}})),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
}

#[tokio::test]
async fn discovery_merges_live_counts_across_indexes_and_flattened_arrays() {
    let (_dir, app) = research_app().await;
    request_ok(&app, Method::DELETE, "/research/_doc/4?refresh=true", None).await;
    request_ok(
        &app,
        Method::PUT,
        "/news",
        Some(json!({"mappings":{"properties":{
            "body":{"type":"text"},"group":{"type":"keyword"}
        }}})),
    )
    .await;
    request_ok(
        &app,
        Method::PUT,
        "/news/_doc/1?refresh=true",
        Some(json!({"body":["coolant","coolant"],"group":"focus"})),
    )
    .await;
    for path in ["/research,news/_search", "/news,research/_search"] {
        let result=request_ok(&app,Method::POST,path,Some(json!({
            "size":0,"query":{"term":{"group":"focus"}},
            "aggs":{"topics":{"significant_text":{"field":"body","include":["coolant","syndicated"],"min_doc_count":1}}}
        }))).await;
        let topics = &result["aggregations"]["topics"];
        assert_eq!(topics["doc_count"], 5);
        assert_eq!(topics["bg_count"], 8);
        let buckets = topics["buckets"].as_array().unwrap();
        assert_eq!(buckets.len(), 2);
        for (b, (key, count)) in buckets.iter().zip([("coolant", 5), ("syndicated", 1)]) {
            assert_eq!(b["key"], key);
            assert_eq!(b["bg_count"], count);
            assert_eq!(b["doc_count"], count);
        }
    }
}

#[tokio::test]
async fn deleted_terms_do_not_consume_the_similarity_term_limit() {
    let (_dir, app) = research_app().await;
    // Document 2 is the only occurrence of "heat". The surviving equipment
    // documents must still be selected before deleted postings are expunged.
    request_ok(&app, Method::DELETE, "/research/_doc/2?refresh=true", None).await;
    let query = json!({"query":{"more_like_this":{
        "fields":["body"],"like":"heat equipment","min_term_freq":1,
        "min_doc_freq":1,"max_query_terms":1
    }},"sort":["_id"]});
    for merge in [false, true] {
        if merge {
            request_ok(&app, Method::POST, "/research/_forcemerge", None).await;
        }
        let result = request_ok(&app, Method::POST, "/research/_search", Some(query.clone())).await;
        let ids: Vec<_> = result["hits"]["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|hit| hit["_id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["0", "1", "5"]);
    }
}
