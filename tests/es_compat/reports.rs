use super::*;

#[tokio::test]
async fn reports_e2e_intervals_aggs_highlight_and_delete_by_query() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    // 1. Verify ES v8 compatibility headers
    let (status, root, headers) = send_json(&app, Method::GET, "/", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers.get("x-elastic-product").unwrap(), "Elasticsearch");
    assert!(headers.get("x-request-id").is_some());
    assert_eq!(root["cluster_name"], "tantivy-server");
    assert_eq!(root["version"]["number"], "8.13.0");
    assert_eq!(root["version"]["server_version"], "test");
    let revision = env!("TANTIVY_SERVER_GIT_REVISION");
    assert_eq!(root["version"]["build_hash"], revision);
    let nodes = request_ok(&app, Method::GET, "/_nodes", None).await;
    assert_eq!(nodes["nodes"]["local"]["build_hash"], revision);
    assert_eq!(nodes["nodes"]["local"]["version"], "test");

    // 2. Create reports index with mixed keyword, numeric, date, and text fields
    let mapping = json!({
        "settings": { "number_of_shards": 1, "number_of_replicas": 0 },
        "mappings": {
            "properties": {
                "company_id": { "type": "long" },
                "report_id": { "type": "long", "doc_values": false },
                "section_id": { "type": "long", "doc_values": false },
                "document_id": {
                    "type": "text", "index": false, "include_term_vectors": false,
                    "fields": { "keyword": { "type": "keyword", "ignore_above": 256, "doc_values": false } }
                },
                "report_date": { "type": "date" },
                "report_type": {
                    "type": "text", "index": false, "include_term_vectors": false,
                    "fields": { "keyword": { "type": "keyword", "ignore_above": 256, "doc_values": true } }
                },
                "document_type": { "type": "keyword", "ignore_above": 256, "doc_values": false },
                "title": { "type": "text", "index": false, "include_term_vectors": false },
                "category": {
                    "type": "text", "include_term_vectors": false,
                    "fields": { "keyword": { "type": "keyword", "ignore_above": 256 } }
                },
                "text_content": { "type": "text", "analyzer": "verbatim" },
                "seq": { "type": "long", "doc_values": false },
                "chunk_idx": { "type": "long", "doc_values": false },
                "start_idx": { "type": "long" },
                "end_idx": { "type": "long", "index": false, "doc_values": false }
            }
        }
    });
    let (status, _, _) = send_json(&app, Method::PUT, "/reports", Some(mapping)).await;
    assert_eq!(status, StatusCode::OK);

    // 3. Bulk ingest passages (including slash-containing IDs like "11/1-0")
    let bulk_payload = [
        r#"{"index":{"_id":"11/1-0"}}"#,
        r#"{"company_id":42,"report_id":11,"section_id":7,"seq":1,"chunk_idx":0,"start_idx":0,"end_idx":200,"document_id":"7","report_date":"2024-03-15","report_type":"10-X","category":"Financial","title":"Annual Report","text_content":"First sentence introduces operations. The International Trade Commission initiated a patent investigation. Under the license agreement we pay tiered royalties every quarter."}"#,
        r#"{"index":{"_id":"11/1-800"}}"#,
        r#"{"company_id":42,"report_id":11,"section_id":7,"seq":1,"chunk_idx":1,"start_idx":800,"end_idx":1000,"document_id":"7","report_date":"2024-03-15","report_type":"10-X","category":"Financial","title":"Annual Report","text_content":"Management evaluates international operations, trade regulations, and commission expenses separately without forming the phrase."}"#,
        r#"{"index":{"_id":"11/1-1600"}}"#,
        r#"{"company_id":42,"report_id":11,"section_id":7,"seq":1,"chunk_idx":2,"start_idx":1600,"end_idx":1800,"document_id":"7","report_date":"2023-08-01","report_type":"10-Y","category":"Financial","title":"Quarterly Report","text_content":"Stale passage to be cleaned up later."}"#,
        r#"{"index":{"_id":"99/1-0"}}"#,
        r#"{"company_id":100,"report_id":99,"section_id":50,"seq":1,"chunk_idx":0,"start_idx":0,"end_idx":150,"document_id":"50","report_date":"2025-02-10","report_type":"8-X","category":"News","title":"Current Report","text_content":"We rely on a sole source foundry for advanced silicon wafers and royalties are paid on license shipments under our agreement."}"#,
    ]
    .join("\n")
        + "\n";

    let (status, bulk_resp) = send_raw(
        &app,
        Method::POST,
        "/reports/_bulk?refresh=wait_for",
        &bulk_payload,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bulk_resp["errors"], false);
    assert_eq!(bulk_resp["items"].as_array().unwrap().len(), 4);

    // 4. GET document with unescaped slash in ID
    let (status, doc_resp, _) = send_json(&app, Method::GET, "/reports/_doc/11/1-0", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(doc_resp["found"], true);
    assert_eq!(doc_resp["_source"]["company_id"], 42);

    // 5. Ordered exact phrase via `intervals` + sentence-boundary highlight (GetHighlightV2)
    let phrase_search = json!({
        "query": {
            "bool": {
                "must": [
                    { "term": { "company_id": 42 } },
                    { "range": { "report_date": { "gte": "2024-01-01", "lte": "2024-12-31" } } },
                    { "intervals": { "text_content": { "match": { "query": "International Trade Commission", "ordered": true, "max_gaps": 0 } } } }
                ]
            }
        },
        "highlight": {
            "fields": { "text_content": { "max_analyzed_offset": 999999 } },
            "pre_tags": ["<u>"],
            "post_tags": ["</u>"],
            "fragment_size": 135,
            "type": "unified",
            "boundary_scanner": "sentence",
            "boundary_max_scan": 125
        }
    });
    let (status, res, _) =
        send_json(&app, Method::POST, "/reports/_search", Some(phrase_search)).await;
    assert_eq!(status, StatusCode::OK);
    // Must match ONLY 11/1-0 and exclude 11/1-800 where words are separated!
    assert_eq!(res["hits"]["total"]["value"], 1);
    assert_eq!(res["hits"]["hits"][0]["_id"], "11/1-0");
    let hl = res["hits"]["hits"][0]["highlight"]["text_content"][0]
        .as_str()
        .unwrap();
    assert!(
        hl.contains("<u>International</u> <u>Trade</u> <u>Commission</u>"),
        "unexpected highlight: {hl}"
    );

    // 6. Unordered proximity `intervals.all_of` with prefix leaf (matches both doc 11/1-0 and 99/1-0!)
    let prox_search = json!({
        "query": {
            "intervals": {
                "text_content": {
                    "all_of": {
                        "ordered": false,
                        "max_gaps": 8,
                        "intervals": [
                            { "match": { "query": "license" } },
                            { "match": { "query": "agreement" } },
                            { "prefix": { "prefix": "royal" } }
                        ]
                    }
                }
            }
        },
        "sort": [{ "report_date": { "order": "desc" } }, { "start_idx": { "order": "asc" } }]
    });
    let (status, res, _) =
        send_json(&app, Method::POST, "/reports/_search", Some(prox_search)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(res["hits"]["total"]["value"], 2);
    assert_eq!(res["hits"]["hits"][0]["_id"], "99/1-0");
    assert_eq!(res["hits"]["hits"][1]["_id"], "11/1-0");

    // 7. search_after cursor pagination using sort values from first hit
    let cursor = res["hits"]["hits"][0]["sort"].clone();
    let page2_req = json!({
        "query": { "match_all": {} },
        "sort": [{ "report_date": { "order": "desc" } }, { "start_idx": { "order": "asc" } }],
        "search_after": cursor,
        "size": 2,
        "_source": ["company_id", "report_type"]
    });
    let (status, page2, _) =
        send_json(&app, Method::POST, "/reports/_search", Some(page2_req)).await;
    assert_eq!(status, StatusCode::OK);
    let p2_hits = page2["hits"]["hits"].as_array().unwrap();
    assert_eq!(p2_hits.len(), 2);
    assert_eq!(p2_hits[0]["_id"], "11/1-0");
    // Verify _source projection included only requested fields
    assert!(p2_hits[0]["_source"].get("text_content").is_none());
    assert_eq!(p2_hits[0]["_source"]["company_id"], 42);

    // 8. Aggregations: terms on company_id + cardinality on company_id + filter->top_hits per report_type
    let agg_req = json!({
        "size": 0,
        "query": { "match_all": {} },
        "aggs": {
            "companies": { "terms": { "field": "company_id", "size": 10, "order": { "_count": "desc" } } },
            "unique_companies": { "cardinality": { "field": "company_id" } },
            "recent_10K": {
                "filter": { "term": { "report_type.keyword": "10-X" } },
                "aggs": {
                    "most_recent": {
                        "top_hits": { "size": 1, "sort": [{ "report_date": { "order": "desc" } }] }
                    }
                }
            }
        }
    });
    let (status, agg_res, _) =
        send_json(&app, Method::POST, "/reports/_search", Some(agg_req)).await;
    assert_eq!(status, StatusCode::OK, "agg_res={agg_res}");
    assert_eq!(agg_res["aggregations"]["unique_companies"]["value"], 2);
    assert_eq!(
        agg_res["aggregations"]["companies"]["buckets"][0]["key"],
        42
    );
    assert_eq!(
        agg_res["aggregations"]["companies"]["buckets"][0]["doc_count"],
        3
    );
    assert_eq!(agg_res["aggregations"]["recent_10K"]["doc_count"], 2);
    assert_eq!(
        agg_res["aggregations"]["recent_10K"]["most_recent"]["hits"]["hits"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    // 9. Remove stale sections during a report refresh.
    let dbq = json!({
        "query": {
            "bool": {
                "filter": [
                    { "term": { "section_id": 7 } },
                    { "term": { "report_id": 11 } },
                    { "term": { "seq": 1 } }
                ],
                "must_not": { "ids": { "values": ["11/1-0", "11/1-800"] } }
            }
        }
    });
    let (status, dbq_res, _) = send_json(
        &app,
        Method::POST,
        "/reports/_delete_by_query?refresh=true",
        Some(dbq),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(dbq_res["deleted"], 1);

    let (status, cnt_res, _) = send_json(&app, Method::GET, "/reports/_count", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cnt_res["count"], 3);

    // 10. Verify alias routing & persistence across restart
    let (status, _, _) = send_json(&app, Method::PUT, "/reports/_alias/reports_live", None).await;
    assert_eq!(status, StatusCode::OK);
    let (status, cnt_alias, _) = send_json(&app, Method::GET, "/reports_live/_count", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cnt_alias["count"], 3);

    engine.shutdown().await.unwrap();

    // Reopen from disk and verify docs & alias survived!
    let (app2, engine2) = test_app(&tmp);
    let (status, cnt_reopen, _) = send_json(&app2, Method::GET, "/reports_live/_count", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cnt_reopen["count"], 3);
    engine2.shutdown().await.unwrap();
}

#[tokio::test]
async fn es_compat_scroll_snapshot_date_aggs_multi_index_and_metrics() {
    let tmp = TempDir::new().unwrap();
    let (app, engine) = test_app(&tmp);

    let mapping = json!({
        "mappings": {
            "properties": {
                "tag": { "type": "keyword" },
                "published": { "type": "date" },
                "body": { "type": "text", "analyzer": "verbatim" }
            }
        }
    });
    for idx in ["idx_a", "idx_b"] {
        let (status, _, _) =
            send_json(&app, Method::PUT, &format!("/{idx}"), Some(mapping.clone())).await;
        assert_eq!(status, StatusCode::OK);
    }

    // Index docs including the zero date (0001-01-01T00:00:00Z), empty date string "", non-Z ISO timestamp, and UAX #29 tokens
    let bulk_a = concat!(
        r#"{"index":{"_id":"1"}}"#,
        "\n",
        r#"{"tag":"alpha","published":"2024-01-15T10:00:00","body":"Revenue grew 3.5% to $1,234.56 and we don't stop."}"#,
        "\n",
        r#"{"index":{"_id":"2"}}"#,
        "\n",
        r#"{"tag":"alpha","published":"2024-06-20","body":"Second alpha document."}"#,
        "\n",
        r#"{"index":{"_id":"3"}}"#,
        "\n",
        r#"{"tag":"beta","published":"0001-01-01T00:00:00Z","body":"Zero date document."}"#,
        "\n",
        r#"{"index":{"_id":"4"}}"#,
        "\n",
        r#"{"tag":"beta","published":"","body":"Empty date string document."}"#,
        "\n"
    );
    let (status, res_a) =
        send_raw(&app, Method::POST, "/idx_a/_bulk?refresh=wait_for", bulk_a).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(res_a["errors"], false, "res_a={res_a}");

    let bulk_b = concat!(
        r#"{"index":{"_id":"5"}}"#,
        "\n",
        r#"{"tag":"alpha","published":"2025-02-10","body":"Cross index alpha doc."}"#,
        "\n"
    );
    let (status, res_b) =
        send_raw(&app, Method::POST, "/idx_b/_bulk?refresh=wait_for", bulk_b).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(res_b["errors"], false);

    // 1. UAX #29 highlighting preserves formatted numbers & apostrophes
    let hl_req = json!({
        "query": { "match": { "body": "1,234.56 don't" } },
        "highlight": { "fields": { "body": {} } }
    });
    let (status, hl_res, _) = send_json(&app, Method::POST, "/idx_a/_search", Some(hl_req)).await;
    assert_eq!(status, StatusCode::OK);
    let frag = hl_res["hits"]["hits"][0]["highlight"]["body"][0]
        .as_str()
        .unwrap();
    assert!(frag.contains("<em>1,234.56</em>"), "frag={frag}");
    assert!(frag.contains("<em>don't</em>"), "frag={frag}");

    // 2. Scroll snapshot isolation & clear
    let scroll_start = json!({
        "size": 2,
        "query": { "match_all": {} },
        "sort": ["_id"]
    });
    let (status, p1, _) = send_json(
        &app,
        Method::POST,
        "/idx_a/_search?scroll=1m",
        Some(scroll_start),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "p1={p1}");
    let scroll_id = p1["_scroll_id"].as_str().unwrap().to_string();
    assert_eq!(p1["hits"]["total"]["value"], 4);
    assert_eq!(p1["hits"]["hits"].as_array().unwrap().len(), 2);
    assert_eq!(p1["hits"]["hits"][0]["_id"], "1");
    assert_eq!(p1["hits"]["hits"][1]["_id"], "2");

    // Mutate idx_a mid-scroll: add doc "2b" and delete doc "4" — pinned scroll snapshot must still yield "3" and "4"!
    let (status, _, _) = send_json(
        &app,
        Method::PUT,
        "/idx_a/_doc/2b?refresh=wait_for",
        Some(json!({ "tag": "late", "body": "inserted mid scroll" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let (status, _, _) =
        send_json(&app, Method::DELETE, "/idx_a/_doc/4?refresh=wait_for", None).await;
    assert_eq!(status, StatusCode::OK);

    let (status, p2, _) = send_json(
        &app,
        Method::POST,
        "/_search/scroll",
        Some(json!({ "scroll_id": scroll_id, "scroll": "1m" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "p2={p2}");
    let p2_hits = p2["hits"]["hits"].as_array().unwrap();
    assert_eq!(p2_hits.len(), 2);
    assert_eq!(p2_hits[0]["_id"], "3");
    assert_eq!(p2_hits[1]["_id"], "4");

    // Page 3 is exhausted (0 hits)
    let (status, p3, _) = send_json(
        &app,
        Method::POST,
        "/_search/scroll",
        Some(json!({ "scroll_id": scroll_id })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(p3["hits"]["hits"].as_array().unwrap().len(), 0);

    // Clear scroll -> succeeded: true, num_freed: 1; reusing returns 404
    let (status, clr, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/_search/scroll/{scroll_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(clr["succeeded"], true);
    assert_eq!(clr["num_freed"], 1);

    let (status, _, _) = send_json(
        &app,
        Method::POST,
        "/_search/scroll",
        Some(json!({ "scroll_id": scroll_id })),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // 3. Multi-index aggregation merging + date_range + value_count + extended_bounds
    let multi_agg = json!({
        "size": 0,
        "query": { "match_all": {} },
        "aggs": {
            "tags": { "terms": { "field": "tag", "size": 10 } },
            "pub_count": { "value_count": { "field": "published" } },
            "by_period": {
                "date_range": {
                    "field": "published",
                    "ranges": [
                        { "key": "before_2024", "to": "2024-01-01" },
                        { "key": "in_2024", "from": "2024-01-01", "to": "2025-01-01" },
                        { "key": "from_2025", "from": "2025-01-01" }
                    ]
                }
            },
            "by_year": {
                "date_histogram": {
                    "field": "published",
                    "calendar_interval": "year",
                    "min_doc_count": 1,
                    "format": "yyyy"
                }
            }
        }
    });
    let (status, ma, _) =
        send_json(&app, Method::POST, "/idx_a,idx_b/_search", Some(multi_agg)).await;
    assert_eq!(status, StatusCode::OK, "ma={ma}");
    // alpha appears twice in idx_a and once in idx_b -> merged count = 3
    let tag_buckets = ma["aggregations"]["tags"]["buckets"].as_array().unwrap();
    assert_eq!(tag_buckets[0]["key"], "alpha");
    assert_eq!(tag_buckets[0]["doc_count"], 3);
    // value_count on published: 3 in idx_a (docs 1,2,3; 2b has none, 4 deleted) + 1 in idx_b = 4
    assert_eq!(ma["aggregations"]["pub_count"]["value"], 4);
    // date_range merged across both indexes: before_2024=1 (doc 3), in_2024=2 (docs 1,2), from_2025=1 (doc 5)
    let dr_buckets = ma["aggregations"]["by_period"]["buckets"]
        .as_array()
        .unwrap();
    assert_eq!(dr_buckets.len(), 3);
    assert_eq!(dr_buckets[0]["key"], "before_2024");
    assert_eq!(dr_buckets[0]["doc_count"], 1);
    assert_eq!(dr_buckets[1]["key"], "in_2024");
    assert_eq!(dr_buckets[1]["doc_count"], 2);
    assert_eq!(dr_buckets[2]["key"], "from_2025");
    assert_eq!(dr_buckets[2]["doc_count"], 1);

    // 4. /_metrics Prometheus exposition
    let req = Request::builder()
        .method(Method::GET)
        .uri("/_metrics")
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = String::from_utf8(
        resp.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        body.contains("tantivy_server_index_document_count{index=\"idx_a\"}"),
        "body={body}"
    );
    assert!(
        body.contains("tantivy_server_active_scrolls 0"),
        "body={body}"
    );

    engine.shutdown().await.unwrap();
}
