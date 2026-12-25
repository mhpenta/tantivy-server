use serde_json::{json, Value};
use tantivy_server::engine::IndexSelection;
use tantivy_server::{
    config::{DataConfig, WriterConfig},
    engine::{index::BulkAction, writer::RefreshPolicy, CreateIndexRequest, Engine},
};
use tempfile::TempDir;

async fn fixture() -> (TempDir, Engine) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(
        DataConfig {
            dir: dir.path().to_path_buf(),
            ..Default::default()
        },
        WriterConfig {
            heap_mb: 32,
            num_threads: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let mapping = json!({"properties": {
        "number": {"type":"long"},
        "label": {"type":"keyword"},
        "stored": {"type":"keyword", "doc_values":false},
        "visible": {"type":"keyword"},
        "stored_amount": {"type":"long", "doc_values":false},
        "day": {"type":"date"},
        "amount": {"type":"long"}
    }});
    engine
        .create_index(
            "items",
            CreateIndexRequest {
                mappings: Some(mapping),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    // Two tied keys, repeated values within one document and an excluded parent document.
    let rows = [
        (2, "b", "2024-01-01", 10, "yes"),
        (1, "a", "2024-01-02", 20, "yes"),
        (2, "b", "2024-03-01", 30, "yes"),
        (1, "a", "2024-03-02", 40, "yes"),
        (3, "c", "2024-03-02", 50, "yes"),
        (1, "a", "2024-03-02", 60, "no"),
    ];
    let actions = rows
        .into_iter()
        .enumerate()
        .map(
            |(i, (number, label, day, amount, visible))| BulkAction::Index {
                id: i.to_string(),
                source: json!({
                    "number":[number, number], "label":[label,label], "stored":[label,label],
                    "day":[day,day], "amount":amount, "stored_amount":amount, "visible":visible
                }),
            },
        )
        .collect();
    let items = engine
        .get_index("items")
        .await
        .unwrap()
        .bulk(actions, RefreshPolicy::WaitFor)
        .await
        .unwrap();
    assert!(items.iter().all(|item| item.error.is_none()), "{items:?}");
    (dir, engine)
}

async fn aggregate(engine: &Engine, aggs: Value) -> Value {
    let body = json!({"size":0,"query":{"term":{"visible":"yes"}},"aggs":aggs});
    let mut response = engine
        .search_es(IndexSelection::One("items"), body)
        .await
        .unwrap();
    assert_eq!(response["hits"]["total"]["value"], 5);
    response["aggregations"].take()
}

#[tokio::test]
async fn terms_collectors_share_ordering_truncation_and_parent_filters() {
    let (_dir, engine) = fixture().await;
    for (field, first, last) in [
        ("number", json!(1), json!(3)),
        ("label", json!("a"), json!("c")),
        ("stored", json!("a"), json!("c")),
    ] {
        let response = aggregate(
            &engine,
            json!({
                "top": {"terms":{"field":field,"size":1,"min_doc_count":2},
                    "aggregations":{"march":{"filter":{"range":{"day":{"gte":"2024-03-01"}}},
                        "aggs":{"amount":{"sum":{"field":"amount"}}}}}},
                "keys":{"terms":{"field":field,"size":1,"order":{"_key":"desc"}}},
                "none":{"terms":{"field":field,"size":0}}
            }),
        )
        .await;
        assert_eq!(
            response["top"],
            json!({"doc_count_error_upper_bound":0,"sum_other_doc_count":2,
            "buckets":[{"key":first,"doc_count":2,"march":{"doc_count":1,"amount":{"value":40.0}}}]}),
            "{field}"
        );
        assert_eq!(
            response["keys"]["buckets"],
            json!([{"key":last,"doc_count":1}]),
            "{field}"
        );
        assert_eq!(response["keys"]["sum_other_doc_count"], 4);
        assert_eq!(response["none"]["buckets"], json!([]));
        assert_eq!(response["none"]["sum_other_doc_count"], 5);
    }
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn filter_counts_are_scoped_to_each_bucket_even_with_mixed_collectors() {
    let (_dir, engine) = fixture().await;
    let response = aggregate(
        &engine,
        json!({
            "march": {
                "filter": {"range": {"day": {"gte": "2024-03-01"}}},
                "aggs": {
                    "top": {"terms": {"field": "label", "size": 1}},
                    "stored": {"cardinality": {"field": "stored"}},
                    "amount": {"sum": {"field": "amount"}},
                    "just_a": {"filter": {"term": {"label": "a"}}}
                }
            },
            "empty": {
                "filter": {"term": {"visible": "no"}},
                "aggs": {"labels": {"terms": {"field": "stored"}}}
            },
            "single": {
                "filter": {"term": {"amount": 50}},
                "aggs": {"labels": {"terms": {"field": "label"}}}
            },
            "visibility": {"terms": {"field": "visible"}}
        }),
    )
    .await;
    let march = &response["march"];
    assert_eq!(march["doc_count"], 3);
    assert_eq!(march["top"]["sum_other_doc_count"], 2);
    assert_eq!(march["stored"]["value"], 3);
    assert_eq!(march["amount"]["value"], 120.0);
    assert_eq!(march["just_a"]["doc_count"], 1);
    assert_eq!(response["empty"]["doc_count"], 0);
    assert_eq!(response["empty"]["labels"]["buckets"], json!([]));
    assert_eq!(
        response["single"]["labels"]["buckets"],
        json!([{"key":"c","doc_count":1}])
    );
    assert_eq!(
        response["visibility"]["buckets"],
        json!([{"key":"yes","doc_count":5}])
    );
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn nested_date_buckets_respect_open_ends_and_skip_empty_intervals() {
    let (_dir, engine) = fixture().await;
    let response = aggregate(
        &engine,
        json!({
            "months": {
                "date_histogram": {"field": "day", "calendar_interval": "month", "format": "yyyy-MM"},
                "aggs": {"amount": {"sum": {"field": "amount"}}}
            },
            "periods": {
                "date_range": {"field": "day", "ranges": [{"to": "2024-03-01"}, {"from": "2024-03-01"}]},
                "aggregations": {"amount": {"sum": {"field": "amount"}}}
            }
        }),
    )
    .await;
    let months = &response["months"]["buckets"];
    assert_eq!(months[1]["key_as_string"], "2024-02");
    assert_eq!(months[1]["doc_count"], 0);
    assert!(months[1].get("amount").is_none());
    let periods = &response["periods"]["buckets"];
    for (bucket, count, sum) in [
        (&months[0], 2, 30.0),
        (&months[2], 3, 120.0),
        (&periods[0], 2, 30.0),
        (&periods[1], 3, 120.0),
    ] {
        assert_eq!(bucket["doc_count"], count);
        assert_eq!(bucket["amount"]["value"], sum);
    }
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn calendar_order_bounds_and_open_ranges_preserve_bucket_keys() {
    let (_dir, engine) = fixture().await;
    let bounds = json!({"min":"2023-12-15", "max":"2024-04-10"});
    let response = aggregate(
        &engine,
        json!({
            "months":{"date_histogram":{"field":"day", "calendar_interval":"1M", "format":"yyyy-MM",
                "order":{"_count":"DESC"}, "extended_bounds":bounds}},
            "nonempty":{"date_histogram":{"field":"day", "calendar_interval":"month", "format":"yyyy-MM",
                "order":{"_key":"desc"}, "min_doc_count":1, "extended_bounds":bounds}},
            "periods":{"date_range":{"field":"day", "format":"yyyy-MM", "ranges":[
                {"from":"2024-03-01"}, {"from":null,"to":"2024-03-01","key":""},
                {"from":"2024-03-01","to":"2024-04-01","key":"spring"}
            ]}}
        }),
    )
    .await;
    let buckets = |name: &str, key: &str| {
        response[name]["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| (b[key].as_str().unwrap(), b["doc_count"].as_u64().unwrap()))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        buckets("months", "key_as_string"),
        [
            ("2024-03", 3),
            ("2024-01", 2),
            ("2023-12", 0),
            ("2024-02", 0),
            ("2024-04", 0)
        ]
    );
    assert_eq!(
        buckets("nonempty", "key_as_string"),
        [("2024-03", 3), ("2024-01", 2)]
    );
    assert_eq!(
        buckets("periods", "key"),
        [("*-2024-03", 2), ("spring", 3), ("2024-03-*", 3)]
    );
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn stored_metrics_and_sorted_top_hits_share_parent_scope() {
    let (_dir, engine) = fixture().await;
    let response = aggregate(
        &engine,
        json!({
            "min":{"min":{"field":"stored_amount"}}, "max":{"max":{"field":"stored_amount"}},
            "avg":{"avg":{"field":"stored_amount"}}, "sum":{"sum":{"field":"stored_amount"}},
            "count":{"value_count":{"field":"stored_amount"}},
            "stats":{"stats":{"field":"stored_amount"}}, "native":{"stats":{"field":"amount"}},
            "page":{"top_hits":{"from":1, "size":2, "sort":[{"amount":"desc"}], "_source":["amount"]}}
        }),
    )
    .await;
    assert_eq!(response["count"]["value"], 5);
    for (metric, value) in [("min", 10.0), ("max", 50.0), ("avg", 30.0), ("sum", 150.0)] {
        assert_eq!(response[metric]["value"], value);
        assert_eq!(response["stats"][metric], value);
    }
    assert_eq!(response["stats"], response["native"]);
    let page = &response["page"]["hits"];
    assert_eq!(page["total"]["value"], 5);
    let hits = page["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 2);
    assert_eq!(hits[0]["_id"], "3");
    assert_eq!(hits[0]["_source"], json!({"amount":40}));
    assert_eq!(hits[1]["_id"], "2");
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn optional_scalars_retain_permissive_defaults() {
    let (_dir, engine) = fixture().await;
    let response = aggregate(
        &engine,
        json!({
            "fast":{"terms":{"field":"label","min_doc_count":null,"size":"1","order":{"_count":false}}},
            "stored":{"terms":{"field":"stored","size":-1,"order":null}},
            "months":{"date_histogram":{"field":"day","calendar_interval":"month","format":false,
                "time_zone":3,"min_doc_count":"1","extended_bounds":[]}},
            "page":{"top_hits":{"size":-1,"from":"2","highlight":null}}
        }),
    ).await;
    assert_eq!(response["fast"], response["stored"]);
    assert_eq!(
        response["fast"]["buckets"],
        json!([
            {"key":"a","doc_count":2}, {"key":"b","doc_count":2}, {"key":"c","doc_count":1}
        ])
    );
    assert_eq!(response["months"]["buckets"][1]["doc_count"], 0);
    assert_eq!(
        response["page"]["hits"]["hits"].as_array().unwrap().len(),
        3
    );
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn native_terms_preserve_includes_and_metric_ordering() {
    let (_dir, engine) = fixture().await;
    let response = aggregate(
        &engine,
        json!({
            "included":{"terms":{"field":"label","include":"b"}},
            "lowest":{"terms":{"field":"label","size":1,"order":{"sum_amount":"asc"}},
                "aggs":{"sum_amount":{"sum":{"field":"amount"}}}}
        }),
    )
    .await;
    assert_eq!(
        response["included"]["buckets"],
        json!([{"key":"b","doc_count":2}])
    );
    assert_eq!(
        response["lowest"]["buckets"],
        json!([
            {"key":"b","doc_count":2,"sum_amount":{"value":40.0}}
        ])
    );
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn aggregation_options_preserve_validation_order_and_indexed_errors() {
    let (_dir, engine) = fixture().await;
    for (definition, expected) in [
        (
            json!({"date_histogram":{"field":"amount","calendar_interval":"bad","time_zone":"bad"}}),
            "date_histogram field 'amount' must be mapped as date",
        ),
        (
            json!({"date_histogram":{"field":"day","calendar_interval":null,"time_zone":"bad"}}),
            "date_histogram requires 'calendar_interval'",
        ),
        (
            json!({"date_histogram":{"field":"day","calendar_interval":"1M","extended_bounds":{"min":"2024-01-01"}}}),
            "extended_bounds.max must be a valid date",
        ),
        (
            json!({"date_histogram":{"field":"day","calendar_interval":"day","min_doc_count":2,
            "extended_bounds":{"min":"2024-03-01","max":"2024-01-01"}}}),
            "extended_bounds.min cannot be after extended_bounds.max",
        ),
        (
            json!({"date_range":{"field":"day","ranges":[]}}),
            "date_range ranges must contain 1-100 entries",
        ),
        (
            json!({"date_range":{"field":"day","ranges":vec![Value::Null; 101]}}),
            "date_range ranges must contain 1-100 entries",
        ),
        (
            json!({"date_range":{"field":"day","ranges":[null]}}),
            "date_range ranges[0] must be an object",
        ),
        (
            json!({"date_range":{"field":"day","ranges":[{"from":0},{"from":null,"to":null}]}}),
            "date_range ranges[1] requires from or to",
        ),
        (
            json!({"date_range":{"field":"day","ranges":[{"from":"bad","to":"bad"}]}}),
            "date_range ranges[0].from invalid date",
        ),
        (
            json!({"top_hits":{"sort":null,"_source":1,"highlight":1}}),
            "invalid sort clause",
        ),
        (
            json!({"top_hits":{"_source":1,"highlight":1}}),
            "invalid _source parameter",
        ),
    ] {
        let body = json!({"size":0,"aggs":{"test":definition}});
        let error = engine
            .search_es(IndexSelection::One("items"), body)
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), expected, "{definition}");
    }
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn anchored_date_math_respects_the_open_and_closed_edges() {
    let (_dir, engine) = fixture().await;
    for (op, bound, expected) in [
        ("gte", "2024-03-15||/M", 4),
        ("gt", "2024-03-15||/M", 0),
        ("lte", "2024-03-15||/M", 6),
        ("lt", "2024-03-15||/M", 2),
        ("gt", "2024-02-29||+1d/d", 3),
        ("lte", "2024-01-31||+1M/M", 2),
    ] {
        let body = json!({"size":0,"query":{"range":{"day":{(op):bound}}}});
        let r = engine
            .search_es(IndexSelection::One("items"), body.clone())
            .await
            .unwrap();
        assert_eq!(r["hits"]["total"]["value"], expected, "{body}");
    }
    let a = aggregate(
        &engine,
        json!({"windows":{"date_range":{"field":"day","ranges":[
            {"key":"march","from":"2024-02-29||+1d/d","to":"2024-03-01||+1M/M"}
        ]}}}),
    )
    .await;
    assert_eq!(a["windows"]["buckets"][0]["doc_count"], 3);
    for bad in ["now/2M", "now+", "now-5q", "2024-13-01||-1d"] {
        let body = json!({"query":{"range":{"day":{"lt":bad}}}});
        assert!(
            engine
                .search_es(IndexSelection::One("items"), body.clone())
                .await
                .is_err(),
            "{body}"
        );
    }
}

#[tokio::test]
async fn screens_count_overlaps_within_parent_and_keep_child_scope() {
    let (_dir, engine) = fixture().await;
    let filters = json!({"a":{"term":{"label":"a"}},"march":{"range":{"day":{"gte":"2024-03-15||/M"}}},"empty":{"term":{"number":7}}});
    let body = json!({"size":0,"query":{"term":{"visible":"yes"}},"post_filter":{"term":{"label":"b"}},
        "aggs":{"screen":{"filters":{"filters":filters,"other_bucket_key":"rest"},"aggs":{"sum":{"sum":{"field":"amount"}}}}}});
    let result = engine
        .search_es(IndexSelection::One("items"), body)
        .await
        .unwrap();
    assert_eq!(result["hits"]["total"]["value"], 2);
    let buckets = &result["aggregations"]["screen"]["buckets"];
    for (key, n, total) in [
        ("a", 2, 60.),
        ("march", 3, 120.),
        ("empty", 0, 0.),
        ("rest", 1, 10.),
    ] {
        assert_eq!(buckets[key]["doc_count"], n, "{key}");
        assert_eq!(buckets[key]["sum"]["value"].as_f64(), Some(total), "{key}");
        if key != "rest" {
            let separate = aggregate(
                &engine,
                json!({"one":{"filter":filters[key],"aggs":{"sum":{"sum":{"field":"amount"}}}}}),
            )
            .await;
            assert_eq!(buckets[key], separate["one"]);
        }
    }
    let a = aggregate(
        &engine,
        json!({"s":{"filters":{"filters":filters,"keyed":false,"other_bucket":true}}}),
    )
    .await;
    let list = a["s"]["buckets"].as_array().unwrap();
    assert_eq!(list.len(), 4);
    assert_eq!(
        list.iter()
            .map(|b| b["key"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["a", "empty", "march", "_other_"]
    );
    assert!(list
        .iter()
        .any(|b| b == &json!({"key":"_other_","doc_count":1})));
}

#[tokio::test]
async fn composite_orders_pages_and_deduplicates_each_chunk() {
    let (_dir, engine) = fixture().await;
    let a = aggregate(
        &engine,
        json!({"labels":{"composite":{"sources":[{"issuer":{"terms":{"field":"label"}}}]}}}),
    )
    .await;
    assert_eq!(
        a["labels"]["buckets"],
        json!([
        {"key":{"issuer":"a"},"doc_count":2},{"key":{"issuer":"b"},"doc_count":2},{"key":{"issuer":"c"},"doc_count":1}])
    );
    let mut spec = json!({"screen":{"composite":{"size":2,"sources":[
        {"issuer":{"terms":{"field":"number"}}},{"month":{"date_histogram":{"field":"day","calendar_interval":"1M","order":"desc"}}}
    ]}}});
    let mut seen = Vec::new();
    for len in [2, 2, 1, 0] {
        let page = aggregate(&engine, spec.clone()).await;
        let page = &page["screen"];
        let buckets = page["buckets"].as_array().unwrap();
        assert_eq!(buckets.len(), len);
        if len == 0 {
            assert!(page.get("after_key").is_none());
            break;
        }
        for bucket in buckets {
            assert_eq!(bucket["doc_count"], 1);
            let key = &bucket["key"];
            seen.push((
                key["issuer"].as_i64().unwrap(),
                key["month"].as_i64().unwrap(),
            ));
        }
        spec["screen"]["composite"]["after"] = page["after_key"].clone();
    }
    let jan = 1704067200000;
    let mar = 1709251200000;
    assert_eq!(seen, [(1, mar), (1, jan), (2, mar), (2, jan), (3, mar)]);
}

#[tokio::test]
async fn invalid_screen_options_and_unsafe_cursors_fail_closed() {
    let (_dir, engine) = fixture().await;
    let src = json!({"issuer":{"terms":{"field":"number"}}});
    for bad in [
        json!({"filters":{"filters":[]}}),
        json!({"filters":{"filters":{"x":{"match_all":{}}},"other_bucket_key":"x"}}),
        json!({"filters":{"filters":{"x":{"match_all":{}}},"keyed":"true"}}),
        json!({"composite":{"sources":[src],"size":1001}}),
        json!({"composite":{"sources":[src,src]}}),
        json!({"composite":{"sources":[src],"after":{"issuer":"1"}}}),
        json!({"composite":{"sources":[src],"after":{"other":1}}}),
        json!({"composite":{"sources":[src],"after":{"issuer":null}}}),
        json!({"composite":{"sources":[{"d":{"date_histogram":{"field":"label","calendar_interval":"1q"}}}]}}),
        json!({"composite":{"sources":[{"x":{"terms":{"field":"stored_amount"}}}]}}),
        json!({"composite":{"sources":[src]},"aggs":{"m":{"sum":{"field":"amount"}}}}),
        json!({"filter":{"term":{"label":"none"}},"aggs":{"n":{"composite":{"sources":[src]}}}}),
    ] {
        let body = json!({"size":0,"aggs":{"screen":bad}});
        assert!(
            engine
                .search_es(IndexSelection::One("items"), body)
                .await
                .is_err(),
            "{bad}"
        );
    }
}

#[tokio::test]
async fn composite_merges_keyword_dictionaries_missing_values_and_filing_quarters() {
    let (_dir, engine) = fixture().await;
    engine
        .create_index(
            "later",
            CreateIndexRequest {
                mappings: Some(
                    json!({"properties":{"label":{"type":"keyword"},"day":{"type":"date"}}}),
                ),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let rows = [
        json!({"label":["z","b","z"], "day":["2024-03-31","2024-04-01","2024-04-02"]}),
        json!({"day":"2024-04-03"}),
    ];
    let items = engine
        .get_index("later")
        .await
        .unwrap()
        .bulk(
            rows.into_iter()
                .enumerate()
                .map(|(i, source)| BulkAction::Index {
                    id: i.to_string(),
                    source,
                })
                .collect(),
            RefreshPolicy::WaitFor,
        )
        .await
        .unwrap();
    assert!(items.iter().all(|item| item.error.is_none()));
    let mut body = json!({"size":0,"aggs":{
        "issuers":{"composite":{"size":3,"sources":[
            {"company":{"terms":{"field":"label","missing_bucket":true}}},
            {"quarter":{"date_histogram":{"field":"day","calendar_interval":"1q"}}}
        ]}},
        "also":{"filters":{"filters":{"b":{"term":{"label":"b"}},"q2":{"range":{"day":{"gte":"2024-03-31||+1d/d"}}}}}}
    }});
    let mut seen = vec![];
    for n in [3, 3, 1, 0] {
        let result = engine
            .search_es(
                IndexSelection::Names(&["later".into(), "items".into()]),
                body.clone(),
            )
            .await
            .unwrap();
        assert_eq!(result["hits"]["total"]["value"], 8);
        let screens = &result["aggregations"]["also"]["buckets"];
        assert_eq!(screens["b"]["doc_count"], 3);
        assert_eq!(screens["q2"]["doc_count"], 2);
        let page = &result["aggregations"]["issuers"];
        let buckets = page["buckets"].as_array().unwrap();
        assert_eq!(buckets.len(), n);
        for b in buckets {
            seen.push(json!([
                b["key"]["company"],
                b["key"]["quarter"],
                b["doc_count"]
            ]));
        }
        body["aggs"]["issuers"]["composite"]["after"] = page["after_key"].clone();
    }
    let q1 = 1704067200000_i64;
    let q2 = 1711929600000_i64;
    assert_eq!(
        Value::Array(seen),
        json!([
            [null, q2, 1],
            ["a", q1, 3],
            ["b", q1, 3],
            ["b", q2, 1],
            ["c", q1, 1],
            ["z", q1, 1],
            ["z", q2, 1]
        ])
    );
}

#[tokio::test]
async fn single_pass_hits_and_aggs_matches_separate_execution() {
    let dir = TempDir::new().unwrap();
    let engine = Engine::open(
        DataConfig {
            dir: dir.path().to_path_buf(),
            ..Default::default()
        },
        WriterConfig {
            commit_interval_ms: 50,
            group_commit_window_ms: 5,
            ..Default::default()
        },
    )
    .unwrap();

    engine
        .create_index(
            "filings",
            CreateIndexRequest {
                mappings: Some(json!({
                    "properties": {
                        "form": { "type": "keyword" },
                        "cik": { "type": "long" },
                        "amount": { "type": "double" },
                        "day": { "type": "date" },
                        "stored_tag": { "type": "keyword", "doc_values": false },
                        "body": { "type": "text" }
                    }
                })),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let managed = engine.get_index("filings").await.unwrap();
    // Commit in 2 separate batches so the single-pass tuple collectors exercise segment merging.
    for (batch, docs) in [
        vec![
            ("1", json!({"form":"10-K","cik":10,"amount":100.0,"day":"2024-01-10","stored_tag":"alpha","body":"liquid cooling revenue growth"})),
            ("2", json!({"form":"10-Q","cik":10,"amount":50.0,"day":"2024-02-15","stored_tag":"beta","body":"liquid cooling capacity expansion"})),
            ("3", json!({"form":"10-K","cik":20,"amount":200.0,"day":"2024-03-20","stored_tag":"alpha","body":"revenue margin outlook"})),
        ],
        vec![
            ("4", json!({"form":"8-K","cik":30,"amount":25.0,"day":"2024-04-05","stored_tag":"gamma","body":"liquid cooling contract"})),
            ("5", json!({"form":"10-Q","cik":20,"amount":150.0,"day":"2024-05-12","stored_tag":"beta","body":"liquid cooling data center"})),
            ("6", json!({"form":"10-K","cik":30,"amount":300.0,"day":"2024-06-18","stored_tag":"alpha","body":"liquid cooling revenue revenue"})),
        ],
    ]
    .into_iter()
    .enumerate()
    {
        let items = managed
            .bulk(
                docs.into_iter()
                    .map(|(id, source)| BulkAction::Index {
                        id: id.into(),
                        source,
                    })
                    .collect(),
                RefreshPolicy::WaitFor,
            )
            .await
            .unwrap();
        assert!(items.iter().all(|i| i.error.is_none()), "batch {batch}");
    }

    let aggs = json!({
        "by_form": { "terms": { "field": "form" } },
        "unique_ciks": { "cardinality": { "field": "cik" } },
        "amount_stats": { "stats": { "field": "amount" } },
        "by_stored": { "terms": { "field": "stored_tag" } },
        "high_amount": {
            "filter": { "range": { "amount": { "gte": 100.0 } } },
            "aggs": { "sum_high": { "sum": { "field": "amount" } } }
        }
    });

    let cases = [
        // 1. Pure BM25 + track_total_hits: true + all 4 agg classes.
        json!({
            "size": 3,
            "track_total_hits": true,
            "query": { "match": { "body": "liquid cooling" } },
            "aggs": aggs
        }),
        // 2. Pure BM25 + track_total_hits: false + fast_batch only.
        json!({
            "size": 2,
            "track_total_hits": false,
            "query": { "match": { "body": "liquid cooling" } },
            "aggs": { "by_form": { "terms": { "field": "form" } } }
        }),
        // 3. Explicit date sort + track_scores: true + native only.
        json!({
            "size": 4,
            "track_scores": true,
            "sort": [{ "day": { "order": "desc" } }],
            "query": { "match": { "body": "liquid" } },
            "aggs": { "amount_stats": { "stats": { "field": "amount" } } }
        }),
        // 4. Explicit numeric sort without scoring + fast_batch + native.
        json!({
            "from": 1,
            "size": 3,
            "sort": [{ "amount": { "order": "desc" } }],
            "query": { "match_all": {} },
            "aggs": {
                "by_form": { "terms": { "field": "form" } },
                "amount_stats": { "stats": { "field": "amount" } }
            }
        }),
        // 5. function_score with min_score + fast_batch + native.
        json!({
            "size": 5,
            "query": {
                "function_score": {
                    "query": { "match_all": {} },
                    "field_value_factor": { "field": "amount" },
                    "boost_mode": "replace",
                    "min_score": 100.0
                }
            },
            "aggs": {
                "by_form": { "terms": { "field": "form" } },
                "amount_stats": { "stats": { "field": "amount" } }
            }
        }),
    ];

    for case in cases {
        let combined = engine
            .search_es(IndexSelection::One("filings"), case.clone())
            .await
            .unwrap();

        let mut hits_only_req = case.clone();
        hits_only_req.as_object_mut().unwrap().remove("aggs");
        let hits_only = engine
            .search_es(IndexSelection::One("filings"), hits_only_req)
            .await
            .unwrap();

        let mut aggs_only_req = case.clone();
        aggs_only_req["size"] = json!(0);
        aggs_only_req.as_object_mut().unwrap().remove("from");
        aggs_only_req.as_object_mut().unwrap().remove("sort");
        let aggs_only = engine
            .search_es(IndexSelection::One("filings"), aggs_only_req)
            .await
            .unwrap();

        assert_eq!(
            combined["hits"], hits_only["hits"],
            "hits mismatch for {case}"
        );
        assert_eq!(
            combined["aggregations"], aggs_only["aggregations"],
            "aggs mismatch for {case}"
        );
    }

    // 6. post_filter must still filter hits while leaving aggregations unfiltered.
    let pf_resp = engine
        .search_es(
            IndexSelection::One("filings"),
            json!({
                "size": 10,
                "query": { "match": { "body": "liquid" } },
                "post_filter": { "term": { "form": "10-K" } },
                "aggs": { "by_form": { "terms": { "field": "form" } } }
            }),
        )
        .await
        .unwrap();
    assert_eq!(pf_resp["hits"]["total"]["value"], 2);
    let form_buckets = pf_resp["aggregations"]["by_form"]["buckets"]
        .as_array()
        .unwrap();
    assert_eq!(form_buckets.len(), 3);

    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn composite_and_date_math_distinguish_repeated_local_hours() {
    let (_dir, engine) = fixture().await;
    let actions = ["-04:00", "-05:00"]
        .into_iter()
        .map(|offset| BulkAction::Index {
            id: offset.to_owned(),
            source: json!({"label":"fall","day":format!("2024-11-03T01:20:00{offset}")}),
        })
        .collect();
    engine
        .get_index("items")
        .await
        .unwrap()
        .bulk(actions, RefreshPolicy::WaitFor)
        .await
        .unwrap();
    let histogram = json!({"field":"day","calendar_interval":"1h","time_zone":"America/New_York"});
    let body = json!({"size":0,"query":{"term":{"label":"fall"}},"aggs":{
        "hours":{"composite":{"sources":[{"h":{"date_histogram":histogram}}]}},
        "local":{"date_histogram":histogram},
        "second_hour":{"date_range":{"field":"day","time_zone":"America/New_York","ranges":[{
            "from":"2024-11-03T01:20:00-05:00||/h","to":"2024-11-03T01:20:00-05:00||/h+1h"
        }]}}
    }});
    let result = engine
        .search_es(IndexSelection::One("items"), body)
        .await
        .unwrap();
    let aggs = &result["aggregations"];
    let range = &aggs["second_hour"]["buckets"][0];
    assert_eq!(range["from"].as_f64(), Some(1_730_613_600_000.0));
    assert_eq!(range["doc_count"], 1);
    for (i, start) in [1_730_610_000_000_i64, 1_730_613_600_000]
        .into_iter()
        .enumerate()
    {
        assert_eq!(
            aggs["hours"]["buckets"][i],
            json!({"key":{"h":start},"doc_count":1})
        );
        assert_eq!(aggs["local"]["buckets"][i]["key"], start);
        assert_eq!(aggs["local"]["buckets"][i]["doc_count"], 1);
    }
    engine.shutdown().await.unwrap();
}
