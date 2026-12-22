use serde_json::{json, Value};
use tantivy_server::{
    config::{DataConfig, WriterConfig},
    engine::{index::BulkAction, writer::RefreshPolicy, CreateIndexRequest, Engine},
};
use tempfile::TempDir;

async fn fixture() -> (TempDir, Engine) {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(
        DataConfig {
            dir: dir.path().to_string_lossy().into_owned(),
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
    let mut response = engine.search_es(&["items".into()], &body).await.unwrap();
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
    engine.shutdown().await;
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
    engine.shutdown().await;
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
    engine.shutdown().await;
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
    engine.shutdown().await;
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
    engine.shutdown().await;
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
    engine.shutdown().await;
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
    engine.shutdown().await;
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
            .search_es(&["items".into()], &body)
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), expected, "{definition}");
    }
    engine.shutdown().await;
}
