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
                    "day":[day,day], "amount":amount, "visible":visible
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
