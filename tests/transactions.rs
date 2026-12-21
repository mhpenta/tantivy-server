use serde_json::json;
use tantivy_server::{
    config::{DataConfig, WriterConfig},
    engine::{
        index::{BulkAction, META_FILE_NAME},
        writer::RefreshPolicy,
        AliasOp, CreateIndexRequest, Engine,
    },
    error::AppError,
};
use tempfile::TempDir;

async fn fixture() -> (TempDir, Engine) {
    let dir = TempDir::new().unwrap();
    let engine = Engine::open(
        DataConfig {
            dir: dir.path().display().to_string(),
            ..Default::default()
        },
        WriterConfig {
            num_threads: 1,
            heap_mb: 32,
            commit_interval_ms: 60_000,
            ..Default::default()
        },
    )
    .unwrap();
    for name in ["one", "two"] {
        let properties = json!({
            "a": {"type": "long"},
            "b": {"type": "long"},
            "tag": {"type": "keyword", "doc_values": false},
            "date": {"type": "date"}
        });
        let request = CreateIndexRequest {
            mappings: Some(json!({"properties": properties})),
            ..Default::default()
        };
        engine.create_index(name, request).await.unwrap();
    }
    (dir, engine)
}

#[tokio::test]
async fn mutations_see_previous_actions_before_refresh() {
    use RefreshPolicy::{None as Buffered, WaitFor};
    let (_dir, e) = fixture().await;
    let idx = e.get_index("one").await.unwrap();
    let create = BulkAction::Create {
        id: "x".into(),
        source: json!({"a":1}),
    };
    let patch = |doc| BulkAction::Update {
        id: "x".into(),
        doc,
        upsert: false,
    };
    let r = idx
        .bulk(
            vec![
                create.clone(),
                create.clone(),
                patch(json!({"a":3})),
                patch(json!({"b":4})),
            ],
            WaitFor,
        )
        .await
        .unwrap();
    assert_eq!(
        r.iter().map(|i| i.status).collect::<Vec<_>>(),
        [201, 409, 200, 200]
    );
    assert_eq!(
        idx.get_document("x").await.unwrap(),
        Some(json!({"a":3,"b":4}))
    );
    assert!(idx.delete_document("x", Buffered).await.unwrap());
    assert!(idx
        .put_document("x", json!({"a":5}), true, Buffered)
        .await
        .unwrap());
    assert!(matches!(
        idx.put_document("x", json!({"a":6}), true, Buffered).await,
        Err(AppError::DocumentExists(..))
    ));
    assert_eq!(
        idx.get_document("x").await.unwrap(),
        Some(json!({"a":3,"b":4}))
    );
    idx.update_document("x", json!({"b":7}), false, WaitFor)
        .await
        .unwrap();
    assert_eq!(
        idx.get_document("x").await.unwrap(),
        Some(json!({"a":5,"b":7}))
    );
    e.shutdown().await;
}

#[tokio::test]
async fn concurrent_creates_have_one_winner_and_updates_compose() {
    let (_dir, e) = fixture().await;
    let idx = e.get_index("one").await.unwrap();
    let create = || idx.put_document("x", json!({}), true, RefreshPolicy::WaitFor);
    let (a, b) = tokio::join!(create(), create());
    assert!(matches!(
        (a, b),
        (Ok(true), Err(AppError::DocumentExists(..)))
            | (Err(AppError::DocumentExists(..)), Ok(true))
    ));
    let (a, b) = tokio::join!(
        idx.update_document("x", json!({"a":1}), false, RefreshPolicy::WaitFor),
        idx.update_document("x", json!({"b":2}), false, RefreshPolicy::WaitFor)
    );
    assert!(!a.unwrap() && !b.unwrap());
    assert_eq!(
        idx.get_document("x").await.unwrap(),
        Some(json!({"a":1,"b":2}))
    );
    e.shutdown().await;
}

#[tokio::test]
async fn failed_alias_batch_preserves_registry_and_disk() {
    let (dir, e) = fixture().await;
    let second = e.get_index("two").await.unwrap();
    std::fs::create_dir(second.dir.join(format!("{META_FILE_NAME}.tmp"))).unwrap();
    let ops = ["one", "two"].map(|name| AliasOp::Add {
        index: name.into(),
        alias: "bad".into(),
    });
    assert!(e.update_aliases(ops.into()).await.is_err());
    assert!(e.get_index("bad").await.is_err());
    for name in ["one", "two"] {
        let idx = e.get_index(name).await.unwrap();
        assert!(idx.aliases().await.is_empty());
        let meta = tantivy_server::engine::index::load_metadata(&dir.path().join(name)).unwrap();
        assert!(meta.aliases.is_empty());
    }
    e.shutdown().await;
}

#[tokio::test]
async fn alias_publish_failure_restores_an_already_renamed_file() {
    let (_dir, e) = fixture().await;
    let first = e.get_index("one").await.unwrap();
    let second = e.get_index("two").await.unwrap();
    let add = |index: &str, alias: &str| AliasOp::Add {
        index: index.into(),
        alias: alias.into(),
    };
    e.update_aliases(vec![add("one", "old")]).await.unwrap();
    let path = first.dir.join(META_FILE_NAME);
    let original = std::fs::read(&path).unwrap();

    // Both files can be staged, but the second rename must fail.
    let blocked = second.dir.join(META_FILE_NAME);
    let saved = second.dir.join("original.json");
    std::fs::rename(&blocked, &saved).unwrap();
    std::fs::create_dir(&blocked).unwrap();
    let result = e
        .update_aliases(vec![add("one", "new"), add("two", "new")])
        .await;
    std::fs::remove_dir(&blocked).unwrap();
    std::fs::rename(saved, blocked).unwrap();

    assert!(matches!(result, Err(AppError::Io(_))));
    assert_eq!(std::fs::read(path).unwrap(), original);
    assert_eq!(first.aliases().await, ["old"]);
    assert!(second.aliases().await.is_empty());
    assert!(e.get_index("new").await.is_err());
    assert_eq!(e.get_index("old").await.unwrap().name, "one");
    assert!(!second.dir.join(format!("{META_FILE_NAME}.tmp")).exists());
    e.shutdown().await;
}

#[test]
fn cancelled_first_page_releases_scroll_registration() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(async {
            let (_dir, e) = fixture().await;
            let (release, wait) = std::sync::mpsc::channel::<()>();
            let (ready, started) = tokio::sync::oneshot::channel();
            let worker = tokio::task::spawn_blocking(move || {
                ready.send(()).unwrap();
                let _ = wait.recv();
            });
            started.await.unwrap();
            let names = ["one".to_string()];
            let body = json!({"size":1});
            let mut first = Box::pin(e.search_es_with_scroll(&names, &body, Some("1m")));
            assert!(futures_util::poll!(&mut first).is_pending());
            assert_eq!(e.active_scroll_count(), 1);
            drop(first);
            assert_eq!(e.active_scroll_count(), 0);
            drop(release);
            worker.await.unwrap();
            e.shutdown().await;
        });
}

#[tokio::test]
async fn filter_reports_scoring_errors() {
    let (_dir, e) = fixture().await;
    let idx = e.get_index("one").await.unwrap();
    idx.put_document("x", json!({"b":0}), false, RefreshPolicy::WaitFor)
        .await
        .unwrap();
    let query = json!({"function_score":{"field_value_factor":{"field":"b","modifier":"log"}}});
    for def in [
        json!({"filter":query}),
        json!({"filter":query,"aggs":{"sum":{"sum":{"field":"b"}}}}),
    ] {
        let result = e
            .search_es(&["one".into()], &json!({"size":0,"aggs":{"bad":def}}))
            .await;
        assert!(
            matches!(result, Err(AppError::Invalid(ref msg)) if msg.contains("log")),
            "{result:?}"
        );
    }
    e.shutdown().await;
}

#[tokio::test]
async fn global_aggregations_merge_before_formatting_and_truncation() {
    let (_dir, e) = fixture().await;
    for (name, values) in [("one", vec![2, 2, 1]), ("two", vec![2, 10])] {
        let idx = e.get_index(name).await.unwrap();
        let actions = values
            .into_iter()
            .enumerate()
            .map(|(i, a)| BulkAction::Index {
                id: i.to_string(),
                source: json!({"a":a,"tag":a.to_string()}),
            })
            .collect();
        idx.bulk(actions, RefreshPolicy::WaitFor).await.unwrap();
    }
    let body = json!({"size":0,"aggs":{
        "mean":{"avg":{"field":"a"}},
        "n":{"cardinality":{"field":"a"}},
        "tags":{"cardinality":{"field":"tag"}},
        "winner":{"terms":{"field":"a","size":1,"min_doc_count":3}},
        "terms":{"terms":{"field":"a","order":{"_key":"desc"}},"aggs":{"s":{"sum":{"field":"a"}}}},
        "stored":{"terms":{"field":"tag","size":1,"min_doc_count":3},"aggs":{"s":{"sum":{"field":"a"}}}}
    }});
    let res = e
        .search_es(&["one".into(), "two".into()], &body)
        .await
        .unwrap();
    let a = &res["aggregations"];
    assert_eq!(a["mean"]["value"], 3.4);
    assert_eq!(a["n"]["value"], 3);
    assert_eq!(a["tags"]["value"], 3);
    assert_eq!(a["winner"]["buckets"], json!([{"key":2,"doc_count":3}]));
    assert_eq!(a["terms"]["buckets"][0]["key"], 10);
    assert_eq!(a["terms"]["buckets"][1]["s"]["value"], 6.0);
    assert_eq!(
        a["stored"]["buckets"],
        json!([{"key":"2","doc_count":3,"s":{"value":6.0}}])
    );
    e.shutdown().await;
}

#[tokio::test]
async fn buffered_query_deletes_respect_writer_order() {
    use RefreshPolicy::{None as Buffered, WaitFor};
    let (_dir, e) = fixture().await;
    let idx = e.get_index("one").await.unwrap();
    idx.put_document("x", json!({"a":1}), true, Buffered)
        .await
        .unwrap();
    assert!(idx
        .update_document("x", json!(123), false, Buffered)
        .await
        .is_err());
    assert_eq!(
        idx.delete_by_query(&json!({"term":{"a":1}}), Buffered)
            .await
            .unwrap(),
        1
    );
    assert!(idx
        .put_document("x", json!({"a":2}), true, WaitFor)
        .await
        .unwrap());
    assert_eq!(idx.count(None).await.unwrap(), 1);
    assert_eq!(idx.get_document("x").await.unwrap(), Some(json!({"a":2})));
    assert!(idx.delete_document("x", WaitFor).await.unwrap());
    assert!(idx
        .put_document("x", json!({"b":3}), true, WaitFor)
        .await
        .unwrap());
    e.shutdown().await;
}

#[tokio::test]
async fn global_date_buckets_and_sorted_top_hits_use_all_shards() {
    let (_dir, e) = fixture().await;
    for (name, day, n) in [("one", "2024-01-01", 1), ("two", "2024-01-03", 2)] {
        let idx = e.get_index(name).await.unwrap();
        idx.put_document(
            "doc",
            json!({"a":n,"date":day}),
            false,
            RefreshPolicy::WaitFor,
        )
        .await
        .unwrap();
    }
    let body = json!({"size":0,"aggs":{
        "days":{"date_histogram":{"field":"date","calendar_interval":"day"}},
        "range":{"date_range":{"field":"date","ranges":[{"from":"2024-01-01"}]},
                 "aggs":{"mean":{"avg":{"field":"a"}}}},
        "page":{"top_hits":{"sort":[{"a":"desc"}],"from":1,"size":1}}
    }});
    let res = e
        .search_es(&["one".into(), "two".into()], &body)
        .await
        .unwrap();
    let aggs = &res["aggregations"];
    let days = aggs["days"]["buckets"].as_array().unwrap();
    assert_eq!(days.len(), 3);
    assert_eq!(days[1]["doc_count"], 0);
    assert_eq!(aggs["range"]["buckets"][0]["mean"]["value"], 1.5);
    assert_eq!(aggs["page"]["hits"]["total"]["value"], 2);
    assert_eq!(aggs["page"]["hits"]["hits"][0]["_index"], "one");
    e.shutdown().await;
}

#[tokio::test]
async fn aggregation_routing_is_independent_of_mapping_order() {
    let (_dir, e) = fixture().await;
    let req = CreateIndexRequest {
        mappings: Some(
            json!({"properties":{"a":{"type":"long","doc_values":false},"b":{"type":"keyword"}}}),
        ),
        ..Default::default()
    };
    e.create_index("other", req).await.unwrap();
    for (name, n) in [("one", 2), ("other", 4)] {
        let idx = e.get_index(name).await.unwrap();
        idx.put_document("doc", json!({"a":n}), false, RefreshPolicy::WaitFor)
            .await
            .unwrap();
    }
    for names in [
        ["one".into(), "other".into()],
        ["other".into(), "one".into()],
    ] {
        let body = json!({"size":0,"aggs":{"avg":{"avg":{"field":"a"}}}});
        let res = e.search_es(&names, &body).await.unwrap();
        assert_eq!(res["aggregations"]["avg"]["value"], 3.0);
        let bad = json!({"size":0,"aggs":{"terms":{"terms":{"field":"b"}}}});
        assert!(matches!(
            e.search_es(&names, &bad).await,
            Err(AppError::Invalid(_))
        ));
    }
    e.shutdown().await;
}
