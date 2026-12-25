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
            dir: dir.path().to_path_buf(),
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
            "date": {"type": "date"},
            "team": {"type":"keyword"}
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
fn scroll_planning_waits_for_the_blocking_pool_and_releases_failed_reservations() {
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

            let mut cleared = Box::pin(e.search_es_with_scroll(&names, &body, Some("1m")));
            assert!(futures_util::poll!(&mut cleared).is_pending());
            assert_eq!(e.clear_scroll(&[], true).unwrap(), 1);

            // Even a query rejected by the compiler must yield to the runtime
            // while the only blocking worker is occupied.
            let invalid = json!({"query": {"unknown_clause": {}}});
            let mut bad = Box::pin(e.search_es_with_scroll(&names, &invalid, Some("1m")));
            assert!(futures_util::poll!(&mut bad).is_pending());
            assert_eq!(e.active_scroll_count(), 1);
            drop(release);
            worker.await.unwrap();
            assert!(matches!(cleared.await, Err(AppError::ScrollNotFound)));
            assert!(
                matches!(bad.await, Err(AppError::Invalid(msg)) if msg.contains("unknown_clause"))
            );
            assert_eq!(e.active_scroll_count(), 0);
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
async fn scored_deletes_see_pending_writes_and_preserve_later_replacements() {
    use RefreshPolicy::{None as Buffered, WaitFor};
    let (_dir, e) = fixture().await;
    let idx = e.get_index("one").await.unwrap();
    idx.put_document("keep", json!({"a":1}), true, Buffered)
        .await
        .unwrap();
    idx.put_document("replace", json!({"a":3}), true, Buffered)
        .await
        .unwrap();
    let query = json!({"function_score":{
        "field_value_factor":{"field":"a"}, "boost_mode":"replace", "min_score":2
    }});
    assert_eq!(idx.delete_by_query(&query, Buffered).await.unwrap(), 1);
    assert!(idx
        .put_document("replace", json!({"a":5}), true, WaitFor)
        .await
        .unwrap());
    assert_eq!(idx.count(None).await.unwrap(), 2);
    assert_eq!(
        idx.get_document("replace").await.unwrap(),
        Some(json!({"a":5}))
    );
    assert_eq!(
        idx.get_document("keep").await.unwrap(),
        Some(json!({"a":1}))
    );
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

async fn populate_teams(e: &Engine) {
    for (name, id, rank) in [("one", "x", 1), ("two", "x", 3), ("two", "y", 2)] {
        e.get_index(name)
            .await
            .unwrap()
            .put_document(
                id,
                json!({"a":9,"b":rank,"team":"red"}),
                true,
                RefreshPolicy::WaitFor,
            )
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn boundary_collapse_merges_all_members_before_paging() {
    let (_dir, e) = fixture().await;
    populate_teams(&e).await;
    let q = json!({
        "size":1, "sort":[{"b":"asc"}],
        "collapse":{"field":"team","inner_hits":{"name":"members","from":1,"size":1,"sort":[{"b":"desc"}]}}
    });
    let r = e
        .search_es(&["one".into(), "two".into()], &q)
        .await
        .unwrap();
    let head = &r["hits"]["hits"][0];
    assert_eq!(head["_index"], "one");
    let members = &head["inner_hits"]["members"]["hits"];
    assert_eq!(members["total"]["value"], 3);
    assert_eq!(members["hits"][0]["_id"], "y");
    e.shutdown().await;
}

#[tokio::test]
async fn boundary_cursor_preserves_ties_including_duplicate_ids_across_indexes() {
    let (_dir, e) = fixture().await;
    populate_teams(&e).await;
    let mut q = json!({"size":1, "sort":[{"a":"desc"}]});
    let mut ids = Vec::new();
    for names in [
        ["two", "one"],
        ["one", "two"],
        ["two", "one"],
        ["one", "two"],
    ] {
        let r = e.search_es(&names.map(String::from), &q).await.unwrap();
        let Some(hit) = r["hits"]["hits"].get(0) else {
            break;
        };
        ids.push((hit["_index"].clone(), hit["_id"].clone()));
        q["search_after"] = hit["sort"].clone();
    }
    assert_eq!(
        ids,
        vec![
            (json!("one"), json!("x")),
            (json!("two"), json!("x")),
            (json!("two"), json!("y"))
        ]
    );
    e.shutdown().await;
}

#[tokio::test]
async fn boundary_numeric_sort_and_cursor_agree_across_index_mappings() {
    let (_dir, e) = fixture().await;
    e.create_index(
        "dec",
        CreateIndexRequest {
            mappings: Some(json!({"properties":{"a":{"type":"double"}}})),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    for (name, id, value) in [
        ("one", "a", json!(9)),
        ("dec", "b", json!(1.25)),
        ("one", "c", json!(1)),
        ("one", "d", json!(9007199254740993i64)),
        ("dec", "e", json!(9007199254740992.0)),
    ] {
        e.get_index(name)
            .await
            .unwrap()
            .put_document(id, json!({"a":value}), true, RefreshPolicy::WaitFor)
            .await
            .unwrap();
    }
    for names in [["one", "dec"], ["dec", "one"]] {
        let names = names.map(String::from);
        let mut q = json!({"size":1,"sort":[{"a":"asc"}]});
        for expected in ["c", "b", "a", "e", "d"] {
            let r = e.search_es(&names, &q).await.unwrap();
            let hit = &r["hits"]["hits"][0];
            assert_eq!(hit["_id"], expected, "{r}");
            q["search_after"] = hit["sort"].clone();
        }
    }
    e.shutdown().await;
}

#[tokio::test]
async fn incompatible_sorts_fail_for_search_scroll_and_top_hits() {
    let (_dir, e) = fixture().await;
    e.create_index(
        "other",
        CreateIndexRequest {
            mappings: Some(json!({"properties":{"a":{"type":"keyword"}}})),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let names = ["one".into(), "other".into()];
    let sorted = json!({"sort":[{"a":"asc"}]});
    let top_hits = json!({"size":0,"aggs":{"page":{"top_hits":sorted}}});
    for (body, scroll) in [(&sorted, None), (&sorted, Some("1m")), (&top_hits, None)] {
        let error = e
            .search_es_with_scroll(&names, body, scroll)
            .await
            .unwrap_err();
        assert!(
            matches!(error,AppError::Invalid(ref message) if message.contains("incompatible sort")),
            "{error}"
        );
    }
    assert_eq!(e.active_scroll_count(), 0);
    e.shutdown().await;
}

#[tokio::test]
async fn cursor_uses_the_insertion_point_when_an_id_is_absent_from_a_segment() {
    let (_dir, e) = fixture().await;
    for (name, ids) in [("one", ["c", "a", "e"]), ("two", ["d", "b", "f"])] {
        let actions = ids
            .into_iter()
            .map(|id| BulkAction::Index {
                id: id.into(),
                source: json!({"a":1,"team":"red"}),
            })
            .collect();
        e.get_index(name)
            .await
            .unwrap()
            .bulk(actions, RefreshPolicy::WaitFor)
            .await
            .unwrap();
    }
    let names = ["two".to_owned(), "one".to_owned()];
    for sort in [
        json!(["a"]),
        json!(["a", "_id"]),
        json!([{"_score":"desc"}]),
    ] {
        let mut q = json!({"size":1,"sort":sort});
        for id in ["a", "b", "c", "d", "e", "f"] {
            let page = e.search_es(&names, &q).await.unwrap();
            let hit = &page["hits"]["hits"][0];
            assert_eq!(hit["_id"], id, "{page}");
            assert_eq!(hit["sort"].as_array().unwrap().len(), 3);
            q["search_after"] = hit["sort"].clone();
        }
        let last = e.search_es(&names, &q).await.unwrap();
        assert_eq!(last["hits"]["hits"], json!([]));
    }
    let r = e
        .search_es(
            &names,
            &json!({"sort":["a"],"collapse":{"field":"team","inner_hits":{"name":"all","size":6}}}),
        )
        .await
        .unwrap();
    let hit = &r["hits"]["hits"][0];
    assert_eq!(hit["sort"], json!([1, "a", "one"]));
    assert_eq!(hit["inner_hits"]["all"]["hits"]["total"]["value"], 6);
    let r = e
        .search_es(&names[..1], &json!({"sort":["a"]}))
        .await
        .unwrap();
    assert_eq!(r["hits"]["hits"][0]["sort"], json!([1]));
    let old = e
        .search_es(&names, &json!({"sort":["a"],"search_after":[1]}))
        .await;
    assert!(matches!(old, Err(AppError::Invalid(_))));
    e.shutdown().await;
}
