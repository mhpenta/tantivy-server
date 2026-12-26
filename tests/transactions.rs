use serde_json::json;
use tantivy_server::{
    config::{DataConfig, WriterConfig},
    engine::{
        AliasOp, BulkAction, CreateIndexRequest, Engine, FlushPolicy, ForceMergeOptions,
        IndexSelection, Query, RefreshPolicy, ScrollSelection, SearchRequest, SourceFilter,
        TotalHits, TrackTotalHits, WriteOutcome,
    },
    error::{AppError, Result},
};
use tempfile::TempDir;

const META_FILE_NAME: &str = "tantivy_server_meta.json";

fn open_engine(dir: &TempDir) -> Engine {
    Engine::open(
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
    .unwrap()
}

async fn fixture() -> (TempDir, Engine) {
    let dir = TempDir::new().unwrap();
    let engine = open_engine(&dir);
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
async fn typed_and_json_search_reject_zero_timeouts_before_resolution() -> Result<()> {
    let dir = TempDir::new()?;
    let engine = open_engine(&dir);
    let request = SearchRequest::default().with_timeout(std::time::Duration::ZERO);
    let error = engine
        .search(IndexSelection::All, request)
        .await
        .unwrap_err();
    assert!(matches!(&error, AppError::Invalid(message) if message == "timeout must be positive"));
    for zero in [json!(0), json!("0ms"), json!("0s")] {
        let parsed = SearchRequest::from_body(json!({"timeout": zero})).unwrap_err();
        assert_eq!(parsed.to_string(), error.to_string());
    }
    let valid = SearchRequest::from_body(json!({"timeout":"1s"}))?;
    engine.search(IndexSelection::All, valid).await?;
    engine.shutdown().await
}

#[tokio::test]
async fn phrase_prefix_expansion_is_shared_by_search_count_and_delete() -> Result<()> {
    let dir = TempDir::new()?;
    let engine = open_engine(&dir);
    for (name, query) in [
        (
            "single",
            json!({"match_phrase_prefix":{"body":{"query":"ap","max_expansions":1}}}),
        ),
        (
            "phrase",
            json!({"match_phrase_prefix":{"body":{"query":"new ap","max_expansions":1}}}),
        ),
        (
            "multi",
            json!({"multi_match":{"type":"phrase_prefix","query":"new ap","fields":["body"],"max_expansions":1}}),
        ),
    ] {
        let request = CreateIndexRequest {
            mappings: Some(json!({"properties":{"body":{"type":"text"}}})),
            ..Default::default()
        };
        engine.create_index(name, request).await?;
        let index = engine.get_index(name).await?;
        // Commit separately, with the lexicographically first expansion in the second segment.
        for id in ["apricot", "apple"] {
            index
                .put_document(
                    id,
                    json!({"body":format!("new {id}")}),
                    RefreshPolicy::WaitFor,
                )
                .await?;
        }
        assert_eq!(index.info().await.segment_count, 2);
        for body in [
            json!({"query":query}),
            json!({"query":query,"sort":["_id"]}),
        ] {
            let response = engine.search_es(IndexSelection::One(name), body).await?;
            let hits = response["hits"]["hits"].as_array().unwrap();
            assert_eq!(hits.len(), 1, "{name}");
            assert_eq!(hits[0]["_id"], "apple");
        }
        assert_eq!(index.count(Some(Query::raw(query.clone()))).await?, 1);
        assert_eq!(
            index
                .delete_by_query(Query::raw(query), RefreshPolicy::WaitFor)
                .await?,
            1
        );
        assert!(index.get_document("apple").await?.is_none());
        assert!(index.get_document("apricot").await?.is_some());
    }
    engine.shutdown().await
}

#[tokio::test]
async fn owned_queries_work_across_indexes_and_for_targeted_deletes() -> Result<()> {
    let (_dir, engine) = fixture().await;
    let one = engine.get_index("one").await?;
    let two = engine.get_index("two").await?;
    for index in [&one, &two] {
        index
            .put_document("match", json!({"a":1}), RefreshPolicy::None)
            .await?;
        index
            .put_document("keep", json!({"a":2}), RefreshPolicy::WaitFor)
            .await?;
    }
    let query = || Query::term("a", 1);
    let both = engine.count(IndexSelection::All, Some(query())).await?;
    assert_eq!(both.count, 2);
    assert_eq!(both.targets, 2);
    assert_eq!(
        engine
            .count(IndexSelection::One("one"), Some(query()))
            .await?
            .count,
        1
    );
    let deleted = engine
        .delete_by_query("one", query(), RefreshPolicy::WaitFor)
        .await?;
    assert_eq!(deleted.deleted, 1);
    assert_eq!(one.count(Some(query())).await?, 0);
    assert_eq!(two.count(Some(query())).await?, 1);
    assert_eq!(engine.count(IndexSelection::All, None).await?.count, 3);
    engine.shutdown().await
}

#[tokio::test]
async fn only_explicit_all_selects_every_index_and_aliases_expand_once() -> Result<()> {
    let dir = TempDir::new()?;
    let engine = open_engine(&dir);
    assert!(!engine.index_exists(IndexSelection::All).await);
    assert!(!engine.index_exists(IndexSelection::Names(&[])).await);
    for name in ["one", "two", "three"] {
        engine.create_index(name, Default::default()).await?;
    }
    engine
        .update_aliases(
            ["one", "two"]
                .map(|index| AliasOp::Add {
                    index: index.into(),
                    alias: "pair".into(),
                })
                .into(),
        )
        .await?;
    let names = ["pair".into(), "two".into(), "one".into()];
    for selection in [IndexSelection::One("pair"), IndexSelection::Names(&names)] {
        assert_eq!(engine.resolve_index_names(selection).await?, ["one", "two"]);
        assert_eq!(
            engine
                .search(selection, SearchRequest::default())
                .await?
                .targets,
            2
        );
    }
    assert_eq!(engine.count(IndexSelection::All, None).await?.targets, 3);
    assert!(matches!(
        engine.refresh(IndexSelection::Names(&[])).await,
        Err(AppError::Invalid(_))
    ));
    assert!(engine
        .get_aliases(IndexSelection::All, Some(&[]))
        .await
        .is_err());
    for name in ["*", "_all"] {
        assert!(engine
            .resolve_index_names(IndexSelection::One(name))
            .await
            .is_err());
    }
    engine.shutdown().await
}

#[tokio::test]
async fn force_merge_flushes_by_default_and_respects_committed_only() -> Result<()> {
    let (_dir, engine) = fixture().await;
    let selection = IndexSelection::One("one");
    let idx = engine.get_index("one").await?;
    idx.put_document("buffered", json!({"a":1}), RefreshPolicy::None)
        .await?;
    let committed = ForceMergeOptions {
        flush: FlushPolicy::CommittedOnly,
        ..Default::default()
    };
    engine.force_merge(selection, committed).await?;
    assert_eq!(engine.count(selection, None).await?.count, 0);
    engine
        .force_merge(selection, ForceMergeOptions::default())
        .await?;
    assert_eq!(engine.count(selection, None).await?.count, 1);
    engine.shutdown().await
}

#[tokio::test]
async fn shutdown_reports_a_failed_commit_and_still_commits_other_indexes() -> Result<()> {
    let (dir, engine) = fixture().await;
    for name in ["one", "two"] {
        engine
            .get_index(name)
            .await?
            .create_document("x", json!({"a":1}), RefreshPolicy::None)
            .await?;
    }

    // The first writer cannot publish its final commit. The second must still stop.
    let first = dir.path().join("one");
    let offline = dir.path().join("offline");
    std::fs::rename(&first, &offline)?;
    let result = engine.shutdown().await;
    std::fs::rename(&offline, &first)?;
    let error = result.unwrap_err();
    assert!(matches!(&error, AppError::IndexShutdown { index, .. } if index == "one"));
    assert!(std::error::Error::source(&error).is_some());
    assert!(!engine.get_index("two").await?.is_open().await);

    let reopened = open_engine(&dir);
    assert_eq!(
        reopened.get_index("two").await?.get_document("x").await?,
        Some(json!({"a":1}))
    );
    reopened.shutdown().await
}

#[tokio::test]
async fn typed_search_defaults_match_an_empty_body() -> Result<()> {
    let (_dir, engine) = fixture().await;
    let names = ["one".to_owned()];
    let index = engine.get_index(&names[0]).await?;
    for i in 0..12 {
        index
            .create_document(&i.to_string(), json!({"a": i}), RefreshPolicy::None)
            .await?;
    }
    index.flush().await?;
    for request in [
        SearchRequest::default(),
        SearchRequest::from_body(json!({}))?,
    ] {
        assert_eq!(request.size(), 10);
        assert_eq!(request.offset(), 0);
        assert_eq!(request.track_total_hits(), TrackTotalHits::Enabled(true));
        assert!(matches!(request.source_filter(), SourceFilter::All));
        let response = engine
            .search(IndexSelection::Names(&names), request)
            .await?;
        assert_eq!(response.hits.len(), 10);
        assert_eq!(response.total, Some(TotalHits::Exact(12)));
        let hit = response.hits.into_iter().next().unwrap().into_es_json();
        assert!(hit["_source"]["a"].is_number());
    }
    let error = engine
        .search(IndexSelection::One("missing"), SearchRequest::default())
        .await
        .unwrap_err();
    let info = error.status_and_type();
    assert_eq!(info.status, http::StatusCode::NOT_FOUND);
    assert_eq!(info.kind, "index_not_found_exception");
    assert_eq!(info.index, Some("missing"));
    assert!(!info.internal);
    engine.shutdown().await
}

#[tokio::test]
async fn document_helpers_report_the_actual_write_outcome() -> Result<()> {
    use RefreshPolicy::WaitFor;
    use WriteOutcome::{Created, Deleted, Missing, Updated};

    let (_dir, engine) = fixture().await;
    let index = engine.get_index("one").await?;
    assert_eq!(
        index
            .put_document("x", json!({"a":1,"tag":"old"}), WaitFor)
            .await?,
        Created
    );
    assert!(matches!(
        index.create_document("x", json!({"a":9}), WaitFor).await,
        Err(AppError::DocumentExists(..))
    ));
    assert_eq!(
        index.put_document("x", json!({"a":2}), WaitFor).await?,
        Updated
    );
    assert_eq!(
        index.upsert_document("x", json!({"b":3}), WaitFor).await?,
        Updated
    );
    assert_eq!(index.get_document("x").await?, Some(json!({"a":2,"b":3})));
    assert_eq!(index.delete_document("x", WaitFor).await?, Deleted);
    assert_eq!(index.delete_document("x", WaitFor).await?, Missing);
    assert!(matches!(
        index.update_document("x", json!({"a":4}), WaitFor).await,
        Err(AppError::DocumentNotFound(..))
    ));
    assert_eq!(
        index.upsert_document("x", json!({"a":4}), WaitFor).await?,
        Created
    );
    assert_eq!(index.get_document("x").await?, Some(json!({"a":4})));
    engine.shutdown().await
}

#[tokio::test]
async fn disk_usage_flushes_pending_writes_only_when_requested() -> Result<()> {
    let (_dir, engine) = fixture().await;
    let index = engine.get_index("one").await?;
    index
        .create_document("x", json!({"a":1}), RefreshPolicy::None)
        .await?;
    let names = ["one".into()];
    let before = engine
        .disk_usage(IndexSelection::Names(&names), FlushPolicy::CommittedOnly)
        .await?;
    assert_eq!(before["one"].num_docs, 0);
    let after = engine
        .disk_usage(IndexSelection::Names(&names), FlushPolicy::FlushPending)
        .await?;
    assert_eq!(after["one"].num_docs, 1);
    assert_eq!(index.get_document("x").await?, Some(json!({"a":1})));
    engine.shutdown().await
}

#[tokio::test]
async fn bulk_multi_keeps_flat_library_results_in_request_order() -> Result<()> {
    let (_dir, engine) = fixture().await;
    let create = || BulkAction::Create {
        id: "x".into(),
        source: json!({"a": 1}),
    };
    let items = engine
        .bulk_multi(
            vec![
                ("two".into(), vec![create()]),
                ("one".into(), vec![BulkAction::Delete { id: "x".into() }]),
                ("two".into(), vec![create()]),
            ],
            RefreshPolicy::WaitFor,
        )
        .await?;
    assert_eq!(
        serde_json::to_value(items).unwrap(),
        json!([
            {"index":"two","id":"x","action":"create","status":201,"result":"created"},
            {"index":"one","id":"x","action":"delete","status":404,"result":"not_found"},
            {"index":"two","id":"x","action":"create","status":409,"error":{
                "type":"version_conflict_engine_exception","reason":"document already exists"
            }}
        ])
    );
    engine.shutdown().await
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
    assert_eq!(
        idx.delete_document("x", Buffered).await.unwrap(),
        WriteOutcome::Deleted
    );
    assert_eq!(
        idx.create_document("x", json!({"a":5}), Buffered)
            .await
            .unwrap(),
        WriteOutcome::Created
    );
    assert!(matches!(
        idx.create_document("x", json!({"a":6}), Buffered).await,
        Err(AppError::DocumentExists(..))
    ));
    assert_eq!(
        idx.get_document("x").await.unwrap(),
        Some(json!({"a":3,"b":4}))
    );
    idx.update_document("x", json!({"b":7}), WaitFor)
        .await
        .unwrap();
    assert_eq!(
        idx.get_document("x").await.unwrap(),
        Some(json!({"a":5,"b":7}))
    );
    e.shutdown().await.unwrap();
}

#[tokio::test]
async fn concurrent_creates_have_one_winner_and_updates_compose() {
    let (_dir, e) = fixture().await;
    let idx = e.get_index("one").await.unwrap();
    let create = || idx.create_document("x", json!({}), RefreshPolicy::WaitFor);
    let (a, b) = tokio::join!(create(), create());
    assert!(matches!(
        (a, b),
        (Ok(WriteOutcome::Created), Err(AppError::DocumentExists(..)))
            | (Err(AppError::DocumentExists(..)), Ok(WriteOutcome::Created))
    ));
    let (a, b) = tokio::join!(
        idx.update_document("x", json!({"a":1}), RefreshPolicy::WaitFor),
        idx.update_document("x", json!({"b":2}), RefreshPolicy::WaitFor)
    );
    assert_eq!(a.unwrap(), WriteOutcome::Updated);
    assert_eq!(b.unwrap(), WriteOutcome::Updated);
    assert_eq!(
        idx.get_document("x").await.unwrap(),
        Some(json!({"a":1,"b":2}))
    );
    e.shutdown().await.unwrap();
}

#[tokio::test]
async fn alias_changes_agree_with_routing_before_and_after_restart() -> Result<()> {
    async fn check_aliases(engine: &Engine) -> Result<()> {
        assert_eq!(engine.get_index("one").await?.aliases().await, ["after"]);
        assert_eq!(engine.get_index("after").await?.name(), "one");
        assert!(matches!(
            engine.get_index("before").await,
            Err(AppError::IndexNotFound(_))
        ));
        assert_eq!(
            engine
                .resolve_index_names(IndexSelection::One("after"))
                .await?,
            ["one"]
        );
        Ok(())
    }

    let (dir, engine) = fixture().await;
    let add = |alias: &str| AliasOp::Add {
        index: "one".into(),
        alias: alias.into(),
    };
    engine.update_aliases(vec![add("before")]).await?;
    let handle = engine.get_index("before").await?;
    engine
        .update_aliases(vec![
            AliasOp::Remove {
                index: "one".into(),
                alias: "before".into(),
            },
            add("after"),
        ])
        .await?;
    assert_eq!(handle.aliases().await, ["after"]);
    check_aliases(&engine).await?;
    engine.shutdown().await?;
    let reopened = open_engine(&dir);
    check_aliases(&reopened).await?;
    reopened.shutdown().await
}

#[tokio::test]
async fn an_index_cannot_be_its_own_alias() {
    let (dir, engine) = fixture().await;
    let request = CreateIndexRequest {
        aliases: Some([("three".into(), json!({}))].into_iter().collect()),
        ..Default::default()
    };
    assert!(matches!(
        engine.create_index("three", request).await,
        Err(AppError::Invalid(_))
    ));
    assert!(matches!(
        engine.get_index("three").await,
        Err(AppError::IndexNotFound(_))
    ));
    assert!(!dir.path().join("three").exists());
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn failed_alias_batch_preserves_registry_and_disk() {
    let (dir, e) = fixture().await;
    std::fs::create_dir(dir.path().join("two").join(format!("{META_FILE_NAME}.tmp"))).unwrap();
    let ops = ["one", "two"].map(|name| AliasOp::Add {
        index: name.into(),
        alias: "bad".into(),
    });
    assert!(e.update_aliases(ops.into()).await.is_err());
    assert!(e.get_index("bad").await.is_err());
    for name in ["one", "two"] {
        let idx = e.get_index(name).await.unwrap();
        assert!(idx.aliases().await.is_empty());
        let meta: serde_json::Value = serde_json::from_slice(
            &std::fs::read(dir.path().join(name).join(META_FILE_NAME)).unwrap(),
        )
        .unwrap();
        assert_eq!(meta["aliases"], json!([]));
    }
    e.shutdown().await.unwrap();
}

#[tokio::test]
async fn alias_publish_failure_restores_an_already_renamed_file() {
    let (dir, e) = fixture().await;
    let first = e.get_index("one").await.unwrap();
    let second = e.get_index("two").await.unwrap();
    let second_dir = dir.path().join("two");
    let add = |index: &str, alias: &str| AliasOp::Add {
        index: index.into(),
        alias: alias.into(),
    };
    e.update_aliases(vec![add("one", "old")]).await.unwrap();
    let path = dir.path().join("one").join(META_FILE_NAME);
    let original = std::fs::read(&path).unwrap();

    // Both files can be staged, but the second rename must fail.
    let blocked = second_dir.join(META_FILE_NAME);
    let saved = second_dir.join("original.json");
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
    assert_eq!(e.get_index("old").await.unwrap().name(), "one");
    assert!(!second_dir.join(format!("{META_FILE_NAME}.tmp")).exists());
    e.shutdown().await.unwrap();
}

#[tokio::test]
async fn clear_scroll_distinguishes_selected_ids_from_all() -> Result<()> {
    let (_dir, engine) = fixture().await;
    let mut ids = Vec::new();
    for _ in 0..2 {
        let request = SearchRequest::default().with_scroll(std::time::Duration::from_secs(60));
        let page = engine.search(IndexSelection::One("one"), request).await?;
        ids.push(page.scroll_id.unwrap());
    }

    let first = ScrollSelection::Ids(&ids[..1]);
    assert_eq!(engine.clear_scroll(first)?, 1);
    assert!(matches!(
        engine.clear_scroll(first),
        Err(AppError::ScrollNotFound)
    ));
    assert!(matches!(
        engine.clear_scroll(ScrollSelection::Ids(&[])),
        Err(AppError::ScrollNotFound)
    ));
    engine.scroll_page(&ids[1], None).await?;
    assert_eq!(engine.clear_scroll(ScrollSelection::All)?, 1);
    assert_eq!(engine.clear_scroll(ScrollSelection::All)?, 0);
    engine.shutdown().await
}

#[test]
fn cancelled_scroll_continuation_leaves_the_next_page_available() -> Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?
        .block_on(async {
            let (_dir, engine) = fixture().await;
            let index = engine.get_index("one").await?;
            for id in ["a", "b", "c"] {
                index
                    .put_document(id, json!({}), RefreshPolicy::None)
                    .await?;
            }
            index.flush().await?;
            let first = engine
                .search_es_with_scroll(
                    IndexSelection::One("one"),
                    json!({"sort":["_id"],"size":1}),
                    Some("1m"),
                )
                .await?;
            assert_eq!(first["hits"]["hits"][0]["_id"], "a");
            let id = first["_scroll_id"].as_str().unwrap();

            // Queue page two behind the only blocking worker, then cancel it.
            let (release, wait) = std::sync::mpsc::channel::<()>();
            let (ready, started) = tokio::sync::oneshot::channel();
            let worker = tokio::task::spawn_blocking(move || {
                ready.send(()).unwrap();
                let _ = wait.recv();
            });
            started.await.unwrap();
            let mut cancelled = Box::pin(engine.scroll_page(id, None));
            assert!(futures_util::poll!(&mut cancelled).is_pending());
            drop(cancelled);
            drop(release);
            worker.await?;

            for expected in ["b", "c"] {
                let page = engine.scroll_page(id, None).await?;
                assert_eq!(page.hits[0].id, expected);
            }
            engine.shutdown().await
        })
}

#[tokio::test]
async fn every_scroll_page_respects_the_search_total_hits_policy() -> Result<()> {
    let (_dir, engine) = fixture().await;
    let index = engine.get_index("one").await?;
    for id in ["a", "b"] {
        index
            .put_document(id, json!({}), RefreshPolicy::None)
            .await?;
    }
    index.flush().await?;
    let selection = IndexSelection::One("one");
    for tracking in [json!(false), json!(0), json!(1), json!(2), json!(true)] {
        let body = json!({"size":1,"track_total_hits":tracking});
        let search = engine.search_es(selection, body.clone()).await?;
        let expected = search["hits"].get("total");
        let first = engine
            .search_es_with_scroll(selection, body, Some("1m"))
            .await?;
        assert_eq!(first["hits"].get("total"), expected);
        let id = first["_scroll_id"].as_str().unwrap();
        for _ in 0..2 {
            let next = engine.continue_scroll(id, None).await?;
            assert_eq!(next["hits"].get("total"), expected);
        }
    }
    engine.shutdown().await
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
            let mut first = Box::pin(e.search_es_with_scroll(
                IndexSelection::Names(&names),
                body.clone(),
                Some("1m"),
            ));
            assert!(futures_util::poll!(&mut first).is_pending());
            assert_eq!(e.active_scroll_count(), 1);
            drop(first);
            assert_eq!(e.active_scroll_count(), 0);

            let mut cleared =
                Box::pin(e.search_es_with_scroll(IndexSelection::Names(&names), body, Some("1m")));
            assert!(futures_util::poll!(&mut cleared).is_pending());
            assert_eq!(e.clear_scroll(ScrollSelection::All).unwrap(), 1);

            // Even a query rejected by the compiler must yield to the runtime
            // while the only blocking worker is occupied.
            let invalid = json!({"query": {"unknown_clause": {}}});
            let mut bad = Box::pin(e.search_es_with_scroll(
                IndexSelection::Names(&names),
                invalid,
                Some("1m"),
            ));
            assert!(futures_util::poll!(&mut bad).is_pending());
            assert_eq!(e.active_scroll_count(), 1);
            drop(release);
            worker.await.unwrap();
            assert!(matches!(cleared.await, Err(AppError::ScrollNotFound)));
            assert!(
                matches!(bad.await, Err(AppError::Invalid(msg)) if msg.contains("unknown_clause"))
            );
            assert_eq!(e.active_scroll_count(), 0);
            e.shutdown().await.unwrap();
        });
}

#[tokio::test]
async fn filter_reports_scoring_errors() {
    let (_dir, e) = fixture().await;
    let idx = e.get_index("one").await.unwrap();
    idx.put_document("x", json!({"b":0}), RefreshPolicy::WaitFor)
        .await
        .unwrap();
    let query = json!({"function_score":{"field_value_factor":{"field":"b","modifier":"log"}}});
    for def in [
        json!({"filter":query}),
        json!({"filter":query,"aggs":{"sum":{"sum":{"field":"b"}}}}),
    ] {
        let result = e
            .search_es(
                IndexSelection::One("one"),
                json!({"size":0,"aggs":{"bad":def}}),
            )
            .await;
        assert!(
            matches!(result, Err(AppError::Invalid(ref msg)) if msg.contains("log")),
            "{result:?}"
        );
    }
    e.shutdown().await.unwrap();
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
        .search_es(IndexSelection::Names(&["one".into(), "two".into()]), body)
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
    e.shutdown().await.unwrap();
}

#[tokio::test]
async fn buffered_query_deletes_respect_writer_order() {
    use RefreshPolicy::{None as Buffered, WaitFor};
    let (_dir, e) = fixture().await;
    let idx = e.get_index("one").await.unwrap();
    idx.create_document("x", json!({"a":1}), Buffered)
        .await
        .unwrap();
    assert!(idx
        .update_document("x", json!(123), Buffered)
        .await
        .is_err());
    assert_eq!(
        idx.delete_by_query(Query::term("a", 1), Buffered)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        idx.create_document("x", json!({"a":2}), WaitFor)
            .await
            .unwrap(),
        WriteOutcome::Created
    );
    assert_eq!(idx.count(None).await.unwrap(), 1);
    assert_eq!(idx.get_document("x").await.unwrap(), Some(json!({"a":2})));
    assert_eq!(
        idx.delete_document("x", WaitFor).await.unwrap(),
        WriteOutcome::Deleted
    );
    assert_eq!(
        idx.create_document("x", json!({"b":3}), WaitFor)
            .await
            .unwrap(),
        WriteOutcome::Created
    );
    e.shutdown().await.unwrap();
}

#[tokio::test]
async fn scored_deletes_see_pending_writes_and_preserve_later_replacements() {
    use RefreshPolicy::{None as Buffered, WaitFor};
    let (_dir, e) = fixture().await;
    let idx = e.get_index("one").await.unwrap();
    idx.create_document("keep", json!({"a":1}), Buffered)
        .await
        .unwrap();
    idx.create_document("replace", json!({"a":3}), Buffered)
        .await
        .unwrap();
    let query = json!({"function_score":{
        "field_value_factor":{"field":"a"}, "boost_mode":"replace", "min_score":2
    }});
    assert_eq!(
        idx.delete_by_query(Query::raw(query), Buffered)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        idx.create_document("replace", json!({"a":5}), WaitFor)
            .await
            .unwrap(),
        WriteOutcome::Created
    );
    assert_eq!(idx.count(None).await.unwrap(), 2);
    assert_eq!(
        idx.get_document("replace").await.unwrap(),
        Some(json!({"a":5}))
    );
    assert_eq!(
        idx.get_document("keep").await.unwrap(),
        Some(json!({"a":1}))
    );
    e.shutdown().await.unwrap();
}

#[tokio::test]
async fn global_date_buckets_and_sorted_top_hits_use_all_shards() {
    let (_dir, e) = fixture().await;
    for (name, day, n) in [("one", "2024-01-01", 1), ("two", "2024-01-03", 2)] {
        let idx = e.get_index(name).await.unwrap();
        idx.put_document("doc", json!({"a":n,"date":day}), RefreshPolicy::WaitFor)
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
        .search_es(IndexSelection::Names(&["one".into(), "two".into()]), body)
        .await
        .unwrap();
    let aggs = &res["aggregations"];
    let days = aggs["days"]["buckets"].as_array().unwrap();
    assert_eq!(days.len(), 3);
    assert_eq!(days[1]["doc_count"], 0);
    assert_eq!(aggs["range"]["buckets"][0]["mean"]["value"], 1.5);
    assert_eq!(aggs["page"]["hits"]["total"]["value"], 2);
    assert_eq!(aggs["page"]["hits"]["hits"][0]["_index"], "one");
    e.shutdown().await.unwrap();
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
        idx.put_document("doc", json!({"a":n}), RefreshPolicy::WaitFor)
            .await
            .unwrap();
    }
    for names in [
        ["one".into(), "other".into()],
        ["other".into(), "one".into()],
    ] {
        let body = json!({"size":0,"aggs":{"avg":{"avg":{"field":"a"}}}});
        let res = e
            .search_es(IndexSelection::Names(&names), body)
            .await
            .unwrap();
        assert_eq!(res["aggregations"]["avg"]["value"], 3.0);
        let bad = json!({"size":0,"aggs":{"terms":{"terms":{"field":"b"}}}});
        assert!(matches!(
            e.search_es(IndexSelection::Names(&names), bad).await,
            Err(AppError::Invalid(_))
        ));
    }
    e.shutdown().await.unwrap();
}

async fn populate_teams(e: &Engine) {
    for (name, id, rank) in [("one", "x", 1), ("two", "x", 3), ("two", "y", 2)] {
        e.get_index(name)
            .await
            .unwrap()
            .create_document(
                id,
                json!({"a":9,"b":rank,"team":"red"}),
                RefreshPolicy::WaitFor,
            )
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn collapse_validates_integer_limits_and_accepts_null_defaults() -> Result<()> {
    let (_dir, engine) = fixture().await;
    let selection = IndexSelection::One("one");
    for (concurrency, from, size) in [(1, 0, 100), (16, 10_000, 0)] {
        let body = json!({"collapse":{
            "field":"team", "max_concurrent_group_searches":concurrency,
            "inner_hits":{"from":from,"size":size}
        }});
        engine.search_es(selection, body).await?;
    }
    let defaults = json!({"collapse":{
        "field":"team", "max_concurrent_group_searches":null,
        "inner_hits":{"from":null,"size":null}
    }});
    engine.search_es(selection, defaults).await?;
    for mut collapse in [
        json!({"max_concurrent_group_searches":0}),
        json!({"max_concurrent_group_searches":17}),
        json!({"inner_hits":{"from":-1}}),
        json!({"inner_hits":{"from":10_001,"size":0}}),
        json!({"inner_hits":{"size":101}}),
        json!({"inner_hits":{"size":"2"}}),
    ] {
        collapse["field"] = json!("team");
        let body = json!({"collapse":collapse});
        assert!(
            matches!(
                engine.search_es(selection, body).await,
                Err(AppError::Invalid(_))
            ),
            "{collapse}"
        );
    }
    engine.shutdown().await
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
        .search_es(IndexSelection::Names(&["one".into(), "two".into()]), q)
        .await
        .unwrap();
    let head = &r["hits"]["hits"][0];
    assert_eq!(head["_index"], "one");
    let members = &head["inner_hits"]["members"]["hits"];
    assert_eq!(members["total"]["value"], 3);
    assert_eq!(members["hits"][0]["_id"], "y");
    e.shutdown().await.unwrap();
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
        let r = e
            .search_es(IndexSelection::Names(&names.map(String::from)), q.clone())
            .await
            .unwrap();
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
    e.shutdown().await.unwrap();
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
            .create_document(id, json!({"a":value}), RefreshPolicy::WaitFor)
            .await
            .unwrap();
    }
    for names in [["one", "dec"], ["dec", "one"]] {
        let names = names.map(String::from);
        let mut q = json!({"size":1,"sort":[{"a":"asc"}]});
        for expected in ["c", "b", "a", "e", "d"] {
            let r = e
                .search_es(IndexSelection::Names(&names), q.clone())
                .await
                .unwrap();
            let hit = &r["hits"]["hits"][0];
            assert_eq!(hit["_id"], expected, "{r}");
            q["search_after"] = hit["sort"].clone();
        }
    }
    e.shutdown().await.unwrap();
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
    for (body, scroll) in [
        (sorted.clone(), None),
        (sorted, Some("1m")),
        (top_hits, None),
    ] {
        let error = e
            .search_es_with_scroll(IndexSelection::Names(&names), body, scroll)
            .await
            .unwrap_err();
        assert!(
            matches!(error,AppError::Invalid(ref message) if message.contains("incompatible sort")),
            "{error}"
        );
    }
    assert_eq!(e.active_scroll_count(), 0);
    e.shutdown().await.unwrap();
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
            let page = e
                .search_es(IndexSelection::Names(&names), q.clone())
                .await
                .unwrap();
            let hit = &page["hits"]["hits"][0];
            assert_eq!(hit["_id"], id, "{page}");
            assert_eq!(hit["sort"].as_array().unwrap().len(), 3);
            q["search_after"] = hit["sort"].clone();
        }
        let last = e.search_es(IndexSelection::Names(&names), q).await.unwrap();
        assert_eq!(last["hits"]["hits"], json!([]));
    }
    let r = e
        .search_es(
            IndexSelection::Names(&names),
            json!({"sort":["a"],"collapse":{"field":"team","inner_hits":{"name":"all","size":6}}}),
        )
        .await
        .unwrap();
    let hit = &r["hits"]["hits"][0];
    assert_eq!(hit["sort"], json!([1, "a", "one"]));
    assert_eq!(hit["inner_hits"]["all"]["hits"]["total"]["value"], 6);
    let r = e
        .search_es(IndexSelection::Names(&names[..1]), json!({"sort":["a"]}))
        .await
        .unwrap();
    assert_eq!(r["hits"]["hits"][0]["sort"], json!([1]));
    let old = e
        .search_es(
            IndexSelection::Names(&names),
            json!({"sort":["a"],"search_after":[1]}),
        )
        .await;
    assert!(matches!(old, Err(AppError::Invalid(_))));
    e.shutdown().await.unwrap();
}

#[tokio::test]
async fn shutdown_is_terminal_across_clones_and_does_not_persist_a_close() -> Result<()> {
    let (dir, engine) = fixture().await;
    let other = engine.clone();
    let handle = other.get_index("one").await?;
    other.close_index("two").await?;
    engine.shutdown().await?;
    other.shutdown().await?;
    assert!(!other.health().await.ready);
    assert!(matches!(
        other.create_index("late", Default::default()).await,
        Err(AppError::EngineShutdown)
    ));
    for name in ["one", "two"] {
        assert!(matches!(
            other.open_index(name).await,
            Err(AppError::EngineShutdown)
        ));
    }
    assert!(matches!(
        handle.flush().await,
        Err(AppError::EngineShutdown)
    ));
    assert!(matches!(
        other
            .search(IndexSelection::All, SearchRequest::default())
            .await,
        Err(AppError::EngineShutdown)
    ));
    let reopened = open_engine(&dir);
    assert!(reopened.get_index("one").await?.is_open().await);
    assert!(!reopened.get_index("two").await?.is_open().await);
    assert!(!reopened.index_exists(IndexSelection::One("late")).await);
    reopened.shutdown().await
}
