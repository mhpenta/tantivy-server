use super::*;
use crate::config::DataConfig;
use crate::{Engine, IndexSelection};
use serde_json::json;
use tantivy::doc;

#[tokio::test]
async fn first_page_and_search_agree_on_filtering_sort_scores_and_highlights() -> Result<()> {
    use crate::{BulkAction, CreateIndexRequest, RefreshPolicy};

    let dir = tempfile::tempdir()?;
    let engine = Engine::open(
        DataConfig {
            dir: dir.path().to_path_buf(),
            ..Default::default()
        },
        Default::default(),
    )?;
    let selection = IndexSelection::One("docs");
    engine
        .create_index(
            "docs",
            CreateIndexRequest {
                mappings: Some(
                    json!({"properties":{"body":{"type":"text"},"rank":{"type":"long"}}}),
                ),
                ..Default::default()
            },
        )
        .await?;
    let actions = ["risk factors", "income", "market risk"]
        .into_iter()
        .enumerate()
        .map(|(rank, body)| BulkAction::Index {
            id: rank.to_string(),
            source: json!({"body":body, "rank":rank}),
        })
        .collect();
    engine
        .get_index("docs")
        .await?
        .bulk_items(actions, RefreshPolicy::WaitFor)
        .await?;

    let scored = json!({"function_score":{
        "query":{"match":{"body":"risk"}}, "weight":2.0, "boost_mode":"replace"
    }});
    for (body, total) in [
        (json!({}), 3),
        (json!({"sort":["_score"]}), 3),
        (json!({"sort":["rank"],"query":scored,"min_score":3.0}), 0),
        (json!({"sort":["rank"],"query":scored,"min_score":1.5}), 2),
        (
            json!({
                "sort": [{"rank": "desc"}],
                "query": scored,
                "min_score": 1.5,
                "track_scores": true,
                "highlight": {"fields": {"body": {}}}
            }),
            2,
        ),
    ] {
        let search = engine.search_es(selection, body.clone()).await?;
        let page = engine
            .search_es_with_scroll(selection, body.clone(), Some("1m"))
            .await?;
        assert_eq!(page["hits"]["total"]["value"], total, "{body}");
        assert_eq!(page["hits"], search["hits"], "{body}");
        let first = &page["hits"]["hits"][0];
        if total > 0 {
            assert_eq!(
                first.get("sort").is_some(),
                body.get("sort").is_some(),
                "{body}"
            );
            let returns_scores = body["sort"][0] != "rank" || body["track_scores"] == true;
            assert_eq!(first["_score"].is_number(), returns_scores, "{body}");
            assert_eq!(
                page["hits"]["max_score"].is_number(),
                returns_scores,
                "{body}"
            );
        }
        if body["track_scores"] == true {
            assert_eq!(first["_id"], "2");
            assert_eq!(first["_score"], 2.0);
            assert!(first["highlight"]["body"][0]
                .as_str()
                .unwrap()
                .contains("<em>risk</em>"));
        }
    }
    for (threshold, expected) in [(1.5, 2), (3.0, 0)] {
        let result = engine
            .search_es(
                selection,
                json!({
                    "size": 0, "query": scored, "min_score": threshold, "track_scores": true
                }),
            )
            .await?;
        assert_eq!(result["hits"]["total"]["value"], expected);
        assert!(result["hits"]["max_score"].is_null());
    }
    engine.shutdown().await
}

#[tokio::test]
async fn failed_hydration_does_not_advance_the_cursor() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let engine = Engine::open(
        DataConfig {
            dir: dir.path().to_path_buf(),
            ..Default::default()
        },
        Default::default(),
    )?;
    engine.create_index("docs", Default::default()).await?;
    let index = engine.get_index("docs").await?;
    engine.close_index("docs").await?;

    // Bypass normal JSON validation to simulate a damaged stored source.
    let raw = tantivy::Index::open_in_dir(&index.dir)?;
    crate::schema::register_analyzers(&raw);
    let mut writer = raw.writer_with_num_threads(1, 20_000_000)?;
    for id in ["a", "b", "c", "d", "e", "f"] {
        let source = if id == "c" { "{" } else { "{}" };
        writer.add_document(doc!(
            index.schema.id_field => id,
            index.schema.source_field => source,
        ))?;
    }
    writer.commit()?;
    writer.wait_merging_threads()?;
    engine.open_index("docs").await?;

    let first = engine
        .search_es_with_scroll(
            IndexSelection::One("docs"),
            json!({"sort": ["_id"], "size": 2}),
            Some("1m"),
        )
        .await?;
    assert_eq!(first["hits"]["hits"][1]["_id"], "b");
    let id = first["_scroll_id"].as_str().unwrap();
    for _ in 0..2 {
        assert!(matches!(
            engine.scroll_page(id, None).await,
            Err(AppError::InvalidStoredSource {index, id, source}) if index == "docs" && id == "c" && source.is_eof()
        ));
    }
    engine.shutdown().await
}

#[tokio::test]
async fn tied_pages_across_indexes_resume_without_skips_or_duplicates() {
    use crate::{BulkAction, CreateIndexRequest, RefreshPolicy};
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(
        DataConfig {
            dir: dir.path().to_path_buf(),
            ..Default::default()
        },
        crate::config::WriterConfig {
            num_threads: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let names = ["one".to_owned(), "two".to_owned()];
    for name in &names {
        engine
            .create_index(
                name,
                CreateIndexRequest {
                    mappings: Some(json!({"properties":{"rank":{"type":"long"}}})),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let actions = [1, 3, 3, 2]
            .into_iter()
            .enumerate()
            .map(|(i, rank)| BulkAction::Index {
                id: format!("{name}-{i}"),
                source: json!({"rank":rank}),
            })
            .collect();
        engine
            .get_index(name)
            .await
            .unwrap()
            .bulk_items(actions, RefreshPolicy::WaitFor)
            .await
            .unwrap();
    }

    for size in [0, 1, 3, 8] {
        let body = json!({ "size":size, "sort":[{"rank":"desc"}]});
        let mut page = engine
            .search_es_with_scroll(IndexSelection::Names(&names), body, Some("1m"))
            .await
            .unwrap();
        let mut ids = Vec::new();
        loop {
            assert_eq!(page["hits"]["total"]["value"], 8);
            let hits = page["hits"]["hits"].as_array().unwrap();
            assert!(hits.len() <= size);
            if hits.is_empty() {
                break;
            }
            ids.extend(hits.iter().map(|h| h["_id"].as_str().unwrap().to_owned()));
            assert!(ids.len() <= 8);
            page = engine
                .continue_scroll(page["_scroll_id"].as_str().unwrap(), None)
                .await
                .unwrap();
        }
        if size > 0 {
            assert_eq!(
                ids,
                ["one-1", "one-2", "two-1", "two-2", "one-3", "two-3", "one-0", "two-0"]
            );
        }
        engine.clear_scroll(ScrollSelection::All).unwrap();
    }
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn invalidate_even_while_a_page_holds_the_context_lock() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(
        DataConfig {
            dir: dir.path().join("data"),
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap();
    engine
        .create_index("idx", Default::default())
        .await
        .unwrap();
    let source = dir.path().join("copy");
    engine.snapshot_copy("idx", &source).await.unwrap();
    for delete in [false, true] {
        let first = engine
            .search_es_with_scroll(IndexSelection::One("idx"), json!({}), Some("1m"))
            .await
            .unwrap();
        let id = first["_scroll_id"].as_str().unwrap();
        let context = engine.inner.scrolls.scrolls.lock()[id]
            .context
            .clone()
            .unwrap();
        let (locked, ready) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let page = tokio::task::spawn_blocking(move || {
            let _guard = context.blocking_lock();
            locked.send(()).unwrap();
            wait.recv().unwrap();
        });
        ready.await.unwrap();
        if delete {
            engine.delete_index("idx").await.unwrap();
        } else {
            engine.restore_index("idx", &source).await.unwrap();
        }
        assert!(!engine.inner.scrolls.scrolls.lock().contains_key(id));
        release.send(()).unwrap();
        page.await.unwrap();
        assert!(matches!(
            engine.continue_scroll(id, None).await,
            Err(AppError::ScrollNotFound)
        ));
    }
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn dense_integer_scroll_matches_scored_pages_across_blocks() -> Result<()> {
    use crate::{BulkAction, CreateIndexRequest, Query, RefreshPolicy, Sort};

    let dir = tempfile::tempdir()?;
    let engine = Engine::open(
        DataConfig {
            dir: dir.path().into(),
            ..Default::default()
        },
        Default::default(),
    )?;
    let index = engine
        .create_managed_index(
            "docs",
            CreateIndexRequest {
                mappings: Some(json!({"properties":{"rank":{"type":"long"}}})),
                ..Default::default()
            },
        )
        .await?;
    // Ties span pages and the final block is only partially filled.
    let ranks = [i64::MAX, -17, 1, i64::MIN, 0];
    let actions = (0..197)
        .map(|n| BulkAction::Index {
            id: n.to_string(),
            source: json!({"rank": ranks[n % ranks.len()]}),
        })
        .collect();
    let items = index.bulk_items(actions, RefreshPolicy::WaitFor).await?;
    assert!(items.iter().all(|item| item.outcome.is_ok()));

    for sort in [Sort::asc("rank"), Sort::desc("rank")] {
        let request = SearchRequest::new(Query::match_all())
            .with_sort(sort)
            .with_size(31)
            .with_scroll(Duration::from_secs(30));
        // Scoring forces the per-document path even on a dense integer sort.
        let mut scored = engine
            .search(IndexSelection::All, request.clone().with_track_scores(true))
            .await?;
        let mut unscored = engine.search(IndexSelection::All, request).await?;
        let ids = [
            scored.scroll_id.take().unwrap(),
            unscored.scroll_id.take().unwrap(),
        ];
        for size in [31, 31, 31, 31, 31, 31, 11] {
            assert_eq!(scored.hits.len(), size);
            assert_eq!(unscored.hits.len(), size);
            for (expected, got) in scored.hits.iter().zip(&unscored.hits) {
                assert_eq!(got.id, expected.id);
                assert_eq!(got.sort, expected.sort);
                assert_eq!(got.score, None);
            }
            scored = engine.scroll_page(&ids[0], None).await?;
            unscored = engine.scroll_page(&ids[1], None).await?;
        }
        assert!(scored.hits.is_empty() && unscored.hits.is_empty());
        engine.clear_scroll(ScrollSelection::Ids(&ids))?;
    }
    engine.shutdown().await
}
