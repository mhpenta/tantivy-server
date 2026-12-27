//! Compare real cursors against a reference ordering independent of the collectors.
use serde_json::json;
use tantivy_server_engine::{
    BulkAction, CreateIndexRequest, DataConfig, Engine, FieldMapping, IndexSelection, Mapping,
    RefreshPolicy, Result, SearchRequest, Sort, SortMissing, SourceFilter,
};

#[tokio::test]
async fn generated_pages_match_reference_order_across_indexes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let engine = Engine::open(
        DataConfig {
            dir: dir.path().into(),
            ..Default::default()
        },
        Default::default(),
    )?;
    let mut rows = Vec::new();
    let mut rng = fastrand::Rng::with_seed(0xdecaf);
    let names = ["west".to_string(), "east".to_string()];
    // Repeat IDs across indexes and place tied, missing and extreme values in separate commits.
    for name in &names {
        let mapping = Mapping::new().field("rank", FieldMapping::long());
        let index = engine
            .create_managed_index(name, CreateIndexRequest::default().with_mapping(mapping))
            .await?;
        for batch in 0..2 {
            let mut actions = Vec::new();
            for n in 0..16 {
                let id = format!("{batch}-{n:02}");
                let value = match n {
                    0 => None,
                    1 => Some(i64::MIN),
                    2 => Some(i64::MAX),
                    3 => Some(1_i64 << 53),
                    4 => Some((1_i64 << 53) + 1),
                    _ => Some(rng.i64(-3..=3)),
                };
                rows.push((name.as_str(), id.clone(), value));
                let source = value.map_or_else(|| json!({}), |v| json!({"rank": v}));
                actions.push(BulkAction::Index { id, source });
            }
            rng.shuffle(&mut actions);
            for item in index.bulk_items(actions, RefreshPolicy::WaitFor).await? {
                item.outcome.unwrap();
            }
        }
    }
    for seed in 0..32 {
        let distributed = seed & 1 == 0;
        let desc = seed & 2 == 0;
        let first = seed & 4 == 0;
        let selection = if distributed {
            IndexSelection::Names(&names)
        } else {
            IndexSelection::One(&names[0])
        };
        let order = if desc {
            Sort::desc("rank")
        } else {
            Sort::asc("rank")
        }
        .missing(if first {
            SortMissing::First
        } else {
            SortMissing::Last
        });
        let mut expected: Vec<_> = rows
            .iter()
            .filter(|r| distributed || r.0 == names[0])
            .collect();
        expected.sort_by_key(|(name, id, rank)| {
            (
                rank.is_none() != first,
                rank.map(|v| if desc { !v } else { v }),
                id.as_str(),
                *name,
            )
        });
        let size = if seed < 8 { 1 } else { rng.usize(2..=40) };
        let base = SearchRequest::default()
            .with_sort(order)
            .with_sort(Sort::asc("_id"))
            .with_source_filter(SourceFilter::None)
            .with_size(size);
        let mut request = base.clone();
        for chunk in expected.chunks(size) {
            let mut page = engine.search(selection, request).await?;
            assert_eq!(page.hits.len(), chunk.len(), "seed {seed}");
            for (hit, row) in page.hits.iter().zip(chunk) {
                assert_eq!((&*hit.index, &hit.id), (row.0, &row.1), "seed {seed}");
            }
            let cursor = page.hits.pop().unwrap().sort.unwrap();
            request = base.clone().with_search_after(cursor);
        }
        assert!(
            engine.search(selection, request).await?.hits.is_empty(),
            "seed {seed}"
        );
    }
    engine.shutdown().await
}

async fn fixture() -> Result<(tempfile::TempDir, Engine)> {
    let dir = tempfile::tempdir()?;
    let engine = Engine::open(
        DataConfig {
            dir: dir.path().into(),
            ..Default::default()
        },
        Default::default(),
    )?;
    for (name, ids) in [("a", ["z", "é", "x", "old"]), ("b", ["c", "a", "b", "old"])] {
        let index = engine
            .create_managed_index(
                name,
                CreateIndexRequest::default().with_mapping(
                    Mapping::new()
                        .field("rank", FieldMapping::long())
                        .field("title", FieldMapping::text()),
                ),
            )
            .await?;
        let actions = ids
            .into_iter()
            .enumerate()
            .map(|(rank, id)| BulkAction::Index {
                id: id.into(),
                source: json!({"rank":rank,"title":"Quarterly revenue"}),
            })
            .collect();
        for item in index.bulk_items(actions, RefreshPolicy::WaitFor).await? {
            item.outcome.unwrap();
        }
        index.delete_document("old", RefreshPolicy::WaitFor).await?;
    }
    Ok((dir, engine))
}

#[tokio::test]
async fn thresholds_distinguish_equality_and_ignore_deletions_across_shards() -> Result<()> {
    use tantivy_server_engine::{TotalHits, TrackTotalHits};
    let (_dir, engine) = fixture().await?;
    for (selection, count) in [(IndexSelection::One("a"), 3), (IndexSelection::All, 6)] {
        for size in [0, 1, 3, 10] {
            let base = SearchRequest::default()
                .with_size(size)
                .with_source_filter(SourceFilter::None);
            for req in [base.clone(), base.with_sort(Sort::asc("rank"))] {
                let exact = engine.search(selection, req.clone()).await?;
                assert_eq!(exact.total, Some(TotalHits::Exact(count)));
                for n in [0, 1, 2, 3, 4, 5, 6, 7, u64::MAX] {
                    let page = engine
                        .search(
                            selection,
                            req.clone()
                                .with_track_total_hits(TrackTotalHits::Threshold(n)),
                        )
                        .await?;
                    let expected = match n {
                        0 => None,
                        n if n < count => Some(TotalHits::AtLeast(n)),
                        _ => Some(TotalHits::Exact(count)),
                    };
                    assert_eq!(
                        page.total, expected,
                        "count={count} size={size} threshold={n}"
                    );
                    assert!(page
                        .hits
                        .iter()
                        .map(|h| (&h.index, &h.id, h.score))
                        .eq(exact.hits.iter().map(|h| (&h.index, &h.id, h.score))));
                }
            }
        }
    }
    engine.shutdown().await
}

#[tokio::test]
async fn relevance_ties_and_top_hits_keep_distinct_orderings() -> Result<()> {
    let (_dir, engine) = fixture().await?;
    let request = SearchRequest::from_body(json!({
        "from":1,"size":4,"_source":false,
        "query":{"match":{"title":"revenue"}},
        "highlight":{"fields":{"title":{}}},
        "aggs":{"best":{"top_hits":{"from":1,"size":4,"_source":false}}}
    }))?;
    let page = engine.search(IndexSelection::All, request).await?;
    assert_eq!(
        page.hits.iter().map(|h| h.id.as_str()).collect::<Vec<_>>(),
        ["z", "é", "a", "b"]
    );
    for hit in page.hits {
        assert!(hit.source.is_none());
        assert_eq!(
            hit.highlight.unwrap()["title"],
            ["Quarterly <em>revenue</em>"]
        );
    }
    let aggs = page.aggregations.unwrap();
    let group = &aggs["best"]["hits"];
    assert_eq!(group["total"]["value"], 6);
    assert_eq!(
        group["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| h["_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["b", "c", "x", "z"]
    );
    engine.shutdown().await
}

#[tokio::test]
async fn id_only_search_uses_fast_fields_and_offset_can_follow_a_cursor() -> Result<()> {
    let (_dir, engine) = fixture().await?;
    let index = engine.get_index("a").await?;
    let before = index.fast_field_cache_stats().await.unwrap();
    let req = SearchRequest::default().with_source_filter(SourceFilter::None);
    let ids = engine.search(IndexSelection::One("a"), req.clone()).await?;
    assert_eq!(ids.hits.len(), 3);
    assert!(ids.hits.iter().all(|h| h.source.is_none()));
    let after = index.fast_field_cache_stats().await.unwrap();
    assert!(after.hits + after.misses > before.hits + before.misses);
    let req = req.with_sort(Sort::asc("rank"));
    let full = engine.search(IndexSelection::All, req.clone()).await?;
    let cursor = full.hits[0].sort.clone().unwrap();
    let page = engine
        .search(
            IndexSelection::All,
            req.with_search_after(cursor).with_offset(2).with_size(1),
        )
        .await?;
    assert_eq!(page.hits[0].sort, full.hits[3].sort);
    engine.shutdown().await
}

#[tokio::test]
async fn expired_work_cannot_publish_a_scroll_or_partial_results() -> Result<()> {
    use std::time::Duration;
    use tantivy_server_engine::{AppError, ScrollSelection};
    let (_dir, engine) = fixture().await?;
    let base = SearchRequest::default().with_timeout(Duration::from_nanos(1));
    for req in [base.clone(), base.with_scroll(Duration::from_secs(30))] {
        let err = engine.search(IndexSelection::All, req).await.unwrap_err();
        assert!(matches!(err, AppError::Timeout));
        assert_eq!(engine.active_scroll_count(), 0);
    }
    let req = SearchRequest::default()
        .with_size(2)
        .with_timeout(Duration::from_secs(5))
        .with_scroll(Duration::from_secs(30));
    let first = engine.search(IndexSelection::All, req).await?;
    let id = first.scroll_id.unwrap();
    let next = engine.scroll_page(&id, None).await?;
    assert_eq!(next.hits.len(), 2);
    engine.clear_scroll(ScrollSelection::All)?;
    engine.shutdown().await
}

#[tokio::test]
async fn id_only_scroll_restores_interleaved_shard_order() -> Result<()> {
    use std::time::Duration;
    use tantivy_server_engine::ScrollSelection;
    let (_dir, engine) = fixture().await?;
    let req = SearchRequest::default()
        .with_source_filter(SourceFilter::None)
        .with_sort(Sort::asc("rank"))
        .with_size(3)
        .with_scroll(Duration::from_secs(30));
    let first = engine.search(IndexSelection::All, req).await?;
    let id = first.scroll_id.unwrap();
    let second = engine.scroll_page(&id, None).await?;
    let ids = first
        .hits
        .iter()
        .chain(&second.hits)
        .map(|hit| {
            assert!(hit.source.is_none());
            hit.id.as_str()
        })
        .collect::<Vec<_>>();
    assert_eq!(ids, ["z", "c", "é", "a", "x", "b"]);
    engine.clear_scroll(ScrollSelection::Ids(&[id]))?;
    engine.shutdown().await
}

#[tokio::test]
async fn unexpired_deadline_preserves_scoring_highlights_and_aggregations() -> Result<()> {
    use std::time::Duration;
    let (_dir, engine) = fixture().await?;
    let base = SearchRequest::from_body(json!({
        "query": {"match": {"title": "revenue"}},
        "post_filter": {"term": {"rank": 1}},
        "highlight": {"fields": {"title": {}}},
        "aggs": {"best": {"top_hits": {"size": 2, "sort": [{"rank": "desc"}]}}}
    }))?;
    for selection in [IndexSelection::One("a"), IndexSelection::All] {
        for req in [base.clone(), base.clone().with_sort(Sort::asc("rank"))] {
            let expected = engine.search(selection, req.clone()).await?;
            let timed = engine
                .search(selection, req.with_timeout(Duration::from_secs(5)))
                .await?;
            assert!(!expected.hits.is_empty());
            assert_eq!(timed.total, expected.total);
            assert_eq!(timed.max_score, expected.max_score);
            assert_eq!(timed.aggregations, expected.aggregations);
            assert_eq!(timed.hits.len(), expected.hits.len());
            for (a, b) in timed.hits.iter().zip(&expected.hits) {
                assert_eq!((&a.index, &a.id, a.score), (&b.index, &b.id, b.score));
                assert_eq!(a.highlight, b.highlight);
                assert_eq!(a.source, b.source);
                assert_eq!(a.sort, b.sort);
            }
        }
    }
    engine.shutdown().await
}
