//! Exercise the public library with and without the HTTP server enabled.
use std::ops::Bound::{Excluded, Included};

use serde_json::{json, Value};
use tantivy_server::{
    config::{DataConfig, WriterConfig},
    engine::{
        CreateIndexRequest, Engine, HighlightRequest, IndexSelection, MatchField, Query,
        RefreshPolicy, SearchRequest, Sort, SortMissing, SortValue, SourceFilter, TotalHits,
    },
    error::{AppError, Result},
};

const BOOKS: IndexSelection<'static> = IndexSelection::One("books");

async fn fixture(names: &[&str]) -> Result<(tempfile::TempDir, Engine)> {
    let dir = tempfile::tempdir()?;
    let engine = Engine::open(
        DataConfig {
            dir: dir.path().to_owned(),
            ..Default::default()
        },
        WriterConfig {
            heap_mb: 24,
            num_threads: 1,
            ..Default::default()
        },
    )?;
    for name in names {
        engine
            .create_index(
                name,
                CreateIndexRequest {
                    mappings: Some(json!({"properties":{
                        "title":{"type":"text"}, "body":{"type":"text"},
                        "slug":{"type":"keyword"}, "kind":{"type":"keyword"},
                        "rank":{"type":"long"}
                    }})),
                    ..Default::default()
                },
            )
            .await?;
        let index = engine.get_index(name).await?;
        for (id, doc) in [
            (
                "a",
                json!({"title":"red apple", "body":"red apple", "slug":"notes/a", "kind":"note", "rank":9007199254740993_i64}),
            ),
            (
                "b",
                json!({"title":"red plum", "body":"red ripe apple", "slug":"notes/b", "kind":"note", "rank":9007199254740992_i64}),
            ),
            (
                "c",
                json!({"title":"blue plum", "body":"apple", "slug":"other/c", "kind":"page"}),
            ),
        ] {
            index.put_document(id, doc, RefreshPolicy::None).await?;
        }
        index.flush().await?;
    }
    Ok((dir, engine))
}

/// Compare whole hits, including scores, cursor keys, named matches and highlights.
async fn check(engine: &Engine, typed: SearchRequest, body: Value) -> Result<Vec<Value>> {
    let result = engine.search(BOOKS, typed).await?;
    let json = engine.search_es(BOOKS, body).await?;
    let hits: Vec<_> = result.hits.into_iter().map(|h| h.into_es_json()).collect();
    assert_eq!(hits, *json["hits"]["hits"].as_array().unwrap());
    assert_eq!(
        result.total,
        Some(TotalHits::Exact(
            json["hits"]["total"]["value"].as_u64().unwrap()
        ))
    );
    assert_eq!(
        result.aggregations.as_ref(),
        json["aggregations"].as_object()
    );
    Ok(hits)
}

#[tokio::test]
async fn boosted_wiki_search_preserves_scores_filters_highlights_and_cursor() -> Result<()> {
    let (_dir, engine) = fixture(&["books"]).await?;
    let clause = Query::boolean()
        .must(Query::multi_match(
            "apple",
            [MatchField::new("title").boost(3.0), MatchField::new("body")],
        ))
        .filter(Query::term("kind", "note"))
        .filter(Query::prefix("slug", "notes/"));
    let request = SearchRequest::new(clause)
        .with_highlight(HighlightRequest::new("body"))
        .with_source_filter(SourceFilter::Filter {
            includes: vec!["slug".into()],
            excludes: vec![],
        })
        .with_sort(Sort::score())
        .with_sort(Sort::asc("slug"));
    let hits = check(
        &engine,
        request.clone(),
        json!({
            "query":{"bool":{
                "must":[{"multi_match":{"query":"apple","fields":["title^3","body"]}}],
                "filter":[{"term":{"kind":"note"}},{"prefix":{"slug":"notes/"}}]
            }},
            "highlight":{"fields":{"body":{}}}, "_source":["slug"],
            "sort":[{"_score":"desc"},{"slug":"asc"}]
        }),
    )
    .await?;
    assert_eq!(hits.len(), 2);
    assert_eq!(hits[0]["_id"], "a");
    assert_eq!(hits[0]["highlight"]["body"][0], "red <em>apple</em>");
    let page = engine.search(BOOKS, request.clone().with_size(1)).await?;
    let cursor = page.hits.into_iter().next().unwrap().sort.unwrap();
    let second = engine
        .search(BOOKS, request.with_search_after(cursor))
        .await?;
    assert_eq!(second.hits.len(), 1);
    assert_eq!(
        second.hits.into_iter().next().unwrap().into_es_json(),
        hits[1]
    );
    engine.shutdown().await
}

#[tokio::test]
async fn native_clauses_match_json_in_scoring_and_filter_contexts() -> Result<()> {
    let (_dir, engine) = fixture(&["books"]).await?;
    for (query, raw) in [
        (Query::match_all(), json!({"match_all":{}})),
        (Query::exists("rank"), json!({"exists":{"field":"rank"}})),
        (
            Query::phrase("body", "red apple"),
            json!({"match_phrase":{"body":"red apple"}}),
        ),
        (
            Query::phrase_with_slop("body", "red apple", 1),
            json!({"match_phrase":{"body":{"query":"red apple","slop":1}}}),
        ),
        (
            Query::prefix("body", "app"),
            json!({"prefix":{"body":"app"}}),
        ),
        (
            Query::multi_match("apple", ["body", "title"]),
            json!({"multi_match":{"query":"apple","fields":["body","title"]}}),
        ),
        (
            Query::boolean()
                .must_not(Query::term("kind", "page"))
                .into(),
            json!({"bool":{"must_not":{"term":{"kind":"page"}}}}),
        ),
        (
            Query::boolean()
                .should(Query::matches("body", "red"))
                .should(Query::term("title", "plum"))
                .minimum_should_match(2)
                .into(),
            json!({"bool":{"should":[{"match":{"body":"red"}},{"term":{"title":"plum"}}],"minimum_should_match":2}}),
        ),
        (
            Query::boolean()
                .filter(Query::range(
                    "rank",
                    (
                        Excluded(9007199254740992_i64),
                        Included(9007199254740993_i64),
                    ),
                ))
                .into(),
            json!({"bool":{"filter":{"range":{"rank":{"gt":9007199254740992_i64,"lte":9007199254740993_i64}}}}}),
        ),
        (
            Query::boolean()
                .must(Query::matches("body", "red apple"))
                .filter(Query::range("rank", ..=9007199254740992_i64))
                .should(Query::raw(
                    json!({"term":{"title":{"value":"plum","_name":"fruit"}}}),
                ))
                .into(),
            json!({"bool":{"must":{"match":{"body":"red apple"}},"filter":{"range":{"rank":{"lte":9007199254740992_i64}}},"should":{"term":{"title":{"value":"plum","_name":"fruit"}}}}}),
        ),
    ] {
        let hits = check(
            &engine,
            SearchRequest::new(query).with_highlight(HighlightRequest::new("body")),
            json!({"query":raw,"highlight":{"fields":{"body":{}}}}),
        )
        .await?;
        assert!(!hits.is_empty(), "{raw}");
        assert!(hits.iter().all(|h| h.get("sort").is_none()));
    }
    engine.shutdown().await
}

#[tokio::test]
async fn post_filter_keeps_aggregation_input_and_filter_scores() -> Result<()> {
    let (_dir, engine) = fixture(&["books"]).await?;
    let aggs = json!({"kinds":{"terms":{"field":"kind"}}});
    let req = SearchRequest::new(Query::boolean().filter(Query::matches("body", "apple")))
        .with_post_filter(Query::term("kind", "page"))
        .with_raw_aggregations(aggs.as_object().unwrap().clone());
    let hits = check(
        &engine,
        req,
        json!({
            "query":{"bool":{"filter":{"match":{"body":"apple"}}}},
            "post_filter":{"term":{"kind":"page"}}, "aggs":aggs
        }),
    )
    .await?;
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0]["_score"], 0.0);
    engine.shutdown().await
}

#[tokio::test]
async fn cursor_round_trips_missing_large_and_tied_values_across_indexes() -> Result<()> {
    let (_dir, engine) = fixture(&["books", "copies"]).await?;
    let request = SearchRequest::default().with_sort(Sort::asc("rank").missing(SortMissing::First));
    let all = engine
        .search(IndexSelection::All, request.clone())
        .await?
        .hits;
    assert_eq!(all.len(), 6);
    let mut page = request.clone().with_size(1);
    for (expected, value) in all.into_iter().zip([
        SortValue::Missing,
        SortValue::Missing,
        SortValue::I64(9007199254740992),
        SortValue::I64(9007199254740992),
        SortValue::I64(9007199254740993),
        SortValue::I64(9007199254740993),
    ]) {
        let mut hits = engine.search(IndexSelection::All, page).await?.hits;
        assert_eq!(hits.len(), 1);
        let hit = hits.pop().unwrap();
        assert_eq!((hit.index, hit.id), (expected.index, expected.id));
        let cursor = hit.sort.unwrap();
        assert_eq!(cursor[0], value);
        page = request.clone().with_size(1).with_search_after(cursor);
    }
    assert!(engine
        .search(IndexSelection::All, page)
        .await?
        .hits
        .is_empty());
    engine.shutdown().await
}

#[tokio::test]
async fn unscored_scroll_skips_deletions_across_blocks_and_pages() -> Result<()> {
    use std::time::Duration;
    use tantivy_server::engine::BulkAction;

    let (_dir, engine) = fixture(&["books"]).await?;
    let index = engine.get_index("books").await?;
    let actions = (0..195)
        .rev()
        .map(|rank| BulkAction::Index {
            id: rank.to_string(),
            source: json!({"kind":"batch", "rank":rank}),
        })
        .collect();
    let items = index.bulk(actions, RefreshPolicy::WaitFor).await?;
    assert!(items.iter().all(|item| item.error.is_none()));
    let deleted = [0, 64, 127, 194];
    for rank in deleted {
        index
            .delete_document(&rank.to_string(), RefreshPolicy::None)
            .await?;
    }
    index.flush().await?;

    let request = SearchRequest::new(Query::term("kind", "batch"))
        .with_size(53)
        .with_sort(Sort::asc("rank"))
        .with_scroll(Duration::from_secs(30));
    let mut page = engine.search(BOOKS, request).await?;
    let id = page.scroll_id.take().unwrap();
    let mut expected = (0..195).filter(|rank| !deleted.contains(rank));
    for size in [53, 53, 53, 32] {
        assert_eq!(page.hits.len(), size);
        assert_eq!(page.total, Some(TotalHits::Exact(191)));
        assert_eq!(page.max_score, None);
        for hit in page.hits {
            assert_eq!(hit.id, expected.next().unwrap().to_string());
            assert_eq!(hit.score, None);
        }
        page = engine.scroll_page(&id, None).await?;
    }
    assert_eq!(expected.next(), None);
    assert!(page.hits.is_empty());
    engine.shutdown().await
}

#[tokio::test]
async fn collapsed_pages_keep_inner_hits_with_their_group_and_preserve_sort_keys() -> Result<()> {
    let (_dir, engine) = fixture(&["books"]).await?;
    let request = SearchRequest::default()
        .with_sort(Sort::asc("rank").missing(SortMissing::First))
        .with_raw_collapse(json!({
            "field": "kind",
            "inner_hits": [
                {"name": "highest", "size": 1, "sort": [{"rank": "desc"}]},
                {"name": "by_slug", "size": 2, "sort": ["slug", "_id"]}
            ]
        }));

    let hits = engine.search(BOOKS, request.clone()).await?.hits;
    assert_eq!(hits.len(), 2);
    let (page, note) = (&hits[0], &hits[1]);
    assert_eq!((page.id.as_str(), note.id.as_str()), ("c", "b"));
    let page_members = page.inner_hits.as_ref().unwrap();
    assert_eq!(page_members["highest"].hits[0].id, "c");
    let note_members = note.inner_hits.as_ref().unwrap();
    let highest = &note_members["highest"].hits[0];
    assert_eq!(highest.id, "a");
    assert_eq!(
        highest.sort.as_ref().unwrap(),
        &[SortValue::I64(9007199254740993)]
    );
    assert_eq!(
        note_members["by_slug"].hits[1].sort.as_ref().unwrap(),
        &[SortValue::Str("notes/b".into()), SortValue::Str("b".into())]
    );

    let cursor = page.sort.clone().unwrap();
    assert_eq!(cursor, [SortValue::Missing]);
    let next = engine
        .search(BOOKS, request.with_search_after(cursor))
        .await?
        .hits;
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].id, note.id);
    assert_eq!(next[0].sort, note.sort);
    engine.shutdown().await
}

#[tokio::test]
async fn invalid_native_requests_are_rejected_without_mutating_the_index() -> Result<()> {
    let (_dir, engine) = fixture(&["books"]).await?;
    let sorted = SearchRequest::default().with_sort(Sort::asc("slug"));
    let conflicting = sorted
        .clone()
        .with_search_after([SortValue::Str("x".into())])
        .with_scroll(std::time::Duration::from_secs(60));
    let error = engine.search(BOOKS, conflicting).await.unwrap_err();
    assert!(matches!(error, AppError::ScrollConflict("search_after")));
    assert!(error.is_validation_error());
    assert_eq!(error.status_and_type().kind, "parsing_exception");
    for request in [
        sorted.clone().with_search_after([]),
        sorted.with_search_after([SortValue::I64(1)]),
        SearchRequest::default()
            .with_sort(Sort::score())
            .with_search_after([SortValue::F64(f64::NAN)]),
        SearchRequest::new(Query::term("rank", f64::NAN)),
        SearchRequest::new(Query::range("rank", f64::INFINITY..)),
        SearchRequest::new(Query::multi_match(
            "red",
            [MatchField::new("title").boost(-1.0)],
        )),
        SearchRequest::new(Query::raw(json!({"invalid":{}}))),
    ] {
        assert!(matches!(
            engine.search(BOOKS, request).await,
            Err(AppError::Invalid(_))
        ));
    }
    for query in [Query::raw(json!({})), Query::boolean().into()] {
        assert!(matches!(
            engine
                .delete_by_query("books", query, RefreshPolicy::WaitFor)
                .await,
            Err(AppError::Invalid(_))
        ));
    }
    assert_eq!(engine.count(BOOKS, None).await?.count, 3);
    engine.shutdown().await
}

#[tokio::test]
async fn mixed_query_preserves_score_thresholds_in_counts_and_deletes() -> Result<()> {
    let (_dir, engine) = fixture(&["books", "copies"]).await?;
    let query: Query = Query::boolean()
        .must(Query::raw(json!({"function_score":{
            "field_value_factor":{"field":"rank","missing":0},
            "boost_mode":"replace",
            "min_score":1
        }})))
        .filter(Query::matches("body", "apple"))
        .into();
    let request = SearchRequest::new(query.clone()).with_size(0);
    let result = engine.search(IndexSelection::All, request).await?;
    assert_eq!(result.total, Some(TotalHits::Exact(4)));
    assert_eq!(
        engine
            .count(IndexSelection::All, Some(query.clone()))
            .await?
            .count,
        4
    );
    let deleted = engine
        .delete_by_query("books", query.clone(), RefreshPolicy::WaitFor)
        .await?;
    assert_eq!(deleted.deleted, 2);
    assert_eq!(engine.count(BOOKS, Some(query)).await?.count, 0);
    assert_eq!(engine.count(BOOKS, None).await?.count, 1);
    engine.shutdown().await
}

#[tokio::test]
async fn facade_and_direct_engine_share_types_and_persisted_indexes() -> Result<()> {
    let (dir, facade) = fixture(&["books"]).await?;
    let engine: tantivy_server_engine::Engine = facade;
    let request = SearchRequest::new(Query::matches("title", "apple"))
        .with_highlight(HighlightRequest::new("title"));
    let before = engine.search(BOOKS, request.clone()).await?.hits;
    engine.shutdown().await?;

    let engine: Engine = tantivy_server_engine::Engine::open(
        DataConfig {
            dir: dir.path().into(),
            ..Default::default()
        },
        WriterConfig::default(),
    )?;
    let after: tantivy_server_engine::SearchResponse = engine.search(BOOKS, request).await?;
    assert_eq!(after.hits.len(), 1);
    assert_eq!(after.hits[0].id, "a");
    assert_eq!(after.hits[0].highlight, before[0].highlight);
    engine.shutdown().await
}
