//! Exercise the public API as a caller with its own reader identities and result format.
use std::time::Duration;

use serde_json::json;
use tantivy_server_engine::{
    AppError, BulkAction, CreateIndexRequest, DataConfig, Engine, HighlightRequest, IndexSelection,
    Query, RefreshPolicy, Result, ScrollAccess, ScrollSelection, SearchRequest, SearchResponse,
    Sort, SourceFilter, WriteOutcome,
};

fn titles(page: SearchResponse) -> Vec<(String, String)> {
    page.hits
        .into_iter()
        .map(|hit| {
            assert!(hit.source.is_none());
            let fragments = hit.highlight.expect("requested highlights");
            (hit.id, fragments["title"].join(" … "))
        })
        .collect()
}

#[tokio::test]
async fn reader_scoped_search_with_typed_writes_and_highlights() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let engine = Engine::open(
        DataConfig {
            dir: dir.path().into(),
            ..Default::default()
        },
        Default::default(),
    )?;
    let books = engine
        .create_managed_index(
            "books",
            CreateIndexRequest {
                mappings: Some(json!({"properties": {"title": {"type": "text"}}})),
                ..Default::default()
            },
        )
        .await?;
    let actions = [
        ("a", "Learning Rust"),
        ("a", "Duplicate"),
        ("b", "Rust Patterns"),
    ]
    .into_iter()
    .map(|(id, title)| BulkAction::Create {
        id: id.into(),
        source: json!({"title": title}),
    })
    .collect();
    let items = books.bulk_items(actions, RefreshPolicy::WaitFor).await?;
    assert!(matches!(items[0].outcome, Ok(WriteOutcome::Created)));
    let duplicate = items[1].outcome.as_ref().unwrap_err();
    assert!(matches!(duplicate.as_ref(), AppError::DocumentExists(_, id) if id == "a"));
    assert!(matches!(items[2].outcome, Ok(WriteOutcome::Created)));

    let owner = ScrollAccess::Reader([1; 32]);
    let other = ScrollAccess::Reader([2; 32]);
    let request = SearchRequest::new(Query::matches("title", "rust"))
        .with_size(1)
        .with_sort(Sort::asc("_id"))
        .with_highlight(HighlightRequest::new("title"))
        .with_source_filter(SourceFilter::None)
        .with_scroll(Duration::from_secs(30));
    let mut first = engine
        .search_as(IndexSelection::One("books"), request, owner)
        .await?;
    let cursor = first.scroll_id.take().unwrap();
    assert_eq!(
        titles(first),
        [("a".into(), "Learning <em>Rust</em>".into())]
    );
    let selected = ScrollSelection::Ids(std::slice::from_ref(&cursor));
    assert!(matches!(
        engine.scroll_page_as(&cursor, None, other).await,
        Err(AppError::Forbidden)
    ));
    assert!(matches!(
        engine.clear_scroll_as(selected, other),
        Err(AppError::Forbidden)
    ));
    let second = engine.scroll_page_as(&cursor, None, owner).await?;
    assert_eq!(
        titles(second),
        [("b".into(), "<em>Rust</em> Patterns".into())]
    );
    assert_eq!(engine.clear_scroll_as(selected, owner)?, 1);
    engine.shutdown().await
}

#[cfg(feature = "server-support")]
#[tokio::test]
async fn prepared_writes_cannot_follow_a_replaced_index() -> Result<()> {
    use bytes::Bytes;
    use tantivy_server_engine::support::DocumentWrite;

    let dir = tempfile::tempdir()?;
    let engine = Engine::open(
        DataConfig {
            dir: dir.path().join("data"),
            ..Default::default()
        },
        Default::default(),
    )?;
    let books = engine
        .create_managed_index("books", Default::default())
        .await?;
    let copy = dir.path().join("snapshot");
    books.snapshot_copy(&copy).await?;

    let mut builder = engine.prepare_bulk().await;
    let source = Bytes::from_static(br#"{"title":"Late write"}"#);
    builder
        .push_document(
            "books",
            DocumentWrite::Index,
            Some("1".into()),
            std::str::from_utf8(&source).unwrap(),
            &source,
        )
        .unwrap();
    let plan = builder.finish();

    let batch = engine.restore_batch();
    let staged =
        tokio::task::spawn_blocking(move || batch.stage_blocking("books".into(), &copy)).await??;
    staged.install().await?;

    let results = plan.execute(RefreshPolicy::WaitFor).await?;
    let retired = results[0].outcome.as_ref().unwrap_err();
    assert!(matches!(retired.as_ref(), AppError::IndexClosed(name) if name == "books"));
    let restored = engine.get_index("books").await?;
    assert!(restored.get_document("1").await?.is_none());
    engine.shutdown().await
}
