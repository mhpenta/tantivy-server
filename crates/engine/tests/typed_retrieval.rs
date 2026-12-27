//! One engine can return different Rust documents and JSON from the same readers.

use std::error::Error;
use std::time::Duration;

use serde::Deserialize;
use serde_json::{json, Value};
use tantivy_server_engine::{
    aggregation::Metric, Aggregation, AppError, BulkAction, Collapse, CreateIndexRequest,
    DataConfig, Engine, FieldMapping, HighlightRequest, IndexSelection, InnerHitsRequest, Mapping,
    Query, RefreshPolicy, Result, ScrollAccess, ScrollSelection, SearchRequest, Sort, SourceFilter,
};

const BOOKS: IndexSelection<'static> = IndexSelection::One("books");

// These types deliberately don't implement Clone, Default or Serialize.
#[derive(Debug, Deserialize, PartialEq)]
struct Book {
    title: String,
    price: i64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Price {
    price: i64,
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
    let fields = Mapping::new()
        .field(
            "title",
            FieldMapping::text().with_subfield("raw", FieldMapping::keyword()),
        )
        .field("genre", FieldMapping::keyword())
        .field("price", FieldMapping::long())
        .object("author", Mapping::new().field("name", FieldMapping::text()));
    let books = engine
        .create_managed_index("books", CreateIndexRequest::default().with_mapping(fields))
        .await?;
    let actions = [("a", "Rust patterns", 10), ("b", "Rust tools", 20)]
        .into_iter()
        .map(|(id, title, price)| BulkAction::Create {
            id: id.into(),
            source: json!({
                "title":title, "genre":"tech", "price":price,
                "author":[{"name":"Zoë","private":"hidden"}],
                "author.name":"Ari", "description":"unused"
            }),
        })
        .collect();
    for item in books.bulk_items(actions, RefreshPolicy::WaitFor).await? {
        item.outcome.unwrap();
    }
    Ok((dir, engine))
}

fn prices() -> SourceFilter {
    SourceFilter::Filter {
        includes: vec!["price".into()],
        excludes: Vec::new(),
    }
}

fn ordered() -> SearchRequest {
    SearchRequest::default().with_sort(Sort::asc("price"))
}

#[tokio::test]
async fn typed_reads_and_search_share_the_json_index() -> Result<()> {
    let (_dir, engine) = fixture().await?;
    let books = engine.get_index("books").await?;
    let source = books.get_document_typed::<Book>("a").await?.unwrap();
    assert_eq!(source.title, "Rust patterns");
    assert_eq!(source.price, 10);
    assert!(books.get_document_typed::<Book>("missing").await?.is_none());
    let read = engine
        .get_document_typed::<Book>("books", "a".into())
        .await?;
    assert_eq!(read.index, "books");
    assert_eq!(read.id, "a");
    assert_eq!(read.source, Some(source));
    let req = ordered().with_aggregation("mean", Aggregation::avg("price"));
    let page = engine.search_typed::<Book>(BOOKS, req.clone()).await?;
    assert_eq!(page.hits[0].source, read.source);
    assert_eq!(
        page.aggregation::<Metric>("mean")?.unwrap().value,
        Some(15.0)
    );
    let json = engine.search(BOOKS, req).await?;
    assert_eq!(json.hits[0].source, books.get_document("a").await?);
    assert_eq!(page.hits[0].sort, json.hits[0].sort);
    assert_eq!(page.total, json.total);
    assert_eq!(page.aggregations, json.aggregations);
    engine.shutdown().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn type_mismatches_identify_the_document_and_retain_the_cause() -> Result<()> {
    let (_dir, engine) = fixture().await?;
    let books = engine.get_index("books").await?;
    let err = books.get_document_typed::<Price>("a").await.unwrap_err();
    assert!(
        matches!(&err, AppError::DocumentDecode { index, id, .. } if index == "books" && id == "a")
    );
    assert!(err.source().is_some());
    let err = engine
        .search_typed::<Book>(BOOKS, ordered().with_source_filter(prices()))
        .await
        .unwrap_err();
    assert!(
        matches!(err, AppError::DocumentDecode { index, id, .. } if index == "books" && id == "a")
    );
    let omitted = engine
        .search_typed::<Price>(BOOKS, ordered().with_source_filter(SourceFilter::None))
        .await?;
    assert!(omitted.hits.iter().all(|hit| hit.source.is_none()));
    engine.shutdown().await
}

#[tokio::test]
async fn projected_and_hidden_fields_still_highlight_including_inner_hits() -> Result<()> {
    let (_dir, engine) = fixture().await?;
    let req = SearchRequest::new(Query::matches("title", "rust"))
        .with_sort(Sort::asc("price"))
        .with_source_filter(prices())
        .with_highlight(HighlightRequest::new("title"))
        .with_collapse(
            Collapse::new("genre")
                .with_inner_hits(
                    InnerHitsRequest::new("hidden")
                        .with_source_filter(SourceFilter::None)
                        .with_highlight(HighlightRequest::new("title")),
                )
                .with_inner_hits(
                    InnerHitsRequest::new("cheapest")
                        .with_source_filter(prices())
                        .with_sort(Sort::asc("price"))
                        .with_size(1),
                ),
        );
    let page = engine.search_typed::<Price>(BOOKS, req).await?;
    let hit = &page.hits[0];
    assert_eq!(hit.source.as_ref().unwrap().price, 10);
    assert_eq!(
        hit.highlight.as_ref().unwrap()["title"][0],
        "<em>Rust</em> patterns"
    );
    let groups = hit.inner_hits.as_ref().unwrap();
    assert_eq!(
        groups["cheapest"].hits[0].source.as_ref().unwrap().price,
        10
    );
    assert_eq!(groups["hidden"].hits.len(), 2);
    for inner in &groups["hidden"].hits {
        assert!(inner.source.is_none());
        assert!(inner.highlight.as_ref().unwrap()["title"][0].contains("<em>Rust</em>"));
    }
    engine.shutdown().await
}

#[tokio::test]
async fn highlight_projection_preserves_multi_fields_dotted_keys_and_nested_arrays() -> Result<()> {
    let (_dir, engine) = fixture().await?;
    for (field, query) in [
        ("title.raw", Query::term("title.raw", "Rust patterns")),
        ("author.name", Query::matches("author.name", "Zoë")),
        ("author.name", Query::matches("author.name", "Ari")),
    ] {
        let req = SearchRequest::new(query).with_highlight(HighlightRequest::new(field));
        let full = engine.search_typed::<Book>(BOOKS, req.clone()).await?;
        assert!(full.hits[0].highlight.is_some());
        for filter in [
            prices(),
            SourceFilter::None,
            SourceFilter::Filter {
                includes: vec!["author.*".into()],
                excludes: vec!["author.private".into()],
            },
        ] {
            let projected = engine
                .search(BOOKS, req.clone().with_source_filter(filter.clone()))
                .await?;
            assert_eq!(projected.hits[0].highlight, full.hits[0].highlight);
            let raw = engine
                .get_index("books")
                .await?
                .get_document(&projected.hits[0].id)
                .await?
                .unwrap();
            assert_eq!(projected.hits[0].source, filter.apply(raw));
        }
    }
    engine.shutdown().await
}

#[tokio::test]
async fn only_the_global_page_must_decode() -> Result<()> {
    let (_dir, engine) = fixture().await?;
    let other = engine
        .create_managed_index(
            "other",
            CreateIndexRequest::default()
                .with_mapping(Mapping::new().field("price", FieldMapping::long())),
        )
        .await?;
    other
        .put_document("c", json!({"price":30}), RefreshPolicy::WaitFor)
        .await?;
    let page = engine
        .search_typed::<Book>(IndexSelection::All, ordered().with_size(1))
        .await?;
    assert_eq!(page.hits[0].id, "a");
    let result = engine
        .search_typed::<Book>(IndexSelection::All, ordered().with_offset(2))
        .await;
    assert!(
        matches!(result, Err(AppError::DocumentDecode { index, id, .. }) if index == "other" && id == "c")
    );
    engine.shutdown().await
}

#[tokio::test]
async fn typed_scroll_decodes_before_publishing_or_advancing() -> Result<()> {
    let (_dir, engine) = fixture().await?;
    let request = ordered().with_size(1).with_scroll(Duration::from_secs(30));
    let failed = engine.search_typed::<Price>(BOOKS, request.clone()).await;
    assert!(matches!(failed, Err(AppError::DocumentDecode { .. })));
    assert_eq!(engine.active_scroll_count(), 0);
    let reader = ScrollAccess::Reader([1; 32]);
    let page = engine
        .search_typed_as::<Book>(BOOKS, request, reader)
        .await?;
    assert_eq!(page.hits[0].id, "a");
    let id = page.scroll_id.unwrap();
    let denied = engine
        .scroll_page_typed_as::<Book>(&id, None, ScrollAccess::Reader([2; 32]))
        .await;
    assert!(matches!(denied, Err(AppError::Forbidden)));
    let failed = engine
        .scroll_page_typed_as::<Price>(&id, None, reader)
        .await;
    assert!(matches!(failed, Err(AppError::DocumentDecode { id, .. }) if id == "b"));
    let retried = engine
        .scroll_page_typed_as::<Book>(&id, None, reader)
        .await?;
    assert_eq!(retried.hits[0].source.as_ref().unwrap().price, 20);
    let end = engine.scroll_page_typed::<Value>(&id, None).await?;
    assert!(end.hits.is_empty());
    engine.clear_scroll(ScrollSelection::Ids(&[id]))?;
    engine.shutdown().await
}
