//! Embedded callers should be able to build a mapped index and decode results without HTTP.
use std::error::Error;
use std::time::Duration;

use serde::Deserialize;
use serde_json::json;
use tantivy_server_engine::{
    aggregation::{BucketOrder, Buckets, CalendarInterval, Metric, Stats},
    Aggregation, AppError, BulkAction, Collapse, CreateIndexRequest, DataConfig, Engine,
    FieldMapping, HighlightRequest, IndexSelection, InnerHitsRequest, Mapping, Query,
    RefreshPolicy, Result, SearchRequest, Sort, SourceFilter,
};

const BOOKS: IndexSelection<'static> = IndexSelection::One("books");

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
        .field("genre", FieldMapping::normalized_keyword("lowercase"))
        .field("price", FieldMapping::long())
        .field("published", FieldMapping::date())
        .object(
            "author",
            Mapping::new().field("name", FieldMapping::keyword()),
        );
    let books = engine
        .create_managed_index("books", CreateIndexRequest::default().with_mapping(fields))
        .await?;
    let actions = [
        ("a", "Rust by example", "Tech", 10, "2024-01-01"),
        ("b", "Rust patterns", "tech", 20, "2024-01-02"),
        ("c", "Rust and patina", "Art", 60, "2024-02-01"),
    ].into_iter().map(|(id, title, genre, price, published)| BulkAction::Create {
        id: id.into(), source: json!({ "title": title, "genre": genre, "price": price, "published": published, "author": {"name":"Ada"} }),
    }).collect();
    for item in books.bulk_items(actions, RefreshPolicy::WaitFor).await? {
        item.outcome.unwrap();
    }
    Ok((dir, engine))
}

#[tokio::test]
async fn typed_metrics_and_nested_buckets_match_the_dsl() -> Result<()> {
    let (_dir, engine) = fixture().await?;
    let request = SearchRequest::new(Query::term("author.name", "Ada"))
        .with_size(0)
        .with_aggregation("prices", Aggregation::stats("price"))
        .with_aggregation("distinct", Aggregation::cardinality("genre"))
        .with_aggregation("count", Aggregation::value_count("price"))
        .with_aggregation("min", Aggregation::min("price"))
        .with_aggregation("max", Aggregation::max("price"))
        .with_aggregation("total", Aggregation::sum("price"))
        .with_aggregation(
            "genres",
            Aggregation::terms("genre", 5)
                .with_order(BucketOrder::KeyAsc)
                .with_min_doc_count(1)
                .with_aggregation("mean", Aggregation::avg("price")),
        )
        .with_aggregation(
            "months",
            Aggregation::date_histogram("published", CalendarInterval::Month),
        );
    let response = engine.search(BOOKS, request).await?;
    let raw = engine.search_es(BOOKS, json!({
        "size":0, "query":{"term":{"author.name":"Ada"}},
        "aggs":{
            "prices":{"stats":{"field":"price"}},
            "distinct":{"cardinality":{"field":"genre"}},
            "count":{"value_count":{"field":"price"}},
            "min":{"min":{"field":"price"}},
            "max":{"max":{"field":"price"}},
            "total":{"sum":{"field":"price"}},
            "genres":{"terms":{"field":"genre","size":5,"order":{"_key":"asc"},"min_doc_count":1},
                "aggs":{"mean":{"avg":{"field":"price"}}}},
            "months":{"date_histogram":{"field":"published","calendar_interval":"1M"}}
        }
    })).await?;
    assert_eq!(
        response.aggregations.as_ref(),
        raw["aggregations"].as_object()
    );
    let stats: Stats = response.aggregation("prices")?.unwrap();
    assert_eq!((stats.count, stats.sum, stats.avg), (3, 90.0, Some(30.0)));
    assert_eq!(
        response
            .aggregation::<Metric<u64>>("distinct")?
            .unwrap()
            .value,
        Some(2)
    );
    assert_eq!(
        response.aggregation::<Metric<u64>>("count")?.unwrap().value,
        Some(3)
    );
    #[derive(Deserialize)]
    struct Summary {
        mean: Metric,
    }
    let groups: Buckets<&str, Summary> = response.aggregation("genres")?.unwrap();
    assert_eq!(groups.sum_other_doc_count, Some(0));
    let actual: Vec<_> = groups
        .buckets
        .iter()
        .map(|b| (b.key, b.doc_count, b.aggregations.mean.value))
        .collect();
    assert_eq!(actual, [("art", 1, Some(60.0)), ("tech", 2, Some(15.0))]);
    let months: Buckets<i64> = response.aggregation("months")?.unwrap();
    assert_eq!(months.buckets[0].key, 1_704_067_200_000);
    assert_eq!(months.buckets[0].doc_count, 2);
    assert_eq!(response.aggregation::<Metric>("absent")?, None);
    let error = response.aggregation::<Metric>("prices").unwrap_err();
    assert!(matches!(&error, AppError::AggregationResult { name, .. } if name == "prices"));
    assert!(error.source().is_some());
    assert!(!error.is_validation_error());
    let empty = engine
        .search(
            BOOKS,
            SearchRequest::new(Query::term("title.raw", "Absent"))
                .with_aggregation("mean", Aggregation::avg("price"))
                .with_aggregation("stats", Aggregation::stats("price")),
        )
        .await?;
    let stats = empty.aggregation::<Stats>("stats")?.unwrap();
    assert_eq!(
        (stats.count, stats.min, stats.max, stats.avg),
        (0, None, None, None)
    );
    assert_eq!(
        empty.aggregation::<Metric>("mean")?,
        Some(Metric { value: None })
    );
    engine.shutdown().await
}

#[tokio::test]
async fn typed_collapse_preserves_inner_sort_projection_and_highlighting() -> Result<()> {
    let (_dir, engine) = fixture().await?;
    let groups = Collapse::new("genre")
        .with_inner_hits(
            InnerHitsRequest::new("first")
                .with_size(1)
                .with_sort(Sort::asc("price"))
                .with_source_filter(SourceFilter::None)
                .with_highlight(HighlightRequest::new("title")),
        )
        .with_inner_hits(
            InnerHitsRequest::new("remaining")
                .with_offset(1)
                .with_sort(Sort::asc("price")),
        );
    let request = SearchRequest::new(Query::matches("title", "rust"))
        .with_sort(Sort::desc("price"))
        .with_collapse(groups);
    let page = engine.search(BOOKS, request).await?.into_es_json();
    let raw = engine.search_es(BOOKS, json!({
        "query":{"match":{"title":"rust"}}, "sort":[{"price":"desc"}],
        "collapse":{"field":"genre","inner_hits":[
            {"name":"first","size":1,"sort":["price"],"_source":false,"highlight":{"fields":{"title":{}}}},
            {"name":"remaining","from":1,"sort":["price"]}
        ]}
    })).await?;
    assert_eq!(page["hits"], raw["hits"]);
    let hits = page["hits"]["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 2);
    let inner = &hits[1]["inner_hits"];
    let first = &inner["first"]["hits"]["hits"][0];
    assert_eq!(first["_id"], "a");
    assert!(first.get("_source").is_none());
    assert_eq!(first["highlight"]["title"][0], "<em>Rust</em> by example");
    assert_eq!(inner["remaining"]["hits"]["hits"][0]["_id"], "b");
    engine.shutdown().await
}

#[tokio::test]
async fn typed_requests_cannot_bypass_validation() -> Result<()> {
    let (_dir, engine) = fixture().await?;
    for collapse in [
        Collapse::new("title"),
        Collapse::new("genre").with_inner_hits(InnerHitsRequest::new("")),
        Collapse::new("genre")
            .with_inner_hits(InnerHitsRequest::new("dup"))
            .with_inner_hits(InnerHitsRequest::new("dup")),
        Collapse::new("genre").with_inner_hits(InnerHitsRequest::new("large").with_size(101)),
        Collapse::new("genre")
            .with_inner_hits(InnerHitsRequest::new("overflow").with_offset(usize::MAX)),
        Collapse::new("genre")
            .with_inner_hits(InnerHitsRequest::new("a").with_size(100))
            .with_inner_hits(InnerHitsRequest::new("b")),
    ] {
        let request = SearchRequest::default().with_collapse(collapse);
        assert!(matches!(
            engine.search(BOOKS, request).await,
            Err(AppError::Invalid(_))
        ));
    }
    let large = SearchRequest::default().with_offset(usize::MAX);
    assert!(matches!(
        engine.search(BOOKS, large).await,
        Err(AppError::ResultWindow {
            size: 10,
            limit: 10_000,
            ..
        })
    ));
    let conflict = SearchRequest::default()
        .with_scroll(Duration::from_secs(10))
        .with_collapse(Collapse::new("genre"));
    assert!(matches!(
        engine.search(BOOKS, conflict).await,
        Err(AppError::ScrollConflict("collapse"))
    ));
    let bad = SearchRequest::from_body(json!({"size": "ten"})).unwrap_err();
    assert!(matches!(bad, AppError::InvalidJson(_)));
    assert!(bad.source().is_some());
    assert!(bad.is_validation_error());
    engine.shutdown().await
}
