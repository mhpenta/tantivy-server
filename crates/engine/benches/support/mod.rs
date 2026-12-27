//! Public API workloads on the same four immutable, warmed indexes.
use serde_json::json;
use std::hint::black_box;
use std::time::{Duration, Instant};
use tantivy_server_engine::{
    BulkAction, Collapse, CreateIndexRequest, DataConfig, Engine, HighlightRequest, IndexSelection,
    InnerHitsRequest, Query, RefreshPolicy, Result, ScrollSelection, SearchRequest, Sort,
    SourceFilter, TotalHits, TrackTotalHits,
};

type Counters = fn() -> (u64, u64);
const ONE: IndexSelection<'static> = IndexSelection::One("reports-0");
const DOCS: usize = 4096;

async fn populate(engine: &Engine) -> Result<()> {
    for shard in 0..4 {
        let index = engine
            .create_managed_index(
                &format!("reports-{shard}"),
                CreateIndexRequest {
                    mappings: Some(json!({"properties":{
                        "meta":{"properties":{"title":{"type":"text"},"number":{"type":"long"}}},
                        "rank":{"type":"long"}, "company":{"type":"keyword"}
                    }})),
                    ..Default::default()
                },
            )
            .await?;
        let payload = "unrelated notes ".repeat(256);
        let actions = (0..DOCS).map(|i| BulkAction::Index {
            id:format!("doc-{i:04}"),
            source:json!({"meta":[{"title":"Quarterly revenue and margins","number":i,"extra":payload}],
                "rank":i*4+shard, "company":format!("c{}",i%64)}),
        }).collect();
        for item in index.bulk_items(actions, RefreshPolicy::WaitFor).await? {
            item.outcome.unwrap();
        }
    }
    Ok(())
}

fn report(name: &str, count: u64, start: Instant, counters: Option<Counters>, before: (u64, u64)) {
    let ns = start.elapsed().as_nanos() / u128::from(count);
    if let Some(read) = counters {
        let (calls, bytes) = read();
        println!(
            "{name} calls={} bytes={}",
            (calls - before.0) / count,
            (bytes - before.1) / count
        );
    } else {
        println!("{name} ns={ns}");
    }
}

async fn search(engine: &Engine, selection: IndexSelection<'_>, req: &SearchRequest) -> Result<()> {
    let page = engine.search(selection, req.clone()).await?;
    if let Some(id) = &page.scroll_id {
        let next = engine.scroll_page(id, None).await?;
        assert_eq!(next.hits.len(), req.size());
        assert_ne!(page.hits[0].id, next.hits[0].id);
        assert_eq!(
            engine
                .clear_scroll(ScrollSelection::Ids(std::slice::from_ref(id)))
                .unwrap(),
            1
        );
    }
    assert_eq!(page.hits.len(), req.size());
    if req.track_total_hits() == TrackTotalHits::Threshold(10) {
        assert_eq!(page.total, Some(TotalHits::AtLeast(10)));
    }
    black_box(page);
    Ok(())
}

pub(super) async fn run(counters: Option<Counters>) -> Result<()> {
    if !std::env::args().any(|arg| arg == "--bench") {
        return Ok(());
    }
    let dir = tempfile::tempdir()?;
    let engine = Engine::open(
        DataConfig {
            dir: dir.path().into(),
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap();
    populate(&engine).await?;
    let base = SearchRequest::new(Query::matches("meta.title", "revenue")).with_size(20);
    let ids = base.clone().with_source_filter(SourceFilter::None);
    let highlight = HighlightRequest::new("meta.title");
    let hidden = ids.clone().with_highlight(highlight.clone());
    let full = base.clone().with_highlight(highlight.clone());
    let filtered = full.clone().with_source_filter(SourceFilter::Filter {
        includes: vec!["meta.number".into()],
        excludes: vec![],
    });
    let threshold = TrackTotalHits::Threshold(10);
    for (name, selection, request, iterations) in [
        ("highlight_full", ONE, full.clone(), 250),
        ("highlight_hidden", ONE, hidden.clone(), 250),
        ("highlight_filtered", ONE, filtered.clone(), 250),
        (
            "multi_score",
            IndexSelection::All,
            hidden.clone().with_offset(100),
            40,
        ),
        (
            "multi_sorted",
            IndexSelection::All,
            filtered
                .clone()
                .with_offset(100)
                .with_sort(Sort::asc("rank")),
            40,
        ),
        ("ids", ONE, ids.clone(), 250),
        ("count_exact", ONE, ids.clone().with_size(0), 300),
        (
            "count_threshold",
            ONE,
            ids.clone().with_size(0).with_track_total_hits(threshold),
            300,
        ),
        (
            "score_threshold",
            ONE,
            ids.clone().with_track_total_hits(threshold),
            250,
        ),
        (
            "scroll_pair",
            ONE,
            full.with_sort(Sort::asc("rank"))
                .with_scroll(Duration::from_secs(30)),
            100,
        ),
        (
            "collapse",
            ONE,
            hidden.with_size(5).with_collapse(
                Collapse::new("company").with_inner_hits(
                    InnerHitsRequest::new("reports")
                        .with_size(2)
                        .with_highlight(highlight)
                        .with_source_filter(SourceFilter::None),
                ),
            ),
            80,
        ),
    ] {
        for _ in 0..5 {
            search(&engine, selection, &request).await?;
        }
        let n = if counters.is_some() { 20 } else { iterations };
        let before = counters.map_or((0, 0), |read| read());
        let start = Instant::now();
        for _ in 0..n {
            search(&engine, selection, &request).await?;
        }
        report(name, n, start, counters, before);
    }
    if counters.is_none() {
        let start = Instant::now();
        let mut workers = tokio::task::JoinSet::new();
        for _ in 0..4 {
            let engine = engine.clone();
            let request = filtered.clone();
            workers.spawn(async move {
                for _ in 0..250 {
                    search(&engine, ONE, &request).await?;
                }
                Ok::<_, tantivy_server_engine::AppError>(())
            });
        }
        while let Some(worker) = workers.join_next().await {
            worker??;
        }
        println!(
            "concurrent qps={:.0}",
            1000.0 / start.elapsed().as_secs_f64()
        );
    }
    engine.shutdown().await
}
