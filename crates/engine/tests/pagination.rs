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
