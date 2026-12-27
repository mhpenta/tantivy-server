//! Rank candidates globally and fetch stored fields for the selected page.

use serde::Deserialize;
use serde_json::{Map, Value};

use super::{AggContext, PartialAggregation};
use crate::agg::options::or_default;
use crate::compat::render_hit_group;
use crate::error::{AppError, Result};
use crate::highlight::HighlightRequest;
use crate::schema::CompiledSchema;
use crate::search::{
    annotate_hits, execute_single_index_hits, CandidatePage, HighlightContext, HitContext,
    MergeOrder, ScoreMode, SearchContext, SortOrder, SortSpec, SourceFilter,
};

#[derive(Default, Deserialize)]
#[serde(default)]
struct Page {
    #[serde(deserialize_with = "or_default")]
    from: Option<u64>,
    #[serde(deserialize_with = "or_default")]
    size: Option<u64>,
}

struct TopHitsOptions<'a> {
    from: usize,
    size: usize,
    // A different shard schema can require different field handles.
    sort: Option<&'a Value>,
    order: SortOrder,
    source_filter: SourceFilter,
    highlight: Option<HighlightRequest>,
}

impl<'a> TopHitsOptions<'a> {
    fn parse(raw: &'a Map<String, Value>, schema: &CompiledSchema) -> Result<Self> {
        let page = Page::deserialize(raw).map_err(AppError::invalid_json)?;
        let sort = raw.get("sort");
        let order = SortOrder::parse(sort, schema)?;
        let source_filter = SourceFilter::from_es(raw.get("_source"))?;
        let highlight = raw
            .get("highlight")
            .filter(|value| !value.is_null())
            .map(HighlightRequest::from_es_value)
            .transpose()?;
        Ok(Self {
            from: usize::try_from(page.from.unwrap_or(0))
                .map_err(|_| AppError::Invalid("top_hits.from is too large".into()))?,
            size: usize::try_from(page.size.unwrap_or(3))
                .unwrap_or(100)
                .min(100),
            sort,
            order,
            source_filter,
            highlight,
        })
    }

    fn hit<'b>(&'b self, shard: AggContext<'b>) -> HitContext<'b> {
        HitContext {
            searcher: shard.searcher,
            schema: shard.schema,
            index_name: shard.index_name,
            deadline: shard.deadline,
            fast_field_cache: shard.fast_field_cache,
            source_filter: &self.source_filter,
            highlight: self
                .highlight
                .as_ref()
                .zip(shard.compiled)
                .map(|(request, q)| HighlightContext {
                    request,
                    spec: &q.highlight,
                }),
        }
    }
}

fn context<'a>(
    shard: AggContext<'a>,
    hit: HitContext<'a>,
    sort: &'a SortOrder,
    from: usize,
    size: usize,
) -> SearchContext<'a> {
    let available = usize::try_from(shard.searcher.num_docs()).unwrap_or(usize::MAX);
    let from = from.min(available);
    let size = size.min(available).min(usize::MAX - from);
    SearchContext {
        hit,
        query: shard.query,
        from,
        size,
        track_total_hits: crate::search::CountMode::Exact,
        scores: if size == 0 {
            ScoreMode::for_count(shard.force_scoring)
        } else {
            ScoreMode::for_hits(sort, false, shard.force_scoring)
        },
        sort,
        search_after: None,
        collapse: None,
    }
}

pub(super) fn execute(
    raw: &Map<String, Value>,
    shards: &[AggContext<'_>],
) -> Result<PartialAggregation<Value>> {
    let first = shards[0];
    let opts = TopHitsOptions::parse(raw, first.schema)?;
    let result = if shards.len() == 1 {
        let ctx = context(first, opts.hit(first), &opts.order, opts.from, opts.size);
        execute_single_index_hits(ctx, None)?
    } else {
        let window = if opts.size == 0 {
            0
        } else {
            opts.from.saturating_add(opts.size)
        };
        let mut page = CandidatePage::new(&opts.order, MergeOrder::TopHits, window);
        let mut readers = Vec::with_capacity(shards.len());
        for &shard in shards {
            let local;
            let order = match opts.sort {
                Some(sort) if !std::ptr::eq(shard.schema, first.schema) => {
                    local = SortOrder::parse(Some(sort), shard.schema)?;
                    SortSpec::check_compatible(opts.order.specs(), local.specs())?;
                    &local
                }
                _ => &opts.order,
            };
            let hit = opts.hit(shard);
            page.collect(readers.len(), context(shard, hit, order, 0, window), None)?;
            readers.push(hit);
        }
        page.finish(opts.from, &readers)?
    };
    let mut hits = result.hits;
    let total = result.total;
    let max_score = result.max_score;
    for shard in shards {
        if let Some(compiled) = shard.compiled {
            annotate_hits(compiled, shard.searcher, shard.index_name, &mut hits)?;
        }
    }
    let hits = crate::result::decode_hits(hits, Ok, first.deadline)?;
    Ok(PartialAggregation {
        value: render_hit_group(total, max_score, hits),
        total: Some(total),
    })
}
