//! Fetch each shard's candidate hits, then page the globally sorted result.

use serde::Deserialize;
use serde_json::{Map, Value};

use super::{AggContext, PartialAggregation};
use crate::agg::options::or_default;
use crate::compat::render_hit_group;
use crate::error::{AppError, Result};
use crate::highlight::HighlightRequest;
use crate::schema::CompiledSchema;
use crate::search::{
    annotate_hits, cmp_sort_keys, execute_single_index_hits, HighlightContext, HitContext,
    ScoreMode, SearchContext, SortOrder, SortSpec, SourceFilter,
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
}

pub(super) fn execute(
    raw: &Map<String, Value>,
    shards: &[AggContext<'_>],
) -> Result<PartialAggregation<Value>> {
    let TopHitsOptions {
        from,
        size,
        sort,
        order,
        source_filter,
        highlight,
    } = TopHitsOptions::parse(raw, shards[0].schema)?;
    let window = from.saturating_add(size);
    let mut hits = Vec::new();
    let mut total = 0;
    let mut max_score: Option<f64> = None;
    for &AggContext {
        searcher,
        schema,
        index_name,
        compiled,
        query,
        force_scoring,
        fast_field_cache,
        ..
    } in shards
    {
        let local;
        let local_order = match sort {
            Some(sort) if !std::ptr::eq(schema, shards[0].schema) => {
                local = SortOrder::parse(Some(sort), schema)?;
                SortSpec::check_compatible(order.specs(), local.specs())?;
                &local
            }
            _ => &order,
        };
        let size = window.min(usize::try_from(searcher.num_docs()).unwrap_or(usize::MAX));
        let part = execute_single_index_hits(
            SearchContext {
                hit: HitContext {
                    searcher,
                    schema,
                    index_name,
                    source_filter: &source_filter,
                    highlight: highlight.as_ref().zip(compiled).map(|(request, q)| {
                        HighlightContext {
                            request,
                            spec: &q.highlight,
                        }
                    }),
                },
                query,
                from: 0,
                size,
                track_total_hits: true,
                scores: if size == 0 {
                    ScoreMode::for_count(force_scoring)
                } else {
                    ScoreMode::for_hits(local_order, false, force_scoring)
                },
                sort: local_order,
                search_after: None,
                collapse: None,
                fast_field_cache,
            },
            None,
        )?;

        total += part.total;
        if let Some(s) = part.max_score {
            max_score = Some(max_score.map_or(s, |m| m.max(s)));
        }
        hits.extend(part.hits);
    }
    if shards.len() > 1 {
        hits.sort_by(|a, b| match (&a.sort, &b.sort) {
            (Some(a), Some(b)) => cmp_sort_keys(a, b, order.specs()),
            _ => b
                .score
                .unwrap_or_default()
                .total_cmp(&a.score.unwrap_or_default())
                .then_with(|| a.id.cmp(&b.id)),
        });
    }
    let start = from.min(hits.len());
    let end = window.min(hits.len());
    for shard in shards {
        if let Some(compiled) = shard.compiled {
            annotate_hits(
                compiled,
                shard.searcher,
                shard.index_name,
                &mut hits[start..end],
            )?;
        }
    }
    Ok(PartialAggregation {
        value: render_hit_group(total, max_score, hits.into_iter().skip(from).take(size)),
        total: Some(total),
    })
}
