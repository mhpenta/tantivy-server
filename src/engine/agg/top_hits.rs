//! Fetch each shard's candidate hits, then page the globally sorted result.

use serde::Deserialize;
use serde_json::{json, Map, Value};

use super::{AggContext, PartialAggregation};
use crate::engine::highlight::HighlightRequest;
use crate::engine::request::or_default;
use crate::engine::schema::CompiledSchema;
use crate::engine::search::{
    annotate_hits, cmp_sort_keys, execute_single_index_hits, HitContext, SearchContext, SearchHit,
    SortSpec, SourceFilter,
};
use crate::error::{AppError, Result};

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
    sort_specs: Vec<SortSpec>,
    source_filter: SourceFilter,
    highlight: Option<HighlightRequest>,
}

impl<'a> TopHitsOptions<'a> {
    fn parse(raw: &'a Map<String, Value>, schema: &CompiledSchema) -> Result<Self> {
        let page = Page::deserialize(raw).map_err(AppError::invalid_json)?;
        let sort = raw.get("sort");
        let sort_specs = match sort {
            Some(value) => SortSpec::parse_es_sort(value, schema)?,
            None => vec![SortSpec::Score { desc: true }],
        };
        let source_filter = SourceFilter::from_es(raw.get("_source"))?;
        let highlight = raw
            .get("highlight")
            .filter(|value| !value.is_null())
            .map(HighlightRequest::from_es_value)
            .transpose()?;
        Ok(Self {
            from: page.from.unwrap_or(0) as usize,
            size: page.size.unwrap_or(3).min(100) as usize,
            sort,
            sort_specs,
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
        sort_specs,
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
        let specs = match sort {
            Some(sort) if !std::ptr::eq(schema, shards[0].schema) => {
                local = SortSpec::parse_es_sort(sort, schema)?;
                SortSpec::check_compatible(&sort_specs, &local)?;
                &local
            }
            _ => &sort_specs,
        };
        let part = execute_single_index_hits(
            SearchContext {
                hit: HitContext {
                    searcher,
                    schema,
                    index_name,
                    source_filter: &source_filter,
                    hl_req: highlight.as_ref(),
                    hl_spec: compiled.map(|q| &q.highlight),
                },
                query,
                from: 0,
                size: window.min(searcher.num_docs() as usize),
                track_total_hits: true,
                track_scores: false,
                force_scoring_for_filter: force_scoring,
                sort_specs: specs,
                has_explicit_sort: sort.is_some(),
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
            (Some(a), Some(b)) => cmp_sort_keys(a, b, &sort_specs),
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
    let hits_json: Vec<Value> = hits
        .into_iter()
        .skip(from)
        .take(size)
        .map(SearchHit::into_es_json)
        .collect();
    Ok(PartialAggregation {
        value: json!({
            "hits": {
                "total": { "value": total, "relation": "eq" },
                "max_score": max_score,
                "hits": hits_json
            }
        }),
        total: Some(total),
    })
}
