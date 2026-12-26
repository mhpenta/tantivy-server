//! Materialize only the selected hits, using the same reader that collected them.

use std::collections::BTreeMap;
use std::time::Instant;
use tantivy::schema::Value as TantivyValue;
use tantivy::{DocAddress, Score, Searcher, TantivyDocument};

use super::{
    collector::SortedCandidates, CollapsedField, HighlightContext, HitContext, HitPhaseTimings,
    HitResult, InnerHits, SearchContext, SearchHit, SortValue,
};
use crate::error::{AppError, Result};
use crate::query::CompiledQuery;

/// Shard-local addresses are meaningful only on the pinned searcher. Collect
/// destinations from the final page, including any collapsed inner hits.
pub(crate) fn annotate_hits(
    compiled: &CompiledQuery,
    searcher: &Searcher,
    index: &str,
    hits: &mut [SearchHit],
) -> Result<()> {
    if !compiled.has_names() || hits.is_empty() {
        return Ok(());
    }
    let mut page = Vec::new();
    for hit in hits {
        if hit.index == index {
            page.push((hit.addr, &mut hit.matched_queries));
        }
        if let Some(groups) = &mut hit.inner_hits {
            for child in groups.values_mut().flat_map(|group| &mut group.hits) {
                if child.index == index {
                    page.push((child.addr, &mut child.matched_queries));
                }
            }
        }
    }
    let names = compiled.matched_queries(searcher, page.iter().map(|(addr, _)| *addr))?;
    for ((_, destination), matched) in page.into_iter().zip(names) {
        *destination = matched;
    }
    Ok(())
}

pub(super) fn hydrate_score_hits(
    ctx: SearchContext<'_>,
    top_docs: Vec<(Score, DocAddress)>,
    total: u64,
    search_ms: u64,
) -> Result<HitResult> {
    let t_hydrate = Instant::now();
    let max_score = top_docs.first().map(|(s, _)| *s as f64);
    let mut hits = Vec::with_capacity(ctx.size.min(top_docs.len()));
    for (score, addr) in top_docs.into_iter().skip(ctx.from).take(ctx.size) {
        let sort_out = if ctx.sort.is_explicit() {
            Some(vec![SortValue::F64(score as f64)])
        } else {
            None
        };
        hits.push(hydrate_hit(
            ctx.hit,
            addr,
            Some(score as f64),
            sort_out,
            None,
            None,
        )?);
    }
    let hydrate_ms = crate::millis(t_hydrate.elapsed());
    Ok(HitResult {
        hits,
        total,
        max_score,
        timings: HitPhaseTimings {
            search_ms,
            hydrate_ms,
        },
    })
}

pub(super) fn hydrate_sorted_hits(
    ctx: SearchContext<'_>,
    sorted: SortedCandidates,
    search_ms: u64,
) -> Result<HitResult> {
    let SortedCandidates {
        candidates,
        total_matches: total,
        max_score,
    } = sorted;
    let t_hydrate = Instant::now();
    let mut hits = Vec::with_capacity(ctx.size.min(candidates.len()));
    for cand in candidates.into_iter().skip(ctx.from).take(ctx.size) {
        let hit_score = ctx.scores.returns_scores().then_some(f64::from(cand.score));
        let sort_out = if ctx.sort.is_explicit() || ctx.search_after.is_some() {
            Some(cand.keys.into_vec())
        } else {
            None
        };
        hits.push(hydrate_hit(
            ctx.hit, cand.addr, hit_score, sort_out, None, None,
        )?);
    }
    let hydrate_ms = crate::millis(t_hydrate.elapsed());
    Ok(HitResult {
        hits,
        total,
        max_score,
        timings: HitPhaseTimings {
            search_ms,
            hydrate_ms,
        },
    })
}

pub(crate) fn hydrate_hit(
    ctx: HitContext<'_>,
    addr: DocAddress,
    score: Option<f64>,
    sort: Option<Vec<SortValue>>,
    collapse: Option<CollapsedField>,
    inner_hits: Option<BTreeMap<String, InnerHits>>,
) -> Result<SearchHit> {
    let HitContext {
        searcher,
        schema,
        index_name,
        source_filter,
        highlight,
    } = ctx;
    let doc: TantivyDocument = searcher.doc(addr)?;
    let id = doc
        .get_first(schema.id_field)
        .and_then(|v| v.as_str())
        .ok_or_else(|| AppError::Internal(format!("missing stored id in {index_name}")))?
        .to_string();

    let raw_source = doc
        .get_first(schema.source_field)
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            AppError::Internal(format!("missing stored source for {index_name}/{id}"))
        })?;

    let source_error = |source| AppError::InvalidStoredSource {
        index: index_name.to_owned(),
        id: id.clone(),
        source,
    };
    let (filtered_source, highlight) = match highlight {
        Some(HighlightContext { request: req, spec }) => {
            let source = serde_json::from_str(raw_source).map_err(source_error)?;
            let highlight = req.highlight_hit(&source, spec, searcher, schema)?;
            (source_filter.apply(source), highlight)
        }
        None => (
            source_filter
                .read_source(raw_source)
                .map_err(source_error)?,
            None,
        ),
    };

    Ok(SearchHit {
        addr,
        matched_queries: Vec::new(),
        index: index_name.to_string(),
        id,
        score,
        source: filtered_source,
        sort,
        highlight,
        collapse,
        inner_hits,
    })
}
