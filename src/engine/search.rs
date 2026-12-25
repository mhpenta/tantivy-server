//! Execute single-index hit collection and hydrate the final page from stored sources.

mod collapse;
mod collector;
mod fast_sort;
mod sort;
mod source;
mod top_k;

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use serde_json::Value;
use tantivy::collector::{Collector, Count, SegmentCollector, TopDocs};
use tantivy::query::{EnableScoring, Query};
use tantivy::schema::Value as TantivyValue;
use tantivy::{
    DocAddress, Executor, Score, Searcher, SegmentOrdinal, SegmentReader, TantivyDocument,
};

pub(super) use collapse::{execute_collapsed, CollapseSpec};
pub use collapse::{CollapseKey, CollapsedField, InnerHits};
pub(super) use collector::SegmentSortReaders;
use collector::{SortCandidate, SortedTopDocsCollector};
pub use sort::SortValue;
pub(super) use sort::{cmp_sort_keys, SearchAfter, SortKeys, SortSpec};
pub use source::SourceFilter;
pub(super) use top_k::TopKHeap;

use crate::engine::fast_field_cache::FastFieldCache;
use crate::engine::highlight::HighlightRequest;
use crate::engine::query::{CompiledQuery, HighlightSpec};
use crate::engine::schema::CompiledSchema;
use crate::error::{AppError, Result};

/// Wrapper around any Tantivy `Collector` that forces `requires_scoring() == true`
/// so queries that filter by score (`min_score`, `function_score`) always receive
/// real BM25 scores even during `Count` or `AggregationCollector` execution.
pub struct ScoringCollector<C>(pub C);

impl<C: Collector> Collector for ScoringCollector<C> {
    type Fruit = C::Fruit;
    type Child = C::Child;

    fn for_segment(
        &self,
        segment_local_id: SegmentOrdinal,
        segment: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        self.0.for_segment(segment_local_id, segment)
    }

    fn requires_scoring(&self) -> bool {
        true
    }

    fn merge_fruits(
        &self,
        segment_fruits: Vec<<Self::Child as SegmentCollector>::Fruit>,
    ) -> tantivy::Result<Self::Fruit> {
        self.0.merge_fruits(segment_fruits)
    }
}

#[derive(Debug, Clone)]
pub struct SearchHit {
    pub(crate) addr: DocAddress,
    pub matched_queries: Vec<Arc<str>>,
    pub index: String,
    pub id: String,
    pub score: Option<f64>,
    pub source: Option<Value>,
    pub sort: Option<Vec<SortValue>>,
    pub highlight: Option<BTreeMap<String, Vec<String>>>,
    pub collapse: Option<CollapsedField>,
    pub inner_hits: Option<BTreeMap<String, InnerHits>>,
}

/// Shard-local addresses are meaningful only on the pinned searcher. Collect
/// destinations from the final page, including any collapsed inner hits.
pub(super) fn annotate_hits(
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

/// Per-phase execution timings captured during single-index hit execution.
#[derive(Debug, Clone, Copy, Default)]
pub struct HitPhaseTimings {
    pub search_ms: u64,
    pub hydrate_ms: u64,
}

/// Runs a Tantivy collector using `executor` when provided (multi-threaded segment fan-out)
/// or falls back to the index's default single-threaded executor.
pub fn run_search_with_executor<C: Collector>(
    searcher: &Searcher,
    query: &dyn Query,
    collector: &C,
    executor: Option<&Executor>,
) -> tantivy::Result<C::Fruit> {
    match executor {
        Some(exec) => {
            let enabled_scoring = if collector.requires_scoring() {
                EnableScoring::enabled_from_searcher(searcher)
            } else {
                EnableScoring::disabled_from_searcher(searcher)
            };
            searcher.search_with_executor(query, collector, exec, enabled_scoring)
        }
        None => searcher.search(query, collector),
    }
}

#[derive(Clone, Copy)]
pub(super) struct HitContext<'a> {
    pub(super) searcher: &'a Searcher,
    pub(super) schema: &'a CompiledSchema,
    pub(super) index_name: &'a str,
    pub(super) source_filter: &'a SourceFilter,
    pub(super) hl_req: Option<&'a HighlightRequest>,
    pub(super) hl_spec: Option<&'a HighlightSpec>,
}

#[derive(Clone, Copy)]
pub(super) struct SearchContext<'a> {
    pub(super) hit: HitContext<'a>,
    pub(super) query: &'a dyn Query,
    pub(super) from: usize,
    pub(super) size: usize,
    pub(super) track_total_hits: bool,
    pub(super) track_scores: bool,
    pub(super) force_scoring_for_filter: bool,
    pub(super) sort_specs: &'a [SortSpec],
    pub(super) has_explicit_sort: bool,
    pub(super) search_after: Option<&'a SearchAfter>,
    pub(super) collapse: Option<&'a CollapseSpec>,
    pub(super) fast_field_cache: Option<&'a Arc<FastFieldCache>>,
}

#[derive(Default)]
pub(super) struct HitResult {
    pub(super) hits: Vec<SearchHit>,
    pub(super) total: u64,
    pub(super) max_score: Option<f64>,
    pub(super) timings: HitPhaseTimings,
}

pub(super) fn execute_single_index_hits(
    ctx: SearchContext<'_>,
    executor: Option<&Executor>,
) -> Result<HitResult> {
    let HitContext { searcher, .. } = ctx.hit;
    let SearchContext {
        query,
        from,
        size,
        track_total_hits,
        track_scores,
        force_scoring_for_filter,
        sort_specs,
        search_after,
        collapse,
        fast_field_cache,
        ..
    } = ctx;
    if let Some(col_spec) = collapse {
        return execute_collapsed(&[ctx], col_spec);
    }

    if size == 0 {
        let t_search = Instant::now();
        let total = if track_total_hits {
            if force_scoring_for_filter {
                run_search_with_executor(searcher, query, &ScoringCollector(Count), executor)?
                    as u64
            } else {
                run_search_with_executor(searcher, query, &Count, executor)? as u64
            }
        } else {
            0
        };
        let timings = HitPhaseTimings {
            search_ms: t_search.elapsed().as_millis() as u64,
            hydrate_ms: 0,
        };
        return Ok(HitResult {
            total,
            timings,
            ..Default::default()
        });
    }

    let is_pure_score_desc = sort_specs.len() == 1
        && matches!(sort_specs[0], SortSpec::Score { desc: true })
        && search_after.is_none();

    // Fast path: pure BM25 score descending (both default and explicit `sort: [{"_score": "desc"}]`).
    // When track_total_hits == false, TopDocs runs WITHOUT Count, enabling Tantivy Block-Max WAND!
    if is_pure_score_desc {
        let limit = from + size;
        let t_search = Instant::now();
        let (top_docs, total): (Vec<(Score, DocAddress)>, u64) = if track_total_hits {
            let (td, cnt) = run_search_with_executor(
                searcher,
                query,
                &(TopDocs::with_limit(limit).order_by_score(), Count),
                executor,
            )?;
            (td, cnt as u64)
        } else {
            let td = run_search_with_executor(
                searcher,
                query,
                &TopDocs::with_limit(limit).order_by_score(),
                executor,
            )?;
            let cnt = td.len() as u64;
            (td, cnt)
        };
        let search_ms = t_search.elapsed().as_millis() as u64;
        return hydrate_score_hits(ctx, top_docs, total, search_ms);
    }

    // Fast path: single-field `i64` / `date` sort without scoring or `search_after`.
    // Uses 64-doc batch fast-field lookups, raw monotonic `u64` comparisons, and
    // cross-segment `AtomicU64` threshold pruning.
    let expose_score = track_scores || SortSpec::includes_score(sort_specs);
    let compute_score = expose_score || force_scoring_for_filter;
    let limit = from + size;

    if !compute_score && search_after.is_none() {
        if let Some(fast_collector) = fast_sort::FastNumericSortCollector::try_new(
            sort_specs,
            limit,
            track_total_hits,
            fast_field_cache.cloned(),
            searcher.index().settings().sort_by_field.as_ref(),
        ) {
            let t_search = Instant::now();
            let (candidates, total_matches) =
                run_search_with_executor(searcher, query, &fast_collector, executor)?;
            let search_ms = t_search.elapsed().as_millis() as u64;

            let total = if track_total_hits {
                total_matches
            } else {
                candidates.len() as u64
            };
            return hydrate_sorted_hits(ctx, candidates, total, None, false, search_ms);
        }
    }

    // General path: explicit sort, multi-field sort, `track_scores`, and/or `search_after`.
    // Uses a Tantivy `Collector` with lazy cached fast-field opening, SIMD block-at-a-time
    // `for_each_no_score` when scoring is disabled, and a bounded per-segment top-K heap.

    let collector = SortedTopDocsCollector {
        limit,
        sort_specs: Arc::from(sort_specs),
        search_after: search_after.cloned(),
        expose_score,
        compute_score,
        fast_field_cache: fast_field_cache.cloned(),
    };
    let t_search = Instant::now();
    let (candidates, total_matches, max_score) =
        run_search_with_executor(searcher, query, &collector, executor)?;
    let search_ms = t_search.elapsed().as_millis() as u64;

    hydrate_sorted_hits(
        ctx,
        candidates,
        total_matches,
        max_score,
        expose_score,
        search_ms,
    )
}

/// Executes single-index hits together with an additional Tantivy `Collector` (typically
/// fast-batch and/or native aggregations) in a single postings traversal.
///
/// Caller guarantees `ctx.size > 0` and `ctx.collapse.is_none()`.
pub(super) fn execute_single_index_hits_with_collector<C: Collector>(
    ctx: SearchContext<'_>,
    extra: C,
    executor: Option<&Executor>,
) -> Result<(HitResult, C::Fruit)> {
    let HitContext { searcher, .. } = ctx.hit;
    let SearchContext {
        query,
        from,
        size,
        track_total_hits,
        track_scores,
        force_scoring_for_filter,
        sort_specs,
        search_after,
        fast_field_cache,
        ..
    } = ctx;

    let limit = from + size;
    let is_pure_score_desc = sort_specs.len() == 1
        && matches!(sort_specs[0], SortSpec::Score { desc: true })
        && search_after.is_none();

    if is_pure_score_desc {
        let t_search = Instant::now();
        let (top_docs, total, extra_fruit): (Vec<(Score, DocAddress)>, u64, C::Fruit) =
            if track_total_hits {
                let ((td, cnt), ef) = run_search_with_executor(
                    searcher,
                    query,
                    &((TopDocs::with_limit(limit).order_by_score(), Count), extra),
                    executor,
                )?;
                (td, cnt as u64, ef)
            } else {
                let (td, ef) = run_search_with_executor(
                    searcher,
                    query,
                    &(TopDocs::with_limit(limit).order_by_score(), extra),
                    executor,
                )?;
                let cnt = td.len() as u64;
                (td, cnt, ef)
            };
        let search_ms = t_search.elapsed().as_millis() as u64;
        let hit_result = hydrate_score_hits(ctx, top_docs, total, search_ms)?;
        return Ok((hit_result, extra_fruit));
    }

    let expose_score = track_scores || SortSpec::includes_score(sort_specs);
    let compute_score = expose_score || force_scoring_for_filter;

    if !compute_score && search_after.is_none() {
        if let Some(fast_collector) = fast_sort::FastNumericSortCollector::try_new(
            sort_specs,
            limit,
            track_total_hits,
            fast_field_cache.cloned(),
            searcher.index().settings().sort_by_field.as_ref(),
        ) {
            let t_search = Instant::now();
            let ((candidates, total_matches), extra_fruit) =
                run_search_with_executor(searcher, query, &(fast_collector, extra), executor)?;
            let search_ms = t_search.elapsed().as_millis() as u64;
            let total = if track_total_hits {
                total_matches
            } else {
                candidates.len() as u64
            };
            let hit_result = hydrate_sorted_hits(ctx, candidates, total, None, false, search_ms)?;
            return Ok((hit_result, extra_fruit));
        }
    }

    let collector = SortedTopDocsCollector {
        limit,
        sort_specs: Arc::from(sort_specs),
        search_after: search_after.cloned(),
        expose_score,
        compute_score,
        fast_field_cache: fast_field_cache.cloned(),
    };
    let t_search = Instant::now();
    let ((candidates, total_matches, max_score), extra_fruit) =
        run_search_with_executor(searcher, query, &(collector, extra), executor)?;
    let search_ms = t_search.elapsed().as_millis() as u64;
    let hit_result = hydrate_sorted_hits(
        ctx,
        candidates,
        total_matches,
        max_score,
        expose_score,
        search_ms,
    )?;
    Ok((hit_result, extra_fruit))
}

fn hydrate_score_hits(
    ctx: SearchContext<'_>,
    top_docs: Vec<(Score, DocAddress)>,
    total: u64,
    search_ms: u64,
) -> Result<HitResult> {
    let t_hydrate = Instant::now();
    let max_score = top_docs.first().map(|(s, _)| *s as f64);
    let mut hits = Vec::with_capacity(ctx.size.min(top_docs.len()));
    for (score, addr) in top_docs.into_iter().skip(ctx.from).take(ctx.size) {
        let sort_out = if ctx.has_explicit_sort {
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
    let hydrate_ms = t_hydrate.elapsed().as_millis() as u64;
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

fn hydrate_sorted_hits(
    ctx: SearchContext<'_>,
    candidates: Vec<SortCandidate>,
    total: u64,
    max_score: Option<f64>,
    expose_score: bool,
    search_ms: u64,
) -> Result<HitResult> {
    let t_hydrate = Instant::now();
    let mut hits = Vec::with_capacity(ctx.size.min(candidates.len()));
    for cand in candidates.into_iter().skip(ctx.from).take(ctx.size) {
        let hit_score = if expose_score {
            Some(cand.score as f64)
        } else {
            None
        };
        let sort_out = if ctx.has_explicit_sort || ctx.search_after.is_some() {
            Some(cand.keys.into_vec())
        } else {
            None
        };
        hits.push(hydrate_hit(
            ctx.hit, cand.addr, hit_score, sort_out, None, None,
        )?);
    }
    let hydrate_ms = t_hydrate.elapsed().as_millis() as u64;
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

pub(super) fn hydrate_hit(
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
        hl_req,
        hl_spec,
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

    let source_error = |err| {
        AppError::Internal(format!(
            "invalid stored source for {index_name}/{id}: {err}"
        ))
    };
    let (filtered_source, highlight) = match (hl_req, hl_spec) {
        (Some(req), Some(spec)) => {
            let source = serde_json::from_str(raw_source).map_err(source_error)?;
            spec.prepare_weights(req, searcher, schema)?;
            let highlight = req.highlight_source(&source, spec);
            (source_filter.apply(source), highlight)
        }
        _ => (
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
