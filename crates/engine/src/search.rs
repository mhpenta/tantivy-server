//! Execute single-index hit collection and hydrate the final page from stored sources.

mod collapse;
mod collector;
mod count;
mod deadline;
mod distributed;
mod executor;
mod fast_sort;
mod hydrate;
mod ids;
mod plan;
mod request;
mod sort;
mod source;
mod top_k;

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use serde_json::Value;
use tantivy::collector::{Collector, Count, TopDocs};
use tantivy::query::Query;

use tantivy::{DocAddress, Executor, Score, Searcher};

pub(super) use collapse::{execute_collapsed, CollapseSpec};
pub use collapse::{Collapse, CollapseKey, CollapsedField, InnerHits, InnerHitsRequest};
pub(super) use collector::SegmentSortReaders;
use collector::{SortedCandidates, SortedTopDocsCollector};
pub(crate) use count::CountMode;
pub(crate) use deadline::Deadline;
pub(crate) use distributed::{CandidatePage, MergeOrder};
pub(super) use executor::{
    run_search_with_executor, segment_executor, InFlightGuard, ScoringCollector,
};
pub(super) use fast_sort::collect_numeric_page;
pub(super) use hydrate::{annotate_hits, hydrate_hit, DecodeProjected, HitSource};
use hydrate::{hydrate_score_hits, hydrate_sorted_hits};
pub(crate) use ids::page_ids;
pub(super) use plan::{HitPage, Pagination, ScrollPage, SearchScope, ShardPlan};
pub use request::{SearchRequest, TrackTotalHits};
pub(super) use sort::{SearchAfter, SortKeys, SortOrder, SortSpec};
pub use sort::{Sort, SortMissing, SortValue};
pub use source::SourceFilter;
pub(super) use top_k::TopKHeap;

use crate::error::Result;
use crate::fast_field_cache::FastFieldCache;
use crate::highlight::{HighlightRequest, HighlightSpec};
use crate::schema::CompiledSchema;

/// A matching document and the optional metadata requested for it.
#[derive(Debug, Clone)]
pub struct SearchHit<T = Value> {
    pub(crate) addr: DocAddress,
    /// Names of query clauses that matched this document.
    pub matched_queries: Vec<Arc<str>>,
    /// Physical index that produced the hit.
    pub index: String,
    /// Document ID within that index.
    pub id: String,
    /// Relevance score when scoring is enabled.
    pub score: Option<f64>,
    /// Stored document after source filtering, omitted when disabled.
    pub source: Option<T>,
    /// Complete sort tuple to pass to [`SearchRequest::with_search_after`].
    pub sort: Option<Vec<SortValue>>,
    /// Rendered snippets keyed by field name.
    pub highlight: Option<BTreeMap<String, Vec<String>>>,
    /// Group identity when the hit represents a collapsed group.
    pub collapse: Option<CollapsedField>,
    /// Requested group expansions keyed by inner hit name.
    pub inner_hits: Option<BTreeMap<String, InnerHits<T>>>,
}

/// Per-phase execution timings captured during single-index hit execution.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct HitPhaseTimings {
    pub(super) search_ms: u64,
    pub(super) hydrate_ms: u64,
}

#[derive(Clone, Copy)]
pub(super) struct HighlightContext<'a> {
    pub(super) request: &'a HighlightRequest,
    pub(super) spec: &'a HighlightSpec,
}

#[derive(Clone, Copy)]
pub(super) struct HitContext<'a> {
    pub(super) searcher: &'a Searcher,
    pub(super) schema: &'a CompiledSchema,
    pub(super) index_name: &'a str,
    pub(super) deadline: Deadline,
    pub(super) fast_field_cache: Option<&'a Arc<FastFieldCache>>,
    pub(super) source_filter: &'a SourceFilter,
    pub(super) highlight: Option<HighlightContext<'a>>,
}

/// A score needed to decide membership must not leak into field-sorted results.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ScoreMode {
    Skip,
    FilterOnly,
    Return,
}

impl ScoreMode {
    pub(super) fn for_count(filter_requires_score: bool) -> Self {
        if filter_requires_score {
            Self::FilterOnly
        } else {
            Self::Skip
        }
    }

    pub(super) fn for_hits(
        sort: &SortOrder,
        track_scores: bool,
        filter_requires_score: bool,
    ) -> Self {
        if track_scores || SortSpec::includes_score(sort.specs()) {
            Self::Return
        } else {
            Self::for_count(filter_requires_score)
        }
    }

    pub(super) fn requires_scoring(self) -> bool {
        self != Self::Skip
    }

    pub(super) fn returns_scores(self) -> bool {
        self == Self::Return
    }
}

#[derive(Clone, Copy)]
pub(super) struct SearchContext<'a> {
    pub(super) hit: HitContext<'a>,
    pub(super) query: &'a dyn Query,
    pub(super) from: usize,
    pub(super) size: usize,
    pub(super) track_total_hits: CountMode,
    pub(super) scores: ScoreMode,
    pub(super) sort: &'a SortOrder,
    pub(super) search_after: Option<&'a SearchAfter>,
    // Inner hits can request highlighting independently of the outer hits.
    pub(super) collapse: Option<(&'a CollapseSpec, &'a HighlightSpec)>,
}

#[derive(Default)]
pub(super) struct HitResult {
    pub(super) hits: Vec<SearchHit<HitSource>>,
    pub(super) total: u64,
    pub(super) max_score: Option<f64>,
    pub(super) timings: HitPhaseTimings,
}

// Both ordinary searches and searches fused with aggregations must choose
// the same hit collector. Keep the concrete types so Tantivy can specialize
// each traversal (including Block-Max WAND for score-only TopDocs).
enum HitPlan {
    Score { limit: usize },
    Numeric(fast_sort::FastNumericSortCollector),
    Sorted(SortedTopDocsCollector),
}

impl SearchContext<'_> {
    fn hit_plan(self) -> HitPlan {
        let limit = self.from + self.size;
        if self.search_after.is_none()
            && matches!(self.sort.specs(), [SortSpec::Score { desc: true }])
        {
            return HitPlan::Score { limit };
        }
        if !self.scores.requires_scoring() && self.search_after.is_none() {
            if let Some(collector) = fast_sort::FastNumericSortCollector::try_new(
                self.sort.specs(),
                limit,
                self.track_total_hits,
                self.hit.fast_field_cache.cloned(),
                self.hit.searcher.index().settings().sort_by_field.as_ref(),
            ) {
                return HitPlan::Numeric(collector);
            }
        }
        HitPlan::Sorted(SortedTopDocsCollector {
            limit,
            sort_specs: Arc::from(self.sort.specs()),
            search_after: self.search_after.cloned(),
            scores: self.scores,
            fast_field_cache: self.hit.fast_field_cache.cloned(),
        })
    }
}

// Keep Tantivy's score-only result compact. Single-index searches can
// hydrate it directly, and distributed searches can merge it before I/O.
enum Candidates {
    Count(u64),
    Scored {
        docs: Vec<(Score, DocAddress)>,
        total: u64,
    },
    Sorted(SortedCandidates),
}

pub(super) fn execute_single_index_hits(
    ctx: SearchContext<'_>,
    executor: Option<&Executor>,
) -> Result<HitResult> {
    if let Some((spec, _)) = ctx.collapse {
        return execute_collapsed(&[ctx], spec);
    }
    let start = Instant::now();
    let candidates = collect_candidates(ctx, executor)?;
    let search_ms = crate::millis(start.elapsed());
    match candidates {
        Candidates::Count(total) => Ok(HitResult {
            total,
            timings: HitPhaseTimings {
                search_ms,
                hydrate_ms: 0,
            },
            ..Default::default()
        }),
        Candidates::Scored { docs, total } => hydrate_score_hits(ctx, docs, total, search_ms),
        Candidates::Sorted(sorted) => hydrate_sorted_hits(ctx, sorted, search_ms),
    }
}

fn collect_candidates(ctx: SearchContext<'_>, executor: Option<&Executor>) -> Result<Candidates> {
    let searcher = ctx.hit.searcher;
    let query = ctx.query;
    if ctx.size == 0 {
        let total = match ctx.track_total_hits {
            CountMode::Off => 0,
            CountMode::UpTo(limit) if limit <= searcher.num_docs() => {
                count::count_up_to(ctx, limit)?
            }
            _ if ctx.scores.requires_scoring() => {
                run_search_with_executor(searcher, query, &ScoringCollector(Count), executor)?
                    as u64
            }
            _ => run_search_with_executor(searcher, query, &Count, executor)? as u64,
        };
        return Ok(Candidates::Count(total));
    }
    match ctx.hit_plan() {
        HitPlan::Score { limit } => {
            let top = TopDocs::with_limit(limit).order_by_score();
            let (docs, total) = match ctx.track_total_hits {
                CountMode::Off => {
                    let docs = run_search_with_executor(searcher, query, &top, executor)?;
                    let total = docs.len() as u64;
                    (docs, total)
                }
                // A full window may itself prove the lower bound. Only
                // probe further when the retained hits leave it undecided.
                CountMode::UpTo(n) if n <= searcher.num_docs() => {
                    let docs = run_search_with_executor(searcher, query, &top, executor)?;
                    let kept = docs.len() as u64;
                    let total = if docs.len() == limit && kept < n {
                        count::count_up_to(ctx, n)?
                    } else {
                        kept
                    };
                    (docs, total)
                }
                _ => {
                    let (docs, count) =
                        run_search_with_executor(searcher, query, &(top, Count), executor)?;
                    (docs, count as u64)
                }
            };
            Ok(Candidates::Scored { docs, total })
        }
        HitPlan::Numeric(collector) => Ok(Candidates::Sorted(run_search_with_executor(
            searcher, query, &collector, executor,
        )?)),
        HitPlan::Sorted(collector) => Ok(Candidates::Sorted(run_search_with_executor(
            searcher, query, &collector, executor,
        )?)),
    }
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
        track_total_hits,
        ..
    } = ctx;
    let plan = ctx.hit_plan();
    let t_search = Instant::now();
    let (sorted, extra_fruit) = match plan {
        HitPlan::Score { limit } => {
            let (top_docs, total, extra_fruit): (Vec<(Score, DocAddress)>, u64, C::Fruit) =
                if track_total_hits.enabled() {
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
            let search_ms = crate::millis(t_search.elapsed());
            let hit_result = hydrate_score_hits(ctx, top_docs, total, search_ms)?;
            return Ok((hit_result, extra_fruit));
        }

        HitPlan::Numeric(collector) => {
            run_search_with_executor(searcher, query, &(collector, extra), executor)?
        }
        HitPlan::Sorted(collector) => {
            run_search_with_executor(searcher, query, &(collector, extra), executor)?
        }
    };
    let hit_result = hydrate_sorted_hits(ctx, sorted, crate::millis(t_search.elapsed()))?;
    Ok((hit_result, extra_fruit))
}
