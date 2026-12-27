//! Execute a planned shard and combine hit collection with aggregations
//! when they can share the same query and collector traversal.

use serde_json::{Map, Value};
use std::sync::OnceLock;
use std::time::Instant;
use tantivy::Executor;

use crate::agg::{
    execute_aggregations, execute_aggregations_with_count, execute_hits_and_aggregations,
    AggContext, CountedAggregations,
};
use crate::error::Result;
use crate::result::SearchResult;
use crate::search::{
    annotate_hits, execute_single_index_hits, segment_executor, CandidatePage, HitContext,
    HitResult, InFlightGuard, ShardPlan,
};

const DEFAULT_SLOW_QUERY_MS: u64 = 200;

fn slow_query_threshold_ms() -> u64 {
    static THRESHOLD: OnceLock<u64> = OnceLock::new();
    *THRESHOLD.get_or_init(|| {
        std::env::var("TANTIVY_SERVER_SLOW_QUERY_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(DEFAULT_SLOW_QUERY_MS)
    })
}

impl ShardPlan<'_> {
    pub(super) fn agg_context(&self) -> AggContext<'_> {
        self.agg_context_with_executor(None)
    }

    fn agg_context_with_executor<'a>(&'a self, executor: Option<&'a Executor>) -> AggContext<'a> {
        AggContext {
            deadline: self.deadline,
            query: self.agg_query.as_deref().unwrap_or(&*self.compiled.query),
            searcher: &self.shard.reader.searcher,
            schema: &self.shard.managed.schema,
            index: &self.shard.reader.index,
            index_name: &self.shard.managed.name,
            compiled: Some(&self.compiled),
            force_scoring: self.scoring,
            fast_field_cache: Some(&self.shard.reader.cache),
            executor,
        }
    }

    pub(super) fn annotate_hits(&self, result: &mut SearchResult) -> Result<()> {
        self.deadline.check()?;
        annotate_hits(
            &self.compiled,
            &self.shard.reader.searcher,
            &self.shard.managed.name,
            &mut result.hits,
        )
    }

    pub(super) fn collect_page(
        &self,
        slot: usize,
        page: &mut CandidatePage<'_>,
    ) -> Result<HitContext<'_>> {
        let (_guard, active) = InFlightGuard::enter(&self.shard.managed.in_flight_searches);
        let segments = self.shard.reader.searcher.segment_readers().len();
        let executor = segment_executor(active, segments);
        let start = Instant::now();
        let ctx = self.context();
        page.collect(slot, ctx, executor.as_ref())?;
        self.deadline.check()?;
        self.compiled.check_runtime_error()?;
        let search_ms = crate::millis(start.elapsed());
        if self.compile_ms.saturating_add(search_ms) >= slow_query_threshold_ms() {
            tracing::warn!(index=%self.shard.managed.name,search_ms,compile_ms=self.compile_ms,segments, "slow shard collection");
        }
        Ok(ctx.hit)
    }

    pub(super) fn execute(&self) -> Result<SearchResult> {
        let started = Instant::now();
        let (_guard, active_searches) =
            InFlightGuard::enter(&self.shard.managed.in_flight_searches);
        let segments = self.shard.reader.searcher.segment_readers().len();
        let executor = segment_executor(active_searches, segments);
        let ShardCollection {
            hits:
                HitResult {
                    hits,
                    total,
                    max_score,
                    timings,
                },
            aggs,
            aggs_ms,
        } = self.collect(executor.as_ref())?;
        self.deadline.check()?;
        self.compiled.check_runtime_error()?;

        let total_ms = self
            .compile_ms
            .saturating_add(crate::millis(started.elapsed()));
        if total_ms >= slow_query_threshold_ms() {
            let cache = &self.shard.reader.cache;
            tracing::warn!(
                index = %self.shard.managed.name,
                total_ms,
                compile_ms = self.compile_ms,
                search_ms = timings.search_ms,
                hydrate_ms = timings.hydrate_ms,
                aggs_ms,
                total_hits = total,
                returned_hits = hits.len(),
                segments,
                active_searches,
                parallel_segments = executor.is_some(),
                track_total_hits = self.request.track_total_hits.enabled(),
                has_sort = self.sort.is_explicit(),
                has_highlight = self.request.highlight.is_some(),
                has_aggs = aggs.is_some(),
                ff_cache_hits = cache.hit_count(),
                ff_cache_misses = cache.miss_count(),
                "slow search query"
            );
        }
        Ok(SearchResult {
            hits,
            total,
            max_score,
            aggs,
        })
    }

    fn collect(&self, executor: Option<&Executor>) -> Result<ShardCollection> {
        let ctx = self.context();
        // This path is only used for single-index requests.
        let Some(aggs) = self
            .request
            .aggregations
            .as_ref()
            .filter(|aggs| !aggs.is_empty())
        else {
            return Ok(ShardCollection {
                hits: execute_single_index_hits(ctx, executor)?,
                aggs: None,
                aggs_ms: 0,
            });
        };
        let aggs = aggs.as_ref();
        let agg_ctx = self.agg_context_with_executor(executor);

        // Collapse needs its own collector. A post-filter changes the hit set
        // independently of the buckets, so those queries also run separately.
        let (hits, values, aggs_ms) = if self.collapse.is_some() || self.agg_query.is_some() {
            let hits = execute_single_index_hits(ctx, executor)?;
            self.deadline.check()?;
            self.compiled.check_runtime_error()?;
            let started = Instant::now();
            let values = execute_aggregations(aggs, &[agg_ctx])?;
            (hits, values, crate::millis(started.elapsed()))
        } else if ctx.size == 0 {
            let started = Instant::now();
            let CountedAggregations { values, total } =
                execute_aggregations_with_count(aggs, &[agg_ctx], ctx.track_total_hits.enabled())?;
            let hits = HitResult {
                total,
                ..HitResult::default()
            };
            (hits, values, crate::millis(started.elapsed()))
        } else {
            let started = Instant::now();
            let (hits, values) = execute_hits_and_aggregations(ctx, aggs, agg_ctx, executor)?;
            let aggs_ms = crate::millis(started.elapsed())
                .saturating_sub(hits.timings.search_ms)
                .saturating_sub(hits.timings.hydrate_ms);
            (hits, values, aggs_ms)
        };
        Ok(ShardCollection {
            hits,
            aggs: Some(values),
            aggs_ms,
        })
    }
}

struct ShardCollection {
    hits: HitResult,
    aggs: Option<Map<String, Value>>,
    aggs_ms: u64,
}
