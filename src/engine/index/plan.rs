//! Pin a consistent reader for a search and plan execution for one shard.

use std::borrow::Borrow;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Instant;

use chrono::Utc;
use serde_json::Value;
use tantivy::collector::Count;
use tantivy::query::{AllQuery, Query};
use tantivy::Executor;

use super::{ManagedIndex, PinnedReader};
use crate::engine::agg::{
    execute_aggregations, execute_aggregations_with_count, execute_hits_and_aggregations,
    AggContext, CountedAggregations,
};
use crate::engine::query::function_score::MinScoreQuery;
use crate::engine::query::{compile_query, CompiledQuery};
use crate::engine::schema::CompiledSchema;
use crate::engine::scroll::PinnedScrollShard;
use crate::engine::search::{
    annotate_hits, execute_single_index_hits, run_search_with_executor, CollapseSpec, HitContext,
    HitResult, ScoringCollector, SearchAfter, SearchContext, SortSpec,
};
use crate::engine::{result::SearchResult, SearchRequest};
use crate::error::Result;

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

fn search_parallelism() -> usize {
    static CPUS: OnceLock<usize> = OnceLock::new();
    *CPUS.get_or_init(|| {
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(2)
    })
}

fn shared_search_executor() -> Option<Executor> {
    static EXEC: OnceLock<Option<Executor>> = OnceLock::new();
    EXEC.get_or_init(|| {
        let cpus = search_parallelism();
        if cpus <= 1 {
            return None;
        }
        Executor::multi_thread(cpus.clamp(2, 8), "tantivy-search-").ok()
    })
    .clone()
}

fn adaptive_multithread_limit() -> usize {
    (search_parallelism() / 2).max(1)
}

struct InFlightGuard(Arc<AtomicUsize>);

impl InFlightGuard {
    fn enter(counter: &Arc<AtomicUsize>) -> (Self, usize) {
        let active = counter.fetch_add(1, Ordering::AcqRel) + 1;
        (Self(Arc::clone(counter)), active)
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Pinned readers allow hits and aggregations to share the same view even
/// when a commit occurs between searches on different indexes.
pub(in crate::engine) struct SearchShard {
    managed: Arc<ManagedIndex>,
    reader: PinnedReader,
}

pub(in crate::engine) struct ScrollReader {
    pub(in crate::engine) index_name: String,
    pub(in crate::engine) lifetime: Weak<()>,
    schema: Arc<CompiledSchema>,
    reader: PinnedReader,
}

impl ManagedIndex {
    /// Count matches for an owned query, or all documents for `None`.
    pub async fn count(&self, query: Option<Value>) -> Result<u64> {
        self.count_at(query, Utc::now().timestamp_millis()).await
    }

    pub(in crate::engine) async fn count_at(
        &self,
        query: Option<impl Borrow<Value> + Send + 'static>,
        now_ms: i64,
    ) -> Result<u64> {
        let PinnedReader {
            searcher,
            index,
            cache,
        } = self.read_handle().await?.pin();
        let schema = Arc::clone(&self.schema);
        let in_flight = Arc::clone(&self.in_flight_searches);
        crate::blocking(move || {
            let (_guard, active) = InFlightGuard::enter(&in_flight);
            let exec_opt =
                if active <= adaptive_multithread_limit() && searcher.segment_readers().len() > 1 {
                    shared_search_executor()
                } else {
                    None
                };
            let count = match query.as_ref().map(Borrow::borrow) {
                Some(q) => {
                    let compiled = compile_query(q, &schema, &index, Some(&cache), false, now_ms)?;
                    compiled.execute(|query| {
                        Ok(if query_needs_scoring_for_filter(Some(q)) {
                            run_search_with_executor(
                                &searcher,
                                query,
                                &ScoringCollector(Count),
                                exec_opt.as_ref(),
                            )? as u64
                        } else {
                            run_search_with_executor(&searcher, query, &Count, exec_opt.as_ref())?
                                as u64
                        })
                    })?
                }
                None => run_search_with_executor(&searcher, &AllQuery, &Count, exec_opt.as_ref())?
                    as u64,
            };
            Ok(count)
        })
        .await
    }

    pub(in crate::engine) async fn pin_for_scroll(&self) -> Result<ScrollReader> {
        let handle = self.read_handle().await?;
        Ok(ScrollReader {
            index_name: self.name.clone(),
            // Capture the same opening as the reader, even if the UUID is reused.
            lifetime: Arc::downgrade(&handle.scroll_lifetime),
            schema: Arc::clone(&self.schema),
            reader: handle.pin(),
        })
    }

    pub(in crate::engine) async fn pin_search(self: Arc<Self>) -> Result<SearchShard> {
        let reader = self.read_handle().await?.pin();
        Ok(SearchShard {
            managed: self,
            reader,
        })
    }
}

struct QueryPlan {
    compiled: CompiledQuery,
    agg_query: Option<Box<dyn Query>>,
    sort_specs: Vec<SortSpec>,
}

impl PinnedReader {
    fn plan(
        &self,
        schema: &CompiledSchema,
        request: &SearchRequest,
        now_ms: i64,
    ) -> Result<QueryPlan> {
        let mut compiled = match &request.query {
            Some(q) => compile_query(
                q,
                schema,
                &self.index,
                Some(&self.cache),
                request.size > 0 || request.aggregations.is_some(),
                now_ms,
            )?,
            None => CompiledQuery::match_all(now_ms),
        };
        if let Some(ms) = request.min_score {
            compiled.query = Box::new(MinScoreQuery::new(compiled.query, ms));
        }
        // Only a request with both aggregations and a post-filter needs two queries.
        let mut agg_query = None;
        if let Some(filter) = &request.post_filter {
            if request.aggregations.as_ref().is_some_and(|a| !a.is_empty()) {
                agg_query = Some(compiled.query.box_clone());
            }
            compiled = compiled.with_post_filter(filter, schema, &self.index, &self.cache)?;
        }
        let sort_specs = match &request.sort {
            Some(sort) => SortSpec::parse_es_sort(sort, schema)?,
            None => vec![SortSpec::Score { desc: true }],
        };
        Ok(QueryPlan {
            compiled,
            agg_query,
            sort_specs,
        })
    }
}

impl ScrollReader {
    pub(in crate::engine) fn plan(
        self,
        request: &SearchRequest,
        now_ms: i64,
    ) -> Result<PinnedScrollShard> {
        let plan = self.reader.plan(&self.schema, request, now_ms)?;
        Ok(PinnedScrollShard {
            lifetime: self.lifetime,
            index_name: self.index_name,
            searcher: self.reader.searcher,
            schema: self.schema,
            fast_field_cache: self.reader.cache,
            compiled: plan.compiled,
            sort_specs: plan.sort_specs,
        })
    }
}

impl SearchShard {
    pub(in crate::engine) fn plan<'a>(
        &'a self,
        request: &'a SearchRequest,
        scoring: bool,
        scope: SearchScope,
        now_ms: i64,
    ) -> Result<ShardPlan<'a>> {
        let started = Instant::now();
        let schema = &self.managed.schema;
        let QueryPlan {
            compiled,
            agg_query,
            mut sort_specs,
        } = self.reader.plan(schema, request, now_ms)?;
        // Distributed search_after needs a stable ID tie-breaker. Scrolls
        // carry the pinned segment and document address in their own cursor.
        let global_cursor = scope == SearchScope::Distributed && request.sort.is_some();
        if global_cursor
            && !sort_specs
                .iter()
                .any(|spec| matches!(spec, SortSpec::Id { .. }))
        {
            sort_specs.push(SortSpec::Id { desc: false });
        }

        let search_after = request
            .search_after
            .as_deref()
            .map(|values| {
                SearchAfter::parse(
                    values,
                    &sort_specs,
                    global_cursor.then_some(&self.managed.name),
                )
            })
            .transpose()?;

        let collapse_spec = match &request.collapse {
            Some(c) if !c.is_null() => Some(CollapseSpec::from_es(c, request.size, schema)?),
            _ => None,
        };

        Ok(ShardPlan {
            shard: self,
            request,
            scoring,
            scope,
            compiled,
            agg_query,
            sort_specs,
            search_after,
            collapse: collapse_spec,
            compile_ms: started.elapsed().as_millis() as u64,
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) enum SearchScope {
    Single,
    Distributed,
}

pub(in crate::engine) struct ShardPlan<'a> {
    shard: &'a SearchShard,
    request: &'a SearchRequest,
    scoring: bool,
    scope: SearchScope,
    pub(in crate::engine) compiled: CompiledQuery,
    agg_query: Option<Box<dyn Query>>,
    pub(in crate::engine) sort_specs: Vec<SortSpec>,
    search_after: Option<SearchAfter>,
    pub(in crate::engine) collapse: Option<CollapseSpec>,
    compile_ms: u64,
}

impl ShardPlan<'_> {
    pub(in crate::engine) fn agg_context(&self) -> AggContext<'_> {
        self.agg_context_with_executor(None)
    }

    fn agg_context_with_executor<'a>(&'a self, executor: Option<&'a Executor>) -> AggContext<'a> {
        AggContext {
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

    pub(in crate::engine) fn context(&self) -> SearchContext<'_> {
        let request = self.request;
        let (from, size) = if self.scope == SearchScope::Distributed && self.collapse.is_none() {
            (0, request.from + request.size)
        } else {
            (request.from, request.size)
        };
        SearchContext {
            hit: HitContext {
                searcher: &self.shard.reader.searcher,
                schema: &self.shard.managed.schema,
                index_name: &self.shard.managed.name,
                source_filter: &request.source_filter,
                hl_req: request.highlight.as_ref(),
                hl_spec: Some(&self.compiled.highlight),
            },
            query: &*self.compiled.query,
            from,
            size,
            track_total_hits: request.track_total_hits.enabled(),
            track_scores: request.track_scores,
            force_scoring_for_filter: self.scoring,
            sort_specs: &self.sort_specs,
            has_explicit_sort: request.sort.is_some(),
            search_after: self.search_after.as_ref(),
            collapse: self.collapse.as_ref(),
            fast_field_cache: Some(&self.shard.reader.cache),
        }
    }

    pub(in crate::engine) fn annotate_hits(&self, result: &mut SearchResult) -> Result<()> {
        annotate_hits(
            &self.compiled,
            &self.shard.reader.searcher,
            &self.shard.managed.name,
            &mut result.hits,
        )
    }

    pub(in crate::engine) fn execute(&self) -> Result<SearchResult> {
        let t_total = Instant::now();
        let shard = self.shard;
        let request = self.request;
        let compiled = &self.compiled;
        let compile_ms = self.compile_ms;
        let has_explicit_sort = request.sort.is_some();
        let ctx = self.context();
        let searcher = &shard.reader.searcher;
        let fast_field_cache = &shard.reader.cache;
        let index_name = &shard.managed.name;
        let track_total_hits = request.track_total_hits.enabled();
        let aggs_owned = request
            .aggregations
            .as_ref()
            .filter(|_| self.scope == SearchScope::Single);
        let (_guard, active_searches) = InFlightGuard::enter(&shard.managed.in_flight_searches);
        let num_segments = searcher.segment_readers().len();
        // Use the multi-thread segment executor when concurrency is low so a single
        // query fans out across CPU cores; fall back to single-thread per-query execution
        // under high concurrency to prevent Rayon queue head-of-line blocking.
        let exec_opt = if active_searches <= adaptive_multithread_limit() && num_segments > 1 {
            shared_search_executor()
        } else {
            None
        };
        let agg_ctx = self.agg_context_with_executor(exec_opt.as_ref());
        let parallel_segments = exec_opt.is_some();

        // Fast single-pass path for aggregation-only queries (`size: 0` + `aggs` without
        // `collapse`): avoid scanning the index twice (once for `Count`, once for `aggs`).
        // A post-filter changes hits.total independently of the bucket counts.
        if let Some(aggs_map) = aggs_owned.filter(|aggs| {
            ctx.size == 0 && self.collapse.is_none() && self.agg_query.is_none() && !aggs.is_empty()
        }) {
            let t_aggs = Instant::now();
            let CountedAggregations {
                values: aggs,
                total,
            } = execute_aggregations_with_count(aggs_map, &[agg_ctx], track_total_hits)?;
            let aggs_ms = t_aggs.elapsed().as_millis() as u64;
            compiled.check_runtime_error()?;
            let total_ms = compile_ms + t_total.elapsed().as_millis() as u64;
            if total_ms >= slow_query_threshold_ms() {
                tracing::warn!(
                    index = %index_name,
                    total_ms,
                    compile_ms,
                    search_ms = 0u64,
                    hydrate_ms = 0u64,
                    aggs_ms,
                    total_hits = total,
                    returned_hits = 0usize,
                    segments = num_segments,
                    active_searches,
                    parallel_segments = false,
                    track_total_hits,
                    has_sort = has_explicit_sort,
                    has_highlight = request.highlight.is_some(),
                    has_aggs = true,
                    ff_cache_hits = fast_field_cache.hit_count(),
                    ff_cache_misses = fast_field_cache.miss_count(),
                    "slow search query"
                );
            }
            return Ok(SearchResult {
                total,
                aggs: Some(aggs),
                ..Default::default()
            });
        }

        let (
            HitResult {
                hits,
                total,
                max_score,
                timings: hit_timings,
            },
            aggs,
            aggs_ms,
        ) = if let Some(aggs_map) = aggs_owned.filter(|aggs| {
            ctx.size > 0 && self.collapse.is_none() && self.agg_query.is_none() && !aggs.is_empty()
        }) {
            let t_fused = Instant::now();
            let (hit_res, aggs) =
                execute_hits_and_aggregations(ctx, aggs_map, agg_ctx, exec_opt.as_ref())?;
            let fused_ms = t_fused.elapsed().as_millis() as u64;
            let extra_aggs_ms = fused_ms
                .saturating_sub(hit_res.timings.search_ms)
                .saturating_sub(hit_res.timings.hydrate_ms);
            (hit_res, Some(aggs), extra_aggs_ms)
        } else {
            let hit_res = execute_single_index_hits(ctx, exec_opt.as_ref())?;
            compiled.check_runtime_error()?;

            let t_aggs = Instant::now();
            let aggs = match aggs_owned {
                Some(a) if !a.is_empty() => Some(execute_aggregations(a, &[agg_ctx])?),
                _ => None,
            };
            let aggs_ms = t_aggs.elapsed().as_millis() as u64;
            (hit_res, aggs, aggs_ms)
        };

        compiled.check_runtime_error()?;

        let total_ms = compile_ms + t_total.elapsed().as_millis() as u64;
        if total_ms >= slow_query_threshold_ms() {
            tracing::warn!(
                index = %index_name,
                total_ms,
                compile_ms,
                search_ms = hit_timings.search_ms,
                hydrate_ms = hit_timings.hydrate_ms,
                aggs_ms,
                total_hits = total,
                returned_hits = hits.len(),
                segments = num_segments,
                active_searches,
                parallel_segments,
                track_total_hits,
                has_sort = has_explicit_sort,
                has_highlight = request.highlight.is_some(),
                has_aggs = aggs_owned.as_ref().is_some_and(|a| !a.is_empty()),
                ff_cache_hits = fast_field_cache.hit_count(),
                ff_cache_misses = fast_field_cache.miss_count(),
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
}

pub(in crate::engine) fn query_needs_scoring_for_filter(raw: Option<&Value>) -> bool {
    let Some(v) = raw else {
        return false;
    };
    match v {
        Value::Object(map) => {
            if map.contains_key("function_score") {
                return true;
            }
            map.values()
                .any(|child| query_needs_scoring_for_filter(Some(child)))
        }
        Value::Array(arr) => arr
            .iter()
            .any(|child| query_needs_scoring_for_filter(Some(child))),
        _ => false,
    }
}
