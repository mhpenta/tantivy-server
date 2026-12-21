//! Execute searches against pinned readers and merge hits before paging.
use std::sync::Arc;
use std::time::{Duration, Instant};
use tantivy::query::AllQuery;

use super::{
    agg::execute_aggregations,
    index::{self, query_needs_scoring_for_filter},
    query::{compile_es_query_with_cache, function_score::MinScoreQuery, CompiledQuery},
    result::SearchResult,
    scroll::{PinnedScrollShard, ScrollOptions},
    search::{self, cmp_sort_keys, SortSpec},
    Engine, SearchRequest, SearchResponse,
};
use crate::error::{AppError, Result};

impl Engine {
    pub fn close_scrolls_for_index(&self, name: &str) {
        self.scrolls.close_for_index(name);
    }

    pub fn active_scroll_count(&self) -> usize {
        self.scrolls.active_count()
    }

    pub async fn scroll_page(
        &self,
        scroll_id: &str,
        ttl: Option<Duration>,
    ) -> Result<SearchResponse> {
        self.scrolls.continue_scroll(scroll_id, ttl).await
    }

    pub fn clear_scroll(&self, ids: &[String], all: bool) -> Result<usize> {
        self.scrolls.clear(ids, all)
    }

    pub async fn search(&self, names: &[String], request: SearchRequest) -> Result<SearchResponse> {
        request.validate()?;
        let timeout = request.timeout;
        let search = self.execute_search(names, request);
        match timeout {
            Some(duration) => tokio::time::timeout(duration, search)
                .await
                .map_err(|_| AppError::Timeout)?,
            None => search.await,
        }
    }

    async fn execute_search(
        &self,
        index_names: &[String],
        request: SearchRequest,
    ) -> Result<SearchResponse> {
        let started = Instant::now();
        let mut handles = self.search_targets(index_names).await?;
        handles.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        let tracking = request.track_total_hits;
        if handles.is_empty() {
            return Ok(SearchResult::default().finish(
                started.elapsed().as_millis() as u64,
                0,
                tracking,
            ));
        }
        if let Some(ttl) = request.scroll_ttl {
            let query_val = request.query.as_ref();
            let sort_raw = request.sort.as_ref();
            let min_score = request.min_score;
            let has_explicit_sort = sort_raw.is_some();
            let force_scoring = min_score.is_some() || query_needs_scoring_for_filter(query_val);
            let mut pinned_shards: Vec<PinnedScrollShard> = Vec::with_capacity(handles.len());
            for h in &handles {
                let (searcher, index, fast_field_cache, lifetime) = h.pin_for_scroll().await?;
                let compiled = match query_val {
                    Some(q) => compile_es_query_with_cache(
                        q,
                        &h.schema,
                        &index,
                        Some(Arc::clone(&fast_field_cache)),
                    )?,
                    None => CompiledQuery {
                        query: Box::new(AllQuery),
                        highlight: Default::default(),
                        runtime_error: Default::default(),
                    },
                };
                let effective_query: Box<dyn tantivy::query::Query> = match min_score {
                    Some(ms) => Box::new(MinScoreQuery::new(compiled.query, ms)),
                    None => compiled.query,
                };
                let sort_specs = match sort_raw {
                    Some(s) => SortSpec::parse_es_sort(s, &h.schema)?,
                    None => vec![SortSpec::Score { desc: true }],
                };
                if let Some(first) = pinned_shards.first() {
                    SortSpec::check_compatible(&first.sort_specs, &sort_specs)?;
                }
                pinned_shards.push(PinnedScrollShard {
                    lifetime,
                    index_name: h.name.clone(),
                    searcher,
                    schema: Arc::clone(&h.schema),
                    fast_field_cache,
                    query: effective_query,
                    runtime_error: compiled.runtime_error,
                    sort_specs,
                    hl_spec: compiled.highlight,
                });
            }

            return self
                .scrolls
                .start(
                    pinned_shards,
                    ScrollOptions {
                        page_size: request.size,
                        track_scores: request.track_scores,
                        force_scoring,
                        has_explicit_sort,
                        source_filter: request.source_filter,
                        hl_req: request.highlight,
                        ttl,
                    },
                )
                .await;
        }

        let mut shards = Vec::with_capacity(handles.len());
        for handle in handles {
            shards.push(handle.pin_search().await?);
        }
        let count = shards.len();
        let result = crate::blocking(move || Self::search_pinned(&shards, &request)).await?;
        Ok(result.finish(started.elapsed().as_millis() as u64, count, tracking))
    }

    fn search_pinned(
        shards: &[index::SearchShard],
        request: &SearchRequest,
    ) -> Result<SearchResult> {
        let scoring =
            request.min_score.is_some() || query_needs_scoring_for_filter(request.query.as_ref());
        if let [shard] = shards {
            return shard
                .plan(request, scoring, index::SearchScope::Single)?
                .execute();
        }
        let plans = shards
            .iter()
            .map(|shard| shard.plan(request, scoring, index::SearchScope::Distributed))
            .collect::<Result<Vec<_>>>()?;
        let first = &plans[0];
        for other in &plans[1..] {
            SortSpec::check_compatible(&first.sort_specs, &other.sort_specs)?;
            if let (Some(a), Some(b)) = (&first.collapse, &other.collapse) {
                if a.kind != b.kind {
                    return Err(AppError::Invalid(format!(
                        "incompatible collapse mappings for '{}'",
                        a.field
                    )));
                }
                for (x, y) in a.inner_hits.iter().zip(&b.inner_hits) {
                    SortSpec::check_compatible(&x.sort, &y.sort)?;
                }
            }
        }
        let mut result = if let Some(collapse) = &first.collapse {
            let contexts = plans
                .iter()
                .map(index::ShardPlan::context)
                .collect::<Vec<_>>();
            let (hits, total, max_score) = search::execute_collapsed(&contexts, collapse)?;
            SearchResult {
                hits,
                total,
                max_score,
                aggs: None,
            }
        } else {
            let mut merged = SearchResult::default();
            for plan in &plans {
                let part = plan.execute()?;
                merged.total += part.total;
                if let Some(ms) = part.max_score {
                    merged.max_score = Some(merged.max_score.map_or(ms, |m| m.max(ms)));
                }
                merged.hits.extend(part.hits);
            }
            merged.hits.sort_by(|a, b| match (&a.sort, &b.sort) {
                (Some(sa), Some(sb)) => {
                    cmp_sort_keys(sa, sb, &first.sort_specs).then_with(|| a.index.cmp(&b.index))
                }
                _ => b
                    .score
                    .unwrap_or_default()
                    .total_cmp(&a.score.unwrap_or_default())
                    .then_with(|| a.index.cmp(&b.index))
                    .then_with(|| a.id.cmp(&b.id)),
            });
            merged.hits = merged
                .hits
                .into_iter()
                .skip(request.from)
                .take(request.size)
                .collect();
            merged
        };
        // Index is the final tie-breaker after the document ID. Only add
        // it to returned hits, never to each candidate on a local reader.
        if request.sort.is_some() {
            for hit in &mut result.hits {
                if let Some(keys) = &mut hit.sort {
                    keys.push(search::SortValue::Str(hit.index.clone()));
                }
            }
        }
        if let Some(raw) = request.aggregations.as_ref().filter(|a| !a.is_empty()) {
            let contexts = plans
                .iter()
                .map(index::ShardPlan::agg_context)
                .collect::<Vec<_>>();
            result.aggs = Some(execute_aggregations(raw, &contexts)?);
        }
        for plan in &plans {
            plan.compiled.check_runtime_error()?;
        }
        Ok(result)
    }
}
