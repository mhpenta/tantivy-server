//! Execute searches against pinned readers and merge hits before paging.
use std::time::{Duration, Instant};

use super::{
    agg::execute_aggregations,
    index,
    result::SearchResult,
    search::{self, cmp_sort_keys, SortSpec},
    Engine, IndexSelection, ScrollAccess, ScrollSelection, SearchRequest, SearchResponse,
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
        self.scroll_page_as(scroll_id, ttl, ScrollAccess::Unrestricted)
            .await
    }

    pub(crate) async fn scroll_page_as(
        &self,
        scroll_id: &str,
        ttl: Option<Duration>,
        access: ScrollAccess,
    ) -> Result<SearchResponse> {
        self.scrolls.continue_scroll(scroll_id, ttl, access).await
    }

    /// Release the selected scrolls and return the number removed.
    ///
    /// [`ScrollSelection::Ids`] returns [`AppError::ScrollNotFound`] if no IDs
    /// match. [`ScrollSelection::All`] succeeds even when there are no scrolls.
    pub fn clear_scroll(&self, selection: ScrollSelection<'_>) -> Result<usize> {
        self.clear_scroll_as(selection, ScrollAccess::Unrestricted)
    }

    pub(crate) fn clear_scroll_as(
        &self,
        selection: ScrollSelection<'_>,
        access: ScrollAccess,
    ) -> Result<usize> {
        self.scrolls.clear(selection, access)
    }

    pub async fn search(
        &self,
        selection: IndexSelection<'_>,
        request: SearchRequest,
    ) -> Result<SearchResponse> {
        self.search_as(selection, request, ScrollAccess::Unrestricted)
            .await
    }

    pub(crate) async fn search_as(
        &self,
        selection: IndexSelection<'_>,
        request: SearchRequest,
        access: ScrollAccess,
    ) -> Result<SearchResponse> {
        request.validate()?;
        let timeout = request.timeout;
        let search = self.execute_search(selection, request, access);
        match timeout {
            Some(duration) => tokio::time::timeout(duration, search)
                .await
                .map_err(|_| AppError::Timeout)?,
            None => search.await,
        }
    }

    async fn execute_search(
        &self,
        selection: IndexSelection<'_>,
        request: SearchRequest,
        access: ScrollAccess,
    ) -> Result<SearchResponse> {
        let started = Instant::now();
        let now_ms = chrono::Utc::now().timestamp_millis();
        let mut handles = self.search_targets(selection).await?;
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
            let mut readers = Vec::with_capacity(handles.len());
            for handle in handles {
                readers.push(handle.pin_for_scroll().await?);
            }
            return self
                .scrolls
                .start(readers, request, now_ms, ttl, access)
                .await;
        }

        let mut shards = Vec::with_capacity(handles.len());
        for handle in handles {
            shards.push(handle.pin_search().await?);
        }
        let count = shards.len();
        let result =
            crate::blocking(move || Self::search_pinned(&shards, &request, now_ms)).await?;
        Ok(result.finish(started.elapsed().as_millis() as u64, count, tracking))
    }

    fn search_pinned(
        shards: &[index::SearchShard],
        request: &SearchRequest,
        now_ms: i64,
    ) -> Result<SearchResult> {
        let scoring = request.requires_scoring_for_filter();
        if let [shard] = shards {
            let plan = shard.plan(request, scoring, index::SearchScope::Single, now_ms)?;
            let mut result = plan.execute()?;
            plan.annotate_hits(&mut result)?;
            return Ok(result);
        }
        let plans = shards
            .iter()
            .map(|shard| shard.plan(request, scoring, index::SearchScope::Distributed, now_ms))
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
            let collapsed = search::execute_collapsed(&contexts, collapse)?;
            SearchResult {
                hits: collapsed.hits,
                total: collapsed.total,
                max_score: collapsed.max_score,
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
            plan.annotate_hits(&mut result)?;
            plan.compiled.check_runtime_error()?;
        }
        Ok(result)
    }
}
