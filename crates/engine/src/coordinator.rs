//! Execute searches against pinned readers and merge hits before paging.
mod shard;

use std::time::{Duration, Instant};

use super::{
    agg::execute_aggregations,
    index::SearchShard,
    result::SearchResult,
    scroll::ScrollManager,
    search::{self, cmp_sort_keys, SearchScope, ShardPlan, SortSpec},
    Engine, IndexSelection, ScrollAccess, ScrollSelection, SearchRequest, SearchResponse,
};
use crate::error::{AppError, Result};

impl SearchRequest {
    // Validate cross-subsystem constraints before resolving any indexes.
    fn validate(&self) -> Result<()> {
        self.validate_deadline()?;
        if let Some(aggs) = &self.aggregations {
            super::agg::validate_screens(aggs)?;
        }
        const MAX_WINDOW: usize = 10_000;
        if self.from.saturating_add(self.size) > MAX_WINDOW {
            return Err(AppError::ResultWindow {
                from: self.from,
                size: self.size,
                limit: MAX_WINDOW,
            });
        }
        if self.min_score.is_some_and(|ms| !ms.is_finite() || ms < 0.0) {
            return Err(AppError::Invalid(
                "min_score must be a finite nonnegative number".into(),
            ));
        }
        if let Some(ttl) = self.scroll_ttl {
            ScrollManager::validate_ttl(ttl)?;
            if self.from > 0 {
                return Err(AppError::ScrollConflict("from > 0"));
            }
            if self.search_after.is_some() {
                return Err(AppError::ScrollConflict("search_after"));
            }
            if self.collapse.is_some() {
                return Err(AppError::ScrollConflict("collapse"));
            }
            if self.aggregations.as_ref().is_some_and(|a| !a.is_empty()) {
                return Err(AppError::ScrollConflict("aggregations"));
            }
        }
        Ok(())
    }
}

impl Engine {
    /// Invalidate every scroll that references this physical index.
    pub fn close_scrolls_for_index(&self, name: &str) {
        self.inner.scrolls.close_for_index(name);
    }

    /// Count active scroll contexts across all readers.
    pub fn active_scroll_count(&self) -> usize {
        self.inner.scrolls.active_count()
    }

    /// Read the next page with unrestricted access and optionally change the keep-alive.
    ///
    /// # Errors
    ///
    /// Returns an error for an unknown or expired scroll, invalid duration or failed read.
    pub async fn scroll_page(
        &self,
        scroll_id: &str,
        ttl: Option<Duration>,
    ) -> Result<SearchResponse> {
        self.scroll_page_as(scroll_id, ttl, ScrollAccess::Unrestricted)
            .await
    }

    /// Advance the scroll only if the supplied scope can access it.
    ///
    /// # Errors
    ///
    /// Returns an error for a denied, missing or expired scroll, an invalid duration or a failed read.
    pub async fn scroll_page_as(
        &self,
        scroll_id: &str,
        ttl: Option<Duration>,
        access: ScrollAccess,
    ) -> Result<SearchResponse> {
        self.inner
            .scrolls
            .continue_scroll(scroll_id, ttl, access)
            .await
    }

    /// Release the selected scrolls and return the number removed.
    ///
    /// [`ScrollSelection::Ids`] returns [`AppError::ScrollNotFound`] if no IDs
    /// match. [`ScrollSelection::All`] succeeds even when there are no scrolls.
    ///
    /// # Errors
    ///
    /// Returns an error when no explicitly requested ID matches.
    pub fn clear_scroll(&self, selection: ScrollSelection<'_>) -> Result<usize> {
        self.clear_scroll_as(selection, ScrollAccess::Unrestricted)
    }

    /// Clear scrolls subject to the same ownership checks as pagination.
    ///
    /// # Errors
    ///
    /// Returns an error for denied access or when no explicitly requested ID matches.
    pub fn clear_scroll_as(
        &self,
        selection: ScrollSelection<'_>,
        access: ScrollAccess,
    ) -> Result<usize> {
        self.inner.scrolls.clear(selection, access)
    }

    /// Search one or more indexes using their current visible documents.
    /// Each index compiles the same request against its own mapping.
    ///
    /// # Errors
    /// Returns an error for unknown targets, invalid options or clauses,
    /// incompatible sort mappings, or a failed read. A deadline returns
    /// [`AppError::Timeout`] and stops waiting for outstanding blocking work.
    pub async fn search(
        &self,
        selection: IndexSelection<'_>,
        request: SearchRequest,
    ) -> Result<SearchResponse> {
        self.search_as(selection, request, ScrollAccess::Unrestricted)
            .await
    }

    /// Run a search and assign any new scroll to the supplied scope.
    ///
    /// # Errors
    ///
    /// Returns the same validation, execution and timeout errors as [`Self::search`].
    pub async fn search_as(
        &self,
        selection: IndexSelection<'_>,
        mut request: SearchRequest,
        access: ScrollAccess,
    ) -> Result<SearchResponse> {
        request.validate()?;
        if let Some(highlight) = &mut request.highlight {
            highlight.normalize();
        }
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
                crate::millis(started.elapsed()),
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
                .inner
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
        Ok(result.finish(crate::millis(started.elapsed()), count, tracking))
    }

    fn search_pinned(
        shards: &[SearchShard],
        request: &SearchRequest,
        now_ms: i64,
    ) -> Result<SearchResult> {
        let scoring = request.requires_scoring_for_filter();
        if let [shard] = shards {
            let plan = shard.plan(request, scoring, SearchScope::Single, now_ms)?;
            let mut result = plan.execute()?;
            plan.annotate_hits(&mut result)?;
            return Ok(result);
        }
        let plans = shards
            .iter()
            .map(|shard| shard.plan(request, scoring, SearchScope::Distributed, now_ms))
            .collect::<Result<Vec<_>>>()?;
        let first = &plans[0];
        for other in &plans[1..] {
            SortSpec::check_compatible(first.sort.specs(), other.sort.specs())?;
            if let (Some(a), Some(b)) = (&first.collapse, &other.collapse) {
                a.check_compatible(b)?;
            }
        }
        let mut result = if let Some(collapse) = &first.collapse {
            let contexts = plans.iter().map(ShardPlan::context).collect::<Vec<_>>();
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
                    cmp_sort_keys(sa, sb, first.sort.specs()).then_with(|| a.index.cmp(&b.index))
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
        if !request.sort.is_empty() {
            for hit in &mut result.hits {
                if let Some(keys) = &mut hit.sort {
                    keys.push(search::SortValue::Str(hit.index.clone()));
                }
            }
        }
        if let Some(raw) = request.aggregations.as_ref().filter(|a| !a.is_empty()) {
            let contexts = plans.iter().map(ShardPlan::agg_context).collect::<Vec<_>>();
            result.aggs = Some(execute_aggregations(raw, &contexts)?);
        }
        for plan in &plans {
            plan.annotate_hits(&mut result)?;
            plan.compiled.check_runtime_error()?;
        }
        Ok(result)
    }
}
