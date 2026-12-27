//! Execute searches against pinned readers and merge hits before paging.
mod shard;

use serde::de::DeserializeOwned;
use std::time::{Duration, Instant};

use super::{
    agg::execute_aggregations,
    index::SearchShard,
    result::SearchResult,
    scroll::ScrollManager,
    search::{
        self, CandidatePage, Deadline, DecodeProjected, HitPage, MergeOrder, Pagination,
        ScrollPage, SearchScope, ShardPlan, SortSpec,
    },
    Engine, IndexSelection, ScrollAccess, ScrollSelection, SearchRequest, SearchResponse,
};
use crate::error::{AppError, Result};

impl SearchRequest {
    // Validate cross-subsystem constraints before resolving any indexes.
    fn prepare_pagination(&mut self) -> Result<Pagination> {
        self.validate_deadline()?;
        if let Some(aggs) = &self.aggregations {
            super::agg::validate_screens(aggs.as_ref())?;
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
        let deadline = Deadline::new(self.timeout);
        if let Some(ttl) = self.scroll_ttl.take() {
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
            return Ok(Pagination::Scroll(ScrollPage { ttl, deadline }));
        }
        Ok(Pagination::Hits(HitPage {
            from: self.from,
            size: self.size,
            after: self.search_after.take(),
            deadline,
        }))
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
            .continue_scroll(scroll_id, ttl, access, Ok)
            .await
    }

    /// Read the next page of a scroll, decoding returned sources into `T`.
    /// A decoding error leaves the cursor in place so the page can be retried.
    ///
    /// # Errors
    /// Returns [`AppError::DocumentDecode`] for incompatible sources or the
    /// same errors as [`Self::scroll_page`].
    pub async fn scroll_page_typed<T: DeserializeOwned + Send + 'static>(
        &self,
        scroll_id: &str,
        ttl: Option<Duration>,
    ) -> Result<SearchResponse<T>> {
        self.scroll_page_typed_as(scroll_id, ttl, ScrollAccess::Unrestricted)
            .await
    }

    /// Read a typed page subject to the supplied scroll scope.
    ///
    /// # Errors
    /// Returns the errors of [`Self::scroll_page_typed`] or [`AppError::Forbidden`]
    /// if the supplied scope cannot access the scroll.
    pub async fn scroll_page_typed_as<T: DeserializeOwned + Send + 'static>(
        &self,
        scroll_id: &str,
        ttl: Option<Duration>,
        access: ScrollAccess,
    ) -> Result<SearchResponse<T>> {
        self.inner
            .scrolls
            .continue_scroll(scroll_id, ttl, access, serde_json::from_value)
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
    /// [`AppError::Timeout`]. Blocking workers stop at their next deadline check.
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
        request: SearchRequest,
        access: ScrollAccess,
    ) -> Result<SearchResponse> {
        self.search_with(selection, request, access, Ok).await
    }

    /// Search and decode the sources of returned hits and inner hits into `T`.
    /// Full sources without highlighting are decoded directly from stored JSON.
    /// For projected sources, `T` must match the selected fields. A disabled
    /// source yields `None`. Aggregations retain their own result types.
    ///
    /// ```
    /// use serde::Deserialize;
    /// use tantivy_server_engine::{Engine, IndexSelection, Result, SearchRequest};
    ///
    /// #[derive(Deserialize)]
    /// struct Book { title: String }
    ///
    /// async fn titles(engine: &Engine) -> Result<Vec<String>> {
    ///     let page = engine.search_typed::<Book>(
    ///         IndexSelection::One("books"), SearchRequest::default()
    ///     ).await?;
    ///     Ok(page.hits.into_iter().filter_map(|hit| hit.source.map(|book| book.title)).collect())
    /// }
    /// ```
    ///
    /// # Errors
    /// Returns [`AppError::DocumentDecode`] with the physical index and ID for a
    /// type mismatch, or the same errors as [`Self::search`].
    pub async fn search_typed<T: DeserializeOwned + Send + 'static>(
        &self,
        selection: IndexSelection<'_>,
        request: SearchRequest,
    ) -> Result<SearchResponse<T>> {
        self.search_typed_as(selection, request, ScrollAccess::Unrestricted)
            .await
    }

    /// Run a typed search and assign any new scroll to the supplied scope.
    ///
    /// # Errors
    /// Returns the same errors as [`Self::search_typed`].
    pub async fn search_typed_as<T: DeserializeOwned + Send + 'static>(
        &self,
        selection: IndexSelection<'_>,
        request: SearchRequest,
        access: ScrollAccess,
    ) -> Result<SearchResponse<T>> {
        self.search_with(selection, request, access, serde_json::from_value)
            .await
    }

    async fn search_with<T: DeserializeOwned + Send + 'static>(
        &self,
        selection: IndexSelection<'_>,
        mut request: SearchRequest,
        access: ScrollAccess,
        projected: DecodeProjected<T>,
    ) -> Result<SearchResponse<T>> {
        let pagination = request.prepare_pagination()?;
        if let Some(highlight) = &mut request.highlight {
            highlight.normalize();
        }
        let timeout = request.timeout;
        let search = self.execute_search(selection, request, pagination, access, projected);
        match timeout {
            Some(duration) => tokio::time::timeout(duration, search)
                .await
                .map_err(|_| AppError::Timeout)?,
            None => search.await,
        }
    }

    async fn execute_search<T: DeserializeOwned + Send + 'static>(
        &self,
        selection: IndexSelection<'_>,
        request: SearchRequest,
        pagination: Pagination,
        access: ScrollAccess,
        projected: DecodeProjected<T>,
    ) -> Result<SearchResponse<T>> {
        let started = Instant::now();
        let now_ms = chrono::Utc::now().timestamp_millis();
        let mut handles = self.search_targets(selection).await?;
        handles.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        let tracking = request.track_total_hits;
        let deadline = match &pagination {
            Pagination::Hits(page) => page.deadline,
            Pagination::Scroll(scroll) => scroll.deadline,
        };
        deadline.check()?;
        if handles.is_empty() {
            return SearchResult::default().finish(started, 0, tracking, projected, deadline);
        }
        let page = match pagination {
            Pagination::Hits(page) => page,
            Pagination::Scroll(scroll) => {
                let mut readers = Vec::with_capacity(handles.len());
                for handle in handles {
                    readers.push(handle.pin_for_scroll().await?);
                }
                return self
                    .inner
                    .scrolls
                    .start(readers, request, now_ms, scroll, access, projected)
                    .await;
            }
        };

        let mut shards = Vec::with_capacity(handles.len());
        for handle in handles {
            shards.push(handle.pin_search().await?);
        }
        let count = shards.len();
        crate::blocking(move || {
            page.deadline.check()?;
            let result = Self::search_pinned(&shards, &request, &page, now_ms)?;
            page.deadline.check()?;
            let response = result.finish(started, count, tracking, projected, page.deadline)?;
            page.deadline.check()?;
            Ok(response)
        })
        .await
    }

    fn search_pinned(
        shards: &[SearchShard],
        request: &SearchRequest,
        window: &HitPage,
        now_ms: i64,
    ) -> Result<SearchResult> {
        let scoring = request.requires_scoring_for_filter();
        if let [shard] = shards {
            let plan = shard.plan(request, window, scoring, SearchScope::Single, now_ms)?;
            let mut result = plan.execute()?;
            plan.annotate_hits(&mut result)?;
            return Ok(result);
        }
        let plans = shards
            .iter()
            .map(|shard| shard.plan(request, window, scoring, SearchScope::Distributed, now_ms))
            .collect::<Result<Vec<_>>>()?;
        let first = &plans[0];
        for other in &plans[1..] {
            SortSpec::check_compatible(first.sort.specs(), other.sort.specs())?;
            if let (Some(a), Some(b)) = (&first.collapse, &other.collapse) {
                a.check_compatible(b)?;
            }
        }
        let hits = if let Some(collapse) = &first.collapse {
            let contexts = plans.iter().map(ShardPlan::context).collect::<Vec<_>>();
            search::execute_collapsed(&contexts, collapse)?
        } else {
            let mut page =
                CandidatePage::new(&first.sort, MergeOrder::Search, first.context().size);
            let mut readers = Vec::with_capacity(plans.len());
            for (slot, plan) in plans.iter().enumerate() {
                readers.push(plan.collect_page(slot, &mut page)?);
            }
            page.finish(window.from, &readers)?
        };
        let mut result = SearchResult {
            hits: hits.hits,
            total: hits.total,
            max_score: hits.max_score,
            aggs: None,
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
        window.deadline.check()?;
        if let Some(aggs) = request.aggregations.as_ref().filter(|a| !a.is_empty()) {
            let contexts = plans.iter().map(ShardPlan::agg_context).collect::<Vec<_>>();
            result.aggs = Some(execute_aggregations(aggs.as_ref(), &contexts)?);
        }
        for plan in &plans {
            plan.annotate_hits(&mut result)?;
            plan.compiled.check_runtime_error()?;
        }
        Ok(result)
    }
}
