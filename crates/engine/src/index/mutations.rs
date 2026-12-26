//! Dispatch writes and deletes to the writer for the current opening.

use chrono::Utc;
use std::num::NonZeroU64;
use std::sync::Arc;

use super::ManagedIndex;
#[cfg(feature = "server-support")]
use super::{BulkFailure, PreparedAction};
use crate::error::{AppError, Result};
use crate::query::compile_query;
use crate::writer::{MutationResult, WriterHandle};
use crate::{BulkAction, BulkItem, ForceMergeOptions, Query, RefreshPolicy};

impl ManagedIndex {
    async fn clone_writer(&self) -> Result<WriterHandle> {
        Ok(self.read_handle().await?.writer.handle.clone())
    }

    /// Wait for pending writes to commit and become visible to new readers.
    ///
    /// # Errors
    /// Returns an error if the writer is unavailable or the commit or
    /// reader reload fails.
    pub async fn flush(&self) -> Result<()> {
        let writer = self.clone_writer().await?;
        writer.flush().await
    }

    pub(crate) async fn force_merge(&self, opts: ForceMergeOptions) -> Result<()> {
        let writer = self.clone_writer().await?;
        writer.force_merge(opts).await
    }

    pub(crate) async fn mutate(
        &self,
        action: BulkAction,
        refresh: RefreshPolicy,
    ) -> Result<MutationResult> {
        self.clone_writer()
            .await?
            .mutate(self.name.clone(), Arc::clone(&self.schema), action, refresh)
            .await
    }

    /// Apply a batch to this index and return the typed outcome of each action in input order.
    ///
    /// # Errors
    ///
    /// Returns an error if the writer cannot be reached. Individual write errors appear in the returned items.
    pub async fn bulk_items(
        &self,
        actions: Vec<BulkAction>,
        refresh: RefreshPolicy,
    ) -> Result<Vec<BulkItem>> {
        self.clone_writer()
            .await?
            .bulk(
                self.name.clone(),
                Arc::clone(&self.schema),
                actions,
                refresh,
            )
            .await
    }

    #[cfg(feature = "server-support")]
    pub(crate) async fn bulk_prepared(
        &self,
        actions: Vec<PreparedAction>,
        refresh: RefreshPolicy,
    ) -> std::result::Result<Vec<BulkItem>, BulkFailure> {
        let writer = match self.clone_writer().await {
            Ok(w) => w,
            Err(error) => return Err(BulkFailure::BeforeDispatch { error, actions }),
        };
        writer
            .bulk_prepared(
                self.name.clone(),
                Arc::clone(&self.schema),
                actions,
                refresh,
            )
            .await
            .map_err(BulkFailure::Writer)
    }

    /// Delete matching documents and return the number deleted. To delete
    /// every document, explicitly pass [`Query::match_all`].
    ///
    /// # Errors
    /// Returns an error for an empty or invalid query, an unavailable index,
    /// or a failure to evaluate the query, delete matches or refresh the reader.
    pub async fn delete_by_query(&self, query: Query, refresh: RefreshPolicy) -> Result<u64> {
        self.delete_by_query_with_limit(query, None, refresh).await
    }

    pub(crate) async fn delete_by_query_with_limit(
        &self,
        query: Query,
        max_docs: Option<NonZeroU64>,
        refresh: RefreshPolicy,
    ) -> Result<u64> {
        if !query.is_explicit() {
            return Err(AppError::Invalid(
                "delete_by_query requires an explicit query such as match_all".into(),
            ));
        }
        let (writer, index, cache) = {
            let h = self.read_handle().await?;
            (
                h.writer.handle.clone(),
                h.index.clone(),
                Arc::clone(&h.fast_field_cache),
            )
        };
        let schema = Arc::clone(&self.schema);
        let (compiled, scoring) = crate::blocking(move || {
            Ok((
                compile_query(
                    &query,
                    &schema,
                    &index,
                    Some(&cache),
                    false,
                    Utc::now().timestamp_millis(),
                )?,
                query.needs_scoring_for_filter(),
            ))
        })
        .await?;
        writer
            .delete_query(compiled, scoring, max_docs, refresh)
            .await
    }
}
