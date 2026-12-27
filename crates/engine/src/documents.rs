use serde_json::Value;
use std::num::NonZeroU64;
use std::sync::Arc;

use super::{BulkAction, Engine, IndexSelection, Query, RefreshPolicy, WriteOutcome};
use crate::error::Result;

/// A lookup result that retains the resolved target even for a missing document.
#[derive(Debug)]
pub struct DocumentRead<T = Value> {
    /// Physical index searched.
    pub index: String,
    /// Document ID requested.
    pub id: String,
    /// Decoded source, or `None` if no document matched.
    pub source: Option<T>,
}

/// Receipt for a successful single-document operation.
#[derive(Debug)]
pub struct WriteResult {
    /// Physical index that accepted the operation.
    pub index: String,
    /// Affected document ID.
    pub id: String,
    /// Change made by the writer.
    pub outcome: WriteOutcome,
}

/// Combined count over the resolved selection.
#[derive(Debug)]
pub struct CountResult {
    /// Number of matching documents across all targets.
    pub count: u64,
    /// Number of physical indexes searched.
    pub targets: usize,
}

/// Receipt for a deletion on a single resolved index.
#[derive(Debug)]
pub struct DeleteByQueryResult {
    /// Physical index targeted.
    pub index: String,
    /// Number of documents deleted.
    pub deleted: u64,
}

impl Engine {
    /// Read a document by ID from a name or single-index alias.
    ///
    /// # Errors
    ///
    /// Returns an error if resolution or reading fails. A missing document yields an empty source.
    pub async fn get_document(&self, name: &str, id: String) -> Result<DocumentRead> {
        self.get_document_typed(name, id).await
    }

    /// Resolve an index or alias and decode the stored source directly into `T`.
    /// A missing ID still returns the physical index name and the requested ID.
    ///
    /// # Errors
    /// Returns [`crate::AppError::DocumentDecode`] for a type mismatch, or an
    /// error if resolution or reading fails.
    pub async fn get_document_typed<T: serde::de::DeserializeOwned + Send + 'static>(
        &self,
        name: &str,
        id: String,
    ) -> Result<DocumentRead<T>> {
        let index = self.get_index(name).await?;
        let source = index.get_document_typed(&id).await?;
        Ok(DocumentRead {
            index: index.name.clone(),
            id,
            source,
        })
    }

    /// Apply one mutation to a name or single-index alias.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid target, failed precondition, bad document or write failure.
    pub async fn write_document(
        &self,
        name: &str,
        action: BulkAction,
        refresh: RefreshPolicy,
    ) -> Result<WriteResult> {
        let index = self.get_index(name).await?;
        let item = index.mutate(action, refresh).await?;
        Ok(WriteResult {
            index: index.name.clone(),
            id: item.id,
            outcome: item.outcome?,
        })
    }

    /// Consume an explicit query and delete matching documents.
    /// Use [`Query::match_all`] to explicitly select every document.
    ///
    /// # Errors
    /// Returns an error for an empty query, an invalid or ambiguous target,
    /// compilation errors and write failures.
    pub async fn delete_by_query(
        &self,
        name: &str,
        query: Query,
        refresh: RefreshPolicy,
    ) -> Result<DeleteByQueryResult> {
        self.delete_by_query_with_limit(name, query, None, refresh)
            .await
    }

    /// Delete matching documents, stopping at `max_docs` when supplied.
    ///
    /// # Errors
    ///
    /// Returns an error if the target is unavailable, the query is invalid or deletion fails.
    pub async fn delete_by_query_with_limit(
        &self,
        name: &str,
        query: Query,
        max_docs: Option<NonZeroU64>,
        refresh: RefreshPolicy,
    ) -> Result<DeleteByQueryResult> {
        let index = self.get_index(name).await?;
        let deleted = index
            .delete_by_query_with_limit(query, max_docs, refresh)
            .await?;
        Ok(DeleteByQueryResult {
            index: index.name.clone(),
            deleted,
        })
    }

    /// Count matches across the selection. Omit the query to count all documents.
    ///
    /// # Errors
    /// Returns an error if any target cannot be resolved or read, or the
    /// query cannot be compiled or executed on a target.
    pub async fn count(
        &self,
        selection: IndexSelection<'_>,
        query: Option<Query>,
    ) -> Result<CountResult> {
        let targets = self.search_targets(selection).await?;
        let count = match targets.as_slice() {
            [] => 0,
            [index] => index.count(query).await?,
            _ => {
                // Each blocking task needs ownership. Share the same query and
                // date-math timestamp while compiling against each mapping.
                let query = query.map(Arc::new);
                let now_ms = chrono::Utc::now().timestamp_millis();
                let mut count = 0;
                for index in &targets {
                    count += index.count_at(query.clone(), now_ms).await?;
                }
                count
            }
        };
        Ok(CountResult {
            count,
            targets: targets.len(),
        })
    }
}
