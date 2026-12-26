use serde_json::Value;
use std::num::NonZeroU64;
use std::sync::Arc;

use super::{BulkAction, Engine, IndexSelection, Query, RefreshPolicy, WriteOutcome};
use crate::error::Result;

#[derive(Debug)]
pub struct DocumentRead {
    pub index: String,
    pub id: String,
    pub source: Option<Value>,
}

#[derive(Debug)]
pub struct WriteResult {
    pub index: String,
    pub id: String,
    pub outcome: WriteOutcome,
}

#[derive(Debug)]
pub struct CountResult {
    pub count: u64,
    pub targets: usize,
}

#[derive(Debug)]
pub struct DeleteByQueryResult {
    pub index: String,
    pub deleted: u64,
}

impl Engine {
    pub async fn get_document(&self, name: &str, id: String) -> Result<DocumentRead> {
        let index = self.get_index(name).await?;
        let source = index.get_document(&id).await?;
        Ok(DocumentRead {
            index: index.name.clone(),
            id,
            source,
        })
    }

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
