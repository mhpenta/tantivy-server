use serde_json::Value;
use std::num::NonZeroU64;
use std::sync::Arc;

use super::{index::BulkAction, writer::RefreshPolicy, Engine, IndexSelection};
use crate::error::{AppError, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteOutcome {
    Created,
    Updated,
    Deleted,
    Missing,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Operation {
    Index,
    Create,
    Update,
    Delete,
}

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

#[derive(Debug)]
pub struct BulkItem {
    pub action: Operation,
    pub index: Arc<str>,
    pub id: String,
    pub outcome: std::result::Result<WriteOutcome, Arc<AppError>>,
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
    pub async fn delete_by_query(
        &self,
        name: &str,
        query: Value,
        refresh: RefreshPolicy,
    ) -> Result<DeleteByQueryResult> {
        self.delete_by_query_with_limit(name, query, None, refresh)
            .await
    }

    pub(crate) async fn delete_by_query_with_limit(
        &self,
        name: &str,
        query: Value,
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
    pub async fn count(
        &self,
        selection: IndexSelection<'_>,
        query: Option<Value>,
    ) -> Result<CountResult> {
        let targets = self.search_targets(selection).await?;
        let count = match targets.as_slice() {
            [] => 0,
            [index] => index.count(query).await?,
            _ => {
                // Each blocking task needs ownership. Share the same JSON and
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
