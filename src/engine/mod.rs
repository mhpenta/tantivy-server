//! Public search and document operations start at [`Engine`]. Use
//! [`Engine::get_index`] for a handle to a specific physical index and
//! [`Engine::update_aliases`] to change the names that route to it.

mod agg;
pub(crate) mod analysis;
mod catalog;
pub(crate) mod compat;
mod coordinator;
mod date_math;
mod documents;
mod fast_field_cache;
mod field_caps;
mod highlight;
pub mod index;
mod query;
mod request;
mod result;
pub(crate) mod routing;
pub(crate) mod schema;
mod scroll;
mod search;
mod source_extract;
mod tokenizer;
mod tz;
mod validate;
pub mod writer;

pub(crate) use catalog::AliasOptions;
pub use catalog::{validate_index_name, AliasOp, CreateIndexRequest};
pub use documents::{
    BulkItem, CountResult, DeleteByQueryResult, DocumentRead, Operation, WriteOutcome, WriteResult,
};
pub use highlight::{BoundaryScanner, HighlightFieldConfig, HighlightRequest};
pub use index::{
    BulkAction, BulkItemResult, CacheStats, ComponentUsage, FieldDiskUsage, FlushPolicy,
    IndexDiskUsage, IndexInfo, IndexStatus, ManagedIndex,
};
pub use request::{SearchRequest, TrackTotalHits};
pub use result::{SearchResponse, TotalHits};
pub use routing::{BulkRequest, IndexSelection};
pub(crate) use scroll::ScrollAccess;
pub use scroll::ScrollSelection;
pub use search::{CollapseKey, CollapsedField, InnerHits, SearchHit, SortValue, SourceFilter};
pub use writer::{ForceMergeOptions, RefreshPolicy};

use catalog::Catalog;
use std::collections::HashSet;
use std::sync::Arc;

use crate::config::{DataConfig, WriterConfig};
use crate::error::{AppError, Result};
use scroll::ScrollManager;
use serde::Serialize;

/// Readiness and index counts from a single health check.
#[derive(Debug, Serialize)]
pub struct HealthReport {
    pub status: &'static str,
    pub ready: bool,
    pub index_count: usize,
    pub issues: Vec<String>,
    /// Used for cluster health and omitted from the readiness JSON.
    #[serde(skip)]
    pub open_count: usize,
}

#[derive(Clone)]
pub struct Engine {
    catalog: Arc<Catalog>,
    data_cfg: DataConfig,
    scrolls: Arc<ScrollManager>,
}

impl std::fmt::Debug for Engine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Engine")
            .field("dir", &self.data_cfg.dir)
            .finish_non_exhaustive()
    }
}

impl Engine {
    pub fn open(data_cfg: DataConfig, writer_cfg: WriterConfig) -> Result<Self> {
        Ok(Self {
            catalog: Arc::new(Catalog::open(&data_cfg, writer_cfg)?),
            data_cfg,
            scrolls: Arc::new(ScrollManager::new()),
        })
    }

    /// Stop every index, committing any buffered writes. Log each failure and
    /// return the first one after all writers have been given a chance to stop.
    pub async fn shutdown(&self) -> Result<()> {
        self.scrolls.clear_all();
        let mut result = Ok(());
        for idx in self.catalog.shutdown_targets().await {
            if let Err(error) = idx.shutdown().await {
                tracing::error!(index = %idx.name, %error, "error shutting down index");
                if result.is_ok() {
                    result = Err(AppError::IndexShutdown {
                        index: idx.name.clone(),
                        source: Box::new(error),
                    });
                }
            }
        }
        result
    }

    pub async fn health(&self) -> HealthReport {
        let mut issues = Vec::new();
        if let Some(required) = &self.data_cfg.required_file {
            match tokio::fs::try_exists(required).await {
                Ok(true) => {}
                Ok(false) => issues.push(format!("required_file missing: {}", required.display())),
                Err(error) => issues.push(format!(
                    "failed to check required_file {}: {error}",
                    required.display()
                )),
            }
        }

        // Read each index once. Readiness checks concrete names, including
        // repeated entries in configuration order, without resolving aliases.
        let indexes = self.catalog.all().await;
        let mut open = HashSet::with_capacity(indexes.len());
        for index in &indexes {
            if index.is_open().await {
                open.insert(index.name.as_str());
            }
        }
        for expected in &self.data_cfg.expected_indexes {
            if !open.contains(expected.as_str()) {
                issues.push(format!("expected index '{expected}' missing or closed"));
            }
        }

        let ready = issues.is_empty();
        HealthReport {
            status: if ready { "green" } else { "red" },
            ready,
            index_count: indexes.len(),
            issues,
            open_count: open.len(),
        }
    }
}

#[cfg(test)]
mod tests {
    mod concurrency_perf;
    mod function_score;
    mod query_semantics;
    mod structural_queries;
    mod text_queries;
}
