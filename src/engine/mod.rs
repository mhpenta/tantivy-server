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
pub(crate) mod scroll;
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
    BulkAction, BulkItemResult, ComponentUsage, FieldDiskUsage, IndexDiskUsage, IndexInfo,
    IndexStatus, ManagedIndex,
};
pub use request::{SearchRequest, TrackTotalHits};
pub use result::{SearchResponse, TotalHits};
pub use routing::BulkRequest;
pub use search::{CollapseKey, CollapsedField, InnerHits, SearchHit, SortValue, SourceFilter};
pub use writer::{ForceMergeOptions, RefreshPolicy};

use catalog::Catalog;
use std::collections::HashSet;
use std::sync::Arc;

use crate::config::{DataConfig, WriterConfig};
use crate::error::Result;
use scroll::ScrollManager;
use serde::Serialize;
use serde_json::{json, Value};

#[derive(Serialize)]
pub(crate) struct HealthReport {
    pub(crate) status: &'static str,
    pub(crate) ready: bool,
    index_count: usize,
    issues: Vec<String>,
    #[serde(skip)]
    pub(crate) open_count: usize,
}

#[derive(Clone)]
pub struct Engine {
    catalog: Arc<Catalog>,
    data_cfg: DataConfig,
    scrolls: Arc<ScrollManager>,
}

impl Engine {
    pub fn open(data_cfg: DataConfig, writer_cfg: WriterConfig) -> Result<Self> {
        Ok(Self {
            catalog: Arc::new(Catalog::open(&data_cfg, writer_cfg)?),
            data_cfg,
            scrolls: Arc::new(ScrollManager::new()),
        })
    }

    pub async fn shutdown(&self) {
        self.scrolls.clear_all();
        for idx in self.catalog.shutdown_targets().await {
            if let Err(e) = idx.shutdown().await {
                tracing::error!(index = %idx.name, error = %e, "error shutting down index");
            }
        }
    }

    pub async fn health(&self) -> (bool, Value) {
        let report = self.health_report().await;
        (report.ready, json!(report))
    }

    pub(crate) async fn health_report(&self) -> HealthReport {
        let mut issues = Vec::new();
        if let Some(required) = &self.data_cfg.required_file {
            if !tokio::fs::try_exists(required).await.unwrap_or(false) {
                issues.push(format!("required_file missing: {}", required.display()));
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
