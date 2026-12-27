//! Embedded search, indexing, highlighting and aggregation with Tantivy.
//!
//! Start with [`Engine`]. Clones share the catalog, writers and scrolls.
//! Use [`Engine::get_index`] for a handle to a physical index or [`Engine::search`]
//! to resolve names and aliases at query time.
//!
//! Define fields with [`Mapping`] and [`FieldMapping`], then build a
//! [`SearchRequest`] with a [`Query`], [`HighlightRequest`] or [`Collapse`].
//! See [`aggregation`] for nested metrics and typed result decoding.
//!
//! The default build needs no HTTP stack. The optional `server-support` feature
//! adds diagnostics, bulk preparation and staged restore. Enable `es-compat`
//! for flat Elasticsearch bulk results and HTTP error classification.
//!
//! # Write a document and reopen its index
//!
//! Open and shut down the engine inside a Tokio runtime. Use a persistent
//! directory in an application that needs to keep its indexes between runs.
//!
//! ```
//! use serde_json::json;
//! use tantivy_server_engine::{DataConfig, Engine, RefreshPolicy, Result, WriterConfig};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<()> {
//! let dir = tempfile::tempdir()?;
//! let data = DataConfig { dir: dir.path().to_owned(), ..Default::default() };
//! let engine = Engine::open(data.clone(), WriterConfig::default())?;
//! let books = engine.create_managed_index("books", Default::default()).await?;
//! let book = json!({"title": "Learning Rust"});
//! books.put_document("1", book.clone(), RefreshPolicy::WaitFor).await?;
//! engine.shutdown().await?;
//!
//! let reopened = Engine::open(data, WriterConfig::default())?;
//! let books = reopened.get_index("books").await?;
//! assert_eq!(books.get_document("1").await?, Some(book));
//! reopened.shutdown().await
//! # }
//! ```

mod agg;
pub mod aggregation;
#[cfg(feature = "server-support")]
mod analysis;
mod catalog;
pub mod compat;
/// Storage, readiness and writer options.
pub mod config;
mod coordinator;
mod date_math;
mod documents;
/// Engine error types and result alias.
pub mod error;
mod fast_field_cache;
#[cfg(feature = "server-support")]
mod field_caps;
mod highlight;
mod index;
mod mapping;
mod query;
mod result;
mod routing;
mod schema;
mod scroll;
mod search;
mod source_extract;
mod tokenizer;
mod tz;
#[cfg(feature = "server-support")]
mod validate;
mod wildcard;
mod writer;

pub use aggregation::Aggregation;
pub use catalog::{validate_index_name, AliasOp, CreateIndexRequest, IndexSelection};
#[cfg(feature = "es-compat")]
pub use compat::bulk::BulkItemResult;
pub use documents::{CountResult, DeleteByQueryResult, DocumentRead, WriteResult};
pub use highlight::{BoundaryScanner, HighlightFieldConfig, HighlightRequest};
pub use index::{
    CacheStats, ComponentUsage, FieldDiskUsage, IndexDiskUsage, IndexInfo, IndexStatus,
    ManagedIndex,
};
pub use mapping::{FieldMapping, Mapping, MultiFieldMapping};
pub use query::input::{BoolQuery, MatchField, Query, Scalar};
pub use result::{SearchResponse, TotalHits};
pub use routing::BulkRequest;
pub use scroll::{ScrollAccess, ScrollSelection};
pub use search::{
    Collapse, CollapseKey, CollapsedField, InnerHits, InnerHitsRequest, SearchHit, SearchRequest,
    Sort, SortMissing, SortValue, SourceFilter, TrackTotalHits,
};
pub use writer::{
    BulkAction, BulkItem, FlushPolicy, ForceMergeOptions, Operation, RefreshPolicy, WriteOutcome,
};

/// Optional diagnostics and request preparation for server adapters.
#[cfg(feature = "server-support")]
pub mod support {
    pub use super::{
        analysis::Analysis,
        catalog::RestoreBatch,
        index::IndexDefinition,
        routing::{DocumentWrite, PreparedBulkBuilder, PreparedBulkPlan},
    };
}

use catalog::Catalog;
use std::collections::HashSet;
use std::sync::Arc;

pub use config::{DataConfig, WriterConfig};
pub use error::{AppError, Result};
use scroll::ScrollManager;
use serde::Serialize;

/// Readiness and index counts from a single health check.
#[derive(Debug, Serialize)]
pub struct HealthReport {
    /// Readiness label, either `green` or `red`.
    pub status: &'static str,
    /// Whether all configured readiness checks passed.
    pub ready: bool,
    /// Number of registered indexes, including closed ones.
    pub index_count: usize,
    /// Failed checks, empty when ready.
    pub issues: Vec<String>,
    /// Used for cluster health and omitted from the readiness JSON.
    #[serde(skip)]
    pub open_count: usize,
}

/// A cheaply clonable handle. All clones share the same indexes and lifetime.
#[derive(Clone)]
pub struct Engine {
    inner: Arc<EngineInner>,
}

struct EngineInner {
    catalog: Catalog,
    data_cfg: DataConfig,
    scrolls: ScrollManager,
}

impl std::fmt::Debug for Engine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Engine")
            .field("dir", &self.inner.data_cfg.dir)
            .finish_non_exhaustive()
    }
}

impl Engine {
    /// Open a data directory, recover interrupted publications and start the
    /// writers for open indexes. This performs synchronous filesystem work.
    /// Call from a Tokio runtime and use a separate directory for each live engine.
    ///
    /// # Errors
    /// Returns an error if the directory, index metadata, readers or writers
    /// cannot be opened, or an interrupted restore cannot be recovered.
    pub fn open(data_cfg: DataConfig, writer_cfg: WriterConfig) -> Result<Self> {
        Ok(Self {
            inner: Arc::new(EngineInner {
                catalog: Catalog::open(&data_cfg, writer_cfg)?,
                data_cfg,
                scrolls: ScrollManager::new(),
            }),
        })
    }

    /// Shut down all clones permanently. A new engine can open the same directory
    /// once this returns. Repeated shutdown calls are safe.
    ///
    /// Shutdown commits buffered writes and clears scrolls.
    ///
    /// # Errors
    /// Returns the first [`AppError::IndexShutdown`] after attempting to
    /// stop every index. All failures are logged.
    pub async fn shutdown(&self) -> Result<()> {
        let targets = self.inner.catalog.shutdown_targets().await;
        let mut result = Ok(());
        for idx in targets {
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
        self.inner.scrolls.clear_all();
        result
    }

    /// Check engine lifetime, the required file and expected physical indexes.
    pub async fn health(&self) -> HealthReport {
        let mut issues = Vec::new();
        if let Err(error) = self.inner.catalog.ensure_running() {
            issues.push(error.to_string());
        }
        if let Some(required) = &self.inner.data_cfg.required_file {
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
        let indexes = self.inner.catalog.all().await;
        let mut open = HashSet::with_capacity(indexes.len());
        for index in &indexes {
            if index.is_open().await {
                open.insert(index.name.as_str());
            }
        }
        for expected in &self.inner.data_cfg.expected_indexes {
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

/// Request fields that accept either a single value or an array.
#[derive(serde::Deserialize)]
#[serde(untagged)]
enum OneOrMany<T> {
    One(T),
    Many(Vec<T>),
}

impl<T> OneOrMany<T> {
    fn into_vec(self) -> Vec<T> {
        match self {
            Self::One(value) => vec![value],
            Self::Many(values) => values,
        }
    }

    fn first(&self) -> Option<&T> {
        match self {
            Self::One(value) => Some(value),
            Self::Many(values) => values.first(),
        }
    }
}

/// Convert elapsed time for response fields and metrics without wrapping.
pub(crate) fn millis(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Run synchronous filesystem or CPU work on the blocking pool and surface
/// worker panics through the same error path as the operation itself.
pub(crate) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> error::Result<T> + Send + 'static,
) -> error::Result<T> {
    tokio::task::spawn_blocking(work).await?
}
