//! Public search and document operations start at [`engine::Engine`]. Use
//! [`engine::Engine::get_index`] for a handle to a specific physical index and
//! [`engine::Engine::update_aliases`] to change the names that route to it.
//!
//! # Embedding the engine
//!
//! Open the engine inside a Tokio runtime. The example uses a temporary
//! directory. Use a persistent directory to reopen the indexes on startup.
//!
//! ```
//! use serde_json::json;
//! use tantivy_server::config::{DataConfig, WriterConfig};
//! use tantivy_server::engine::{
//!     CreateIndexRequest, Engine, FieldMapping, HighlightRequest, IndexSelection, Mapping, Query, RefreshPolicy,
//!     SearchRequest, Sort, SourceFilter,
//! };
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> tantivy_server::error::Result<()> {
//! let dir = tempfile::tempdir()?;
//! let data = DataConfig { dir: dir.path().to_owned(), ..Default::default() };
//! let engine = Engine::open(data, WriterConfig::default())?;
//! let fields = Mapping::new().field("title", FieldMapping::text());
//! let books = CreateIndexRequest::default().with_mapping(fields);
//! engine.create_index("books", books).await?;
//! let index = engine.get_index("books").await?;
//! index.put_document("1", json!({"title": "Learning Rust"}), RefreshPolicy::WaitFor).await?;
//!
//! index.put_document("2", json!({"title":"Rust Patterns"}), RefreshPolicy::WaitFor).await?;
//!
//! let books = IndexSelection::One("books");
//! let request = SearchRequest::new(Query::matches("title", "rust"))
//!     .with_size(1)
//!     .with_sort(Sort::asc("_id"))
//!     .with_source_filter(SourceFilter::None)
//!     .with_highlight(HighlightRequest::new("title"));
//! let first = engine.search(books, request.clone()).await?;
//! let hit = first.hits.into_iter().next().unwrap();
//! assert_eq!(hit.id, "1");
//! assert!(hit.source.is_none());
//! assert_eq!(hit.highlight.unwrap()["title"][0], "Learning <em>Rust</em>");
//! let next = request.with_search_after(hit.sort.unwrap());
//! let second = engine.search(books, next).await?;
//! assert_eq!(second.hits[0].id, "2");
//! engine.shutdown().await
//! # }
//! ```

/// HTTP routes and shared server state.
#[cfg(feature = "server")]
pub mod api;
/// Snapshot creation, scheduling and restoration.
#[cfg(feature = "server")]
pub mod backup;
/// Engine configuration and optional server settings.
pub mod config;
pub use tantivy_server_engine::{self as engine, error};
/// Server tracing and request diagnostics.
#[cfg(feature = "server")]
pub mod logging;
/// Prometheus counters, histograms and exposition.
#[cfg(feature = "server")]
pub mod metrics;

/// Convert elapsed time for response fields and metrics without wrapping.
#[cfg(feature = "server")]
pub(crate) fn millis(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Run synchronous filesystem or CPU work on the blocking pool and surface
/// worker panics through the same error path as the operation itself.
#[cfg(feature = "server")]
pub(crate) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> error::Result<T> + Send + 'static,
) -> error::Result<T> {
    tokio::task::spawn_blocking(work).await?
}
