//! Managed index identity, live state and metadata. The lifecycle lock keeps
//! a published reader and writer consistent with the metadata on disk.

mod documents;
mod lifecycle;
mod mutations;
mod reader;
mod storage;

#[cfg(all(test, feature = "server-support"))]
mod lifecycle_tests;

use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::Value;
use tantivy::{Index, IndexReader, Searcher};
use tokio::sync::RwLock;

pub(super) use lifecycle::PausedIndex;
pub(super) use reader::{PinnedReader, ScrollReader, SearchShard};
use storage::{compute_disk_usage, dir_size};
pub(super) use storage::{
    copy_index_dir, load_metadata, save_metadata, stage_metadata, IndexMetadata, META_FILE_NAME,
};
pub use storage::{ComponentUsage, FieldDiskUsage, IndexDiskUsage};

use crate::config::WriterConfig;
use crate::error::{AppError, Result};
use crate::fast_field_cache::{FastFieldCache, FastFieldWarmer};
use crate::schema::CompiledSchema;
#[cfg(feature = "server-support")]
use crate::writer::PreparedAction;
use crate::writer::{FlushPolicy, GroupCommitWriter};

/// Persisted availability of a physical index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum IndexStatus {
    /// Readers and the writer are available.
    #[serde(rename = "open")]
    Open,
    /// Only metadata is available until the index is reopened.
    #[serde(rename = "close")]
    Closed,
}

/// Fast field cache counters for one open index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheStats {
    /// Lookups served from cached columns.
    pub hits: u64,
    /// Lookups that required loading a column.
    pub misses: u64,
    /// Number of cached entries at observation time.
    pub entries: usize,
}

/// Metadata for index lookups that don't need document or storage statistics.
#[derive(Debug)]
#[cfg(feature = "server-support")]
pub struct IndexDefinition {
    /// Physical index name.
    pub name: String,
    /// Persistent identifier assigned at creation.
    pub uuid: String,
    /// Creation time in UTC.
    pub created_at: DateTime<Utc>,
    /// Names that route to this index.
    pub aliases: Vec<String>,
    /// Field definitions as supplied to the engine.
    pub mappings: Value,
}

/// Index definition, lifecycle state and storage statistics.
#[derive(Debug, Clone, Serialize)]
pub struct IndexInfo {
    /// Physical index name.
    pub name: String,
    /// Persistent identifier assigned at creation.
    pub uuid: String,
    /// Current availability to readers and writers.
    pub state: IndexStatus,
    /// Live documents visible to the reader.
    pub doc_count: u64,
    /// Documents marked deleted in the current segments.
    pub deleted_docs: u64,
    /// Number of visible segments.
    pub segment_count: usize,
    /// Size of regular files in the index directory. `ManagedIndex::info`
    /// reports zero when it cannot read the directory.
    pub disk_size_bytes: u64,
    /// Creation time in UTC.
    pub created_at: DateTime<Utc>,
    /// Names that route to this index.
    pub aliases: Vec<String>,
    /// Persisted index settings.
    pub settings: Value,
    /// Persisted field definitions.
    pub mappings: Value,
}

// Only a failure to acquire the writer leaves us with the original actions.
#[cfg(feature = "server-support")]
pub(super) enum BulkFailure {
    BeforeDispatch {
        error: AppError,
        actions: Vec<PreparedAction>,
    },
    Writer(AppError),
}

struct OpenHandle {
    index: Index,
    reader: IndexReader,
    writer: GroupCommitWriter,
    // Each opening has a distinct lifetime, even when restoring the same UUID.
    scroll_lifetime: Arc<()>,
    _warmer: Arc<FastFieldWarmer>,
    fast_field_cache: Arc<FastFieldCache>,
}

// Metadata and the live handle form a single lifecycle state. Readers should
// never see a handle published separately from its persisted open/closed flag.
pub(super) struct IndexState {
    pub(super) meta: IndexMetadata,
    lifecycle: Lifecycle,
}

// The persisted flag controls startup. A process shutdown or a temporary
// pause must leave that flag alone.
enum Lifecycle {
    Open(Box<OpenHandle>),
    Closed,
    Paused,
    Stopped,
    Shutdown,
    Retired,
}

impl Lifecycle {
    fn handle(&self) -> Option<&OpenHandle> {
        match self {
            Self::Open(handle) => Some(handle),
            _ => None,
        }
    }
}
impl IndexState {
    fn info(&self, disk_size_bytes: u64, searcher: Option<&Searcher>) -> IndexInfo {
        let meta = &self.meta;
        let (doc_count, deleted_docs, segment_count) = match searcher {
            Some(s) => {
                let deleted = s
                    .segment_readers()
                    .iter()
                    .map(|r| r.num_deleted_docs() as u64)
                    .sum();
                (s.num_docs(), deleted, s.segment_readers().len())
            }
            None => (0, 0, 0),
        };
        IndexInfo {
            name: meta.name.clone(),
            uuid: meta.uuid.clone(),
            state: if searcher.is_some() {
                IndexStatus::Open
            } else {
                IndexStatus::Closed
            },
            doc_count,
            deleted_docs,
            segment_count,
            disk_size_bytes,
            created_at: meta.created_at,
            aliases: meta.aliases.clone(),
            settings: meta.settings.clone(),
            mappings: meta.mappings.clone(),
        }
    }
}

/// A handle to the concrete index resolved by [`Engine::get_index`](super::Engine::get_index).
/// Alias changes do not retarget an existing handle. Resolve the name again
/// for each operation that needs to follow an alias.
///
/// Use [`Engine::update_aliases`](super::Engine::update_aliases) to change aliases
/// and the engine's open and close methods to manage the index lifecycle.
/// Closing the index suspends reads and writes until it reopens. Deletion,
/// replacement and engine shutdown permanently retire the old handle.
/// Resolve the name again to obtain a handle to a replacement.
pub struct ManagedIndex {
    pub(super) name: String,
    pub(super) dir: PathBuf,
    pub(super) schema: Arc<CompiledSchema>,
    writer_cfg: WriterConfig,
    state: Arc<RwLock<IndexState>>,
    pub(super) in_flight_searches: Arc<AtomicUsize>,
}

impl std::fmt::Debug for ManagedIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ManagedIndex")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl ManagedIndex {
    /// The concrete index name, even when this handle was obtained through an alias.
    pub fn name(&self) -> &str {
        &self.name
    }

    #[cfg(feature = "server-support")]
    pub(super) async fn definition(&self) -> IndexDefinition {
        let state = self.state.read().await;
        let meta = &state.meta;
        IndexDefinition {
            name: meta.name.clone(),
            uuid: meta.uuid.clone(),
            created_at: meta.created_at,
            aliases: meta.aliases.clone(),
            mappings: meta.mappings.clone(),
        }
    }

    /// Collect metadata and statistics. Unreadable directory sizes are reported as zero.
    pub async fn info(&self) -> IndexInfo {
        let guard = Arc::clone(&self.state).read_owned().await;
        let searcher = guard.lifecycle.handle().map(|h| h.reader.searcher());
        let mut info = guard.info(0, searcher.as_ref());
        if matches!(guard.lifecycle, Lifecycle::Retired | Lifecycle::Shutdown) {
            // The path may already belong to a different index.
            return info;
        }
        let dir = self.dir.clone();
        info.disk_size_bytes = crate::blocking(move || {
            let _guard = guard;
            Ok(dir_size(&dir)?)
        })
        .await
        .unwrap_or_else(|error| {
            tracing::warn!(%error, index = %self.name, "disk size unavailable");
            0
        });
        info
    }

    /// Check whether this handle currently has a live reader and writer.
    pub async fn is_open(&self) -> bool {
        self.state.read().await.lifecycle.handle().is_some()
    }

    /// Read the current alias names. Only [`Engine::update_aliases`](super::Engine::update_aliases)
    /// can change membership so lookups and persisted metadata stay in sync.
    ///
    /// ```compile_fail,E0599
    /// # async fn change(index: &tantivy_server_engine::ManagedIndex) {
    /// index.set_aliases(vec!["live".into()]).await.unwrap();
    /// # }
    /// ```
    pub async fn aliases(&self) -> Vec<String> {
        self.state.read().await.meta.aliases.clone()
    }

    pub(super) async fn disk_usage(&self, flush: FlushPolicy) -> Result<IndexDiskUsage> {
        if flush == FlushPolicy::FlushPending {
            self.flush().await?;
        }
        let searcher = self.read_handle().await?.reader.searcher();
        crate::blocking(move || compute_disk_usage(&searcher)).await
    }

    /// Flush pending commits, pin a live `Searcher` snapshot, and copy all
    /// consistent Tantivy segment and metadata files into `dest_dir`.
    ///
    /// # Errors
    ///
    /// Returns an error if this generation is unavailable or the snapshot cannot be written.
    pub async fn snapshot_copy(&self, dest_dir: &Path) -> Result<IndexInfo> {
        let state = Arc::clone(&self.state).read_owned().await;
        if matches!(state.lifecycle, Lifecycle::Retired) {
            return Err(AppError::IndexNotFound(self.name.clone()));
        }
        if matches!(state.lifecycle, Lifecycle::Shutdown) {
            return Err(AppError::EngineShutdown);
        }
        let pinned_searcher = match state.lifecycle.handle() {
            Some(h) => {
                h.writer.flush().await?;
                Some(h.reader.searcher())
            }
            None => None,
        };

        // The blocking copy can outlive its caller. Keep the directory and
        // pinned searcher together until the last file has been copied.
        let src_dir = self.dir.clone();
        let dst_dir = dest_dir.to_path_buf();
        tokio::task::spawn_blocking(move || {
            let info = state.info(dir_size(&src_dir)?, pinned_searcher.as_ref());
            copy_index_dir(&src_dir, &dst_dir)?;
            Ok(info)
        })
        .await?
    }
}
