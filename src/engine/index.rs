//! The live index handle and its open, closed and retired states.

mod plan;
mod storage;

#[cfg(test)]
mod lifecycle_tests;

use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Weak};

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::Value;
use tantivy::collector::TopDocs;
use tantivy::query::TermQuery;
use tantivy::schema::{IndexRecordOption, Value as TantivyValue};
use tantivy::{Index, IndexReader, ReloadPolicy, Searcher, TantivyDocument, Term, Warmer};
use tokio::sync::{OwnedRwLockWriteGuard, RwLock, RwLockReadGuard};

pub(super) use plan::{
    query_needs_scoring_for_filter, ScrollReader, SearchScope, SearchShard, ShardPlan,
};
use storage::{compute_disk_usage, dir_size};
pub(super) use storage::{
    copy_index_dir, load_metadata, save_metadata, stage_metadata, IndexMetadata, META_FILE_NAME,
};
pub use storage::{ComponentUsage, FieldDiskUsage, IndexDiskUsage};

use crate::config::WriterConfig;
use crate::engine::fast_field_cache::{FastFieldCache, FastFieldWarmer};
use crate::engine::query::compile_es_query_with_cache;
use crate::engine::schema::{register_analyzers, CompiledSchema};
use crate::engine::writer::{
    ForceMergeOptions, GroupCommitWriter, MutationResult, PreparedAction, RefreshPolicy,
    WriterHandle,
};
use crate::engine::WriteOutcome;
use crate::error::{AppError, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum IndexStatus {
    #[serde(rename = "open")]
    Open,
    #[serde(rename = "close")]
    Closed,
}

/// Which writes to include when measuring disk usage or merging segments.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlushPolicy {
    /// Use committed segments without requesting a commit.
    CommittedOnly,
    /// Commit pending writes and reload the reader first.
    FlushPending,
}

/// Fast field cache counters for one open index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheStats {
    pub hits: u64,
    pub misses: u64,
    pub entries: usize,
}

/// Metadata for index lookups that don't need document or storage statistics.
#[derive(Debug)]
pub(crate) struct IndexDefinition {
    pub name: String,
    pub uuid: String,
    pub created_at: DateTime<Utc>,
    pub aliases: Vec<String>,
    pub mappings: Value,
}

#[derive(Debug, Clone, Serialize)]
pub struct IndexInfo {
    pub name: String,
    pub uuid: String,
    pub state: IndexStatus,
    pub doc_count: u64,
    pub deleted_docs: u64,
    pub segment_count: usize,
    /// Size of regular files in the index directory. `ManagedIndex::info`
    /// reports zero when it cannot read the directory.
    pub disk_size_bytes: u64,
    pub created_at: DateTime<Utc>,
    pub aliases: Vec<String>,
    pub settings: Value,
    pub mappings: Value,
}

#[derive(Debug, Clone)]
pub enum BulkAction {
    Index {
        id: String,
        source: Value,
    },
    Create {
        id: String,
        source: Value,
    },
    Delete {
        id: String,
    },
    Update {
        id: String,
        doc: Value,
        upsert: bool,
    },
}

#[derive(Debug, Clone, Serialize)]
pub struct BulkItemResult {
    pub action: String,
    pub index: String,
    pub id: String,
    pub status: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<Value>,
}

// Only a failure to acquire the writer leaves us with the original actions.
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

impl OpenHandle {
    fn pin(&self) -> PinnedReader {
        PinnedReader {
            searcher: self.reader.searcher(),
            index: self.index.clone(),
            cache: Arc::clone(&self.fast_field_cache),
        }
    }

    fn shutdown(self) -> Result<()> {
        drop(self.scroll_lifetime);
        self.writer.shutdown_blocking()
    }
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
    Retired,
}

enum StopReason {
    Close,
    Shutdown,
}

impl Lifecycle {
    fn handle(&self) -> Option<&OpenHandle> {
        match self {
            Self::Open(handle) => Some(handle),
            _ => None,
        }
    }

    fn take_open(&mut self, next: Self) -> Option<Box<OpenHandle>> {
        match std::mem::replace(self, next) {
            Self::Open(handle) => Some(handle),
            previous => {
                *self = previous;
                None
            }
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

// Keep the old handle locked throughout a directory swap. On failure or
// cancellation, return it to its previous state after the files are back.
pub(super) struct PausedIndex {
    index: Arc<ManagedIndex>,
    state: Option<OwnedRwLockWriteGuard<IndexState>>,
    runtime: tokio::runtime::Handle,
}

impl PausedIndex {
    pub(super) fn is_for(&self, index: &Arc<ManagedIndex>) -> bool {
        Arc::ptr_eq(&self.index, index)
    }

    pub(super) fn retire(mut self) {
        if let Some(mut state) = self.state.take() {
            state.lifecycle = Lifecycle::Retired;
        }
    }

    // Only a writer that was running before the swap needs to be restarted.
    fn take_paused(&mut self) -> Option<OwnedRwLockWriteGuard<IndexState>> {
        self.state
            .take()
            .filter(|s| matches!(s.lifecycle, Lifecycle::Paused))
    }

    // Failures on the blocking worker can report both the original cause
    // and any failure to resume the previous writer.
    pub(super) fn rollback_blocking(mut self, cause: AppError) -> AppError {
        if let Some(state) = self.take_paused() {
            if let Err(error) = self.index.resume_blocking(state) {
                return AppError::Internal(format!(
                    "{cause}, failed to reopen index '{}': {error}",
                    self.index.name
                ));
            }
        }
        cause
    }
}

impl Drop for PausedIndex {
    fn drop(&mut self) {
        // Cancellation or unwinding can drop the guard on an async worker.
        // Move the lock with the recovery job so no reader sees a partial swap.
        if let Some(state) = self.take_paused() {
            let index = Arc::clone(&self.index);
            self.runtime.spawn_blocking(move || {
                if let Err(error) = index.resume_blocking(state) {
                    tracing::error!(index = %index.name, %error, "failed to reopen previous index");
                }
            });
        }
    }
}

/// A handle to the concrete index resolved by [`Engine::get_index`](super::Engine::get_index).
/// Alias changes do not retarget an existing handle. Resolve the name again
/// for each operation that needs to follow an alias.
///
/// Use [`Engine::update_aliases`](super::Engine::update_aliases) to change aliases
/// and the engine's open and close methods to manage the index lifecycle.
pub struct ManagedIndex {
    pub(super) name: String,
    pub(super) dir: PathBuf,
    pub(crate) schema: Arc<CompiledSchema>,
    writer_cfg: WriterConfig,
    state: Arc<RwLock<IndexState>>,
    in_flight_searches: Arc<AtomicUsize>,
}

impl std::fmt::Debug for ManagedIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ManagedIndex")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

pub(super) struct PinnedReader {
    pub(super) searcher: Searcher,
    pub(super) index: Index,
    pub(super) cache: Arc<FastFieldCache>,
}

impl ManagedIndex {
    /// The concrete index name, even when this handle was obtained through an alias.
    pub fn name(&self) -> &str {
        &self.name
    }

    pub(super) fn from_metadata(
        dir: PathBuf,
        meta: IndexMetadata,
        writer_cfg: WriterConfig,
    ) -> Result<Self> {
        let schema = Arc::new(CompiledSchema::from_spec(meta.schema_spec.clone()));
        Self::from_schema(dir, meta, schema, writer_cfg)
    }

    pub(super) fn from_schema(
        dir: PathBuf,
        meta: IndexMetadata,
        schema: Arc<CompiledSchema>,
        writer_cfg: WriterConfig,
    ) -> Result<Self> {
        let name = meta.name.clone();
        let lifecycle = if meta.closed {
            Lifecycle::Closed
        } else {
            Lifecycle::Open(Box::new(open_handle(&dir, &schema, &writer_cfg)?))
        };
        Ok(Self {
            name,
            dir,
            schema,
            writer_cfg,
            state: Arc::new(RwLock::new(IndexState { meta, lifecycle })),
            in_flight_searches: Arc::new(AtomicUsize::new(0)),
        })
    }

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

    pub async fn info(&self) -> IndexInfo {
        let guard = self.state.clone().read_owned().await;
        let searcher = guard.lifecycle.handle().map(|h| h.reader.searcher());
        let mut info = guard.info(0, searcher.as_ref());
        if matches!(guard.lifecycle, Lifecycle::Retired) {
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

    pub async fn is_open(&self) -> bool {
        self.state.read().await.lifecycle.handle().is_some()
    }

    /// Read the current alias names. Only [`Engine::update_aliases`](super::Engine::update_aliases)
    /// can change membership so lookups and persisted metadata stay in sync.
    ///
    /// ```compile_fail,E0599
    /// # async fn change(index: &tantivy_server::engine::ManagedIndex) {
    /// index.set_aliases(vec!["live".into()]).await.unwrap();
    /// # }
    /// ```
    pub async fn aliases(&self) -> Vec<String> {
        self.state.read().await.meta.aliases.clone()
    }

    pub(super) async fn writable_state(&self) -> Result<OwnedRwLockWriteGuard<IndexState>> {
        let state = Arc::clone(&self.state).write_owned().await;
        // An in-flight request may still hold an Arc after replacement. It must
        // never reopen or modify the directory now belonging to a new index.
        if matches!(state.lifecycle, Lifecycle::Retired) {
            return Err(AppError::IndexNotFound(self.name.clone()));
        }
        Ok(state)
    }

    pub(super) async fn ensure_open(&self) -> Result<()> {
        let mut state = self.writable_state().await?;
        if state.lifecycle.handle().is_some() {
            return Ok(());
        }
        let dir = self.dir.clone();
        let schema = self.schema.clone();
        let cfg = self.writer_cfg.clone();
        crate::blocking(move || {
            let opened = open_handle(&dir, &schema, &cfg)?;
            let mut meta = state.meta.clone();
            meta.closed = false;
            save_metadata(&dir, &meta)?;
            state.meta = meta;
            state.lifecycle = Lifecycle::Open(Box::new(opened));
            Ok(())
        })
        .await
    }

    pub(super) async fn ensure_closed(&self) -> Result<()> {
        self.stop_writer(StopReason::Close).await
    }

    pub(super) async fn shutdown(&self) -> Result<()> {
        self.stop_writer(StopReason::Shutdown).await
    }

    // Called by the blocking restore worker before it rolls back the files.
    pub(super) fn shutdown_unpublished(self) -> Result<()> {
        if let Some(handle) = self
            .state
            .blocking_write()
            .lifecycle
            .take_open(Lifecycle::Stopped)
        {
            handle.shutdown()?;
        }
        Ok(())
    }

    pub(super) async fn pause(self: &Arc<Self>) -> Result<PausedIndex> {
        let mut state = self.writable_state().await?;
        let handle = state.lifecycle.take_open(Lifecycle::Paused);
        let paused = PausedIndex {
            index: Arc::clone(self),
            state: Some(state),
            runtime: tokio::runtime::Handle::current(),
        };
        let Some(handle) = handle else {
            return Ok(paused);
        };
        crate::blocking(move || match handle.shutdown() {
            Ok(()) => Ok(paused),
            Err(error) => Err(paused.rollback_blocking(error)),
        })
        .await
    }

    fn resume_blocking(&self, mut state: OwnedRwLockWriteGuard<IndexState>) -> Result<()> {
        state.lifecycle = Lifecycle::Stopped;
        let handle = open_handle(&self.dir, &self.schema, &self.writer_cfg)?;
        state.lifecycle = Lifecycle::Open(Box::new(handle));
        Ok(())
    }

    async fn stop_writer(&self, reason: StopReason) -> Result<()> {
        let mut state = self.writable_state().await?;
        match (&state.lifecycle, &reason) {
            // A failed reopen stops the writer without persisting a close.
            (Lifecycle::Open(_), _) | (Lifecycle::Stopped, StopReason::Close) => {}
            _ => return Ok(()),
        }
        let dir = self.dir.clone();
        // The worker owns the state through both persistence and shutdown,
        // including when the original request is cancelled.
        crate::blocking(move || {
            let next = match reason {
                StopReason::Close => {
                    let mut meta = state.meta.clone();
                    meta.closed = true;
                    save_metadata(&dir, &meta)?;
                    state.meta = meta;
                    Lifecycle::Closed
                }
                StopReason::Shutdown => Lifecycle::Stopped,
            };
            if let Lifecycle::Open(handle) = std::mem::replace(&mut state.lifecycle, next) {
                handle.shutdown()?;
            }
            Ok(())
        })
        .await
    }

    pub async fn flush(&self) -> Result<()> {
        let writer = self.clone_writer().await?;
        writer.flush().await
    }

    pub(super) async fn force_merge(&self, opts: ForceMergeOptions) -> Result<()> {
        let writer = self.clone_writer().await?;
        writer.force_merge(opts).await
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
    pub(crate) async fn snapshot_copy(&self, dest_dir: &Path) -> Result<IndexInfo> {
        let state = Arc::clone(&self.state).read_owned().await;
        if matches!(state.lifecycle, Lifecycle::Retired) {
            return Err(AppError::IndexNotFound(self.name.clone()));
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

    async fn read_handle(&self) -> Result<RwLockReadGuard<'_, OpenHandle>> {
        RwLockReadGuard::try_map(self.state.read().await, |state| state.lifecycle.handle())
            .map_err(|_| AppError::IndexClosed(self.name.clone()))
    }

    pub(super) async fn query_index(&self) -> Result<Index> {
        Ok(self.read_handle().await?.index.clone())
    }

    pub(crate) async fn analysis(
        &self,
        field: Option<&str>,
        analyzer: Option<&str>,
        normalizer: Option<&str>,
    ) -> Result<super::analysis::Analysis> {
        let state = self.state.read().await;
        if state.lifecycle.handle().is_none() {
            return Err(AppError::IndexClosed(self.name.clone()));
        }
        super::analysis::Analysis::mapped(
            &self.schema,
            &state.meta.settings,
            field,
            analyzer,
            normalizer,
        )
    }

    async fn clone_writer(&self) -> Result<WriterHandle> {
        Ok(self.read_handle().await?.writer.handle.clone())
    }

    #[cfg(test)]
    pub(super) async fn pinned_reader(&self) -> Result<PinnedReader> {
        Ok(self.read_handle().await?.pin())
    }

    /// Return cache counters while this index is open.
    pub async fn fast_field_cache_stats(&self) -> Option<CacheStats> {
        let guard = self.state.read().await;
        guard.lifecycle.handle().map(|h| CacheStats {
            hits: h.fast_field_cache.hit_count(),
            misses: h.fast_field_cache.miss_count(),
            entries: h.fast_field_cache.len(),
        })
    }

    pub async fn get_document(&self, id: &str) -> Result<Option<Value>> {
        let searcher = self.read_handle().await?.reader.searcher();
        // Avoid queueing a second task for short point lookups when Tokio
        // can hand the worker's other tasks to a replacement thread.
        if matches!(
            tokio::runtime::Handle::current().runtime_flavor(),
            tokio::runtime::RuntimeFlavor::MultiThread
        ) {
            return tokio::task::block_in_place(|| {
                Self::read_document(&searcher, &self.schema, id)
            });
        }
        let schema = self.schema.clone();
        let id = id.to_owned();
        crate::blocking(move || Self::read_document(&searcher, &schema, &id)).await
    }

    pub(super) fn read_document(
        searcher: &Searcher,
        schema: &CompiledSchema,
        id: &str,
    ) -> Result<Option<Value>> {
        let term = Term::from_field_text(schema.id_field, id);
        let q = TermQuery::new(term, IndexRecordOption::Basic);
        let top = searcher.search(&q, &TopDocs::with_limit(1).order_by_score())?;
        let Some((_, addr)) = top.first() else {
            return Ok(None);
        };
        let doc: TantivyDocument = searcher.doc(*addr)?;
        let raw = doc
            .get_first(schema.source_field)
            .and_then(|v| v.as_str())
            .ok_or_else(|| AppError::Internal("missing stored source".into()))?;
        let parsed: Value = serde_json::from_str(raw).map_err(AppError::StoredJson)?;
        Ok(Some(parsed))
    }

    pub(super) async fn mutate(
        &self,
        action: BulkAction,
        refresh: RefreshPolicy,
    ) -> Result<MutationResult> {
        self.clone_writer()
            .await?
            .mutate(self.name.clone(), Arc::clone(&self.schema), action, refresh)
            .await
    }

    /// Create a document or replace the entire source of an existing document.
    pub async fn put_document(
        &self,
        id: &str,
        source: Value,
        refresh: RefreshPolicy,
    ) -> Result<WriteOutcome> {
        self.mutate(
            BulkAction::Index {
                id: id.to_owned(),
                source,
            },
            refresh,
        )
        .await?
        .outcome
    }

    /// Create a document, returning [`AppError::DocumentExists`] if the ID exists.
    pub async fn create_document(
        &self,
        id: &str,
        source: Value,
        refresh: RefreshPolicy,
    ) -> Result<WriteOutcome> {
        self.mutate(
            BulkAction::Create {
                id: id.to_owned(),
                source,
            },
            refresh,
        )
        .await?
        .outcome
    }

    /// Returns [`WriteOutcome::Deleted`] or [`WriteOutcome::Missing`].
    pub async fn delete_document(&self, id: &str, refresh: RefreshPolicy) -> Result<WriteOutcome> {
        self.mutate(BulkAction::Delete { id: id.to_owned() }, refresh)
            .await?
            .outcome
    }

    /// Merge a patch into an existing document or return [`AppError::DocumentNotFound`].
    pub async fn update_document(
        &self,
        id: &str,
        patch: Value,
        refresh: RefreshPolicy,
    ) -> Result<WriteOutcome> {
        self.mutate(
            BulkAction::Update {
                id: id.to_owned(),
                doc: patch,
                upsert: false,
            },
            refresh,
        )
        .await?
        .outcome
    }

    /// Merge a patch into an existing document or create a new one from the patch.
    pub async fn upsert_document(
        &self,
        id: &str,
        patch: Value,
        refresh: RefreshPolicy,
    ) -> Result<WriteOutcome> {
        self.mutate(
            BulkAction::Update {
                id: id.to_owned(),
                doc: patch,
                upsert: true,
            },
            refresh,
        )
        .await?
        .outcome
    }

    pub(crate) async fn bulk_items(
        &self,
        actions: Vec<BulkAction>,
        refresh: RefreshPolicy,
    ) -> Result<Vec<super::BulkItem>> {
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

    pub(super) async fn bulk_prepared(
        &self,
        actions: Vec<PreparedAction>,
        refresh: RefreshPolicy,
    ) -> std::result::Result<Vec<super::BulkItem>, BulkFailure> {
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

    pub async fn delete_by_query(&self, query: Value, refresh: RefreshPolicy) -> Result<u64> {
        self.delete_by_query_with_limit(query, None, refresh).await
    }

    pub(super) async fn delete_by_query_with_limit(
        &self,
        query: Value,
        max_docs: Option<NonZeroU64>,
        refresh: RefreshPolicy,
    ) -> Result<u64> {
        if query.as_object().is_none_or(|q| q.is_empty()) {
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
                compile_es_query_with_cache(&query, &schema, &index, Some(cache))?,
                query_needs_scoring_for_filter(Some(&query)),
            ))
        })
        .await?;
        writer
            .delete_query(compiled, scoring, max_docs, refresh)
            .await
    }
}

fn open_handle(
    dir: &Path,
    schema: &Arc<CompiledSchema>,
    writer_cfg: &WriterConfig,
) -> Result<OpenHandle> {
    let index = Index::open_in_dir(dir)?;
    register_analyzers(&index);
    let fast_field_cache = Arc::new(FastFieldCache::new());
    let warmer = Arc::new(FastFieldWarmer::new(
        Arc::clone(&fast_field_cache),
        Arc::clone(schema),
    ));
    let reader = index
        .reader_builder()
        .reload_policy(ReloadPolicy::Manual)
        .warmers(vec![Arc::downgrade(&warmer) as Weak<dyn Warmer>])
        .try_into()?;
    let writer = GroupCommitWriter::spawn(&index, reader.clone(), writer_cfg)?;
    Ok(OpenHandle {
        index,
        reader,
        writer,
        scroll_lifetime: Arc::new(()),
        _warmer: warmer,
        fast_field_cache,
    })
}
