use std::collections::BTreeMap;
use std::fs;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Instant;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tantivy::collector::{Count, TopDocs};
use tantivy::query::{AllQuery, Query, TermQuery};
use tantivy::schema::{IndexRecordOption, Value as TantivyValue};
use tantivy::{
    Executor, Index, IndexReader, ReloadPolicy, Searcher, TantivyDocument, Term, Warmer,
};
use tokio::sync::{OwnedRwLockWriteGuard, RwLock, RwLockReadGuard};

use crate::config::WriterConfig;
use crate::engine::agg::{
    execute_aggregations, execute_aggregations_with_count, execute_hits_and_aggregations,
    AggContext, CountedAggregations,
};
use crate::engine::fast_field_cache::{FastFieldCache, FastFieldWarmer};
use crate::engine::query::function_score::MinScoreQuery;
use crate::engine::query::{compile_es_query_with_cache, compile_query, CompiledQuery};
use crate::engine::schema::{register_analyzers, CompiledSchema, IndexSchemaSpec};
use crate::engine::scroll::PinnedScrollShard;
use crate::engine::search::{
    annotate_hits, execute_single_index_hits, run_search_with_executor, CollapseSpec, HitContext,
    HitResult, ScoringCollector, SearchAfter, SearchContext, SortSpec,
};
use crate::engine::writer::{
    ForceMergeOptions, GroupCommitWriter, MutationResult, PreparedAction, RefreshPolicy,
    WriterHandle,
};
use crate::engine::{result::SearchResult, SearchRequest};
use crate::error::{AppError, Result};

pub const META_FILE_NAME: &str = "tantivy_server_meta.json";

const DEFAULT_SLOW_QUERY_MS: u64 = 200;

fn slow_query_threshold_ms() -> u64 {
    static THRESHOLD: OnceLock<u64> = OnceLock::new();
    *THRESHOLD.get_or_init(|| {
        std::env::var("TANTIVY_SERVER_SLOW_QUERY_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(DEFAULT_SLOW_QUERY_MS)
    })
}

fn search_parallelism() -> usize {
    static CPUS: OnceLock<usize> = OnceLock::new();
    *CPUS.get_or_init(|| {
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(2)
    })
}

fn shared_search_executor() -> Option<Executor> {
    static EXEC: OnceLock<Option<Executor>> = OnceLock::new();
    EXEC.get_or_init(|| {
        let cpus = search_parallelism();
        if cpus <= 1 {
            return None;
        }
        Executor::multi_thread(cpus.clamp(2, 8), "tantivy-search-").ok()
    })
    .clone()
}

fn adaptive_multithread_limit() -> usize {
    (search_parallelism() / 2).max(1)
}

struct InFlightGuard(Arc<AtomicUsize>);

impl InFlightGuard {
    fn enter(counter: &Arc<AtomicUsize>) -> (Self, usize) {
        let active = counter.fetch_add(1, Ordering::AcqRel) + 1;
        (Self(Arc::clone(counter)), active)
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexMetadata {
    pub format_version: u32,
    pub name: String,
    pub uuid: String,
    pub created_at: DateTime<Utc>,
    #[serde(default)]
    pub aliases: Vec<String>,
    #[serde(default)]
    pub settings: Value,
    #[serde(default)]
    pub mappings: Value,
    pub schema_spec: IndexSchemaSpec,
    #[serde(default)]
    pub closed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum IndexStatus {
    #[serde(rename = "open")]
    Open,
    #[serde(rename = "close")]
    Closed,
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
    pub disk_size_bytes: u64,
    pub created_at: DateTime<Utc>,
    pub aliases: Vec<String>,
    pub settings: Value,
    pub mappings: Value,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ComponentUsage {
    pub store_in_bytes: u64,
    pub postings_in_bytes: u64,
    pub positions_in_bytes: u64,
    pub termdict_in_bytes: u64,
    pub fast_fields_in_bytes: u64,
    pub fieldnorms_in_bytes: u64,
    pub deletes_in_bytes: u64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct FieldDiskUsage {
    pub total_in_bytes: u64,
    pub termdict_in_bytes: u64,
    pub postings_in_bytes: u64,
    pub positions_in_bytes: u64,
    pub fast_fields_in_bytes: u64,
    pub fieldnorms_in_bytes: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct IndexDiskUsage {
    pub store_size_in_bytes: u64,
    pub num_docs: u64,
    pub deleted_docs: u64,
    pub segments: usize,
    pub components: ComponentUsage,
    pub fields: BTreeMap<String, FieldDiskUsage>,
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

    pub(super) fn set_aliases(&mut self, dir: &Path, aliases: Vec<String>) -> Result<()> {
        let mut meta = self.meta.clone();
        meta.aliases = aliases;
        save_metadata(dir, &meta)?;
        self.meta = meta;
        Ok(())
    }
}

// Keep the old handle locked throughout a directory swap. On failure or
// cancellation, return it to its previous state after the files are back.
pub(super) struct PausedIndex {
    index: Arc<ManagedIndex>,
    state: OwnedRwLockWriteGuard<IndexState>,
}

impl PausedIndex {
    pub(super) fn is_for(&self, index: &Arc<ManagedIndex>) -> bool {
        Arc::ptr_eq(&self.index, index)
    }

    pub(super) fn retire(mut self) {
        self.state.lifecycle = Lifecycle::Retired;
    }
}

impl Drop for PausedIndex {
    fn drop(&mut self) {
        if matches!(self.state.lifecycle, Lifecycle::Paused) {
            let idx = &self.index;
            match open_handle(&idx.dir, &idx.schema, &idx.writer_cfg) {
                Ok(handle) => self.state.lifecycle = Lifecycle::Open(Box::new(handle)),
                Err(error) => {
                    self.state.lifecycle = Lifecycle::Stopped;
                    tracing::error!(index = %idx.name, %error, "failed to reopen previous index")
                }
            }
        }
    }
}

pub struct ManagedIndex {
    pub name: String,
    pub dir: PathBuf,
    pub schema: Arc<CompiledSchema>,
    writer_cfg: WriterConfig,
    state: Arc<RwLock<IndexState>>,
    in_flight_searches: Arc<AtomicUsize>,
}

/// Pinned readers allow hits and aggregations to share the same view even
/// when a commit occurs between searches on different indexes.
pub(super) struct SearchShard {
    managed: Arc<ManagedIndex>,
    reader: PinnedReader,
}

pub(super) struct ScrollReader {
    pub(super) index_name: String,
    pub(super) lifetime: Weak<()>,
    schema: Arc<CompiledSchema>,
    reader: PinnedReader,
}

struct PinnedReader {
    searcher: Searcher,
    index: Index,
    cache: Arc<FastFieldCache>,
}

impl ManagedIndex {
    pub fn load_from_dir(dir: PathBuf, writer_cfg: WriterConfig) -> Result<Self> {
        let meta = load_metadata(&dir)?;
        let schema = Arc::new(CompiledSchema::from_spec(meta.schema_spec.clone())?);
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

    pub fn from_created(
        dir: PathBuf,
        meta: IndexMetadata,
        schema: Arc<CompiledSchema>,
        writer_cfg: WriterConfig,
    ) -> Result<Self> {
        let name = meta.name.clone();
        let handle = open_handle(&dir, &schema, &writer_cfg)?;
        Ok(Self {
            name,
            dir,
            schema,
            writer_cfg,
            state: Arc::new(RwLock::new(IndexState {
                meta,
                lifecycle: Lifecycle::Open(Box::new(handle)),
            })),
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
        info.disk_size_bytes = tokio::task::spawn_blocking(move || {
            let _guard = guard;
            dir_size(&dir)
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

    pub async fn set_aliases(&self, aliases: Vec<String>) -> Result<()> {
        let mut state = self.writable_state().await?;
        let dir = self.dir.clone();
        crate::blocking(move || state.set_aliases(&dir, aliases)).await
    }

    pub async fn open(&self) -> Result<IndexInfo> {
        self.ensure_open().await?;
        Ok(self.info().await)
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

    pub async fn close(&self) -> Result<IndexInfo> {
        self.ensure_closed().await?;
        Ok(self.info().await)
    }

    pub(super) async fn ensure_closed(&self) -> Result<()> {
        self.stop_writer(StopReason::Close).await
    }

    pub async fn shutdown(&self) -> Result<()> {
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
        let mut paused = PausedIndex {
            index: Arc::clone(self),
            state: self.writable_state().await?,
        };
        let Some(handle) = paused.state.lifecycle.take_open(Lifecycle::Paused) else {
            return Ok(paused);
        };
        tokio::task::spawn_blocking(move || {
            handle.shutdown()?;
            Ok(paused)
        })
        .await?
    }

    async fn stop_writer(&self, reason: StopReason) -> Result<()> {
        let mut state = self.writable_state().await?;
        if state.lifecycle.handle().is_none() {
            return Ok(());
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
            if let Some(handle) = state.lifecycle.take_open(next) {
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

    pub async fn force_merge(&self, opts: ForceMergeOptions) -> Result<()> {
        let writer = self.clone_writer().await?;
        writer.force_merge(opts).await
    }

    pub async fn disk_usage(&self, flush: bool) -> Result<IndexDiskUsage> {
        if flush {
            self.flush().await?;
        }
        let searcher = self.read_handle().await?.reader.searcher();
        crate::blocking(move || compute_disk_usage(&searcher)).await
    }

    /// Flush pending commits, pin a live `Searcher` snapshot, and copy all
    /// consistent Tantivy segment and metadata files into `dest_dir`.
    pub async fn snapshot_copy(&self, dest_dir: &Path) -> Result<IndexInfo> {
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
            let info = state.info(dir_size(&src_dir), pinned_searcher.as_ref());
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

    pub async fn searcher_and_index(&self) -> Result<(Searcher, Index)> {
        let h = self.read_handle().await?;
        Ok((h.reader.searcher(), h.index.clone()))
    }

    pub async fn searcher_index_and_cache(&self) -> Result<(Searcher, Index, Arc<FastFieldCache>)> {
        let reader = self.read_handle().await?.pin();
        Ok((reader.searcher, reader.index, reader.cache))
    }

    /// Returns `(hits, misses, cached_entries)` for this index's `FastFieldCache`, if open.
    pub async fn fast_field_cache_stats(&self) -> Option<(u64, u64, usize)> {
        let guard = self.state.read().await;
        guard.lifecycle.handle().map(|h| {
            (
                h.fast_field_cache.hit_count(),
                h.fast_field_cache.miss_count(),
                h.fast_field_cache.len(),
            )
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

    pub async fn put_document(
        &self,
        id: &str,
        source: Value,
        create_only: bool,
        refresh: RefreshPolicy,
    ) -> Result<bool> {
        let id = id.to_owned();
        let action = if create_only {
            BulkAction::Create { id, source }
        } else {
            BulkAction::Index { id, source }
        };
        self.mutate(action, refresh).await?.created()
    }

    pub async fn delete_document(&self, id: &str, refresh: RefreshPolicy) -> Result<bool> {
        self.mutate(BulkAction::Delete { id: id.to_owned() }, refresh)
            .await?
            .deleted()
    }

    pub async fn update_document(
        &self,
        id: &str,
        patch: Value,
        upsert: bool,
        refresh: RefreshPolicy,
    ) -> Result<bool> {
        self.mutate(
            BulkAction::Update {
                id: id.to_owned(),
                doc: patch,
                upsert,
            },
            refresh,
        )
        .await?
        .created()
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

    pub(crate) async fn bulk_prepared(
        &self,
        actions: Vec<PreparedAction>,
        refresh: RefreshPolicy,
    ) -> std::result::Result<Vec<super::BulkItem>, (AppError, Vec<(super::Operation, String)>)>
    {
        let writer = match self.clone_writer().await {
            Ok(w) => w,
            Err(err) => {
                let ids = actions
                    .into_iter()
                    .map(|a| {
                        let (op, id) = a.identity();
                        (op, id.to_owned())
                    })
                    .collect();
                return Err((err, ids));
            }
        };
        writer
            .bulk_prepared(
                self.name.clone(),
                Arc::clone(&self.schema),
                actions,
                refresh,
            )
            .await
            .map_err(|err| (err, Vec::new()))
    }

    pub async fn delete_by_query(&self, query_val: &Value, refresh: RefreshPolicy) -> Result<u64> {
        self.delete_by_query_with_limit(query_val, None, refresh)
            .await
    }

    pub(super) async fn delete_by_query_with_limit(
        &self,
        query_val: &Value,
        max_docs: Option<NonZeroU64>,
        refresh: RefreshPolicy,
    ) -> Result<u64> {
        if query_val.as_object().is_none_or(|q| q.is_empty()) {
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
        let query = query_val.clone();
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

    pub async fn count(&self, query_val: Option<&Value>) -> Result<u64> {
        self.count_at(query_val, Utc::now().timestamp_millis())
            .await
    }
    pub(super) async fn count_at(&self, query_val: Option<&Value>, now_ms: i64) -> Result<u64> {
        let PinnedReader {
            searcher,
            index,
            cache,
        } = self.read_handle().await?.pin();
        let schema = Arc::clone(&self.schema);
        let query_owned = query_val.cloned();
        let in_flight = Arc::clone(&self.in_flight_searches);
        tokio::task::spawn_blocking(move || -> Result<u64> {
            let (_guard, active) = InFlightGuard::enter(&in_flight);
            let exec_opt =
                if active <= adaptive_multithread_limit() && searcher.segment_readers().len() > 1 {
                    shared_search_executor()
                } else {
                    None
                };
            let count = match &query_owned {
                Some(q) => {
                    let compiled = compile_query(q, &schema, &index, Some(&cache), false, now_ms)?;
                    compiled.execute(|query| {
                        Ok(if query_needs_scoring_for_filter(Some(q)) {
                            run_search_with_executor(
                                &searcher,
                                query,
                                &ScoringCollector(Count),
                                exec_opt.as_ref(),
                            )? as u64
                        } else {
                            run_search_with_executor(&searcher, query, &Count, exec_opt.as_ref())?
                                as u64
                        })
                    })?
                }
                None => run_search_with_executor(&searcher, &AllQuery, &Count, exec_opt.as_ref())?
                    as u64,
            };
            Ok(count)
        })
        .await?
    }

    pub(super) async fn pin_for_scroll(&self) -> Result<ScrollReader> {
        let handle = self.read_handle().await?;
        Ok(ScrollReader {
            index_name: self.name.clone(),
            // Capture the same opening as the reader, even if the UUID is reused.
            lifetime: Arc::downgrade(&handle.scroll_lifetime),
            schema: Arc::clone(&self.schema),
            reader: handle.pin(),
        })
    }

    pub(super) async fn pin_search(self: Arc<Self>) -> Result<SearchShard> {
        let reader = self.read_handle().await?.pin();
        Ok(SearchShard {
            managed: self,
            reader,
        })
    }
}

struct QueryPlan {
    compiled: CompiledQuery,
    agg_query: Option<Box<dyn Query>>,
    sort_specs: Vec<SortSpec>,
}

impl PinnedReader {
    fn plan(
        &self,
        schema: &CompiledSchema,
        request: &SearchRequest,
        now_ms: i64,
    ) -> Result<QueryPlan> {
        let mut compiled = match &request.query {
            Some(q) => compile_query(
                q,
                schema,
                &self.index,
                Some(&self.cache),
                request.size > 0 || request.aggregations.is_some(),
                now_ms,
            )?,
            None => CompiledQuery::match_all(now_ms),
        };
        if let Some(ms) = request.min_score {
            compiled.query = Box::new(MinScoreQuery::new(compiled.query, ms));
        }
        // Only a request with both aggregations and a post-filter needs two queries.
        let mut agg_query = None;
        if let Some(filter) = &request.post_filter {
            if request.aggregations.as_ref().is_some_and(|a| !a.is_empty()) {
                agg_query = Some(compiled.query.box_clone());
            }
            compiled = compiled.with_post_filter(filter, schema, &self.index, &self.cache)?;
        }
        let sort_specs = match &request.sort {
            Some(sort) => SortSpec::parse_es_sort(sort, schema)?,
            None => vec![SortSpec::Score { desc: true }],
        };
        Ok(QueryPlan {
            compiled,
            agg_query,
            sort_specs,
        })
    }
}

impl ScrollReader {
    pub(super) fn plan(self, request: &SearchRequest, now_ms: i64) -> Result<PinnedScrollShard> {
        let plan = self.reader.plan(&self.schema, request, now_ms)?;
        Ok(PinnedScrollShard {
            lifetime: self.lifetime,
            index_name: self.index_name,
            searcher: self.reader.searcher,
            schema: self.schema,
            fast_field_cache: self.reader.cache,
            compiled: plan.compiled,
            sort_specs: plan.sort_specs,
        })
    }
}

impl SearchShard {
    pub(super) fn plan<'a>(
        &'a self,
        request: &'a SearchRequest,
        scoring: bool,
        scope: SearchScope,
        now_ms: i64,
    ) -> Result<ShardPlan<'a>> {
        let started = Instant::now();
        let schema = &self.managed.schema;
        let QueryPlan {
            compiled,
            agg_query,
            mut sort_specs,
        } = self.reader.plan(schema, request, now_ms)?;
        // Distributed search_after needs a stable ID tie-breaker. Scrolls
        // carry the pinned segment and document address in their own cursor.
        let global_cursor = scope == SearchScope::Distributed && request.sort.is_some();
        if global_cursor
            && !sort_specs
                .iter()
                .any(|spec| matches!(spec, SortSpec::Id { .. }))
        {
            sort_specs.push(SortSpec::Id { desc: false });
        }

        let search_after = request
            .search_after
            .as_deref()
            .map(|values| {
                SearchAfter::parse(
                    values,
                    &sort_specs,
                    global_cursor.then_some(&self.managed.name),
                )
            })
            .transpose()?;

        let collapse_spec = match &request.collapse {
            Some(c) if !c.is_null() => Some(CollapseSpec::from_es(c, request.size, schema)?),
            _ => None,
        };

        Ok(ShardPlan {
            shard: self,
            request,
            scoring,
            scope,
            compiled,
            agg_query,
            sort_specs,
            search_after,
            collapse: collapse_spec,
            compile_ms: started.elapsed().as_millis() as u64,
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SearchScope {
    Single,
    Distributed,
}

pub(super) struct ShardPlan<'a> {
    shard: &'a SearchShard,
    request: &'a SearchRequest,
    scoring: bool,
    scope: SearchScope,
    pub(super) compiled: CompiledQuery,
    agg_query: Option<Box<dyn Query>>,
    pub(super) sort_specs: Vec<SortSpec>,
    search_after: Option<SearchAfter>,
    pub(super) collapse: Option<CollapseSpec>,
    compile_ms: u64,
}

impl ShardPlan<'_> {
    pub(super) fn agg_context(&self) -> AggContext<'_> {
        self.agg_context_with_executor(None)
    }

    fn agg_context_with_executor<'a>(&'a self, executor: Option<&'a Executor>) -> AggContext<'a> {
        AggContext {
            query: self.agg_query.as_deref().unwrap_or(&*self.compiled.query),
            searcher: &self.shard.reader.searcher,
            schema: &self.shard.managed.schema,
            index: &self.shard.reader.index,
            index_name: &self.shard.managed.name,
            compiled: Some(&self.compiled),
            force_scoring: self.scoring,
            fast_field_cache: Some(&self.shard.reader.cache),
            executor,
        }
    }

    pub(super) fn context(&self) -> SearchContext<'_> {
        let request = self.request;
        let (from, size) = if self.scope == SearchScope::Distributed && self.collapse.is_none() {
            (0, request.from + request.size)
        } else {
            (request.from, request.size)
        };
        SearchContext {
            hit: HitContext {
                searcher: &self.shard.reader.searcher,
                schema: &self.shard.managed.schema,
                index_name: &self.shard.managed.name,
                source_filter: &request.source_filter,
                hl_req: request.highlight.as_ref(),
                hl_spec: Some(&self.compiled.highlight),
            },
            query: &*self.compiled.query,
            from,
            size,
            track_total_hits: request.track_total_hits.enabled(),
            track_scores: request.track_scores,
            force_scoring_for_filter: self.scoring,
            sort_specs: &self.sort_specs,
            has_explicit_sort: request.sort.is_some(),
            search_after: self.search_after.as_ref(),
            collapse: self.collapse.as_ref(),
            fast_field_cache: Some(&self.shard.reader.cache),
        }
    }

    pub(super) fn annotate_hits(&self, result: &mut SearchResult) -> Result<()> {
        annotate_hits(
            &self.compiled,
            &self.shard.reader.searcher,
            &self.shard.managed.name,
            &mut result.hits,
        )
    }

    pub(super) fn execute(&self) -> Result<SearchResult> {
        let t_total = Instant::now();
        let shard = self.shard;
        let request = self.request;
        let compiled = &self.compiled;
        let compile_ms = self.compile_ms;
        let has_explicit_sort = request.sort.is_some();
        let ctx = self.context();
        let searcher = &shard.reader.searcher;
        let fast_field_cache = &shard.reader.cache;
        let index_name = &shard.managed.name;
        let track_total_hits = request.track_total_hits.enabled();
        let aggs_owned = request
            .aggregations
            .as_ref()
            .filter(|_| self.scope == SearchScope::Single);
        let (_guard, active_searches) = InFlightGuard::enter(&shard.managed.in_flight_searches);
        let num_segments = searcher.segment_readers().len();
        // Use the multi-thread segment executor when concurrency is low so a single
        // query fans out across CPU cores; fall back to single-thread per-query execution
        // under high concurrency to prevent Rayon queue head-of-line blocking.
        let exec_opt = if active_searches <= adaptive_multithread_limit() && num_segments > 1 {
            shared_search_executor()
        } else {
            None
        };
        let agg_ctx = self.agg_context_with_executor(exec_opt.as_ref());
        let parallel_segments = exec_opt.is_some();

        // Fast single-pass path for aggregation-only queries (`size: 0` + `aggs` without
        // `collapse`): avoid scanning the index twice (once for `Count`, once for `aggs`).
        // A post-filter changes hits.total independently of the bucket counts.
        if let Some(aggs_map) = aggs_owned.filter(|aggs| {
            ctx.size == 0 && self.collapse.is_none() && self.agg_query.is_none() && !aggs.is_empty()
        }) {
            let t_aggs = Instant::now();
            let CountedAggregations {
                values: aggs,
                total,
            } = execute_aggregations_with_count(aggs_map, &[agg_ctx], track_total_hits)?;
            let aggs_ms = t_aggs.elapsed().as_millis() as u64;
            compiled.check_runtime_error()?;
            let total_ms = compile_ms + t_total.elapsed().as_millis() as u64;
            if total_ms >= slow_query_threshold_ms() {
                tracing::warn!(
                    index = %index_name,
                    total_ms,
                    compile_ms,
                    search_ms = 0u64,
                    hydrate_ms = 0u64,
                    aggs_ms,
                    total_hits = total,
                    returned_hits = 0usize,
                    segments = num_segments,
                    active_searches,
                    parallel_segments = false,
                    track_total_hits,
                    has_sort = has_explicit_sort,
                    has_highlight = request.highlight.is_some(),
                    has_aggs = true,
                    ff_cache_hits = fast_field_cache.hit_count(),
                    ff_cache_misses = fast_field_cache.miss_count(),
                    "slow search query"
                );
            }
            return Ok(SearchResult {
                total,
                aggs: Some(aggs),
                ..Default::default()
            });
        }

        let (
            HitResult {
                hits,
                total,
                max_score,
                timings: hit_timings,
            },
            aggs,
            aggs_ms,
        ) = if let Some(aggs_map) = aggs_owned.filter(|aggs| {
            ctx.size > 0 && self.collapse.is_none() && self.agg_query.is_none() && !aggs.is_empty()
        }) {
            let t_fused = Instant::now();
            let (hit_res, aggs) =
                execute_hits_and_aggregations(ctx, aggs_map, agg_ctx, exec_opt.as_ref())?;
            let fused_ms = t_fused.elapsed().as_millis() as u64;
            let extra_aggs_ms = fused_ms
                .saturating_sub(hit_res.timings.search_ms)
                .saturating_sub(hit_res.timings.hydrate_ms);
            (hit_res, Some(aggs), extra_aggs_ms)
        } else {
            let hit_res = execute_single_index_hits(ctx, exec_opt.as_ref())?;
            compiled.check_runtime_error()?;

            let t_aggs = Instant::now();
            let aggs = match aggs_owned {
                Some(a) if !a.is_empty() => Some(execute_aggregations(a, &[agg_ctx])?),
                _ => None,
            };
            let aggs_ms = t_aggs.elapsed().as_millis() as u64;
            (hit_res, aggs, aggs_ms)
        };

        compiled.check_runtime_error()?;

        let total_ms = compile_ms + t_total.elapsed().as_millis() as u64;
        if total_ms >= slow_query_threshold_ms() {
            tracing::warn!(
                index = %index_name,
                total_ms,
                compile_ms,
                search_ms = hit_timings.search_ms,
                hydrate_ms = hit_timings.hydrate_ms,
                aggs_ms,
                total_hits = total,
                returned_hits = hits.len(),
                segments = num_segments,
                active_searches,
                parallel_segments,
                track_total_hits,
                has_sort = has_explicit_sort,
                has_highlight = request.highlight.is_some(),
                has_aggs = aggs_owned.as_ref().is_some_and(|a| !a.is_empty()),
                ff_cache_hits = fast_field_cache.hit_count(),
                ff_cache_misses = fast_field_cache.miss_count(),
                "slow search query"
            );
        }

        Ok(SearchResult {
            hits,
            total,
            max_score,
            aggs,
        })
    }
}

pub fn query_needs_scoring_for_filter(raw: Option<&Value>) -> bool {
    let Some(v) = raw else {
        return false;
    };
    match v {
        Value::Object(map) => {
            if map.contains_key("function_score") {
                return true;
            }
            map.values()
                .any(|child| query_needs_scoring_for_filter(Some(child)))
        }
        Value::Array(arr) => arr
            .iter()
            .any(|child| query_needs_scoring_for_filter(Some(child))),
        _ => false,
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
    let writer = GroupCommitWriter::spawn(index.clone(), reader.clone(), writer_cfg)?;
    Ok(OpenHandle {
        index,
        reader,
        writer,
        scroll_lifetime: Arc::new(()),
        _warmer: warmer,
        fast_field_cache,
    })
}

fn compute_disk_usage(searcher: &Searcher) -> Result<IndexDiskUsage> {
    let usage = searcher.space_usage()?;
    let mut components = ComponentUsage::default();
    let mut fields: BTreeMap<String, FieldDiskUsage> = BTreeMap::new();
    let deleted_docs: u64 = searcher
        .segment_readers()
        .iter()
        .map(|r| r.num_deleted_docs() as u64)
        .sum();

    for seg in usage.segments() {
        components.store_in_bytes += seg.store().total().get_bytes();
        components.postings_in_bytes += seg.postings().total().get_bytes();
        components.positions_in_bytes += seg.positions().total().get_bytes();
        components.termdict_in_bytes += seg.termdict().total().get_bytes();
        components.fast_fields_in_bytes += seg.fast_fields().total().get_bytes();
        components.fieldnorms_in_bytes += seg.fieldnorms().total().get_bytes();
        components.deletes_in_bytes += seg.deletes().get_bytes();

        for f in seg.termdict().fields() {
            let b = f.total().get_bytes();
            let entry = fields.entry(f.field_name().to_owned()).or_default();
            entry.termdict_in_bytes += b;
            entry.total_in_bytes += b;
        }
        for f in seg.postings().fields() {
            let b = f.total().get_bytes();
            let entry = fields.entry(f.field_name().to_owned()).or_default();
            entry.postings_in_bytes += b;
            entry.total_in_bytes += b;
        }
        for f in seg.positions().fields() {
            let b = f.total().get_bytes();
            let entry = fields.entry(f.field_name().to_owned()).or_default();
            entry.positions_in_bytes += b;
            entry.total_in_bytes += b;
        }
        for f in seg.fast_fields().fields() {
            let b = f.total().get_bytes();
            let entry = fields.entry(f.field_name().to_owned()).or_default();
            entry.fast_fields_in_bytes += b;
            entry.total_in_bytes += b;
        }
        for f in seg.fieldnorms().fields() {
            let b = f.total().get_bytes();
            let entry = fields.entry(f.field_name().to_owned()).or_default();
            entry.fieldnorms_in_bytes += b;
            entry.total_in_bytes += b;
        }
    }

    Ok(IndexDiskUsage {
        store_size_in_bytes: usage.total().get_bytes(),
        num_docs: searcher.num_docs(),
        deleted_docs,
        segments: usage.segments().len(),
        components,
        fields,
    })
}

pub(super) fn stage_metadata(dir: &Path, meta: &IndexMetadata) -> Result<tempfile::TempPath> {
    let tmp = dir.join(format!("{META_FILE_NAME}.tmp"));
    let bytes = serde_json::to_vec_pretty(meta).map_err(AppError::SerializeJson)?;
    fs::write(&tmp, bytes)?;
    Ok(tempfile::TempPath::try_from_path(tmp)?)
}

pub fn save_metadata(dir: &Path, meta: &IndexMetadata) -> Result<()> {
    let tmp = stage_metadata(dir, meta)?;
    fs::rename(tmp, dir.join(META_FILE_NAME))?;
    Ok(())
}

pub fn load_metadata(dir: &Path) -> Result<IndexMetadata> {
    let path = dir.join(META_FILE_NAME);
    let bytes =
        fs::read(&path).map_err(|e| AppError::Internal(format!("read {}: {e}", path.display())))?;
    let meta: IndexMetadata = serde_json::from_slice(&bytes)
        .map_err(|e| AppError::Internal(format!("parse {}: {e}", path.display())))?;
    Ok(meta)
}

pub fn dir_size(path: &Path) -> u64 {
    let mut total = 0u64;
    if let Ok(entries) = fs::read_dir(path) {
        for entry in entries.flatten() {
            // Reuse the size lookup for the file type. Only directories
            // and symlinks need a path or a second filesystem call.
            let Ok(meta) = entry.metadata() else { continue };
            if meta.is_dir() || (meta.is_symlink() && entry.path().is_dir()) {
                total += dir_size(&entry.path());
            } else {
                total += meta.len();
            }
        }
    }
    total
}

pub fn copy_index_dir(src: &Path, dst: &Path) -> Result<()> {
    fs::create_dir_all(dst)?;
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let fname = entry.file_name();
        let name_str = fname.to_string_lossy();
        // Skip Tantivy runtime lock files and transient temp files.
        if name_str.ends_with(".lock") || name_str.ends_with(".tmp") {
            continue;
        }
        let src_path = entry.path();
        let dst_path = dst.join(&fname);
        let ft = entry.file_type()?;
        if ft.is_dir() {
            copy_index_dir(&src_path, &dst_path)?;
        } else if ft.is_file() {
            fs::copy(&src_path, &dst_path)?;
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "lifecycle_tests.rs"]
mod lifecycle_tests;
