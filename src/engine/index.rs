use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tantivy::collector::{Count, TopDocs};
use tantivy::query::{AllQuery, TermQuery};
use tantivy::schema::{IndexRecordOption, Value as TantivyValue};
use tantivy::{Executor, Index, IndexReader, ReloadPolicy, Searcher, TantivyDocument, Term};
use tokio::sync::RwLock;

use crate::config::WriterConfig;
use crate::engine::agg::{execute_aggregations, execute_aggregations_with_count};
use crate::engine::fast_field_cache::FastFieldCache;
use crate::engine::highlight::HighlightRequest;
use crate::engine::query::function_score::MinScoreQuery;
use crate::engine::query::{compile_es_query_with_cache, CompiledQuery};
use crate::engine::schema::{register_analyzers, CompiledSchema, IndexSchemaSpec};
use crate::engine::search::{
    execute_single_index_hits_timed, run_search_with_executor, CollapseSpec, ScoringCollector,
    SearchHit, SortSpec, SortValue, SourceFilter,
};
use crate::engine::writer::{GroupCommitWriter, RefreshPolicy, WriteOp};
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

fn shared_search_executor() -> Option<Executor> {
    static EXEC: OnceLock<Option<Executor>> = OnceLock::new();
    EXEC.get_or_init(|| {
        let cpus = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(2);
        if cpus <= 1 {
            return None;
        }
        Executor::multi_thread(cpus.clamp(2, 8), "tantivy-search-").ok()
    })
    .clone()
}

fn adaptive_multithread_limit() -> usize {
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(2);
    (cpus / 2).max(1)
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

#[derive(Debug, Clone, Serialize)]
pub struct IndexInfo {
    pub name: String,
    pub uuid: String,
    pub state: String,
    pub doc_count: u64,
    pub disk_size_bytes: u64,
    pub created_at: DateTime<Utc>,
    pub aliases: Vec<String>,
    pub settings: Value,
    pub mappings: Value,
}

#[derive(Debug, Clone)]
pub enum BulkAction {
    Index { id: String, source: Value },
    Create { id: String, source: Value },
    Delete { id: String },
    Update { id: String, doc: Value, upsert: bool },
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
    fast_field_cache: Arc<FastFieldCache>,
}

pub struct ManagedIndex {
    pub name: String,
    pub dir: PathBuf,
    pub schema: Arc<CompiledSchema>,
    writer_cfg: WriterConfig,
    meta: RwLock<IndexMetadata>,
    handle: RwLock<Option<OpenHandle>>,
    in_flight_searches: Arc<AtomicUsize>,
}

impl ManagedIndex {
    pub fn load_from_dir(dir: PathBuf, writer_cfg: WriterConfig) -> Result<Self> {
        let meta = load_metadata(&dir)?;
        let schema = Arc::new(CompiledSchema::from_spec(meta.schema_spec.clone())?);
        let name = meta.name.clone();
        let handle = if meta.closed {
            None
        } else {
            Some(open_handle(&dir, &schema, &writer_cfg)?)
        };
        Ok(Self {
            name,
            dir,
            schema,
            writer_cfg,
            meta: RwLock::new(meta),
            handle: RwLock::new(handle),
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
            meta: RwLock::new(meta),
            handle: RwLock::new(Some(handle)),
            in_flight_searches: Arc::new(AtomicUsize::new(0)),
        })
    }

    pub async fn info(&self) -> IndexInfo {
        let meta = self.meta.read().await;
        let handle_guard = self.handle.read().await;
        let (state, doc_count) = match handle_guard.as_ref() {
            Some(h) => ("open".to_string(), h.reader.searcher().num_docs()),
            None => ("close".to_string(), 0),
        };
        IndexInfo {
            name: meta.name.clone(),
            uuid: meta.uuid.clone(),
            state,
            doc_count,
            disk_size_bytes: dir_size(&self.dir),
            created_at: meta.created_at,
            aliases: meta.aliases.clone(),
            settings: meta.settings.clone(),
            mappings: meta.mappings.clone(),
        }
    }

    pub async fn is_open(&self) -> bool {
        self.handle.read().await.is_some()
    }

    pub async fn aliases(&self) -> Vec<String> {
        self.meta.read().await.aliases.clone()
    }

    pub async fn set_aliases(&self, aliases: Vec<String>) -> Result<()> {
        let mut meta = self.meta.write().await;
        meta.aliases = aliases;
        save_metadata(&self.dir, &meta)
    }

    pub async fn open(&self) -> Result<IndexInfo> {
        let mut handle_guard = self.handle.write().await;
        if handle_guard.is_none() {
            let opened = open_handle(&self.dir, &self.schema, &self.writer_cfg)?;
            *handle_guard = Some(opened);
            let mut meta = self.meta.write().await;
            meta.closed = false;
            save_metadata(&self.dir, &meta)?;
        }
        drop(handle_guard);
        Ok(self.info().await)
    }

    pub async fn close(&self) -> Result<IndexInfo> {
        let mut handle_guard = self.handle.write().await;
        if let Some(h) = handle_guard.take() {
            h.writer.shutdown().await?;
            let mut meta = self.meta.write().await;
            meta.closed = true;
            save_metadata(&self.dir, &meta)?;
        }
        drop(handle_guard);
        Ok(self.info().await)
    }

    pub async fn shutdown(&self) -> Result<()> {
        let mut handle_guard = self.handle.write().await;
        if let Some(h) = handle_guard.take() {
            h.writer.shutdown().await?;
        }
        Ok(())
    }

    pub async fn flush(&self) -> Result<()> {
        let writer = self.clone_writer().await?;
        writer.flush().await
    }

    /// Flush pending commits, pin a live `Searcher` snapshot, and copy all
    /// consistent Tantivy segment and metadata files into `dest_dir`.
    pub async fn snapshot_copy(&self, dest_dir: &Path) -> Result<IndexInfo> {
        // Flush only if open; closed indexes are already quiescent on disk.
        let pinned_searcher = {
            let guard = self.handle.read().await;
            match guard.as_ref() {
                Some(h) => {
                    let w = h.writer.clone();
                    let r = h.reader.clone();
                    drop(guard);
                    w.flush().await?;
                    Some(r.searcher())
                }
                None => None,
            }
        };

        let src_dir = self.dir.clone();
        let dst_dir = dest_dir.to_path_buf();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let _keep_alive = pinned_searcher;
            copy_index_dir(&src_dir, &dst_dir)
        })
        .await
        .map_err(|e| AppError::Internal(format!("snapshot copy task panicked: {e}")))??;

        Ok(self.info().await)
    }

    async fn clone_writer(&self) -> Result<GroupCommitWriter> {
        let guard = self.handle.read().await;
        let h = guard
            .as_ref()
            .ok_or_else(|| AppError::IndexClosed(self.name.clone()))?;
        Ok(h.writer.clone())
    }

    pub async fn searcher_and_index(&self) -> Result<(Searcher, Index)> {
        let guard = self.handle.read().await;
        let h = guard
            .as_ref()
            .ok_or_else(|| AppError::IndexClosed(self.name.clone()))?;
        Ok((h.reader.searcher(), h.index.clone()))
    }

    pub async fn searcher_index_and_cache(&self) -> Result<(Searcher, Index, Arc<FastFieldCache>)> {
        let guard = self.handle.read().await;
        let h = guard
            .as_ref()
            .ok_or_else(|| AppError::IndexClosed(self.name.clone()))?;
        Ok((
            h.reader.searcher(),
            h.index.clone(),
            Arc::clone(&h.fast_field_cache),
        ))
    }

    /// Returns `(hits, misses, cached_entries)` for this index's `FastFieldCache`, if open.
    pub async fn fast_field_cache_stats(&self) -> Option<(u64, u64, usize)> {
        let guard = self.handle.read().await;
        guard.as_ref().map(|h| {
            (
                h.fast_field_cache.hit_count(),
                h.fast_field_cache.miss_count(),
                h.fast_field_cache.len(),
            )
        })
    }

    pub async fn get_document(&self, id: &str) -> Result<Option<Value>> {
        let (searcher, _) = self.searcher_and_index().await?;
        let term = Term::from_field_text(self.schema.id_field, id);
        let q = TermQuery::new(term, IndexRecordOption::Basic);
        let top = searcher.search(&q, &TopDocs::with_limit(1).order_by_score())?;
        let Some((_, addr)) = top.first() else {
            return Ok(None);
        };
        let doc: TantivyDocument = searcher.doc(*addr)?;
        let raw = doc
            .get_first(self.schema.source_field)
            .and_then(|v| v.as_str())
            .unwrap_or("{}");
        let parsed: Value = serde_json::from_str(raw)?;
        Ok(Some(parsed))
    }

    pub async fn put_document(
        &self,
        id: &str,
        source: Value,
        create_only: bool,
        refresh: RefreshPolicy,
    ) -> Result<bool> {
        let existed = self.get_document(id).await?.is_some();
        if create_only && existed {
            return Err(AppError::DocumentExists(self.name.clone(), id.to_string()));
        }
        let doc = self.schema.build_document(id, &source)?;
        let id_term = Term::from_field_text(self.schema.id_field, id);
        let writer = self.clone_writer().await?;
        writer
            .apply(vec![WriteOp::Upsert { id_term, doc }], refresh)
            .await?;
        Ok(!existed)
    }

    pub async fn delete_document(&self, id: &str, refresh: RefreshPolicy) -> Result<bool> {
        let existed = self.get_document(id).await?.is_some();
        let id_term = Term::from_field_text(self.schema.id_field, id);
        let writer = self.clone_writer().await?;
        writer
            .apply(vec![WriteOp::Delete { id_term }], refresh)
            .await?;
        Ok(existed)
    }

    pub async fn update_document(
        &self,
        id: &str,
        patch: Value,
        upsert: bool,
        refresh: RefreshPolicy,
    ) -> Result<bool> {
        let existing = self.get_document(id).await?;
        let (merged, created) = match existing {
            Some(mut base) => {
                merge_json_patch(&mut base, patch)?;
                (base, false)
            }
            None if upsert => (patch, true),
            None => return Err(AppError::DocumentNotFound(self.name.clone(), id.to_string())),
        };
        let doc = self.schema.build_document(id, &merged)?;
        let id_term = Term::from_field_text(self.schema.id_field, id);
        let writer = self.clone_writer().await?;
        writer
            .apply(vec![WriteOp::Upsert { id_term, doc }], refresh)
            .await?;
        Ok(created)
    }

    pub async fn bulk(&self, actions: Vec<BulkAction>, refresh: RefreshPolicy) -> Result<Vec<BulkItemResult>> {
        let writer = self.clone_writer().await?;
        let mut ops = Vec::with_capacity(actions.len());
        let mut results = Vec::with_capacity(actions.len());

        for action in actions {
            match action {
                BulkAction::Index { id, source } => match self.schema.build_document(&id, &source) {
                    Ok(doc) => {
                        ops.push(WriteOp::Upsert {
                            id_term: Term::from_field_text(self.schema.id_field, &id),
                            doc,
                        });
                        results.push(BulkItemResult {
                            action: "index".into(),
                            index: self.name.clone(),
                            id,
                            status: 201,
                            result: Some("created".into()),
                            error: None,
                        });
                    }
                    Err(e) => results.push(BulkItemResult {
                        action: "index".into(),
                        index: self.name.clone(),
                        id,
                        status: 400,
                        result: None,
                        error: Some(serde_json::json!({
                            "type": "mapper_parsing_exception",
                            "reason": e.to_string()
                        })),
                    }),
                },
                BulkAction::Create { id, source } => {
                    if self.get_document(&id).await?.is_some() {
                        results.push(BulkItemResult {
                            action: "create".into(),
                            index: self.name.clone(),
                            id,
                            status: 409,
                            result: None,
                            error: Some(serde_json::json!({
                                "type": "version_conflict_engine_exception",
                                "reason": "document already exists"
                            })),
                        });
                        continue;
                    }
                    match self.schema.build_document(&id, &source) {
                        Ok(doc) => {
                            ops.push(WriteOp::Upsert {
                                id_term: Term::from_field_text(self.schema.id_field, &id),
                                doc,
                            });
                            results.push(BulkItemResult {
                                action: "create".into(),
                                index: self.name.clone(),
                                id,
                                status: 201,
                                result: Some("created".into()),
                                error: None,
                            });
                        }
                        Err(e) => results.push(BulkItemResult {
                            action: "create".into(),
                            index: self.name.clone(),
                            id,
                            status: 400,
                            result: None,
                            error: Some(serde_json::json!({
                                "type": "mapper_parsing_exception",
                                "reason": e.to_string()
                            })),
                        }),
                    }
                }
                BulkAction::Delete { id } => {
                    ops.push(WriteOp::Delete {
                        id_term: Term::from_field_text(self.schema.id_field, &id),
                    });
                    results.push(BulkItemResult {
                        action: "delete".into(),
                        index: self.name.clone(),
                        id,
                        status: 200,
                        result: Some("deleted".into()),
                        error: None,
                    });
                }
                BulkAction::Update { id, doc, upsert } => {
                    let existing = self.get_document(&id).await?;
                    let merged = match existing {
                        Some(mut base) => {
                            if let Err(e) = merge_json_patch(&mut base, doc) {
                                results.push(BulkItemResult {
                                    action: "update".into(),
                                    index: self.name.clone(),
                                    id,
                                    status: 400,
                                    result: None,
                                    error: Some(serde_json::json!({
                                        "type": "parsing_exception",
                                        "reason": e.to_string()
                                    })),
                                });
                                continue;
                            }
                            base
                        }
                        None if upsert => doc,
                        None => {
                            results.push(BulkItemResult {
                                action: "update".into(),
                                index: self.name.clone(),
                                id,
                                status: 404,
                                result: None,
                                error: Some(serde_json::json!({
                                    "type": "document_missing_exception",
                                    "reason": "document missing"
                                })),
                            });
                            continue;
                        }
                    };
                    match self.schema.build_document(&id, &merged) {
                        Ok(tdoc) => {
                            ops.push(WriteOp::Upsert {
                                id_term: Term::from_field_text(self.schema.id_field, &id),
                                doc: tdoc,
                            });
                            results.push(BulkItemResult {
                                action: "update".into(),
                                index: self.name.clone(),
                                id,
                                status: 200,
                                result: Some("updated".into()),
                                error: None,
                            });
                        }
                        Err(e) => results.push(BulkItemResult {
                            action: "update".into(),
                            index: self.name.clone(),
                            id,
                            status: 400,
                            result: None,
                            error: Some(serde_json::json!({
                                "type": "mapper_parsing_exception",
                                "reason": e.to_string()
                            })),
                        }),
                    }
                }
            }
        }

        if !ops.is_empty() {
            writer.apply(ops, refresh).await?;
        }
        Ok(results)
    }

    pub async fn delete_by_query(&self, query_val: &Value, refresh: RefreshPolicy) -> Result<u64> {
        let (searcher, index, fast_field_cache) = self.searcher_index_and_cache().await?;
        let schema = Arc::clone(&self.schema);
        let query_owned = query_val.clone();
        let (count, delete_query) = tokio::task::spawn_blocking(
            move || -> Result<(u64, Box<dyn tantivy::query::Query>)> {
                let compiled = compile_es_query_with_cache(
                    &query_owned,
                    &schema,
                    &index,
                    Some(fast_field_cache),
                )?;
                let count = if query_needs_scoring_for_filter(Some(&query_owned)) {
                    searcher.search(&*compiled.query, &ScoringCollector(Count))? as u64
                } else {
                    searcher.search(&*compiled.query, &Count)? as u64
                };
                compiled.check_runtime_error()?;
                Ok((count, compiled.query))
            },
        )
        .await
        .map_err(|e| AppError::Internal(format!("delete_by_query task panicked: {e}")))??;

        if count > 0 {
            let writer = self.clone_writer().await?;
            writer
                .apply(vec![WriteOp::DeleteQuery { query: delete_query }], refresh)
                .await?;
        }
        Ok(count)
    }

    pub async fn count(&self, query_val: Option<&Value>) -> Result<u64> {
        let (searcher, index, fast_field_cache) = self.searcher_index_and_cache().await?;
        let schema = Arc::clone(&self.schema);
        let query_owned = query_val.cloned();
        let in_flight = Arc::clone(&self.in_flight_searches);
        tokio::task::spawn_blocking(move || -> Result<u64> {
            let (_guard, active) = InFlightGuard::enter(&in_flight);
            let exec_opt = if active <= adaptive_multithread_limit()
                && searcher.segment_readers().len() > 1
            {
                shared_search_executor()
            } else {
                None
            };
            let count = match &query_owned {
                Some(q) => {
                    let compiled = compile_es_query_with_cache(
                        q,
                        &schema,
                        &index,
                        Some(fast_field_cache),
                    )?;
                    let c = if query_needs_scoring_for_filter(Some(q)) {
                        run_search_with_executor(
                            &searcher,
                            &*compiled.query,
                            &ScoringCollector(Count),
                            exec_opt.as_ref(),
                        )? as u64
                    } else {
                        run_search_with_executor(
                            &searcher,
                            &*compiled.query,
                            &Count,
                            exec_opt.as_ref(),
                        )? as u64
                    };
                    compiled.check_runtime_error()?;
                    c
                }
                None => run_search_with_executor(
                    &searcher,
                    &AllQuery,
                    &Count,
                    exec_opt.as_ref(),
                )? as u64,
            };
            Ok(count)
        })
        .await
        .map_err(|e| AppError::Internal(format!("count task panicked: {e}")))?
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn search_raw(
        &self,
        query_val: Option<&Value>,
        from: usize,
        size: usize,
        track_total_hits: bool,
        track_scores: bool,
        min_score: Option<f64>,
        sort_raw: Option<&Value>,
        search_after_raw: Option<&[Value]>,
        source_filter: &SourceFilter,
        hl_req: Option<&HighlightRequest>,
        collapse_raw: Option<&Value>,
        aggs_raw: Option<&Map<String, Value>>,
    ) -> Result<(Vec<SearchHit>, u64, Option<f64>, Option<Map<String, Value>>, Vec<SortSpec>)> {
        let (searcher, index, fast_field_cache) = self.searcher_index_and_cache().await?;
        let schema = Arc::clone(&self.schema);
        let index_name = self.name.clone();
        let in_flight = Arc::clone(&self.in_flight_searches);
        let query_owned = query_val.cloned();
        let sort_owned = sort_raw.cloned();
        let search_after_owned = search_after_raw.map(|s| s.to_vec());
        let source_filter = source_filter.clone();
        let hl_req = hl_req.cloned();
        let collapse_owned = collapse_raw.cloned();
        let aggs_owned = aggs_raw.cloned();

        // Offload CPU-bound Tantivy search execution to Tokio's blocking pool.
        tokio::task::spawn_blocking(move || {
            let t_total = Instant::now();
            let (_guard, active_searches) = InFlightGuard::enter(&in_flight);
            let num_segments = searcher.segment_readers().len();
            // Use the multi-thread segment executor when concurrency is low so a single
            // query fans out across CPU cores; fall back to single-thread per-query execution
            // under high concurrency to prevent Rayon queue head-of-line blocking.
            let exec_opt = if active_searches <= adaptive_multithread_limit() && num_segments > 1 {
                shared_search_executor()
            } else {
                None
            };
            let parallel_segments = exec_opt.is_some();

            let t_compile = Instant::now();
            let compiled = match &query_owned {
                Some(q) => compile_es_query_with_cache(
                    q,
                    &schema,
                    &index,
                    Some(Arc::clone(&fast_field_cache)),
                )?,
                None => CompiledQuery {
                    query: Box::new(AllQuery),
                    highlight: Default::default(),
                    runtime_error: Default::default(),
                },
            };

            let force_scoring_for_filter =
                min_score.is_some() || query_needs_scoring_for_filter(query_owned.as_ref());
            let effective_query: Box<dyn tantivy::query::Query> = match min_score {
                Some(ms) => Box::new(MinScoreQuery::new(compiled.query, ms)),
                None => compiled.query,
            };

            let has_explicit_sort = sort_owned.is_some();
            let sort_specs = match &sort_owned {
                Some(s) => SortSpec::parse_es_sort(s, &schema)?,
                None => vec![SortSpec::Score { desc: true }],
            };

            let search_after: Option<Vec<SortValue>> = match &search_after_owned {
                Some(arr) => {
                    if arr.len() != sort_specs.len() {
                        return Err(AppError::Invalid(format!(
                            "search_after length ({}) must match sort length ({})",
                            arr.len(),
                            sort_specs.len()
                        )));
                    }
                    let mut parsed = Vec::with_capacity(arr.len());
                    for (val, spec) in arr.iter().zip(sort_specs.iter()) {
                        parsed.push(SortValue::from_json(val, spec)?);
                    }
                    Some(parsed)
                }
                None => None,
            };

            let collapse_spec = match &collapse_owned {
                Some(c) if !c.is_null() => Some(CollapseSpec::from_es(c, size, &schema)?),
                _ => None,
            };
            let compile_ms = t_compile.elapsed().as_millis() as u64;

            // Fast single-pass path for aggregation-only queries (`size: 0` + `aggs` without
            // `collapse`): avoid scanning the index twice (once for `Count`, once for `aggs`).
            if size == 0
                && collapse_spec.is_none()
                && aggs_owned.as_ref().map_or(false, |a| !a.is_empty())
            {
                let t_aggs = Instant::now();
                let aggs_map = aggs_owned.as_ref().unwrap();
                let (aggs, total) = execute_aggregations_with_count(
                    aggs_map,
                    &*effective_query,
                    &searcher,
                    &schema,
                    &index,
                    &index_name,
                    Some(&compiled.highlight),
                    force_scoring_for_filter,
                    Some(&fast_field_cache),
                    track_total_hits,
                )?;
                let aggs_ms = t_aggs.elapsed().as_millis() as u64;
                if let Ok(mut guard) = compiled.runtime_error.lock() {
                    if let Some(msg) = guard.take() {
                        return Err(AppError::Invalid(msg));
                    }
                }
                let total_ms = t_total.elapsed().as_millis() as u64;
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
                        has_highlight = hl_req.is_some(),
                        has_aggs = true,
                        ff_cache_hits = fast_field_cache.hit_count(),
                        ff_cache_misses = fast_field_cache.miss_count(),
                        "slow search query"
                    );
                }
                return Ok((Vec::new(), total, None, Some(aggs), sort_specs));
            }

            let (hits, total, max_score, hit_timings) = execute_single_index_hits_timed(
                &searcher,
                &schema,
                &index_name,
                &*effective_query,
                from,
                size,
                track_total_hits,
                track_scores,
                force_scoring_for_filter,
                &sort_specs,
                has_explicit_sort,
                search_after.as_deref(),
                &source_filter,
                hl_req.as_ref(),
                Some(&compiled.highlight),
                collapse_spec.as_ref(),
                Some(&fast_field_cache),
                exec_opt.as_ref(),
            )?;

            if let Ok(mut guard) = compiled.runtime_error.lock() {
                if let Some(msg) = guard.take() {
                    return Err(AppError::Invalid(msg));
                }
            }

            let t_aggs = Instant::now();
            let aggs = match &aggs_owned {
                Some(a) if !a.is_empty() => Some(execute_aggregations(
                    a,
                    &*effective_query,
                    &searcher,
                    &schema,
                    &index,
                    &index_name,
                    Some(&compiled.highlight),
                    force_scoring_for_filter,
                    Some(&fast_field_cache),
                )?),
                _ => None,
            };
            let aggs_ms = t_aggs.elapsed().as_millis() as u64;

            if let Ok(mut guard) = compiled.runtime_error.lock() {
                if let Some(msg) = guard.take() {
                    return Err(AppError::Invalid(msg));
                }
            }

            let total_ms = t_total.elapsed().as_millis() as u64;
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
                    has_highlight = hl_req.is_some(),
                    has_aggs = aggs_owned.as_ref().is_some_and(|a| !a.is_empty()),
                    ff_cache_hits = fast_field_cache.hit_count(),
                    ff_cache_misses = fast_field_cache.miss_count(),
                    "slow search query"
                );
            }

            Ok((hits, total, max_score, aggs, sort_specs))
        })
        .await
        .map_err(|e| AppError::Internal(format!("search task panicked: {e}")))?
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
            map.values().any(|child| query_needs_scoring_for_filter(Some(child)))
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
    let reader = index
        .reader_builder()
        .reload_policy(ReloadPolicy::Manual)
        .try_into()?;
    let fast_field_cache = Arc::new(FastFieldCache::new());
    // Pre-warm numeric and date fast-field columns in a background thread so startup
    // remains instant while avoiding cold `BlockwiseLinear` footer opens on first queries.
    {
        let warm_searcher = reader.searcher();
        let warm_cache = Arc::clone(&fast_field_cache);
        let warm_schema = Arc::clone(schema);
        if !warm_searcher.segment_readers().is_empty() {
            let _ = std::thread::Builder::new()
                .name("tantivy-ff-warm".to_string())
                .spawn(move || {
                    warm_cache.warm_numeric_and_date_fields(&warm_searcher, &warm_schema);
                });
        }
    }
    let writer = GroupCommitWriter::spawn(
        index.clone(),
        reader.clone(),
        Arc::clone(&fast_field_cache),
        writer_cfg,
    )?;
    Ok(OpenHandle {
        index,
        reader,
        writer,
        fast_field_cache,
    })
}

pub fn save_metadata(dir: &Path, meta: &IndexMetadata) -> Result<()> {
    let tmp = dir.join(format!("{META_FILE_NAME}.tmp"));
    let target = dir.join(META_FILE_NAME);
    let bytes = serde_json::to_vec_pretty(meta)?;
    fs::write(&tmp, bytes)?;
    fs::rename(&tmp, &target)?;
    Ok(())
}

pub fn load_metadata(dir: &Path) -> Result<IndexMetadata> {
    let path = dir.join(META_FILE_NAME);
    let bytes = fs::read(&path)
        .map_err(|e| AppError::Internal(format!("read {}: {e}", path.display())))?;
    let meta: IndexMetadata = serde_json::from_slice(&bytes)
        .map_err(|e| AppError::Internal(format!("parse {}: {e}", path.display())))?;
    Ok(meta)
}

pub fn dir_size(path: &Path) -> u64 {
    let mut total = 0u64;
    if let Ok(entries) = fs::read_dir(path) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                total += dir_size(&p);
            } else if let Ok(meta) = entry.metadata() {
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

fn merge_json_patch(base: &mut Value, patch: Value) -> Result<()> {
    let Some(base_obj) = base.as_object_mut() else {
        return Err(AppError::Invalid("existing document is not an object".into()));
    };
    let Some(patch_obj) = patch.as_object() else {
        return Err(AppError::Invalid("update doc must be an object".into()));
    };
    for (k, v) in patch_obj {
        base_obj.insert(k.clone(), v.clone());
    }
    Ok(())
}
