pub mod agg;
pub mod fast_field_cache;
pub mod highlight;
pub mod index;
pub mod query;
pub mod schema;
pub mod scroll;
pub mod search;
pub mod tokenizer;
pub mod tz;
pub mod writer;

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use tantivy::query::AllQuery;
use tantivy::Index;
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::config::{DataConfig, WriterConfig};
use crate::engine::agg::execute_aggregations;
use crate::engine::highlight::HighlightRequest;
use crate::engine::index::{
    query_needs_scoring_for_filter, save_metadata, BulkAction, BulkItemResult, IndexInfo,
    IndexMetadata, ManagedIndex, RawSearch, SearchResult, META_FILE_NAME,
};
use crate::engine::query::function_score::MinScoreQuery;
use crate::engine::query::{compile_es_query_with_cache, CompiledQuery};
use crate::engine::schema::{parse_es_duration, register_analyzers, CompiledSchema};
use crate::engine::scroll::{PinnedScrollShard, ScrollManager, ScrollOptions};
use crate::engine::search::{cmp_sort_keys, SearchHit, SortSpec, SourceFilter};
use crate::engine::writer::RefreshPolicy;
use crate::error::{AppError, Result};

const STAGING_PREFIX: &str = ".creating-";
const DELETING_PREFIX: &str = ".deleting-";
const ROLLBACK_PREFIX: &str = ".rollback-";

// Index::open_in_dir only parses meta.json. Load the segment files as well,
// even if this snapshot will stay closed after installation.
fn validate_snapshot_files(dir: &Path) -> Result<()> {
    Index::open_in_dir(dir)?
        .reader_builder()
        .reload_policy(tantivy::ReloadPolicy::Manual)
        .try_into()?;
    Ok(())
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct CreateIndexRequest {
    #[serde(default)]
    pub settings: Option<Value>,
    #[serde(default)]
    pub mappings: Option<Value>,
    #[serde(default)]
    pub aliases: Option<Map<String, Value>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AliasOp {
    Add { index: String, alias: String },
    Remove { index: String, alias: String },
}

#[derive(Clone, Copy, Deserialize)]
#[serde(untagged)]
enum TrackTotalHits {
    Enabled(bool),
    Threshold(u64),
}

impl TrackTotalHits {
    fn enabled(self) -> bool {
        !matches!(self, Self::Enabled(false) | Self::Threshold(0))
    }
}

impl Default for TrackTotalHits {
    fn default() -> Self {
        Self::Enabled(true)
    }
}

#[derive(Clone, Copy, Deserialize)]
#[serde(untagged)]
enum SearchTimeout<'a> {
    Duration(&'a str),
    Millis(u64),
}

impl SearchTimeout<'_> {
    fn duration(self) -> Result<Duration> {
        let duration = match self {
            Self::Duration(raw) => parse_es_duration(raw)?,
            Self::Millis(ms) => Duration::from_millis(ms),
        };
        if duration.is_zero() {
            return Err(AppError::Invalid("timeout must be positive".into()));
        }
        Ok(duration)
    }
}

// Decode only the scalar options. The query DSL, aggregations and sort clauses
// remain borrowed from the body until a worker needs its own copy.
#[derive(Deserialize)]
struct SearchOptions<'a> {
    from: Option<usize>,
    size: Option<usize>,
    #[serde(default)]
    track_total_hits: TrackTotalHits,
    track_scores: Option<bool>,
    min_score: Option<f64>,
    #[serde(borrow)]
    timeout: Option<SearchTimeout<'a>>,
}

#[derive(Clone)]
pub struct Engine {
    root_dir: PathBuf,
    data_cfg: DataConfig,
    writer_cfg: WriterConfig,
    // Serialize registry mutations separately so filesystem work never needs
    // the read path's write lock. Acquire only after any per-index locks.
    publication: Arc<tokio::sync::Mutex<()>>,
    indexes: Arc<RwLock<BTreeMap<String, Arc<ManagedIndex>>>>,
    aliases: Arc<RwLock<BTreeMap<String, BTreeSet<String>>>>,
    scrolls: Arc<ScrollManager>,
}

impl Engine {
    pub fn open(data_cfg: DataConfig, writer_cfg: WriterConfig) -> Result<Self> {
        let root_dir = PathBuf::from(&data_cfg.dir);
        fs::create_dir_all(&root_dir)?;

        let mut indexes = BTreeMap::new();
        let mut aliases: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();

        let mut dirs = Vec::new();
        let mut rollbacks = BTreeMap::new();
        for entry in fs::read_dir(&root_dir)? {
            let entry = entry?;
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let fname = entry.file_name().to_string_lossy().to_string();
            // Older restores shared a prefix with deleted indexes named
            // "rollback-*". Check the persisted name before recovering one.
            if let Some(suffix) = fname
                .strip_prefix(ROLLBACK_PREFIX)
                .or_else(|| fname.strip_prefix(".deleting-rollback-"))
            {
                if !path.join(META_FILE_NAME).try_exists()? {
                    continue;
                }
                let name = index::load_metadata(&path)?.name;
                validate_index_name(&name)?;
                if suffix.starts_with(&format!("{name}-")) {
                    rollbacks.entry(name).or_insert_with(Vec::new).push(path);
                    continue;
                }
                if fname.starts_with(ROLLBACK_PREFIX) {
                    continue;
                }
            }
            if fname.starts_with(STAGING_PREFIX) || fname.starts_with(DELETING_PREFIX) {
                let _ = fs::remove_dir_all(&path);
                continue;
            }
            if path.join(META_FILE_NAME).try_exists()? {
                dirs.push(path);
            }
        }

        // Finish enumeration before renaming so each recovered index opens once.
        for (name, backups) in &mut rollbacks {
            let live = root_dir.join(name);
            if live.try_exists()? {
                continue;
            }
            let [backup] = backups.as_slice() else {
                return Err(AppError::Internal(format!(
                    "multiple rollback copies for '{name}'"
                )));
            };
            fs::rename(backup, &live)?;
            backups.clear();
            dirs.push(live);
        }

        for path in dirs {
            let managed = ManagedIndex::load_from_dir(path, writer_cfg.clone())?;
            let name = managed.name.clone();
            // Collect aliases directly from persisted metadata on disk before async context.
            let meta = crate::engine::index::load_metadata(&managed.dir)?;
            for alias in meta.aliases {
                aliases.entry(alias).or_default().insert(name.clone());
            }
            if let Some(backups) = rollbacks.remove(&name) {
                // A previous server may have installed an unchecked closed
                // snapshot before it crashed. Preserve its fallback on error.
                if meta.closed && !backups.is_empty() {
                    validate_snapshot_files(&managed.dir)?;
                }
                for backup in backups {
                    let _ = fs::remove_dir_all(backup);
                }
            }
            indexes.insert(name, Arc::new(managed));
        }

        Ok(Self {
            root_dir,
            data_cfg,
            writer_cfg,
            publication: Default::default(),
            indexes: Arc::new(RwLock::new(indexes)),
            aliases: Arc::new(RwLock::new(aliases)),
            scrolls: Arc::new(ScrollManager::new()),
        })
    }

    pub async fn shutdown(&self) {
        self.scrolls.clear_all();
        let handles: Vec<Arc<ManagedIndex>> = {
            let _publication = self.publication.lock().await;
            let guard = self.indexes.read().await;
            guard.values().cloned().collect()
        };
        for idx in handles {
            if let Err(e) = idx.shutdown().await {
                tracing::error!(index = %idx.name, error = %e, "error shutting down index");
            }
        }
    }

    pub fn close_scrolls_for_index(&self, name: &str) {
        self.scrolls.close_for_index(name);
    }

    pub fn active_scroll_count(&self) -> usize {
        self.scrolls.active_count()
    }

    pub async fn continue_scroll(&self, scroll_id: &str, ttl: Option<Duration>) -> Result<Value> {
        self.scrolls.continue_scroll(scroll_id, ttl).await
    }

    pub fn clear_scroll(&self, ids: &[String], all: bool) -> Result<usize> {
        self.scrolls.clear(ids, all)
    }

    pub async fn create_index(&self, name: &str, req: CreateIndexRequest) -> Result<IndexInfo> {
        validate_index_name(name)?;

        let permit = self.publication.clone().lock_owned().await;
        let engine = self.clone();
        let name = name.to_owned();
        let managed = crate::blocking(move || {
            let _permit = permit;
            engine.create_index_blocking(&name, req)
        })
        .await?;
        Ok(managed.info().await)
    }

    fn create_index_blocking(
        &self,
        name: &str,
        req: CreateIndexRequest,
    ) -> Result<Arc<ManagedIndex>> {
        let initial_aliases: Vec<String> = req
            .aliases
            .as_ref()
            .map(|m| m.keys().cloned().collect())
            .unwrap_or_default();
        {
            let indexes = self.indexes.blocking_read();
            if indexes.contains_key(name) || self.aliases.blocking_read().contains_key(name) {
                return Err(AppError::IndexExists(name.to_owned()));
            }
            for alias in &initial_aliases {
                validate_index_name(alias)?;
                if indexes.contains_key(alias) {
                    return Err(AppError::Invalid(format!(
                        "alias '{alias}' conflicts with existing index"
                    )));
                }
            }
        }
        let compiled = Arc::new(CompiledSchema::from_es_definition(
            req.settings.as_ref(),
            req.mappings.as_ref(),
        )?);

        let target_dir = self.root_dir.join(name);
        if target_dir.try_exists()? {
            return Err(AppError::IndexExists(name.to_string()));
        }
        let stage = tempfile::Builder::new()
            .prefix(STAGING_PREFIX)
            .tempdir_in(&self.root_dir)?;
        let idx = Index::create_in_dir(stage.path(), compiled.tantivy_schema.clone())?;
        register_analyzers(&idx);
        drop(idx);
        let meta = IndexMetadata {
            format_version: 1,
            name: name.to_string(),
            uuid: Uuid::new_v4().to_string(),
            created_at: Utc::now(),
            aliases: initial_aliases,
            settings: req.settings.unwrap_or_else(|| json!({})),
            mappings: req.mappings.unwrap_or_else(|| json!({})),
            schema_spec: compiled.spec.clone(),
            closed: false,
        };
        save_metadata(stage.path(), &meta)?;
        fs::rename(stage.path(), &target_dir)?;
        let managed = match ManagedIndex::from_created(
            target_dir.clone(),
            meta.clone(),
            compiled,
            self.writer_cfg.clone(),
        ) {
            Ok(index) => Arc::new(index),
            Err(e) => {
                fs::rename(&target_dir, stage.path())?;
                return Err(e);
            }
        };
        let mut indexes = self.indexes.blocking_write();
        let mut aliases_map = self.aliases.blocking_write();
        for alias in &meta.aliases {
            aliases_map
                .entry(alias.clone())
                .or_default()
                .insert(name.to_string());
        }
        indexes.insert(name.to_string(), Arc::clone(&managed));

        drop(aliases_map);
        drop(indexes);
        tracing::info!(index = %name, uuid = %meta.uuid, "index created");
        Ok(managed)
    }

    pub async fn delete_index(&self, name: &str) -> Result<()> {
        let managed = self.lookup_index(name).await?;
        let paused = managed.pause().await?;
        let permit = self.publication.clone().lock_owned().await;
        let engine = self.clone();
        crate::blocking(move || {
            let name = managed.name.as_str();
            let mut indexes = engine.indexes.blocking_write();
            if !indexes
                .get(name)
                .is_some_and(|idx| Arc::ptr_eq(idx, &managed))
            {
                return Err(AppError::IndexNotFound(name.to_string()));
            }
            let mut aliases_map = engine.aliases.blocking_write();
            let tombstone =
                engine
                    .root_dir
                    .join(format!("{DELETING_PREFIX}{}-{}", name, Uuid::new_v4()));
            if managed.dir.try_exists()? {
                fs::rename(&managed.dir, &tombstone)?;
            }
            paused.retire();
            indexes.remove(name);
            for targets in aliases_map.values_mut() {
                targets.remove(name);
            }
            aliases_map.retain(|_, v| !v.is_empty());
            engine.scrolls.close_for_index(name);
            drop(aliases_map);
            drop(indexes);
            drop(permit);
            let _ = fs::remove_dir_all(&tombstone);
            tracing::info!(index = %name, "index deleted");
            Ok(())
        })
        .await
    }

    pub async fn get_index(&self, name: &str) -> Result<Arc<ManagedIndex>> {
        // Resolve the first live target in one registry view, without building
        // a vector and a deduplication set for every single-document operation.
        let indexes = self.indexes.read().await;
        let target = if matches!(name, "_all" | "*") {
            indexes.values().next()
        } else if let Some(index) = indexes.get(name) {
            Some(index)
        } else {
            self.aliases
                .read()
                .await
                .get(name)
                .and_then(|targets| targets.iter().find_map(|t| indexes.get(t)))
        };
        target
            .cloned()
            .ok_or_else(|| AppError::IndexNotFound(name.to_owned()))
    }

    // Called on the blocking bulk parser, once per distinct request name.
    // Match get_index's first-target semantics before batching by index.
    pub(crate) fn bulk_write_target(&self, name: &str) -> String {
        if matches!(name, "_all" | "*") {
            return self
                .indexes
                .blocking_read()
                .keys()
                .next()
                .cloned()
                .unwrap_or_else(|| name.to_owned());
        }
        self.aliases
            .blocking_read()
            .get(name)
            .and_then(BTreeSet::first)
            .cloned()
            .unwrap_or_else(|| name.to_owned())
    }

    async fn lookup_index(&self, name: &str) -> Result<Arc<ManagedIndex>> {
        self.indexes
            .read()
            .await
            .get(name)
            .cloned()
            .ok_or_else(|| AppError::IndexNotFound(name.to_string()))
    }

    pub async fn index_exists(&self, names: &[String]) -> bool {
        self.resolve_index_names(names).await.is_ok()
    }

    pub async fn resolve_index_names(&self, names: &[String]) -> Result<Vec<String>> {
        let indexes = self.indexes.read().await;
        let aliases = self.aliases.read().await;
        Self::resolve_names(&indexes, &aliases, names)
    }

    // Resolve against one view of the registry. Reacquiring a read lock here
    // would queue behind a writer waiting for our first read guard.
    fn resolve_names(
        indexes: &BTreeMap<String, Arc<ManagedIndex>>,
        aliases: &BTreeMap<String, BTreeSet<String>>,
        names: &[String],
    ) -> Result<Vec<String>> {
        if names.is_empty() || (names.len() == 1 && (names[0] == "_all" || names[0] == "*")) {
            return Ok(indexes.keys().cloned().collect());
        }

        let mut resolved = Vec::new();
        let mut seen = BTreeSet::new();
        for name in names {
            if indexes.contains_key(name) {
                if seen.insert(name.clone()) {
                    resolved.push(name.clone());
                }
            } else if let Some(targets) = aliases.get(name) {
                for t in targets {
                    if indexes.contains_key(t) && seen.insert(t.clone()) {
                        resolved.push(t.clone());
                    }
                }
            } else {
                return Err(AppError::IndexNotFound(name.clone()));
            }
        }
        Ok(resolved)
    }

    pub async fn list_index_infos(&self) -> Vec<IndexInfo> {
        let handles: Vec<Arc<ManagedIndex>> = {
            let guard = self.indexes.read().await;
            guard.values().cloned().collect()
        };
        let mut out = Vec::with_capacity(handles.len());
        for h in handles {
            out.push(h.info().await);
        }
        out
    }

    pub async fn snapshot_indexes(&self) -> Vec<IndexInfo> {
        self.list_index_infos().await
    }

    pub async fn snapshot_copy(&self, name: &str, dest_dir: &Path) -> Result<IndexInfo> {
        self.lookup_index(name).await?.snapshot_copy(dest_dir).await
    }

    pub async fn restore_index(&self, name: &str, source_dir: &Path) -> Result<()> {
        self.restore_from(name, source_dir.to_path_buf()).await
    }

    // An owned TempDir, when supplied by the backup manager, is removed by
    // the staging worker before the old writer is paused.
    pub(crate) async fn restore_from(
        &self,
        name: &str,
        source: impl AsRef<Path> + Send + 'static,
    ) -> Result<()> {
        validate_index_name(name)?;
        // Keep staging and the final rename on the same filesystem. The guard
        // travels with the copy, so even an abandoned copy cleans up its files.
        let root = self.root_dir.clone();
        let restored_name = name.to_owned();
        let (stage, meta) = crate::blocking(move || {
            let source = source.as_ref();
            if !source.join(META_FILE_NAME).try_exists()? {
                return Err(AppError::Invalid(format!(
                    "restored index '{restored_name}' is missing {META_FILE_NAME}"
                )));
            }
            let stage = tempfile::Builder::new()
                .prefix(&format!("{STAGING_PREFIX}restore-"))
                .tempdir_in(root)?;
            crate::engine::index::copy_index_dir(source, stage.path())?;
            validate_snapshot_files(stage.path())?;
            let mut meta = index::load_metadata(stage.path())?;
            meta.name = restored_name;
            save_metadata(stage.path(), &meta)?;
            Ok((stage, meta))
        })
        .await?;

        let existing = self.indexes.read().await.get(name).cloned();
        let previous = match &existing {
            Some(prev) => Some(prev.pause().await?),
            None => None,
        };
        let permit = self.publication.clone().lock_owned().await;
        let engine = self.clone();
        // Move the pause and publication guards with the swap. If the caller
        // disconnects, the blocking worker still completes or rolls back.
        crate::blocking(move || engine.install_restore(stage, meta, existing, previous, permit))
            .await
    }

    fn install_restore(
        &self,
        stage: tempfile::TempDir,
        meta: IndexMetadata,
        existing: Option<Arc<ManagedIndex>>,
        previous: Option<index::PausedIndex>,
        permit: tokio::sync::OwnedMutexGuard<()>,
    ) -> Result<()> {
        let name = meta.name.as_str();
        match (&existing, self.indexes.blocking_read().get(name)) {
            (None, None) => {}
            (Some(old), Some(current)) if Arc::ptr_eq(old, current) => {}
            _ => {
                return Err(AppError::Conflict(format!(
                    "index '{name}' changed during restore"
                )))
            }
        }
        let target_dir = self.root_dir.join(name);
        let rollback_dir = self
            .root_dir
            .join(format!("{ROLLBACK_PREFIX}{name}-{}", Uuid::new_v4()));

        // Leave the original registry entry intact until the new reader and
        // writer are usable. There are no awaits during the directory swap.
        self.scrolls.close_for_index(name);
        let had_existing_dir = target_dir.try_exists()?;
        if had_existing_dir {
            fs::rename(&target_dir, &rollback_dir)?;
        }
        if let Err(error) = fs::rename(stage.path(), &target_dir) {
            if had_existing_dir {
                fs::rename(&rollback_dir, &target_dir)?;
            }
            return Err(error.into());
        }

        let writer_cfg = self.writer_cfg.clone();
        let loaded = std::panic::catch_unwind(|| {
            ManagedIndex::load_from_dir(target_dir.clone(), writer_cfg)
        })
        .unwrap_or_else(|_| Err(AppError::Internal("restored index failed to open".into())));
        match loaded {
            Ok(loaded) => {
                let mut indexes = self.indexes.blocking_write();
                let mut aliases_map = self.aliases.blocking_write();
                if let Some(prev) = previous {
                    prev.retire();
                }
                // Rebuild alias entries for this index.
                for targets in aliases_map.values_mut() {
                    targets.remove(name);
                }
                for a in &meta.aliases {
                    if !indexes.contains_key(a) {
                        aliases_map
                            .entry(a.clone())
                            .or_default()
                            .insert(name.to_string());
                    }
                }
                aliases_map.retain(|_, v| !v.is_empty());
                indexes.insert(name.to_string(), Arc::new(loaded));
                drop(aliases_map);
                drop(indexes);
                drop(permit);
                if had_existing_dir {
                    if let Err(error) = fs::remove_dir_all(&rollback_dir) {
                        tracing::warn!(%error, dir = %rollback_dir.display(), "rollback directory cleanup failed");
                    }
                }
                tracing::info!(index = %name, "index restored from snapshot");
                Ok(())
            }
            Err(e) => {
                fs::rename(&target_dir, stage.path())?;
                if had_existing_dir {
                    fs::rename(&rollback_dir, &target_dir)?;
                }
                Err(e)
            }
        }
    }

    pub async fn update_aliases(&self, ops: Vec<AliasOp>) -> Result<()> {
        // Delete and restore hold the index state before updating the registry.
        // Use that order here too, locking multiple indexes in name order.
        let names: BTreeSet<_> = ops
            .iter()
            .map(|op| match op {
                AliasOp::Add { index, .. } | AliasOp::Remove { index, .. } => index,
            })
            .collect();
        let mut locked = Vec::with_capacity(names.len());
        for name in names {
            let idx = self.lookup_index(name).await?;
            let state = idx.writable_state().await?;
            locked.push((idx, state));
        }
        let permit = self.publication.clone().lock_owned().await;
        let engine = self.clone();
        crate::blocking(move || {
            let _permit = permit;
            let indexes = engine.indexes.blocking_read();
            for op in &ops {
                if let AliasOp::Add { alias, .. } = op {
                    validate_index_name(alias)?;
                    if indexes.contains_key(alias) {
                        return Err(AppError::Invalid(format!(
                            "alias '{alias}' conflicts with existing index"
                        )));
                    }
                }
            }

            let mut aliases_map = engine.aliases.blocking_read().clone();
            for op in ops {
                match op {
                    AliasOp::Add { index, alias } => {
                        aliases_map.entry(alias).or_default().insert(index);
                    }
                    AliasOp::Remove { index, alias } => {
                        if let Some(set) = aliases_map.get_mut(&alias) {
                            set.remove(&index);
                            if set.is_empty() {
                                aliases_map.remove(&alias);
                            }
                        }
                    }
                }
            }

            // No other publisher can change the registry while we prepare
            // the files. All affected index states stay locked until publication.
            let mut staged = Vec::with_capacity(locked.len());
            for (idx, state) in &locked {
                let mut meta = state.meta.clone();
                meta.aliases = aliases_map
                    .iter()
                    .filter(|(_, targets)| targets.contains(&idx.name))
                    .map(|(name, _)| name.clone())
                    .collect();
                let file = index::stage_metadata(&idx.dir, &meta)?;
                staged.push((meta, file));
            }
            for (i, (_, file)) in staged.iter().enumerate() {
                if let Err(error) = fs::rename(file, locked[i].0.dir.join(META_FILE_NAME)) {
                    for (idx, state) in &locked[..i] {
                        if let Err(rollback) = save_metadata(&idx.dir, &state.meta) {
                            tracing::error!(index = %idx.name, %rollback, "failed to roll back aliases");
                        }
                    }
                    return Err(error.into());
                }
            }
            let mut registry = engine.aliases.blocking_write();
            for ((_, state), (meta, _)) in locked.iter_mut().zip(staged) {
                state.meta = meta;
            }
            *registry = aliases_map;
            Ok(())
        })
        .await
    }

    pub async fn get_aliases(
        &self,
        index_filter: Option<&[String]>,
        alias_filter: Option<&[String]>,
    ) -> Result<Map<String, Value>> {
        let indexes = self.indexes.read().await;
        let target_indexes: Vec<String> = match index_filter {
            Some(f) if !f.is_empty() => {
                let aliases = self.aliases.read().await;
                Self::resolve_names(&indexes, &aliases, f)?
            }
            _ => indexes.keys().cloned().collect(),
        };

        let handles: Vec<_> = target_indexes
            .iter()
            .filter_map(|name| indexes.get(name).cloned())
            .collect();
        drop(indexes);
        let mut out = Map::new();
        for h in handles {
            let mut alias_obj = Map::new();
            for a in h.aliases().await {
                let include = match alias_filter {
                    Some(af) if !af.is_empty() => af.iter().any(|x| x == "*" || x == &a),
                    _ => true,
                };
                if include {
                    alias_obj.insert(a, json!({}));
                }
            }
            if alias_filter.is_none() || !alias_obj.is_empty() {
                out.insert(h.name.clone(), json!({ "aliases": alias_obj }));
            }
        }

        if alias_filter.is_some() && out.is_empty() {
            return Err(AppError::NotFound("alias not found".into()));
        }
        Ok(out)
    }

    pub async fn bulk_multi(
        &self,
        grouped: Vec<(String, Vec<BulkAction>)>,
        refresh: RefreshPolicy,
    ) -> Result<Vec<BulkItemResult>> {
        let mut all_results = Vec::new();
        let mut groups = grouped.into_iter().peekable();
        while let Some((name, _)) = groups.peek() {
            let result = match self.get_index(name).await {
                Ok(managed) => {
                    let (_, actions) = groups.next().expect("peeked group");
                    managed.bulk(actions, refresh).await
                }
                Err(error) => Err(error),
            };
            match result {
                Ok(items) if all_results.is_empty() => all_results = items,
                Ok(items) => all_results.extend(items),
                Err(error) => {
                    // Even freeing an unsubmitted bulk payload can tie up a
                    // worker. Keep the failed group and all remaining ones here.
                    return crate::blocking(move || {
                        drop((groups, all_results));
                        Err(error)
                    })
                    .await;
                }
            }
        }
        Ok(all_results)
    }

    pub async fn search_es(&self, index_names: &[String], body: &Value) -> Result<Value> {
        self.search_es_with_scroll(index_names, body, None).await
    }

    pub async fn search_es_with_scroll(
        &self,
        index_names: &[String],
        body: &Value,
        scroll: Option<&str>,
    ) -> Result<Value> {
        let scroll_ttl = scroll.map(parse_es_duration).transpose()?;
        let obj = body
            .as_object()
            .ok_or_else(|| AppError::Invalid("search body must be a JSON object".into()))?;
        let options = SearchOptions::deserialize(body)?;
        let timeout = options.timeout.map(SearchTimeout::duration).transpose()?;
        let search = self.search_es_inner(index_names, obj, options, scroll_ttl);
        match timeout {
            Some(dur) => tokio::time::timeout(dur, search)
                .await
                .map_err(|_| AppError::Timeout)?,
            None => search.await,
        }
    }

    async fn search_es_inner(
        &self,
        index_names: &[String],
        obj: &Map<String, Value>,
        options: SearchOptions<'_>,
        scroll_ttl: Option<Duration>,
    ) -> Result<Value> {
        let started = Instant::now();
        let resolved_names = self.resolve_index_names(index_names).await?;
        let from = options.from.unwrap_or(0);
        let size = options.size.unwrap_or(10);
        if from.saturating_add(size) > 10_000 {
            return Err(AppError::Invalid(
                "from + size must not exceed 10000".into(),
            ));
        }
        let track_total_hits = options.track_total_hits;
        let track_scores = options.track_scores.unwrap_or_default();
        let min_score = options.min_score;
        if min_score.is_some_and(|ms| !ms.is_finite() || ms < 0.0) {
            return Err(AppError::Invalid(
                "min_score must be a finite nonnegative number".into(),
            ));
        }

        let query_val = obj.get("query");
        let sort_raw = obj.get("sort");
        let search_after_raw = match obj.get("search_after") {
            Some(Value::Array(arr)) => Some(arr.as_slice()),
            Some(_) => return Err(AppError::Invalid("search_after must be an array".into())),
            None => None,
        };
        let source_filter = SourceFilter::from_es(obj.get("_source"))?;
        let hl_req = obj
            .get("highlight")
            .map(HighlightRequest::from_es_value)
            .transpose()?;
        let collapse_raw = obj.get("collapse").filter(|v| !v.is_null());
        let aggs_raw = obj
            .get("aggs")
            .or_else(|| obj.get("aggregations"))
            .and_then(|v| v.as_object());

        let handles: Vec<Arc<ManagedIndex>> = {
            let guard = self.indexes.read().await;
            let mut v = Vec::with_capacity(resolved_names.len());
            for name in &resolved_names {
                if let Some(h) = guard.get(name) {
                    v.push(Arc::clone(h));
                }
            }
            v
        };

        // Scroll search mode
        if let Some(ttl) = scroll_ttl {
            ScrollManager::validate_ttl(ttl)?;
            if from > 0 {
                return Err(AppError::Invalid(
                    "scroll cannot be combined with from > 0".into(),
                ));
            }
            if search_after_raw.is_some() {
                return Err(AppError::Invalid(
                    "scroll cannot be combined with search_after".into(),
                ));
            }
            if collapse_raw.is_some() {
                return Err(AppError::Invalid(
                    "scroll cannot be combined with collapse".into(),
                ));
            }
            if aggs_raw.is_some_and(|a| !a.is_empty()) {
                return Err(AppError::Invalid(
                    "scroll cannot be combined with aggregations".into(),
                ));
            }
            if handles.is_empty() {
                return Ok(format_search_response(
                    started.elapsed().as_millis() as u64,
                    SearchResult::default(),
                    TrackTotalHits::default(),
                    0,
                ));
            }

            let has_explicit_sort = sort_raw.is_some();
            let force_scoring = min_score.is_some() || query_needs_scoring_for_filter(query_val);
            let mut pinned_shards = Vec::with_capacity(handles.len());
            for h in &handles {
                let (searcher, index, fast_field_cache, lifetime) = h.pin_for_scroll().await?;
                let compiled = match query_val {
                    Some(q) => compile_es_query_with_cache(
                        q,
                        &h.schema,
                        &index,
                        Some(Arc::clone(&fast_field_cache)),
                    )?,
                    None => CompiledQuery {
                        query: Box::new(AllQuery),
                        highlight: Default::default(),
                        runtime_error: Default::default(),
                    },
                };
                let effective_query: Box<dyn tantivy::query::Query> = match min_score {
                    Some(ms) => Box::new(MinScoreQuery::new(compiled.query, ms)),
                    None => compiled.query,
                };
                let sort_specs = match sort_raw {
                    Some(s) => SortSpec::parse_es_sort(s, &h.schema)?,
                    None => vec![SortSpec::Score { desc: true }],
                };
                pinned_shards.push(PinnedScrollShard {
                    lifetime,
                    index_name: h.name.clone(),
                    searcher,
                    schema: Arc::clone(&h.schema),
                    fast_field_cache,
                    query: effective_query,
                    runtime_error: compiled.runtime_error,
                    sort_specs,
                    hl_spec: compiled.highlight,
                });
            }

            return self
                .scrolls
                .start(
                    pinned_shards,
                    ScrollOptions {
                        page_size: size,
                        track_scores,
                        force_scoring,
                        has_explicit_sort,
                        source_filter,
                        hl_req,
                        ttl,
                    },
                )
                .await;
        }

        if handles.is_empty() {
            return Ok(format_search_response(
                started.elapsed().as_millis() as u64,
                SearchResult::default(),
                track_total_hits,
                0,
            ));
        }

        let request = RawSearch {
            query_val: query_val.cloned(),
            from,
            size,
            track_total_hits: track_total_hits.enabled(),
            track_scores,
            min_score,
            sort_raw: sort_raw.cloned(),
            search_after_raw: search_after_raw.map(<[Value]>::to_vec),
            source_filter,
            hl_req,
            collapse_raw: collapse_raw.cloned(),
            aggs_raw: aggs_raw.cloned(),
        };
        let mut shards = Vec::with_capacity(handles.len());
        for handle in handles {
            shards.push(handle.pin_search().await?);
        }
        let count = shards.len();
        let result = crate::blocking(move || Self::search_pinned(&shards, &request)).await?;
        Ok(format_search_response(
            started.elapsed().as_millis() as u64,
            result,
            track_total_hits,
            count,
        ))
    }

    fn search_pinned(shards: &[index::SearchShard], request: &RawSearch) -> Result<SearchResult> {
        let scoring = request.min_score.is_some()
            || query_needs_scoring_for_filter(request.query_val.as_ref());
        if let [shard] = shards {
            return shard
                .search_raw(request, scoring, false)
                .map(|(result, _)| result);
        }
        let from = request.from;
        let size = request.size;
        let collapse_raw = request.collapse_raw.as_ref();
        let mut queries = Vec::with_capacity(shards.len());
        // Multi-index fan-out and merge.
        let mut all_hits: Vec<SearchHit> = Vec::new();
        let mut total_all = 0u64;
        let mut max_score_all: Option<f64> = None;
        let mut last_sort_specs: Vec<SortSpec> = vec![SortSpec::Score { desc: true }];

        for shard in shards {
            let (result, query) = shard.search_raw(request, scoring, true)?;
            let SearchResult {
                hits,
                total,
                max_score,
                sort_specs: specs,
                ..
            } = result;
            total_all += total;
            if let Some(ms) = max_score {
                max_score_all = Some(max_score_all.map_or(ms, |cur| cur.max(ms)));
            }
            all_hits.extend(hits);
            last_sort_specs = specs;
            queries.push(query);
        }
        all_hits.sort_by(|a, b| match (&a.sort, &b.sort) {
            (Some(sa), Some(sb)) => cmp_sort_keys(sa, sb, &last_sort_specs),
            _ => {
                let sa = a.score.unwrap_or(0.0);
                let sb = b.score.unwrap_or(0.0);
                sb.total_cmp(&sa).then_with(|| a.id.cmp(&b.id))
            }
        });

        // Deduplicate collapsed groups across multiple indexes by collapse field value.
        if let Some(col_field) = collapse_raw
            .and_then(|c| c.get("field"))
            .and_then(|v| v.as_str())
        {
            let mut seen_groups = HashSet::new();
            all_hits.retain(|hit| {
                let key = hit.fields.as_ref().and_then(|f| f.get(col_field)).cloned();
                seen_groups.insert(key)
            });
        }

        let page: Vec<SearchHit> = all_hits.into_iter().skip(from).take(size).collect();
        let merged_aggs = CompiledQuery::execute_all(&queries, || {
            request
                .aggs_raw
                .as_ref()
                .filter(|a| !a.is_empty())
                .map(|raw| {
                    let contexts = shards
                        .iter()
                        .zip(&queries)
                        .map(|(shard, query)| shard.agg_context(query, scoring))
                        .collect::<Vec<_>>();
                    execute_aggregations(raw, &contexts)
                })
                .transpose()
        })?;
        Ok(SearchResult {
            hits: page,
            total: total_all,
            max_score: max_score_all,
            aggs: merged_aggs,
            ..Default::default()
        })
    }

    pub async fn health(&self) -> (bool, Value) {
        let mut ready = true;
        let mut issues = Vec::new();

        if !self.data_cfg.required_file.is_empty()
            && !Path::new(&self.data_cfg.required_file).exists()
        {
            ready = false;
            issues.push(format!(
                "required_file missing: {}",
                self.data_cfg.required_file
            ));
        }

        let infos = self.list_index_infos().await;
        for expected in &self.data_cfg.expected_indexes {
            let ok = infos
                .iter()
                .any(|i| &i.name == expected && i.state == index::IndexStatus::Open);
            if !ok {
                ready = false;
                issues.push(format!("expected index '{expected}' missing or closed"));
            }
        }

        let status = if ready { "green" } else { "red" };
        let body = json!({
            "status": status,
            "ready": ready,
            "index_count": infos.len(),
            "issues": issues,
        });
        (ready, body)
    }
}

fn format_search_response(
    took_ms: u64,
    result: SearchResult,
    track_total_hits: TrackTotalHits,
    shards: usize,
) -> Value {
    let SearchResult {
        hits,
        total,
        max_score,
        aggs,
        ..
    } = result;
    let hits_json: Vec<Value> = hits.into_iter().map(|h| h.to_es_json()).collect();
    let mut hits_obj = Map::new();
    if track_total_hits.enabled() {
        let (val, rel) = match track_total_hits {
            TrackTotalHits::Threshold(th) if total > th => (th, "gte"),
            _ => (total, "eq"),
        };
        hits_obj.insert("total".into(), json!({ "value": val, "relation": rel }));
    }
    hits_obj.insert(
        "max_score".into(),
        max_score.map(|s| json!(s)).unwrap_or(Value::Null),
    );
    hits_obj.insert("hits".into(), Value::Array(hits_json));

    let mut resp = Map::new();
    resp.insert("took".into(), json!(took_ms));
    resp.insert("timed_out".into(), json!(false));
    resp.insert(
        "_shards".into(),
        json!({
            "total": shards,
            "successful": shards,
            "skipped": 0,
            "failed": 0
        }),
    );
    resp.insert("hits".into(), Value::Object(hits_obj));
    if let Some(a) = aggs {
        resp.insert("aggregations".into(), Value::Object(a));
    }
    Value::Object(resp)
}

pub fn validate_index_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 255 {
        return Err(AppError::Invalid("index name length must be 1..255".into()));
    }
    if name == "v1" || name.starts_with('_') || name.starts_with('.') || name.starts_with('-') {
        return Err(AppError::Invalid(format!("invalid index name '{name}'")));
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '-' | '_'))
    {
        return Err(AppError::Invalid(format!(
            "index name '{name}' must contain only lowercase ASCII letters, digits, '-', or '_'"
        )));
    }
    Ok(())
}
