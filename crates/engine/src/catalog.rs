//! Index lifecycle, on-disk publication and alias metadata.
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use tantivy::index::IndexSettings;
use tantivy::Index;
use tokio::sync::{Mutex, RwLock, RwLockMappedWriteGuard, RwLockWriteGuard};
use uuid::Uuid;

use super::{
    index::{
        self, save_metadata, IndexDiskUsage, IndexInfo, IndexMetadata, ManagedIndex, META_FILE_NAME,
    },
    schema::{extract_index_sort, register_analyzers, CompiledSchema},
    writer::ForceMergeOptions,
    Engine, FlushPolicy,
};
use crate::config::{DataConfig, WriterConfig};
use crate::error::{AppError, Result};

#[cfg(feature = "server-support")]
use super::index::IndexDefinition;

mod restore;
#[cfg(feature = "server-support")]
pub use restore::RestoreBatch;
mod selection;
pub use selection::IndexSelection;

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

// The registry persists only membership. Never accept a filter (or other
// alias option) that would silently turn into an unrestricted alias.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AliasOptions {}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum AliasOp {
    Add { index: String, alias: String },
    Remove { index: String, alias: String },
}

#[derive(Clone)]
pub(super) struct Registry {
    pub(super) indexes: BTreeMap<String, Arc<ManagedIndex>>,
    pub(super) aliases: BTreeMap<String, BTreeSet<String>>,
}

pub(super) struct Catalog {
    pub(super) root_dir: PathBuf,
    pub(super) writer_cfg: WriterConfig,
    // Acquire per-index state first, then publication, then the registry.
    // Readers can still resolve names while a publisher stages files.
    publication: Arc<Mutex<()>>,
    stopped: AtomicBool,
    pub(super) registry: RwLock<Arc<Registry>>,
}

impl Catalog {
    pub(super) fn open(data_cfg: &DataConfig, writer_cfg: WriterConfig) -> Result<Self> {
        let root_dir = data_cfg.dir.clone();
        fs::create_dir_all(&root_dir)?;
        restore::recover(&root_dir)?;

        let mut indexes = BTreeMap::new();
        let mut aliases: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();

        let mut dirs = Vec::new();
        let mut rollbacks = BTreeMap::new();
        for entry in fs::read_dir(&root_dir)? {
            let entry = entry?;
            // Only manage directories physically present under the catalog root.
            if !entry.file_type()?.is_dir() {
                continue;
            }
            let path = entry.path();
            let filename = entry.file_name();
            let fname = filename.to_string_lossy();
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
            let meta = index::load_metadata(&path)?;
            let name = meta.name.clone();
            let closed = meta.closed;
            for alias in &meta.aliases {
                aliases
                    .entry(alias.clone())
                    .or_default()
                    .insert(name.clone());
            }
            let managed = ManagedIndex::from_metadata(path, meta, writer_cfg.clone())?;
            if let Some(backups) = rollbacks.remove(&name) {
                // A previous server may have installed an unchecked closed
                // snapshot before it crashed. Preserve its fallback on error.
                if closed && !backups.is_empty() {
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
            writer_cfg,
            publication: Default::default(),
            stopped: AtomicBool::new(false),
            registry: RwLock::new(Arc::new(Registry { indexes, aliases })),
        })
    }

    // Bulk parsers keep a consistent snapshot without holding the lock. Only
    // copy the maps when publication overlaps an outstanding snapshot.
    fn write_registry(&self) -> RwLockMappedWriteGuard<'_, Registry> {
        RwLockWriteGuard::map(self.registry.blocking_write(), Arc::make_mut)
    }

    pub(super) fn ensure_running(&self) -> Result<()> {
        if self.stopped.load(Ordering::Acquire) {
            return Err(AppError::EngineShutdown);
        }
        Ok(())
    }

    async fn publication_permit(&self) -> Result<tokio::sync::OwnedMutexGuard<()>> {
        let permit = Arc::clone(&self.publication).lock_owned().await;
        self.ensure_running()?;
        Ok(permit)
    }

    pub(super) async fn shutdown_targets(&self) -> Vec<Arc<ManagedIndex>> {
        // Close admission and snapshot the registry under one lock. Release
        // it before waiting on any index to preserve the publication order.
        let _publication = self.publication.lock().await;
        self.stopped.store(true, Ordering::Release);
        self.all().await
    }

    pub(super) async fn all(&self) -> Vec<Arc<ManagedIndex>> {
        self.registry
            .read()
            .await
            .indexes
            .values()
            .cloned()
            .collect()
    }
}

impl Engine {
    pub async fn create_index(&self, name: &str, req: CreateIndexRequest) -> Result<IndexInfo> {
        let index = self.create_managed_index(name, req).await?;
        Ok(index.info().await)
    }

    /// Create an index and return its exact handle, even if another task later replaces the name.
    pub async fn create_managed_index(
        &self,
        name: &str,
        req: CreateIndexRequest,
    ) -> Result<Arc<ManagedIndex>> {
        validate_index_name(name)?;

        let permit = self.inner.catalog.publication_permit().await?;
        let engine = self.clone();
        let name = name.to_owned();
        crate::blocking(move || {
            let _permit = permit;
            engine.create_index_blocking(&name, req)
        })
        .await
    }

    fn create_index_blocking(
        &self,
        name: &str,
        req: CreateIndexRequest,
    ) -> Result<Arc<ManagedIndex>> {
        let mut initial_aliases = Vec::new();
        for (alias, options) in req.aliases.unwrap_or_default() {
            if !options.is_object() {
                return Err(AppError::Invalid(format!(
                    "alias '{alias}' options must be an object"
                )));
            }
            AliasOptions::deserialize(options).map_err(|err| {
                AppError::Invalid(format!("invalid options for alias '{alias}': {err}"))
            })?;
            initial_aliases.push(alias);
        }
        {
            let registry = self.inner.catalog.registry.blocking_read();
            let indexes = &registry.indexes;
            if indexes.contains_key(name) || registry.aliases.contains_key(name) {
                return Err(AppError::IndexExists(name.to_owned()));
            }
            for alias in &initial_aliases {
                validate_index_name(alias)?;
                if alias == name || indexes.contains_key(alias) {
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
        let sort_by_field = extract_index_sort(req.settings.as_ref(), &compiled)?;

        let target_dir = self.inner.catalog.root_dir.join(name);
        if target_dir.try_exists()? {
            return Err(AppError::IndexExists(name.to_string()));
        }
        let stage = tempfile::Builder::new()
            .prefix(STAGING_PREFIX)
            .tempdir_in(&self.inner.catalog.root_dir)?;
        let index_settings = IndexSettings {
            sort_by_field,
            ..Default::default()
        };
        let idx = Index::builder()
            .schema(compiled.tantivy_schema.clone())
            .settings(index_settings)
            .create_in_dir(stage.path())?;
        register_analyzers(&idx);
        drop(idx);
        let uuid = Uuid::new_v4();
        let meta = IndexMetadata {
            format_version: 1,
            name: name.to_string(),
            uuid: uuid.to_string(),
            created_at: Utc::now(),
            aliases: initial_aliases.clone(),
            settings: req.settings.unwrap_or_else(|| json!({})),
            mappings: req.mappings.unwrap_or_else(|| json!({})),
            schema_spec: compiled.spec.clone(),
            closed: false,
        };
        save_metadata(stage.path(), &meta)?;
        fs::rename(stage.path(), &target_dir)?;
        let managed = match ManagedIndex::from_schema(
            target_dir.clone(),
            meta,
            compiled,
            self.inner.catalog.writer_cfg.clone(),
        ) {
            Ok(index) => Arc::new(index),
            Err(e) => {
                fs::rename(&target_dir, stage.path())?;
                return Err(e);
            }
        };
        let mut registry = self.inner.catalog.write_registry();
        let Registry {
            indexes,
            aliases: aliases_map,
        } = &mut *registry;
        for alias in initial_aliases {
            aliases_map
                .entry(alias)
                .or_default()
                .insert(name.to_string());
        }
        indexes.insert(name.to_string(), Arc::clone(&managed));

        drop(registry);
        tracing::info!(index = %name, uuid = %uuid, "index created");
        Ok(managed)
    }

    pub async fn delete_index(&self, name: &str) -> Result<()> {
        let managed = self.lookup_index(name).await?;
        let paused = managed.pause().await?;
        let permit = self.inner.catalog.publication_permit().await?;
        let engine = self.clone();
        crate::blocking(move || {
            let tombstone = match engine.unpublish_index(&managed) {
                Ok(path) => path,
                Err(error) => {
                    drop(permit);
                    return Err(paused.rollback_blocking(error));
                }
            };
            paused.retire();
            drop(permit);
            let _ = fs::remove_dir_all(&tombstone);
            tracing::info!(index = %managed.name, "index deleted");
            Ok(())
        })
        .await
    }

    fn unpublish_index(&self, managed: &Arc<ManagedIndex>) -> Result<PathBuf> {
        let name = managed.name.as_str();
        let mut registry = self.inner.catalog.write_registry();
        if !registry
            .indexes
            .get(name)
            .is_some_and(|idx| Arc::ptr_eq(idx, managed))
        {
            return Err(AppError::IndexNotFound(name.to_owned()));
        }
        let tombstone = self
            .inner
            .catalog
            .root_dir
            .join(format!("{DELETING_PREFIX}{name}-{}", Uuid::new_v4()));
        if managed.dir.try_exists()? {
            fs::rename(&managed.dir, &tombstone)?;
        }
        registry.indexes.remove(name);
        registry.aliases.retain(|_, targets| {
            targets.remove(name);
            !targets.is_empty()
        });
        self.inner.scrolls.close_for_index(name);
        Ok(tombstone)
    }

    async fn lookup_index(&self, name: &str) -> Result<Arc<ManagedIndex>> {
        self.inner.catalog.ensure_running()?;
        self.inner
            .catalog
            .registry
            .read()
            .await
            .indexes
            .get(name)
            .cloned()
            .ok_or_else(|| AppError::IndexNotFound(name.to_string()))
    }

    pub async fn list_index_infos(&self) -> Vec<IndexInfo> {
        let handles = self.inner.catalog.all().await;
        let mut out = Vec::with_capacity(handles.len());
        for h in handles {
            out.push(h.info().await);
        }
        out
    }

    pub async fn snapshot_indexes(&self) -> Vec<IndexInfo> {
        self.list_index_infos().await
    }

    // Pin physical handles from one catalog view. A concurrent replacement
    // must not silently redirect a backup to another generation of the index.
    #[cfg(feature = "server-support")]
    pub async fn snapshot_targets(
        &self,
        selection: IndexSelection<'_>,
    ) -> Result<Vec<Arc<ManagedIndex>>> {
        self.inner.catalog.ensure_running()?;
        let invalid = || {
            AppError::Invalid(
                "no indexes or requested index missing (use unique index names)".into(),
            )
        };
        let registry = self.inner.catalog.registry.read().await;
        let lookup = |name: &str| registry.indexes.get(name).cloned().ok_or_else(invalid);
        match selection {
            IndexSelection::All if registry.indexes.is_empty() => Err(invalid()),
            IndexSelection::All => Ok(registry.indexes.values().cloned().collect()),
            IndexSelection::One(name) => Ok(vec![lookup(name)?]),
            IndexSelection::Names(names) => {
                let unique: BTreeSet<_> = names.iter().collect();
                if unique.is_empty() || unique.len() != names.len() {
                    return Err(invalid());
                }
                unique.into_iter().map(|name| lookup(name)).collect()
            }
        }
    }

    pub async fn snapshot_copy(&self, name: &str, dest_dir: &Path) -> Result<IndexInfo> {
        self.lookup_index(name).await?.snapshot_copy(dest_dir).await
    }

    /// Change alias membership in one batch. This updates the routing registry
    /// and the affected indexes' metadata together.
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
        let permit = self.inner.catalog.publication_permit().await?;
        let engine = self.clone();
        crate::blocking(move || {
            let _permit = permit;
            let registry = engine.inner.catalog.registry.blocking_read();
            for op in &ops {
                if let AliasOp::Add { alias, .. } = op {
                    validate_index_name(alias)?;
                    if registry.indexes.contains_key(alias) {
                        return Err(AppError::Invalid(format!(
                            "alias '{alias}' conflicts with existing index"
                        )));
                    }
                }
            }

            let mut aliases_map = registry.aliases.clone();
            drop(registry);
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
            let mut registry = engine.inner.catalog.registry.blocking_write();
            for ((_, state), (meta, _)) in locked.iter_mut().zip(staged) {
                state.meta = meta;
            }
            // The replacement aliases are already staged. If a bulk request
            // holds the old view, only the index map needs copying.
            if let Some(current) = Arc::get_mut(&mut registry) {
                current.aliases = aliases_map;
            } else {
                *registry = Arc::new(Registry {
                    indexes: registry.indexes.clone(),
                    aliases: aliases_map,
                });
            }
            Ok(())
        })
        .await
    }

    pub async fn get_aliases(
        &self,
        selection: IndexSelection<'_>,
        alias_filter: Option<&[String]>,
    ) -> Result<Map<String, Value>> {
        if matches!(alias_filter, Some([])) {
            return Err(AppError::Invalid(
                "alias filter requires at least one name".into(),
            ));
        }
        let handles = self.search_targets(selection).await?;
        let mut out = Map::new();
        for h in handles {
            let mut alias_obj = Map::new();
            for a in h.aliases().await {
                if alias_filter.is_none_or(|names| names.iter().any(|x| x == "*" || x == &a)) {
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

    pub async fn refresh(&self, selection: IndexSelection<'_>) -> Result<usize> {
        let targets = self.search_targets(selection).await?;
        for index in &targets {
            index.flush().await?;
        }
        Ok(targets.len())
    }

    pub async fn force_merge(
        &self,
        selection: IndexSelection<'_>,
        opts: ForceMergeOptions,
    ) -> Result<usize> {
        let targets = self.search_targets(selection).await?;
        let mut merged = 0usize;
        for index in &targets {
            if selection == IndexSelection::All && !index.is_open().await {
                continue;
            }
            index.force_merge(opts).await?;
            merged += 1;
        }
        Ok(merged)
    }

    /// Measure storage for each target index, optionally flushing pending writes first.
    pub async fn disk_usage(
        &self,
        selection: IndexSelection<'_>,
        flush: FlushPolicy,
    ) -> Result<BTreeMap<String, IndexDiskUsage>> {
        let targets = self.search_targets(selection).await?;
        let mut out = BTreeMap::new();
        for index in &targets {
            if selection == IndexSelection::All && !index.is_open().await {
                continue;
            }
            out.insert(index.name.clone(), index.disk_usage(flush).await?);
        }
        Ok(out)
    }

    pub async fn open_index(&self, name: &str) -> Result<IndexInfo> {
        Ok(self.open_managed_index(name).await?.info().await)
    }

    /// Open the named index and return its handle without collecting disk statistics.
    pub async fn open_managed_index(&self, name: &str) -> Result<Arc<ManagedIndex>> {
        self.inner.catalog.ensure_running()?;
        let index = self.get_index(name).await?;
        index.ensure_open().await?;
        Ok(index)
    }

    pub async fn close_index(&self, name: &str) -> Result<IndexInfo> {
        Ok(self.close_managed_index(name).await?.info().await)
    }

    /// Close the named index and return its handle without collecting disk statistics.
    pub async fn close_managed_index(&self, name: &str) -> Result<Arc<ManagedIndex>> {
        self.inner.catalog.ensure_running()?;
        let index = self.get_index(name).await?;
        index.ensure_closed().await?;
        // A concurrent reopen may already have published a new generation.
        self.inner.scrolls.sweep_expired();
        Ok(index)
    }

    pub async fn index_info(&self, name: &str) -> Result<IndexInfo> {
        Ok(self.get_index(name).await?.info().await)
    }

    #[cfg(feature = "server-support")]
    pub async fn index_definitions(
        &self,
        selection: IndexSelection<'_>,
    ) -> Result<Vec<IndexDefinition>> {
        let handles = self.search_targets(selection).await?;
        let mut definitions = Vec::with_capacity(handles.len());
        for index in handles {
            definitions.push(index.definition().await);
        }
        Ok(definitions)
    }

    pub async fn index_infos(&self, selection: IndexSelection<'_>) -> Result<Vec<IndexInfo>> {
        let handles = self.search_targets(selection).await?;
        let mut infos = Vec::with_capacity(handles.len());
        for index in handles {
            infos.push(index.info().await);
        }
        Ok(infos)
    }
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
