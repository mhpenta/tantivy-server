pub mod cron;
mod sha256;
mod store;

use std::collections::{HashMap, HashSet};
use std::fs;
use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use chrono::{DateTime, Utc};
use futures_util::FutureExt;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::RwLock;
use tokio_util::task::TaskTracker;

use crate::backup::sha256::sha256_file;
use crate::backup::store::{BackupStore, ObjectInfo, StoreLayout};
use crate::config::BackupConfig;
use crate::engine::index::IndexInfo;
use crate::engine::{Engine, IndexSelection};
use crate::error::{AppError, Result};
use crate::metrics::Metrics;

const MAX_MANIFEST_BYTES: usize = 8 * 1024 * 1024;
const SNAPSHOT_FORMAT_INCREMENTAL: u32 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SnapshotState {
    Running,
    Completed,
    Failed,
}

/// Physical indexes to snapshot or restore. Omitting the field selects all.
/// The background task owns the names after the request returns.
#[derive(Debug, Clone, Default)]
pub enum SnapshotIndexes {
    #[default]
    All,
    Names(Vec<String>),
}

impl<'de> Deserialize<'de> for SnapshotIndexes {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        Vec::<String>::deserialize(d).map(Self::Names)
    }
}

impl SnapshotIndexes {
    fn validate(&self) -> Result<()> {
        if let Self::Names(names) = self {
            if names.is_empty() || names.iter().any(|name| name.trim().is_empty()) {
                return Err(AppError::Invalid(
                    "indexes must contain nonempty index names".into(),
                ));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct SnapshotRequest {
    #[serde(default)]
    pub indexes: SnapshotIndexes,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RestoreRequest {
    #[serde(default)]
    pub indexes: SnapshotIndexes,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotManifest {
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub format_version: u32,
    pub snapshot: String,
    pub timestamp: DateTime<Utc>,
    pub indexes: Vec<ManifestIndex>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestIndex {
    pub name: String,
    pub uuid: String,
    pub document_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mappings: Option<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<SnapshotFile>,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub bytes_uploaded: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub bytes_reused: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotFile {
    pub rel_path: String,
    pub object_path: String,
    pub size: u64,
    pub checksum_sha256: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub shared: bool,
}

/// Only a completed snapshot has a published manifest.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "status", rename_all = "lowercase")]
pub enum SnapshotProgress {
    Running,
    Completed {
        manifest: SnapshotManifest,
    },
    Failed {
        completed_at: DateTime<Utc>,
        error: String,
    },
}

#[derive(Debug, Clone, Serialize)]
pub struct SnapshotStatus {
    pub name: String,
    pub started_at: DateTime<Utc>,
    #[serde(flatten)]
    pub progress: SnapshotProgress,
}

impl SnapshotStatus {
    pub fn status(&self) -> SnapshotState {
        match self.progress {
            SnapshotProgress::Running => SnapshotState::Running,
            SnapshotProgress::Completed { .. } => SnapshotState::Completed,
            SnapshotProgress::Failed { .. } => SnapshotState::Failed,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct SnapshotSummary {
    pub name: String,
    pub status: SnapshotState,
    pub updated_at: DateTime<Utc>,
}

fn is_zero_u32(v: &u32) -> bool {
    *v == 0
}

fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}

/// Coordinates incremental snapshots, SHA-256 verified point-in-time restores,
/// retention pruning with shared-blob GC, and status queries.
pub struct BackupManager {
    cfg: BackupConfig,
    engine: Arc<Engine>,
    metrics: Arc<Metrics>,
    store: (BackupStore, StoreLayout),
    // The jobs write lock serializes admission with stop(). The tracker owns the
    // busy count, including when a request goes away or a worker unwinds.
    jobs: RwLock<HashMap<String, SnapshotStatus>>,
    operations: TaskTracker,
}

impl std::fmt::Debug for BackupManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BackupManager")
            .field("active_operations", &self.operations.len())
            .finish_non_exhaustive()
    }
}

impl BackupManager {
    pub fn from_config(
        cfg: BackupConfig,
        engine: Arc<Engine>,
        metrics: Arc<Metrics>,
    ) -> Result<Option<Self>> {
        let Some(store) = BackupStore::open(&cfg)? else {
            return Ok(None);
        };
        if !cfg.temp_dir.trim().is_empty() {
            fs::create_dir_all(cfg.temp_dir.trim())?;
        }
        Ok(Some(Self {
            cfg,
            engine,
            metrics,
            store,
            jobs: RwLock::new(HashMap::new()),
            operations: TaskTracker::new(),
        }))
    }

    async fn admit(
        &self,
    ) -> Result<tokio::sync::RwLockWriteGuard<'_, HashMap<String, SnapshotStatus>>> {
        let jobs = self.jobs.write().await;
        if self.operations.is_closed() || !self.operations.is_empty() {
            return Err(AppError::Conflict(
                "backup manager is stopping or another snapshot/restore is active".into(),
            ));
        }
        Ok(jobs)
    }

    pub async fn start_snapshot(
        self: &Arc<Self>,
        snapshot_name: &str,
        req: SnapshotRequest,
    ) -> Result<()> {
        validate_snapshot_name(snapshot_name)?;
        req.indexes.validate()?;

        // Reserve the operation through the manifest check and handoff to the
        // worker. Status readers need the jobs lock while the store is busy.
        let _reservation = {
            let _admission = self.admit().await?;
            self.operations.token()
        };
        let (store, layout) = self.store.clone();
        let upload = SnapshotUpload {
            store,
            layout,
            name: snapshot_name.to_owned(),
            private_keys: Mutex::default(),
        };
        let upload = crate::blocking(move || {
            if upload.is_published()? {
                return Err(AppError::Conflict(format!(
                    "snapshot '{}' already exists",
                    upload.name
                )));
            }
            Ok(Arc::new(upload))
        })
        .await?;
        // A failed attempt has no completion marker and can be retried.
        self.jobs.write().await.insert(
            snapshot_name.to_string(),
            SnapshotStatus {
                name: snapshot_name.to_string(),
                started_at: Utc::now(),
                progress: SnapshotProgress::Running,
            },
        );

        let mgr = Arc::clone(self);
        self.operations.spawn(async move {
            mgr.run_snapshot(upload, req).await;
        });
        Ok(())
    }

    pub async fn list_snapshots(&self) -> Result<Vec<SnapshotSummary>> {
        let (store, layout) = self.store.clone();
        let (refs, _) = crate::blocking(move || list_completed_snapshots(&store, &layout)).await?;

        let mut out = Vec::with_capacity(refs.len() + 1);
        let mut seen = HashSet::new();

        {
            let jobs = self.jobs.read().await;
            for (name, job) in jobs.iter() {
                if matches!(job.progress, SnapshotProgress::Running) {
                    out.push(SnapshotSummary {
                        name: name.clone(),
                        status: SnapshotState::Running,
                        updated_at: job.started_at,
                    });
                    seen.insert(name.clone());
                }
            }
        }

        for r in refs {
            if seen.insert(r.name.clone()) {
                out.push(SnapshotSummary {
                    name: r.name,
                    status: SnapshotState::Completed,
                    updated_at: r.updated,
                });
            }
        }
        Ok(out)
    }

    pub async fn snapshot_status(&self, snapshot_name: &str) -> Result<SnapshotStatus> {
        let (store, layout) = self.store.clone();
        validate_snapshot_name(snapshot_name)?;

        let failed = match self.jobs.read().await.get(snapshot_name).cloned() {
            Some(job) if matches!(job.progress, SnapshotProgress::Running) => return Ok(job),
            other => other,
        };

        let name_owned = snapshot_name.to_string();
        // A remote write can succeed even when its acknowledgement is lost.
        // Only report a failed attempt if there is no published manifest.
        let manifest =
            match crate::blocking(move || read_manifest(&store, &layout, &name_owned)).await {
                Err(err @ AppError::NotFound(_)) => return failed.ok_or(err),
                result => result?,
            };

        Ok(SnapshotStatus {
            name: snapshot_name.to_string(),
            started_at: manifest.timestamp,
            progress: SnapshotProgress::Completed { manifest },
        })
    }

    pub async fn restore_snapshot(&self, snapshot_name: &str, req: RestoreRequest) -> Result<()> {
        let (store, layout) = self.store.clone();
        validate_snapshot_name(snapshot_name)?;
        req.indexes.validate()?;

        // The HTTP request only waits for the result. Once admitted, the manager
        // drives installation and rollback to completion even on disconnect.
        let job = {
            let _admission = self.admit().await?;
            let engine = self.engine.clone();
            let temp_dir = self.cfg.temp_dir.clone();
            let name = snapshot_name.to_string();
            self.operations.spawn(async move {
                let result =
                    Self::restore_snapshot_inner(engine, temp_dir, store, layout, &name, req).await;
                if let Err(ref e) = result {
                    tracing::error!(snapshot = %name, error = %e, "snapshot restore failed");
                }
                result
            })
        };
        job.await?
    }

    async fn restore_snapshot_inner(
        engine: Arc<Engine>,
        temp_dir: String,
        store: BackupStore,
        layout: StoreLayout,
        snapshot_name: &str,
        req: RestoreRequest,
    ) -> Result<()> {
        let name_owned = snapshot_name.to_string();
        let manifest_store = store.clone();
        let manifest =
            crate::blocking(move || read_manifest(&manifest_store, &layout, &name_owned)).await?;

        let selected = match req.indexes {
            SnapshotIndexes::All => manifest.indexes,
            SnapshotIndexes::Names(names) => {
                let mut by_name: HashMap<String, ManifestIndex> = manifest
                    .indexes
                    .into_iter()
                    .map(|m| (m.name.clone(), m))
                    .collect();
                let mut seen = HashSet::new();
                let mut out = Vec::with_capacity(names.len());
                for idx_name in &names {
                    if !seen.insert(idx_name) {
                        return Err(AppError::Invalid(format!(
                            "duplicate index '{idx_name}' in restore request"
                        )));
                    }
                    let item = by_name.remove(idx_name).ok_or_else(|| {
                        AppError::Invalid(format!("index '{idx_name}' is absent from snapshot"))
                    })?;
                    out.push(item);
                }
                out
            }
        };

        let started = Instant::now();
        tracing::info!(snapshot = %snapshot_name, indexes = selected.len(), "snapshot restore started");

        // If any download or validation fails, all previously staged TempDirs
        // are removed on this worker before it returns the error.
        let staging = Arc::clone(&engine);
        let staged = crate::blocking(move || {
            let mut staged = Vec::with_capacity(selected.len());
            for item in selected {
                let temp_root = Self::make_temp_dir(&temp_dir, "tantivy-restore-")?;
                for f in &item.files {
                    validate_rel_path(&f.rel_path)?;
                    let dst = temp_root.path().join(&f.rel_path);
                    store.copy_to_file(&f.object_path, &dst)?;
                    let (actual_size, actual_sha) = sha256_file(&dst)?;
                    if actual_size != f.size {
                        return Err(AppError::Internal(format!(
                            "size mismatch for {}: got {actual_size}, want {}",
                            f.rel_path, f.size
                        )));
                    }
                    if !actual_sha.eq_ignore_ascii_case(&f.checksum_sha256) {
                        return Err(AppError::Internal(format!(
                            "checksum mismatch for {}",
                            f.rel_path
                        )));
                    }
                }
                staged.push(staging.stage_restore_blocking(item.name, temp_root.path())?);
            }
            Ok(staged)
        })
        .await?;
        engine.restore_staged(staged).await?;

        tracing::info!(
            snapshot = %snapshot_name,
            duration_ms = started.elapsed().as_millis() as u64,
            "snapshot restore completed"
        );
        Ok(())
    }

    pub async fn stop(&self) {
        {
            let _admission = self.jobs.write().await;
            self.operations.close();
        }
        // Workers may need to update job status before exiting.
        self.operations.wait().await;
    }

    fn make_temp_dir(base: &str, prefix: &str) -> Result<tempfile::TempDir> {
        let mut builder = tempfile::Builder::new();
        builder.prefix(prefix);
        Ok(match base.trim() {
            "" => builder.tempdir()?,
            dir => builder.tempdir_in(dir)?,
        })
    }

    async fn run_snapshot(&self, upload: Arc<SnapshotUpload>, req: SnapshotRequest) {
        let started = Instant::now();
        let snapshot_name = upload.name.as_str();
        tracing::info!(snapshot = %snapshot_name, indexes = ?req.indexes, "snapshot started");
        let res = AssertUnwindSafe(self.execute_snapshot(Arc::clone(&upload), req))
            .catch_unwind()
            .await
            .unwrap_or_else(|_| Err(AppError::Internal("snapshot worker panicked".into())));
        let duration = started.elapsed();
        match res {
            Ok(manifest) => {
                self.metrics.record_backup("completed", duration);
                let mut jobs = self.jobs.write().await;
                // Evict completed snapshot from memory; store manifest is authoritative.
                jobs.remove(snapshot_name);
                tracing::info!(
                    snapshot = %snapshot_name,
                    indexes = manifest.indexes.len(),
                    duration_ms = duration.as_millis() as u64,
                    "snapshot completed"
                );
            }
            Err(e) => {
                let attempt = Arc::clone(&upload);
                if let Err(err) = crate::blocking(move || attempt.rollback()).await {
                    tracing::warn!(snapshot = %snapshot_name, error = %err, "snapshot rollback failed");
                }
                self.metrics.record_backup("failed", duration);
                let mut jobs = self.jobs.write().await;
                if let Some(job) = jobs.get_mut(snapshot_name) {
                    job.progress = SnapshotProgress::Failed {
                        completed_at: Utc::now(),
                        error: e.to_string(),
                    };
                }
                tracing::error!(snapshot = %snapshot_name, error = %e, "snapshot failed");
            }
        }
    }

    async fn execute_snapshot(
        &self,
        upload: Arc<SnapshotUpload>,
        req: SnapshotRequest,
    ) -> Result<SnapshotManifest> {
        let selection = match &req.indexes {
            SnapshotIndexes::All => IndexSelection::All,
            SnapshotIndexes::Names(names) => IndexSelection::Names(names),
        };
        let selected = self.engine.snapshot_targets(selection).await?;

        // Load known blobs from prior completed snapshots for incremental segment deduplication.
        let source = Arc::clone(&upload);
        let mut inventory =
            crate::blocking(move || Ok(load_known_blobs(&source.store, &source.layout))).await?;

        let mut manifest = SnapshotManifest {
            format_version: SNAPSHOT_FORMAT_INCREMENTAL,
            snapshot: upload.name.clone(),
            timestamp: Utc::now(),
            indexes: Vec::with_capacity(selected.len()),
        };

        for index in selected {
            let base = self.cfg.temp_dir.clone();
            let copy =
                crate::blocking(move || Self::make_temp_dir(&base, "tantivy-snapshot-")).await?;
            let copied = index.snapshot_copy(copy.path()).await;
            let upload = Arc::clone(&upload);
            // Drop this index's temporary files on the blocking pool on both
            // success and failure. Move the dedup maps instead of cloning them.
            let (item, updated) = crate::blocking(move || {
                let item = upload.upload_index(copied?, copy.path(), &mut inventory)?;
                Ok((item, inventory))
            })
            .await?;
            inventory = updated;
            manifest.indexes.push(item);
        }

        let retention = self.cfg.retention_count;
        crate::blocking(move || {
            upload.publish(&manifest, retention)?;
            Ok(manifest)
        })
        .await
    }
}

struct BlobInventory {
    known: HashMap<String, SnapshotFile>,
    present: HashMap<String, u64>,
}

struct SnapshotUpload {
    store: BackupStore,
    layout: StoreLayout,
    name: String,
    // Track only successful conditional writes of snapshot-private files.
    // Conflicting objects and shared blobs must survive a failed attempt.
    private_keys: Mutex<Vec<String>>,
}

impl SnapshotUpload {
    fn is_published(&self) -> Result<bool> {
        let key = self.layout.manifest_path(&self.name);
        self.store.exists(&key)
    }

    fn publish(&self, manifest: &SnapshotManifest, retention: usize) -> Result<()> {
        let bytes = serde_json::to_vec_pretty(manifest).map_err(AppError::SerializeJson)?;
        if bytes.len() > MAX_MANIFEST_BYTES {
            return Err(AppError::Internal("manifest exceeds 8 MiB".into()));
        }
        let key = self.layout.manifest_path(&self.name);
        self.store
            .put_bytes_if_absent(&key, &bytes, "application/json")?;
        if let Err(e) = enforce_retention(&self.store, &self.layout, retention, &self.name) {
            tracing::warn!(error = %e, "retention cleanup failed");
        }
        Ok(())
    }

    fn rollback(&self) -> Result<()> {
        let keys = std::mem::take(&mut *self.private_keys.lock());
        // Never remove files if publication succeeded or cannot be ruled out.
        if keys.is_empty() || self.is_published()? {
            return Ok(());
        }
        let mut first_error = None;
        for key in keys {
            if let Err(err) = self.store.delete(&key) {
                first_error.get_or_insert(err);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    fn upload_index(
        &self,
        info: IndexInfo,
        copy_dir: &Path,
        inventory: &mut BlobInventory,
    ) -> Result<ManifestIndex> {
        let index_name = &info.name;
        let generation = &info.uuid;
        let mut rel_files = Vec::new();
        collect_files_rel(copy_dir, copy_dir, &mut rel_files)?;
        rel_files.sort();

        let mut files = Vec::with_capacity(rel_files.len());
        let mut bytes_uploaded = 0u64;
        let mut bytes_reused = 0u64;

        for rel_path in rel_files {
            let full_path = copy_dir.join(&rel_path);
            let size = fs::metadata(&full_path)?.len();
            let is_immutable_segment = is_immutable_tantivy_segment_file(&rel_path);

            if is_immutable_segment && !generation.is_empty() {
                let blob_key = self.layout.blob_path(index_name, generation, &rel_path);
                if let (Some(prev), Some(&remote_size)) = (
                    inventory.known.get(&blob_key),
                    inventory.present.get(&blob_key),
                ) {
                    if prev.size == size && remote_size == size {
                        files.push(SnapshotFile {
                            rel_path,
                            object_path: blob_key,
                            size,
                            checksum_sha256: prev.checksum_sha256.clone(),
                            shared: true,
                        });
                        bytes_reused += size;
                        continue;
                    }
                }
            }

            let (actual_size, checksum) = sha256_file(&full_path)?;
            let (object_path, shared) = if is_immutable_segment && !generation.is_empty() {
                let blob_key = self.layout.blob_path(index_name, generation, &rel_path);
                if inventory.present.contains_key(&blob_key) {
                    (
                        self.layout
                            .snapshot_file_path(&self.name, index_name, &rel_path),
                        false,
                    )
                } else {
                    (blob_key, true)
                }
            } else {
                (
                    self.layout
                        .snapshot_file_path(&self.name, index_name, &rel_path),
                    false,
                )
            };

            self.store
                .put_file_if_absent(&object_path, &full_path, "application/octet-stream")?;
            bytes_uploaded += actual_size;
            let entry = SnapshotFile {
                rel_path,
                object_path: object_path.clone(),
                size: actual_size,
                checksum_sha256: checksum,
                shared,
            };
            if shared {
                inventory.present.insert(object_path.clone(), entry.size);
                inventory.known.insert(object_path, entry.clone());
            } else {
                self.private_keys.lock().push(object_path);
            }
            files.push(entry);
        }

        Ok(ManifestIndex {
            name: info.name,
            uuid: info.uuid,
            document_count: info.doc_count,
            mappings: Some(info.mappings),
            files,
            bytes_uploaded,
            bytes_reused,
        })
    }
}

/// Tantivy segment data files (32-hex UUID prefix + immutable extension) are write-once
/// and safely deduplicable across incremental snapshots. `meta.json`, `tantivy_server_meta.json`,
/// and `.del` bitsets are mutable per-snapshot and stored snapshot-privately.
fn is_immutable_tantivy_segment_file(rel_path: &str) -> bool {
    let Some((stem, ext)) = rel_path.rsplit_once('.') else {
        return false;
    };
    if stem.len() != 32 || !stem.bytes().all(|b| b.is_ascii_hexdigit()) {
        return false;
    }
    matches!(ext, "store" | "idx" | "pos" | "fast" | "term" | "fieldnorm")
}

fn collect_files_rel(root: &Path, dir: &Path, out: &mut Vec<String>) -> Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let p = entry.path();
        let ft = entry.file_type()?;
        if ft.is_dir() {
            collect_files_rel(root, &p, out)?;
        } else if ft.is_file() {
            let rel = p
                .strip_prefix(root)
                .map_err(|e| AppError::Internal(e.to_string()))?;
            out.push(rel.to_string_lossy().replace('\\', "/"));
        }
    }
    Ok(())
}

struct SnapshotRef {
    name: String,
    updated: DateTime<Utc>,
}

fn list_completed_snapshots(
    store: &BackupStore,
    layout: &StoreLayout,
) -> Result<(Vec<SnapshotRef>, Vec<ObjectInfo>)> {
    let objects = store.list(&layout.root_prefix())?;
    let root_prefix = layout.root_prefix();
    let mut seen: HashMap<String, DateTime<Utc>> = HashMap::new();
    for obj in &objects {
        let Some(trimmed) = obj.key.strip_prefix(&root_prefix) else {
            continue;
        };
        let Some((name, rest)) = trimmed.split_once('/') else {
            continue;
        };
        if rest != "manifest.json" || validate_snapshot_name(name).is_err() {
            continue;
        }
        seen.insert(name.to_string(), obj.updated);
    }
    let mut refs: Vec<SnapshotRef> = seen
        .into_iter()
        .map(|(name, updated)| SnapshotRef { name, updated })
        .collect();
    refs.sort_by(|a, b| b.updated.cmp(&a.updated).then_with(|| b.name.cmp(&a.name)));
    Ok((refs, objects))
}

fn load_known_blobs(store: &BackupStore, layout: &StoreLayout) -> BlobInventory {
    let mut known = HashMap::new();
    let mut present = HashMap::new();
    let Ok((refs, all_objects)) = list_completed_snapshots(store, layout) else {
        return BlobInventory { known, present };
    };
    let blobs_prefix = layout.blobs_prefix();
    for obj in all_objects {
        if obj.key.starts_with(&blobs_prefix) {
            present.insert(obj.key, obj.size);
        }
    }
    if present.is_empty() {
        return BlobInventory { known, present };
    }
    for r in refs {
        let Ok(prev) = read_manifest(store, layout, &r.name) else {
            continue;
        };
        for item in prev.indexes {
            for f in item.files {
                if f.shared && !f.object_path.is_empty() {
                    known.entry(f.object_path.clone()).or_insert(f);
                }
            }
        }
    }
    BlobInventory { known, present }
}

fn enforce_retention(
    store: &BackupStore,
    layout: &StoreLayout,
    keep: usize,
    published: &str,
) -> Result<()> {
    if keep == 0 {
        return Ok(());
    }
    let (mut snapshots, all_objects) = list_completed_snapshots(store, layout)?;
    // A partial listing could make newly uploaded blobs look unreferenced.
    // Always keep the just-published snapshot, even on a timestamp tie.
    let Some(pos) = snapshots.iter().position(|snap| snap.name == published) else {
        return Err(AppError::Internal(format!(
            "snapshot '{published}' missing from store listing after publication"
        )));
    };
    snapshots[..=pos].rotate_right(1);
    let (kept, expired) = snapshots.split_at(keep.min(snapshots.len()));
    // Finish every fallible check before removing any completion markers.
    // Compare sizes against this listing even when no shared blobs exist.
    let sizes: HashMap<_, _> = all_objects
        .iter()
        .map(|o| (o.key.as_str(), o.size))
        .collect();
    let mut referenced = HashSet::new();
    for snap in kept {
        let manifest = read_manifest(store, layout, &snap.name)?;
        for item in manifest.indexes {
            for file in item.files {
                if sizes.get(file.object_path.as_str()) != Some(&file.size) {
                    return Err(AppError::Internal(format!(
                        "missing or wrong-sized object '{}' in retained snapshot '{}'",
                        file.object_path, snap.name
                    )));
                }
                if file.shared {
                    referenced.insert(file.object_path);
                }
            }
        }
    }

    for snap in expired {
        // An interrupted cleanup must never advertise a partially deleted snapshot.
        store.delete(&layout.manifest_path(&snap.name))?;
        store.delete_prefix(&layout.snapshot_prefix(&snap.name))?;
    }
    let blobs_prefix = layout.blobs_prefix();
    for object in all_objects {
        if object.key.starts_with(&blobs_prefix) && !referenced.contains(&object.key) {
            store.delete(&object.key)?;
        }
    }
    Ok(())
}

pub fn validate_snapshot_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name == "."
        || name == ".."
        || name == "blobs"
        || name.trim() != name
        || name.contains('/')
        || name.contains('\\')
        || name.contains('\0')
    {
        return Err(AppError::Invalid("invalid snapshot name".into()));
    }
    Ok(())
}

fn read_manifest(
    store: &BackupStore,
    layout: &StoreLayout,
    name: &str,
) -> Result<SnapshotManifest> {
    let bytes = store.read_bytes(&layout.manifest_path(name), MAX_MANIFEST_BYTES)?;
    let manifest = serde_json::from_slice(&bytes)
        .map_err(|e| AppError::Internal(format!("parse snapshot '{name}' manifest: {e}")))?;
    validate_manifest(layout, name, &manifest)?;
    Ok(manifest)
}

fn validate_rel_path(rel: &str) -> Result<()> {
    if rel.is_empty()
        || rel == "."
        || rel.starts_with('/')
        || rel.contains('\\')
        || rel.contains('\0')
        || rel
            .split('/')
            .any(|p| p == ".." || p == "." || p.is_empty())
    {
        return Err(AppError::Internal(format!("invalid relative path '{rel}'")));
    }
    Ok(())
}

fn validate_manifest(layout: &StoreLayout, name: &str, manifest: &SnapshotManifest) -> Result<()> {
    if manifest.snapshot != name || manifest.indexes.is_empty() {
        return Err(AppError::Internal(
            "invalid or empty snapshot manifest".into(),
        ));
    }
    let mut seen_idx = HashSet::new();
    for item in &manifest.indexes {
        if !seen_idx.insert(item.name.as_str()) || item.name.is_empty() || item.files.is_empty() {
            return Err(AppError::Internal(format!(
                "invalid manifest index entry '{}'",
                item.name
            )));
        }
        let mut seen_rel = HashSet::new();
        for f in &item.files {
            if !seen_rel.insert(f.rel_path.as_str()) {
                return Err(AppError::Internal(format!(
                    "duplicate manifest file '{}'",
                    f.rel_path
                )));
            }
            validate_rel_path(&f.rel_path)?;
            if f.checksum_sha256.len() != 64
                || !f.checksum_sha256.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return Err(AppError::Internal(format!(
                    "invalid manifest checksum for '{}'",
                    f.rel_path
                )));
            }
            if f.shared {
                let suffix = f
                    .object_path
                    .strip_prefix(&layout.blobs_prefix())
                    .ok_or_else(|| {
                        AppError::Internal(format!("invalid shared blob path '{}'", f.object_path))
                    })?;
                validate_rel_path(suffix)?;
            } else if f.object_path != layout.snapshot_file_path(name, &item.name, &f.rel_path) {
                return Err(AppError::Internal(format!(
                    "invalid snapshot file path '{}'",
                    f.object_path
                )));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rollback_continues_after_delete_failures_and_preserves_published_files() -> Result<()> {
        let root = tempfile::tempdir()?;
        let (store, layout) = BackupStore::open(&BackupConfig {
            store: root.path().display().to_string(),
            ..Default::default()
        })?
        .unwrap();
        let key = layout.snapshot_file_path("daily", "docs", "meta.json");
        let upload = SnapshotUpload {
            store,
            layout,
            name: "daily".into(),
            private_keys: Mutex::new(vec!["../first".into(), "../second".into(), key.clone()]),
        };
        upload
            .store
            .put_bytes_if_absent(&key, b"{}", "application/json")?;
        assert!(matches!(upload.rollback(), Err(AppError::Invalid(msg)) if msg.contains("first")));
        assert!(!upload.store.exists(&key)?);

        upload
            .store
            .put_bytes_if_absent(&key, b"{}", "application/json")?;
        upload.private_keys.lock().push(key.clone());
        upload.store.put_bytes_if_absent(
            &upload.layout.manifest_path(&upload.name),
            b"{}",
            "application/json",
        )?;
        upload.rollback()?;
        assert!(upload.store.exists(&key)?);
        Ok(())
    }

    #[test]
    fn retention_skips_deletes_when_the_new_manifest_is_missing() -> Result<()> {
        let root = tempfile::tempdir()?;
        let cfg = BackupConfig {
            store: root.path().display().to_string(),
            ..Default::default()
        };
        let (store, layout) = BackupStore::open(&cfg)?.unwrap();
        let blob = layout.blob_path("docs", "generation", "data.fast");
        store.put_bytes_if_absent(&blob, b"data", "application/octet-stream")?;
        assert!(enforce_retention(&store, &layout, 1, "unlisted").is_err());
        assert_eq!(store.read_bytes(&blob, 4)?, b"data");
        Ok(())
    }
}
