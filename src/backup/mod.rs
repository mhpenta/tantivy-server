pub mod cron;
pub mod sha256;
pub mod store;

use std::collections::{HashMap, HashSet};
use std::fs;
use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use chrono::{DateTime, Utc};
use futures_util::FutureExt;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::RwLock;
use tokio_util::task::TaskTracker;

use crate::backup::sha256::sha256_file;
use crate::backup::store::{BackupStore, ObjectInfo, StoreLayout};
use crate::config::BackupConfig;
use crate::engine::index::IndexInfo;
use crate::engine::Engine;
use crate::error::{AppError, Result};
use crate::metrics::Metrics;

const MAX_MANIFEST_BYTES: usize = 8 * 1024 * 1024;
const SNAPSHOT_FORMAT_INCREMENTAL: u32 = 2;

const STATUS_RUNNING: &str = "running";
const STATUS_COMPLETED: &str = "completed";
const STATUS_FAILED: &str = "failed";

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct SnapshotRequest {
    #[serde(default)]
    pub indexes: Vec<String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RestoreRequest {
    #[serde(default)]
    pub indexes: Vec<String>,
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

#[derive(Debug, Clone, Serialize)]
pub struct SnapshotStatus {
    pub name: String,
    pub status: String,
    pub started_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub manifest: Option<SnapshotManifest>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SnapshotSummary {
    pub name: String,
    pub status: String,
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
    store: Option<(BackupStore, StoreLayout)>,
    // The jobs write lock serializes admission with stop(). The tracker owns the
    // busy count, including when a request goes away or a worker unwinds.
    jobs: RwLock<HashMap<String, SnapshotStatus>>,
    operations: TaskTracker,
}

impl BackupManager {
    pub fn new(
        cfg: BackupConfig,
        engine: Arc<Engine>,
        metrics: Arc<Metrics>,
    ) -> Result<Self> {
        let store = BackupStore::open(&cfg)?;
        if !cfg.temp_dir.trim().is_empty() {
            fs::create_dir_all(cfg.temp_dir.trim())?;
        }
        Ok(Self {
            cfg,
            engine,
            metrics,
            store,
            jobs: RwLock::new(HashMap::new()),
            operations: TaskTracker::new(),
        })
    }

    pub fn is_configured(&self) -> bool {
        self.store.is_some()
    }

    fn require_store(&self) -> Result<&(BackupStore, StoreLayout)> {
        self.store
            .as_ref()
            .ok_or_else(|| AppError::ServiceUnavailable("snapshots are not configured".into()))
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
        let _ = self.require_store()?;
        validate_snapshot_name(snapshot_name)?;

        let mut jobs = self.admit().await?;
        if jobs.contains_key(snapshot_name) {
            return Err(AppError::Conflict(format!(
                "snapshot '{snapshot_name}' already exists"
            )));
        }
        jobs.insert(
            snapshot_name.to_string(),
            SnapshotStatus {
                name: snapshot_name.to_string(),
                status: STATUS_RUNNING.to_string(),
                started_at: Utc::now(),
                completed_at: None,
                error: None,
                manifest: None,
            },
        );

        let mgr = Arc::clone(self);
        let name = snapshot_name.to_string();
        self.operations.spawn(async move {
            mgr.run_snapshot(&name, req).await;
        });
        Ok(())
    }

    pub async fn list_snapshots(&self) -> Result<Vec<SnapshotSummary>> {
        let (store, layout) = self.require_store()?.clone();
        let refs = tokio::task::spawn_blocking(move || list_completed_snapshots(&store, &layout))
            .await
            .map_err(|e| AppError::Internal(format!("list snapshots panicked: {e}")))??
            .0;

        let mut out = Vec::with_capacity(refs.len() + 1);
        let mut seen = HashSet::new();

        {
            let jobs = self.jobs.read().await;
            for (name, job) in jobs.iter() {
                if job.status == STATUS_RUNNING {
                    out.push(SnapshotSummary {
                        name: name.clone(),
                        status: job.status.clone(),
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
                    status: STATUS_COMPLETED.to_string(),
                    updated_at: r.updated,
                });
            }
        }
        Ok(out)
    }

    pub async fn snapshot_status(&self, snapshot_name: &str) -> Result<SnapshotStatus> {
        let (store, layout) = self.require_store()?.clone();
        validate_snapshot_name(snapshot_name)?;

        {
            let jobs = self.jobs.read().await;
            if let Some(job) = jobs.get(snapshot_name) {
                if job.status != STATUS_COMPLETED {
                    return Ok(job.clone());
                }
            }
        }

        let name_owned = snapshot_name.to_string();
        let manifest = tokio::task::spawn_blocking(move || -> Result<SnapshotManifest> {
            let bytes = store.read_bytes(&layout.manifest_path(&name_owned), MAX_MANIFEST_BYTES)?;
            let manifest: SnapshotManifest = serde_json::from_slice(&bytes)?;
            validate_manifest(&layout, &name_owned, &manifest)?;
            Ok(manifest)
        })
        .await
        .map_err(|e| AppError::Internal(format!("snapshot status panicked: {e}")))??;

        Ok(SnapshotStatus {
            name: snapshot_name.to_string(),
            status: STATUS_COMPLETED.to_string(),
            started_at: manifest.timestamp,
            completed_at: None,
            error: None,
            manifest: Some(manifest),
        })
    }

    pub async fn restore_snapshot(
        &self,
        snapshot_name: &str,
        req: RestoreRequest,
    ) -> Result<()> {
        let (store, layout) = self.require_store()?.clone();
        validate_snapshot_name(snapshot_name)?;

        // The HTTP request only waits for the result. Once admitted, the manager
        // drives installation and rollback to completion even on disconnect.
        let job = {
            let _admission = self.admit().await?;
            let engine = self.engine.clone();
            let temp_dir = self.cfg.temp_dir.clone();
            let name = snapshot_name.to_string();
            self.operations.spawn(async move {
                let result =
                    Self::restore_snapshot_inner(&engine, &temp_dir, store, layout, &name, req)
                        .await;
                if let Err(ref e) = result {
                    tracing::error!(snapshot = %name, error = %e, "snapshot restore failed");
                }
                result
            })
        };
        job.await
            .map_err(|e| AppError::Internal(format!("restore worker failed: {e}")))?
    }

    async fn restore_snapshot_inner(
        engine: &Engine,
        temp_dir: &str,
        store: BackupStore,
        layout: StoreLayout,
        snapshot_name: &str,
        req: RestoreRequest,
    ) -> Result<()> {
        let name_owned = snapshot_name.to_string();
        let store_c = store.clone();
        let layout_c = layout.clone();
        let manifest = tokio::task::spawn_blocking(move || -> Result<SnapshotManifest> {
            let bytes =
                store_c.read_bytes(&layout_c.manifest_path(&name_owned), MAX_MANIFEST_BYTES)?;
            let manifest: SnapshotManifest = serde_json::from_slice(&bytes)?;
            validate_manifest(&layout_c, &name_owned, &manifest)?;
            Ok(manifest)
        })
        .await
        .map_err(|e| AppError::Internal(format!("read manifest panicked: {e}")))??;

        let selected: Vec<ManifestIndex> = if req.indexes.is_empty() {
            manifest.indexes
        } else {
            let by_name: HashMap<String, ManifestIndex> = manifest
                .indexes
                .into_iter()
                .map(|m| (m.name.clone(), m))
                .collect();
            let mut seen = HashSet::new();
            let mut out = Vec::with_capacity(req.indexes.len());
            for idx_name in &req.indexes {
                if !seen.insert(idx_name.clone()) {
                    return Err(AppError::Invalid(format!(
                        "duplicate index '{idx_name}' in restore request"
                    )));
                }
                let item = by_name.get(idx_name).ok_or_else(|| {
                    AppError::Invalid(format!("index '{idx_name}' is absent from snapshot"))
                })?;
                out.push(item.clone());
            }
            out
        };

        let started = Instant::now();
        tracing::info!(snapshot = %snapshot_name, indexes = selected.len(), "snapshot restore started");

        for item in selected {
            let base = temp_dir.to_owned();
            let store_dl = store.clone();
            let temp_root = crate::blocking(move || {
                let temp_root = Self::make_temp_dir(&base, "tantivy-restore-")?;
                for f in &item.files {
                    validate_rel_path(&f.rel_path)?;
                    let dst = temp_root.path().join(&f.rel_path);
                    store_dl.copy_to_file(&f.object_path, &dst)?;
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
                Ok(temp_root)
            })
            .await?;
            engine.restore_from(&item.name, temp_root).await?;
        }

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

    async fn run_snapshot(&self, snapshot_name: &str, req: SnapshotRequest) {
        let started = Instant::now();
        tracing::info!(snapshot = %snapshot_name, indexes = ?req.indexes, "snapshot started");
        let res = AssertUnwindSafe(self.execute_snapshot(snapshot_name, req))
            .catch_unwind()
            .await
            .unwrap_or_else(|_| Err(AppError::Internal("snapshot worker panicked".into())));
        let duration = started.elapsed();
        match res {
            Ok(manifest) => {
                self.metrics.record_backup(STATUS_COMPLETED, duration);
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
                self.metrics.record_backup(STATUS_FAILED, duration);
                let mut jobs = self.jobs.write().await;
                if let Some(job) = jobs.get_mut(snapshot_name) {
                    job.status = STATUS_FAILED.to_string();
                    job.completed_at = Some(Utc::now());
                    job.error = Some(e.to_string());
                }
                tracing::error!(snapshot = %snapshot_name, error = %e, "snapshot failed");
            }
        }
    }

    async fn execute_snapshot(
        &self,
        snapshot_name: &str,
        req: SnapshotRequest,
    ) -> Result<SnapshotManifest> {
        let (store, layout) = self.require_store()?.clone();
        let all_stats = self.engine.snapshot_indexes().await;

        let mut selected: Vec<IndexInfo> = if req.indexes.is_empty() {
            all_stats
        } else {
            let wanted: HashSet<&str> = req.indexes.iter().map(|s| s.as_str()).collect();
            all_stats
                .into_iter()
                .filter(|s| wanted.contains(s.name.as_str()))
                .collect()
        };
        selected.sort_by(|a, b| a.name.cmp(&b.name));

        if selected.is_empty() || (!req.indexes.is_empty() && selected.len() != req.indexes.len()) {
            return Err(AppError::Invalid(
                "no indexes or requested index missing (use unique index names)".into(),
            ));
        }

        // Load known blobs from prior completed snapshots for incremental segment deduplication.
        let store_kb = store.clone();
        let layout_kb = layout.clone();
        let (mut known_blobs, mut present_blobs) =
            tokio::task::spawn_blocking(move || load_known_blobs(&store_kb, &layout_kb))
                .await
                .map_err(|e| AppError::Internal(format!("load known blobs panicked: {e}")))?;

        let mut manifest = SnapshotManifest {
            format_version: SNAPSHOT_FORMAT_INCREMENTAL,
            snapshot: snapshot_name.to_string(),
            timestamp: Utc::now(),
            indexes: Vec::with_capacity(selected.len()),
        };

        for stat in &selected {
            let base = self.cfg.temp_dir.clone();
            let copy =
                crate::blocking(move || Self::make_temp_dir(&base, "tantivy-snapshot-")).await?;
            let copied = self.engine.snapshot_copy(&stat.name, copy.path()).await;
            let store_up = store.clone();
            let layout_up = layout.clone();
            let snap_name = snapshot_name.to_owned();
            let fallback_uuid = stat.uuid.clone();
            // Drop this index's temporary files on the blocking pool on both
            // success and failure. Move the dedup maps instead of cloning them.
            let (info, files, bytes_uploaded, bytes_reused, known, present) =
                crate::blocking(move || {
                    let info = copied?;
                    let uuid = if info.uuid.is_empty() {
                        &fallback_uuid
                    } else {
                        &info.uuid
                    };
                    let (files, uploaded, reused, additions) = upload_index_snapshot(
                        &store_up,
                        &layout_up,
                        &snap_name,
                        &info.name,
                        uuid,
                        copy.path(),
                        &known_blobs,
                        &present_blobs,
                    )?;
                    for (k, sf) in additions {
                        present_blobs.insert(k.clone(), sf.size);
                        known_blobs.insert(k, sf);
                    }
                    Ok((info, files, uploaded, reused, known_blobs, present_blobs))
                })
                .await?;
            known_blobs = known;
            present_blobs = present;

            manifest.indexes.push(ManifestIndex {
                name: stat.name.clone(),
                uuid: info.uuid,
                document_count: info.doc_count,
                mappings: Some(info.mappings),
                files,
                bytes_uploaded,
                bytes_reused,
            });
        }

        let manifest_bytes = serde_json::to_vec_pretty(&manifest)?;
        if manifest_bytes.len() > MAX_MANIFEST_BYTES {
            return Err(AppError::Internal("manifest exceeds 8 MiB".into()));
        }
        let manifest_key = layout.manifest_path(snapshot_name);
        let retention = self.cfg.retention_count;
        let store_fin = store.clone();
        let layout_fin = layout.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            store_fin.put_bytes_if_absent(&manifest_key, &manifest_bytes, "application/json")?;
            if let Err(e) = enforce_retention(&store_fin, &layout_fin, retention) {
                tracing::warn!(error = %e, "retention cleanup failed");
            }
            Ok(())
        })
        .await
        .map_err(|e| AppError::Internal(format!("finalize snapshot panicked: {e}")))??;

        Ok(manifest)
    }
}

#[allow(clippy::too_many_arguments)]
fn upload_index_snapshot(
    store: &BackupStore,
    layout: &StoreLayout,
    snapshot_name: &str,
    index_name: &str,
    generation: &str,
    copy_dir: &Path,
    known_blobs: &HashMap<String, SnapshotFile>,
    present_blobs: &HashMap<String, u64>,
) -> Result<(Vec<SnapshotFile>, u64, u64, Vec<(String, SnapshotFile)>)> {
    let mut rel_files = Vec::new();
    collect_files_rel(copy_dir, copy_dir, &mut rel_files)?;
    rel_files.sort();

    let mut files = Vec::with_capacity(rel_files.len());
    let mut bytes_uploaded = 0u64;
    let mut bytes_reused = 0u64;
    let mut new_blobs = Vec::new();

    for rel_path in rel_files {
        let full_path = copy_dir.join(&rel_path);
        let size = fs::metadata(&full_path)?.len();
        let is_immutable_segment = is_immutable_tantivy_segment_file(&rel_path);

        if is_immutable_segment && !generation.is_empty() {
            let blob_key = layout.blob_path(index_name, generation, &rel_path);
            if let (Some(prev), Some(&remote_size)) =
                (known_blobs.get(&blob_key), present_blobs.get(&blob_key))
            {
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
            let blob_key = layout.blob_path(index_name, generation, &rel_path);
            if present_blobs.contains_key(&blob_key) {
                (
                    layout.snapshot_file_path(snapshot_name, index_name, &rel_path),
                    false,
                )
            } else {
                (blob_key, true)
            }
        } else {
            (
                layout.snapshot_file_path(snapshot_name, index_name, &rel_path),
                false,
            )
        };

        store.put_file_if_absent(&object_path, &full_path, "application/octet-stream")?;
        bytes_uploaded += actual_size;
        let entry = SnapshotFile {
            rel_path,
            object_path: object_path.clone(),
            size: actual_size,
            checksum_sha256: checksum,
            shared,
        };
        if shared {
            new_blobs.push((object_path, entry.clone()));
        }
        files.push(entry);
    }

    Ok((files, bytes_uploaded, bytes_reused, new_blobs))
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

fn load_known_blobs(
    store: &BackupStore,
    layout: &StoreLayout,
) -> (HashMap<String, SnapshotFile>, HashMap<String, u64>) {
    let mut known = HashMap::new();
    let mut present = HashMap::new();
    let Ok((refs, all_objects)) = list_completed_snapshots(store, layout) else {
        return (known, present);
    };
    let blobs_prefix = layout.blobs_prefix();
    for obj in all_objects {
        if obj.key.starts_with(&blobs_prefix) {
            present.insert(obj.key, obj.size);
        }
    }
    if present.is_empty() {
        return (known, present);
    }
    for r in refs {
        let Ok(bytes) = store.read_bytes(&layout.manifest_path(&r.name), MAX_MANIFEST_BYTES) else {
            continue;
        };
        let Ok(prev) = serde_json::from_slice::<SnapshotManifest>(&bytes) else {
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
    (known, present)
}

fn enforce_retention(store: &BackupStore, layout: &StoreLayout, keep: usize) -> Result<()> {
    if keep == 0 {
        return Ok(());
    }
    let (snapshots, all_objects) = list_completed_snapshots(store, layout)?;
    let kept = if snapshots.len() > keep {
        for snap in &snapshots[keep..] {
            // Remove completion marker first so interrupted cleanup never advertises a partial snapshot.
            store.delete(&layout.manifest_path(&snap.name))?;
            store.delete_prefix(&layout.snapshot_prefix(&snap.name))?;
        }
        &snapshots[..keep]
    } else {
        &snapshots[..]
    };

    let blobs_prefix = layout.blobs_prefix();
    let blobs: Vec<&ObjectInfo> = all_objects
        .iter()
        .filter(|o| o.key.starts_with(&blobs_prefix))
        .collect();
    if blobs.is_empty() {
        return Ok(());
    }

    let mut referenced = HashSet::new();
    for snap in kept {
        let bytes = store.read_bytes(&layout.manifest_path(&snap.name), MAX_MANIFEST_BYTES)?;
        let manifest: SnapshotManifest = serde_json::from_slice(&bytes)?;
        for item in manifest.indexes {
            for f in item.files {
                if f.shared && !f.object_path.is_empty() {
                    referenced.insert(f.object_path);
                }
            }
        }
    }

    for blob in blobs {
        if !referenced.contains(&blob.key) {
            store.delete(&blob.key)?;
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

fn validate_rel_path(rel: &str) -> Result<()> {
    if rel.is_empty()
        || rel == "."
        || rel.starts_with('/')
        || rel.contains('\\')
        || rel.contains('\0')
        || rel.split('/').any(|p| p == ".." || p == "." || p.is_empty())
    {
        return Err(AppError::Invalid(format!("invalid relative path '{rel}'")));
    }
    Ok(())
}

fn validate_manifest(
    layout: &StoreLayout,
    name: &str,
    manifest: &SnapshotManifest,
) -> Result<()> {
    if manifest.snapshot != name || manifest.indexes.is_empty() {
        return Err(AppError::Invalid("invalid or empty snapshot manifest".into()));
    }
    let mut seen_idx = HashSet::new();
    for item in &manifest.indexes {
        if !seen_idx.insert(item.name.clone()) || item.name.is_empty() || item.files.is_empty() {
            return Err(AppError::Invalid(format!(
                "invalid manifest index entry '{}'",
                item.name
            )));
        }
        let mut seen_rel = HashSet::new();
        for f in &item.files {
            if !seen_rel.insert(f.rel_path.clone()) {
                return Err(AppError::Invalid(format!(
                    "duplicate manifest file '{}'",
                    f.rel_path
                )));
            }
            validate_rel_path(&f.rel_path)?;
            if f.checksum_sha256.len() != 64
                || !f.checksum_sha256.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return Err(AppError::Invalid(format!(
                    "invalid manifest checksum for '{}'",
                    f.rel_path
                )));
            }
            if f.shared {
                let suffix = f.object_path.strip_prefix(&layout.blobs_prefix()).ok_or_else(|| {
                    AppError::Invalid(format!("invalid shared blob path '{}'", f.object_path))
                })?;
                validate_rel_path(suffix)?;
            } else if f.object_path != layout.snapshot_file_path(name, &item.name, &f.rel_path) {
                return Err(AppError::Invalid(format!(
                    "invalid snapshot file path '{}'",
                    f.object_path
                )));
            }
        }
    }
    Ok(())
}
