use std::fs;
use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use chrono::Utc;
use futures_util::FutureExt;
use parking_lot::Mutex;

use super::manifest::{MAX_MANIFEST_BYTES, SNAPSHOT_FORMAT_INCREMENTAL};
use super::retention::{enforce_retention, load_known_blobs, BlobInventory};
use super::sha256::sha256_file;
use super::store::{BackupStore, StoreLayout};
use super::{
    validate_snapshot_name, BackupManager, ManifestIndex, SnapshotFile, SnapshotIndexes,
    SnapshotManifest, SnapshotProgress, SnapshotRequest, SnapshotStatus,
};
use crate::engine::{IndexInfo, IndexSelection};
use crate::error::{AppError, Result};

impl BackupManager {
    /// Reserve a snapshot name and launch a background backup. Poll [`Self::snapshot_status`] for completion.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid input, a busy or stopped manager, a name conflict or a failed store check.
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
                // Evict completed snapshot from memory; store manifest is authoritative.
                self.jobs.write().await.remove(snapshot_name);
                tracing::info!(
                    snapshot = %snapshot_name,
                    indexes = manifest.indexes.len(),
                    duration_ms = crate::millis(duration),
                    "snapshot completed"
                );
            }
            Err(e) => {
                let attempt = Arc::clone(&upload);
                if let Err(err) = crate::blocking(move || attempt.rollback()).await {
                    tracing::warn!(snapshot = %snapshot_name, error = %err, "snapshot rollback failed");
                }
                self.metrics.record_backup("failed", duration);
                if let Some(job) = self.jobs.write().await.get_mut(snapshot_name) {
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
                crate::blocking(move || Self::make_temp_dir(base.as_deref(), "tantivy-snapshot-"))
                    .await?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::BackupConfig;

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
}
