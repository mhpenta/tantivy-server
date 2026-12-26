use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::time::Instant;

use super::manifest::{read_manifest, validate_rel_path, validate_snapshot_name, ManifestIndex};
use super::sha256::sha256_file;
use super::store::{BackupStore, StoreLayout};
use super::{BackupManager, RestoreRequest, SnapshotIndexes};
use crate::engine::Engine;
use crate::error::{AppError, Result};

impl BackupManager {
    /// Verify and install the selected indexes. Admitted work continues if the caller disconnects.
    ///
    /// # Errors
    ///
    /// Returns an error for failed admission, missing or corrupt files, or a failed installation.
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
        engine: Engine,
        temp_dir: Option<PathBuf>,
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
        let batch = crate::blocking(move || {
            let mut batch = engine.restore_batch();
            for item in selected {
                let temp_root = Self::make_temp_dir(temp_dir.as_deref(), "tantivy-restore-")?;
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
                batch = batch.stage_blocking(item.name, temp_root.path())?;
            }
            Ok(batch)
        })
        .await?;
        batch.install().await?;

        tracing::info!(
            snapshot = %snapshot_name,
            duration_ms = crate::millis(started.elapsed()),
            "snapshot restore completed"
        );
        Ok(())
    }
}
