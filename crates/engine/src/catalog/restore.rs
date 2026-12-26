//! Validate the entire selection before pausing writers. A single directory
//! rename commits the batch on disk, and a single registry write publishes it.
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tempfile::TempDir;

use super::{validate_index_name, validate_snapshot_files, DELETING_PREFIX, STAGING_PREFIX};
use crate::error::{AppError, Result};
use crate::index::{self, IndexMetadata, ManagedIndex, PausedIndex, META_FILE_NAME};
use crate::Engine;

const PENDING: &str = ".restore-pending";

/// A set of verified index copies belonging to a single engine.
/// Dropping an uncommitted batch removes its staged files.
#[cfg(feature = "server-support")]
pub struct RestoreBatch {
    engine: Engine,
    staged: Vec<StagedRestore>,
}

#[cfg(feature = "server-support")]
impl Engine {
    /// Start a batch without locking live indexes.
    pub fn restore_batch(&self) -> RestoreBatch {
        RestoreBatch {
            engine: self.clone(),
            staged: Vec::new(),
        }
    }
}

#[cfg(feature = "server-support")]
impl RestoreBatch {
    /// Copy and verify a local snapshot directory. Run this on a blocking worker.
    /// An error drops the batch so a partial selection cannot be installed.
    ///
    /// # Errors
    ///
    /// Returns an error if the snapshot is incomplete, unreadable or inconsistent with the target.
    pub fn stage_blocking(mut self, name: String, source: &Path) -> Result<Self> {
        self.staged
            .push(self.engine.stage_restore_blocking(name, source)?);
        Ok(self)
    }

    /// Publish all staged indexes together or roll the installation back.
    ///
    /// # Errors
    ///
    /// Returns an error if validation, pausing writers or publishing the restored directories fails.
    pub async fn install(self) -> Result<()> {
        self.engine.restore_staged(self.staged).await
    }
}

pub(crate) struct StagedRestore {
    stage: TempDir,
    meta: IndexMetadata,
}

struct Target {
    staged: StagedRestore,
    previous: Option<PausedIndex>,
}

fn resume_previous(targets: Vec<Target>, cause: AppError) -> AppError {
    targets
        .into_iter()
        .filter_map(|target| target.previous)
        .fold(cause, |error, previous| previous.rollback_blocking(error))
}

impl Engine {
    /// Verify and install a local snapshot, replacing any existing index of that name.
    ///
    /// # Errors
    ///
    /// Returns an error if the snapshot cannot be staged, verified or installed.
    pub async fn restore_index(&self, name: &str, source_dir: &Path) -> Result<()> {
        let staged = self.stage_restore(name, source_dir.to_path_buf()).await?;
        self.restore_staged(vec![staged]).await
    }

    pub(crate) async fn stage_restore(&self, name: &str, source: PathBuf) -> Result<StagedRestore> {
        let engine = self.clone();
        let name = name.to_owned();
        crate::blocking(move || engine.stage_restore_blocking(name, &source)).await
    }

    fn stage_restore_blocking(&self, name: String, source: &Path) -> Result<StagedRestore> {
        self.inner.catalog.ensure_running()?;
        validate_index_name(&name)?;
        if !source.join(META_FILE_NAME).try_exists()? {
            return Err(AppError::Invalid(format!(
                "restored index '{name}' is missing {META_FILE_NAME}"
            )));
        }
        let stage = tempfile::Builder::new()
            .prefix(&format!("{STAGING_PREFIX}restore-"))
            .tempdir_in(&self.inner.catalog.root_dir)?;
        index::copy_index_dir(source, stage.path())?;
        validate_snapshot_files(stage.path())?;
        let mut meta = index::load_metadata(stage.path())?;
        meta.name = name;
        index::save_metadata(stage.path(), &meta)?;
        Ok(StagedRestore { stage, meta })
    }

    pub(crate) async fn restore_staged(&self, mut staged: Vec<StagedRestore>) -> Result<()> {
        // Match update_aliases' lock order. Never wait for a writer under
        // either the publication lock or the registry lock.
        staged.sort_unstable_by(|a, b| a.meta.name.cmp(&b.meta.name));
        if staged
            .windows(2)
            .any(|pair| pair[0].meta.name == pair[1].meta.name)
        {
            return Err(AppError::Invalid("duplicate index in restore".into()));
        }
        let mut targets: Vec<_> = staged
            .into_iter()
            .map(|staged| Target {
                staged,
                previous: None,
            })
            .collect();
        for target in &mut targets {
            let current = self
                .inner
                .catalog
                .registry
                .read()
                .await
                .indexes
                .get(&target.staged.meta.name)
                .cloned();
            if let Some(idx) = current {
                match idx.pause().await {
                    Ok(paused) => target.previous = Some(paused),
                    Err(error) => {
                        return crate::blocking(move || Err(resume_previous(targets, error))).await;
                    }
                }
            }
        }
        let permit = self.inner.catalog.publication_permit().await?;
        let engine = self.clone();
        // The worker retains all pause guards through commit or rollback,
        // even if the caller drops its request.
        crate::blocking(move || {
            engine
                .install_restore(&mut targets, permit)
                .map_err(|error| resume_previous(targets, error))
        })
        .await
    }

    fn install_restore(
        &self,
        targets: &mut Vec<Target>,
        permit: tokio::sync::OwnedMutexGuard<()>,
    ) -> Result<()> {
        let root = &self.inner.catalog.root_dir;
        let names: BTreeSet<_> = targets
            .iter()
            .map(|t| t.staged.meta.name.as_str())
            .collect();
        {
            let registry = self.inner.catalog.registry.blocking_read();
            for target in targets.iter() {
                let name = &target.staged.meta.name;
                match (&target.previous, registry.indexes.get(name)) {
                    (None, None) if !root.join(name).try_exists()? => {}
                    (Some(old), Some(current)) if old.is_for(current) => {}
                    _ => {
                        return Err(AppError::Conflict(format!(
                            "index '{name}' changed during restore"
                        )))
                    }
                }
                if registry
                    .aliases
                    .get(name)
                    .is_some_and(|members| members.iter().any(|m| !names.contains(m.as_str())))
                {
                    return Err(AppError::Conflict(format!(
                        "restored index '{name}' conflicts with an alias"
                    )));
                }
                for alias in &target.staged.meta.aliases {
                    validate_index_name(alias)?;
                    if names.contains(alias.as_str()) || registry.indexes.contains_key(alias) {
                        return Err(AppError::Conflict(format!(
                            "restored alias '{alias}' conflicts with an index"
                        )));
                    }
                }
            }
        }

        let pending = root.join(PENDING);
        if pending.try_exists()? {
            return Err(AppError::Internal(
                "an interrupted restore requires recovery".into(),
            ));
        }
        // Until commit, old/<name> holds an original directory and new/<name>
        // marks a target that must disappear on rollback. Write each marker
        // before installing the corresponding replacement.
        let cleanup = tempfile::Builder::new()
            .prefix(DELETING_PREFIX)
            .tempdir_in(root)?;
        fs::create_dir(cleanup.path().join("old"))?;
        fs::create_dir(cleanup.path().join("new"))?;
        fs::rename(cleanup.path(), &pending)?;
        let mut loaded = Vec::with_capacity(targets.len());
        let install = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| -> Result<()> {
            for target in targets.iter() {
                let name = &target.staged.meta.name;
                let live = root.join(name);
                if target.previous.is_some() {
                    fs::rename(&live, pending.join("old").join(name))?;
                } else {
                    fs::create_dir(pending.join("new").join(name))?;
                }
                fs::rename(target.staged.stage.path(), &live)?;
                let meta = index::load_metadata(&live)?;
                loaded.push(ManagedIndex::from_metadata(
                    live,
                    meta,
                    self.inner.catalog.writer_cfg.clone(),
                )?);
            }
            // Startup rolls back only while PENDING still exists.
            fs::rename(&pending, cleanup.path())?;
            Ok(())
        }))
        .unwrap_or_else(|_| Err(AppError::Internal("restored index failed to open".into())));

        if let Err(error) = install {
            for idx in loaded {
                if let Err(err) = idx.shutdown_unpublished() {
                    tracing::warn!(%err, "failed to stop unpublished writer");
                }
            }
            if let Err(rollback) = recover(root) {
                // Do not reopen an old schema over a replacement directory.
                for target in targets.iter_mut() {
                    if let Some(previous) = target.previous.take() {
                        previous.retire();
                    }
                }
                return Err(AppError::Internal(format!(
                    "restore failed ({error}), recovery failed ({rollback}), restart required"
                )));
            }
            return Err(error);
        }

        let mut registry = self.inner.catalog.write_registry();
        registry.aliases.retain(|_, members| {
            members.retain(|m| !names.contains(m.as_str()));
            !members.is_empty()
        });
        for (target, index) in targets.drain(..).zip(loaded) {
            let name = target.staged.meta.name;
            if let Some(previous) = target.previous {
                previous.retire();
            }
            self.inner.scrolls.close_for_index(&name);
            for alias in target.staged.meta.aliases {
                registry
                    .aliases
                    .entry(alias)
                    .or_default()
                    .insert(name.clone());
            }
            registry.indexes.insert(name, Arc::new(index));
        }
        drop(registry);
        drop(permit);
        if let Err(error) = cleanup.close() {
            tracing::warn!(%error, "rollback directory cleanup failed");
        }
        Ok(())
    }
}

// Safe to repeat after interruption. An original already moved back to its
// live path is no longer in old/, and removing a new target is idempotent.
pub(super) fn recover(root: &Path) -> Result<()> {
    let pending = root.join(PENDING);
    if !pending.try_exists()? {
        return Ok(());
    }
    // Enumerate and validate the complete journal before moving anything.
    // Removing entries during read_dir can skip an original directory.
    let mut entries = Vec::new();
    for kind in ["old", "new"] {
        for entry in fs::read_dir(pending.join(kind))? {
            let entry = entry?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| AppError::Internal("invalid restore entry".into()))?;
            validate_index_name(&name)?;
            if !entry.file_type()?.is_dir() {
                return Err(AppError::Internal("invalid restore directory".into()));
            }
            entries.push((name, (kind == "old").then(|| entry.path())));
        }
    }
    let trash = tempfile::Builder::new()
        .prefix(DELETING_PREFIX)
        .tempdir_in(root)?;
    for (name, original) in entries {
        let live = root.join(&name);
        if live.try_exists()? {
            fs::rename(&live, trash.path().join(&name))?;
        }
        if let Some(original) = original {
            fs::rename(original, live)?;
        }
    }
    fs::rename(pending, trash.path().join(PENDING))?;
    Ok(())
}
