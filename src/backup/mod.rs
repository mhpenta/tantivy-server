mod create;
/// UTC schedules and the background snapshot scheduler.
pub mod cron;
#[cfg(test)]
mod lifecycle_tests;
mod manifest;
mod restore;
mod retention;
mod sha256;
mod store;

use manifest::read_manifest;
pub use manifest::{validate_snapshot_name, ManifestIndex, SnapshotFile, SnapshotManifest};
use retention::list_completed_snapshots;
use store::{BackupStore, StoreLayout};

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;
use tokio_util::task::TaskTracker;

use crate::config::BackupConfig;
use crate::engine::Engine;
use crate::error::{AppError, Result};
use crate::metrics::Metrics;

/// Lifecycle state reported in snapshot listings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SnapshotState {
    /// The backup is still in progress.
    Running,
    /// The store contains a published manifest.
    Completed,
    /// The latest attempt failed.
    Failed,
}

/// Physical indexes to snapshot or restore. Omitting the field selects all.
/// The background task owns the names after the request returns.
#[derive(Debug, Clone, Default)]
pub enum SnapshotIndexes {
    /// Include all available physical indexes.
    #[default]
    All,
    /// Include only these physical index names.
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

/// Selection to copy into a new snapshot.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct SnapshotRequest {
    /// Indexes to include, defaulting to all.
    #[serde(default)]
    pub indexes: SnapshotIndexes,
}

/// Selection to install from a stored snapshot.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RestoreRequest {
    /// Indexes to restore, defaulting to all entries in the manifest.
    #[serde(default)]
    pub indexes: SnapshotIndexes,
}

/// Only a completed snapshot has a published manifest.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "status", rename_all = "lowercase")]
pub enum SnapshotProgress {
    /// Backup work is still underway.
    Running,
    /// A manifest was successfully published.
    Completed {
        /// Complete inventory of the snapshot.
        manifest: SnapshotManifest,
    },
    /// The backup stopped before completing.
    Failed {
        /// UTC time of the failure.
        completed_at: DateTime<Utc>,
        /// Description of the failed operation.
        error: String,
    },
}

/// Detailed status for a single named backup.
#[derive(Debug, Clone, Serialize)]
pub struct SnapshotStatus {
    /// Snapshot identifier.
    pub name: String,
    /// UTC start time of the attempt.
    pub started_at: DateTime<Utc>,
    /// Current state and any terminal result.
    #[serde(flatten)]
    pub progress: SnapshotProgress,
}

impl SnapshotStatus {
    /// Return the state without cloning the manifest or failure details.
    pub fn status(&self) -> SnapshotState {
        match self.progress {
            SnapshotProgress::Running => SnapshotState::Running,
            SnapshotProgress::Completed { .. } => SnapshotState::Completed,
            SnapshotProgress::Failed { .. } => SnapshotState::Failed,
        }
    }
}

/// Compact listing entry for an active or published backup.
#[derive(Debug, Clone, Serialize)]
pub struct SnapshotSummary {
    /// Snapshot identifier.
    pub name: String,
    /// Current lifecycle state.
    pub status: SnapshotState,
    /// Start time for active work or store update time for a completed backup.
    pub updated_at: DateTime<Utc>,
}

/// Coordinates incremental snapshots, SHA-256 verified point-in-time restores,
/// retention pruning with shared-blob GC, and status queries.
pub struct BackupManager {
    cfg: BackupConfig,
    engine: Engine,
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
    /// Open the configured store, returning `None` when backups are disabled.
    ///
    /// # Errors
    ///
    /// Returns an error if the store configuration or staging directory is unusable.
    pub fn from_config(
        cfg: BackupConfig,
        engine: Engine,
        metrics: Arc<Metrics>,
    ) -> Result<Option<Self>> {
        let Some(store) = BackupStore::open(&cfg)? else {
            return Ok(None);
        };
        if let Some(path) = &cfg.temp_dir {
            fs::create_dir_all(path)?;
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

    /// List active backups and published snapshots, deduplicated by name.
    ///
    /// # Errors
    ///
    /// Returns an error if the snapshot store cannot be listed.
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

    /// Find current progress or the published manifest for a named snapshot.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid or unknown name or an unreadable manifest.
    pub async fn snapshot_status(&self, snapshot_name: &str) -> Result<SnapshotStatus> {
        let (store, layout) = self.store.clone();
        validate_snapshot_name(snapshot_name)?;

        let current = self.jobs.read().await.get(snapshot_name).cloned();
        let failed = match current {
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

    /// Stop admitting new jobs and wait for active backups and restores to finish.
    pub async fn stop(&self) {
        {
            let _admission = self.jobs.write().await;
            self.operations.close();
        }
        // Workers may need to update job status before exiting.
        self.operations.wait().await;
    }

    fn make_temp_dir(base: Option<&Path>, prefix: &str) -> Result<tempfile::TempDir> {
        let mut builder = tempfile::Builder::new();
        builder.prefix(prefix);
        Ok(match base {
            None => builder.tempdir()?,
            Some(dir) => builder.tempdir_in(dir)?,
        })
    }
}
