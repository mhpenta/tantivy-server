//! Open, close, stop and temporarily pause a physical index. A paused index
//! keeps its write guard through restore or rollback.

use std::path::{Path, PathBuf};
use std::sync::{atomic::AtomicUsize, Arc, Weak};
use tantivy::{Index, ReloadPolicy, Warmer};
use tokio::sync::{OwnedRwLockWriteGuard, RwLock};

use super::{save_metadata, IndexMetadata, IndexState, Lifecycle, ManagedIndex, OpenHandle};
use crate::config::WriterConfig;
use crate::error::{AppError, Result};
use crate::fast_field_cache::{FastFieldCache, FastFieldWarmer};
use crate::schema::{register_analyzers, CompiledSchema};
use crate::writer::GroupCommitWriter;

impl OpenHandle {
    fn shutdown(self) -> Result<()> {
        drop(self.scroll_lifetime);
        self.writer.shutdown_blocking()
    }
}

enum StopReason {
    Close,
    Shutdown,
}

impl Lifecycle {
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
// Keep the old handle locked throughout a directory swap. On failure or
// cancellation, return it to its previous state after the files are back.
pub(crate) struct PausedIndex {
    index: Arc<ManagedIndex>,
    state: Option<OwnedRwLockWriteGuard<IndexState>>,
    runtime: tokio::runtime::Handle,
}

impl PausedIndex {
    pub(crate) fn is_for(&self, index: &Arc<ManagedIndex>) -> bool {
        Arc::ptr_eq(&self.index, index)
    }

    pub(crate) fn retire(mut self) {
        if let Some(mut state) = self.state.take() {
            state.lifecycle = Lifecycle::Retired;
        }
    }

    // Only a writer that was running before the swap needs to be restarted.
    fn take_paused(&mut self) -> Option<OwnedRwLockWriteGuard<IndexState>> {
        self.state
            .take()
            .filter(|s| matches!(s.lifecycle, Lifecycle::Paused))
    }

    // Failures on the blocking worker can report both the original cause
    // and any failure to resume the previous writer.
    pub(crate) fn rollback_blocking(mut self, cause: AppError) -> AppError {
        if let Some(state) = self.take_paused() {
            if let Err(error) = self.index.resume_blocking(state) {
                return AppError::Internal(format!(
                    "{cause}, failed to reopen index '{}': {error}",
                    self.index.name
                ));
            }
        }
        cause
    }
}

impl Drop for PausedIndex {
    fn drop(&mut self) {
        // Cancellation or unwinding can drop the guard on an async worker.
        // Move the lock with the recovery job so no reader sees a partial swap.
        if let Some(state) = self.take_paused() {
            let index = Arc::clone(&self.index);
            self.runtime.spawn_blocking(move || {
                if let Err(error) = index.resume_blocking(state) {
                    tracing::error!(index = %index.name, %error, "failed to reopen previous index");
                }
            });
        }
    }
}

impl ManagedIndex {
    pub(crate) fn from_metadata(
        dir: PathBuf,
        meta: IndexMetadata,
        writer_cfg: WriterConfig,
    ) -> Result<Self> {
        let schema = Arc::new(CompiledSchema::from_spec(meta.schema_spec.clone()));
        Self::from_schema(dir, meta, schema, writer_cfg)
    }

    pub(crate) fn from_schema(
        dir: PathBuf,
        meta: IndexMetadata,
        schema: Arc<CompiledSchema>,
        writer_cfg: WriterConfig,
    ) -> Result<Self> {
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
    pub(crate) async fn writable_state(&self) -> Result<OwnedRwLockWriteGuard<IndexState>> {
        let state = Arc::clone(&self.state).write_owned().await;
        // An in-flight request may still hold an Arc after replacement. It must
        // never reopen or modify the directory now belonging to a new index.
        match state.lifecycle {
            Lifecycle::Retired => Err(AppError::IndexNotFound(self.name.clone())),
            Lifecycle::Shutdown => Err(AppError::EngineShutdown),
            _ => Ok(state),
        }
    }

    pub(crate) async fn ensure_open(&self) -> Result<()> {
        let mut state = self.writable_state().await?;
        if state.lifecycle.handle().is_some() {
            return Ok(());
        }
        let dir = self.dir.clone();
        let schema = Arc::clone(&self.schema);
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

    pub(crate) async fn ensure_closed(&self) -> Result<()> {
        self.stop_writer(StopReason::Close).await
    }

    pub(crate) async fn shutdown(&self) -> Result<()> {
        self.stop_writer(StopReason::Shutdown).await
    }

    // Called by the blocking restore worker before it rolls back the files.
    pub(crate) fn shutdown_unpublished(self) -> Result<()> {
        let handle = self
            .state
            .blocking_write()
            .lifecycle
            .take_open(Lifecycle::Stopped);
        if let Some(handle) = handle {
            handle.shutdown()?;
        }
        Ok(())
    }

    pub(crate) async fn pause(self: &Arc<Self>) -> Result<PausedIndex> {
        let mut state = self.writable_state().await?;
        let handle = state.lifecycle.take_open(Lifecycle::Paused);
        let paused = PausedIndex {
            index: Arc::clone(self),
            state: Some(state),
            runtime: tokio::runtime::Handle::current(),
        };
        let Some(handle) = handle else {
            return Ok(paused);
        };
        crate::blocking(move || match handle.shutdown() {
            Ok(()) => Ok(paused),
            Err(error) => Err(paused.rollback_blocking(error)),
        })
        .await
    }

    fn resume_blocking(&self, mut state: OwnedRwLockWriteGuard<IndexState>) -> Result<()> {
        state.lifecycle = Lifecycle::Stopped;
        let handle = open_handle(&self.dir, &self.schema, &self.writer_cfg)?;
        state.lifecycle = Lifecycle::Open(Box::new(handle));
        Ok(())
    }

    async fn stop_writer(&self, reason: StopReason) -> Result<()> {
        let mut state = match self.writable_state().await {
            Err(AppError::EngineShutdown) if matches!(reason, StopReason::Shutdown) => {
                return Ok(())
            }
            other => other?,
        };
        match (&state.lifecycle, &reason) {
            (Lifecycle::Closed | Lifecycle::Stopped, StopReason::Shutdown) => {
                state.lifecycle = Lifecycle::Shutdown;
                return Ok(());
            }
            // A failed reopen stops the writer without persisting a close.
            (Lifecycle::Open(_), _) | (Lifecycle::Stopped, StopReason::Close) => {}
            _ => return Ok(()),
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
                StopReason::Shutdown => Lifecycle::Shutdown,
            };
            if let Lifecycle::Open(handle) = std::mem::replace(&mut state.lifecycle, next) {
                handle.shutdown()?;
            }
            Ok(())
        })
        .await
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
    let writer = GroupCommitWriter::spawn(&index, reader.clone(), writer_cfg)?;
    Ok(OpenHandle {
        index,
        reader,
        writer,
        scroll_lifetime: Arc::new(()),
        _warmer: warmer,
        fast_field_cache,
    })
}
