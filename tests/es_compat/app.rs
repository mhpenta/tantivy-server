//! Shared HTTP fixtures for the compatibility and request logging test binaries.

use std::sync::Arc;

use tantivy_server::api::{build_router, AppState};
use tantivy_server::backup::BackupManager;
use tantivy_server::config::{BackupConfig, Config, DataConfig, WriterConfig};
use tantivy_server::engine::Engine;
use tantivy_server::metrics::Metrics;
use tempfile::TempDir;

pub(super) fn test_app(dir: &TempDir) -> (axum::Router, Engine) {
    test_app_with_backup(dir, None)
}

pub(super) fn test_app_with_backup(
    dir: &TempDir,
    backup_cfg: Option<BackupConfig>,
) -> (axum::Router, Engine) {
    test_app_with_data(
        DataConfig {
            dir: dir.path().to_path_buf(),
            ..Default::default()
        },
        backup_cfg,
    )
}

pub(super) fn test_app_with_data(
    data: DataConfig,
    backup_cfg: Option<BackupConfig>,
) -> (axum::Router, Engine) {
    let mut cfg = Config {
        data,
        writer: WriterConfig {
            heap_mb: 32,
            num_threads: 1,
            commit_interval_ms: 200,
            group_commit_window_ms: 2,
        },
        ..Default::default()
    };
    if let Some(b) = backup_cfg {
        cfg.backup = b;
    }
    let metrics = Arc::new(Metrics::new());
    let engine = Engine::open(cfg.data.clone(), cfg.writer.clone()).expect("open engine");
    let snapshots =
        BackupManager::from_config(cfg.backup.clone(), engine.clone(), Arc::clone(&metrics))
            .expect("init backup manager")
            .map(Arc::new);
    let router = build_router(AppState {
        engine: engine.clone(),
        config: Arc::new(cfg),
        metrics,
        snapshots,
        version: "test".to_string(),
    });
    (router, engine)
}
