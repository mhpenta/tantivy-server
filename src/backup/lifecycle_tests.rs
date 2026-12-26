use std::sync::Arc;
use std::time::Duration;

use futures_util::poll;
use serde_json::json;
use tokio::time::timeout;
use tower::ServiceExt;

use crate::api::{build_router, AppState};
use crate::backup::BackupManager;
use crate::config::{BackupConfig, DataConfig, WriterConfig};
use crate::engine::{Engine, RefreshPolicy};
use crate::error::AppError;
use crate::metrics::Metrics;

const LIMIT: Duration = Duration::from_secs(5);

async fn setup() -> (tempfile::TempDir, Engine, Arc<BackupManager>) {
    let dir = tempfile::tempdir().unwrap();
    let data = DataConfig {
        dir: dir.path().join("data"),
        ..Default::default()
    };
    let writer = WriterConfig {
        heap_mb: 32,
        num_threads: 1,
        group_commit_window_ms: 0,
        ..Default::default()
    };
    let engine = Engine::open(data, writer).unwrap();
    engine
        .create_index("idx", Default::default())
        .await
        .unwrap();
    let cfg = BackupConfig {
        store: dir.path().join("backups").display().to_string(),
        temp_dir: Some(dir.path().join("tmp")),
        ..Default::default()
    };
    let manager = BackupManager::from_config(cfg, engine.clone(), Arc::new(Metrics::new()))
        .unwrap()
        .unwrap();
    (dir, engine, Arc::new(manager))
}

#[tokio::test]
async fn snapshot_admission_is_exclusive_and_checks_published_names_after_restart() {
    let (dir, engine, manager) = setup().await;
    let (a, b) = tokio::join!(
        manager.start_snapshot("snap", Default::default()),
        manager.start_snapshot("snap", Default::default())
    );
    assert!(matches!(
        (a, b),
        (Ok(()), Err(AppError::Conflict(_))) | (Err(AppError::Conflict(_)), Ok(()))
    ));
    timeout(LIMIT, manager.stop()).await.unwrap();
    let cfg = BackupConfig {
        store: dir.path().join("backups").display().to_string(),
        ..Default::default()
    };
    let restarted = Arc::new(
        BackupManager::from_config(cfg, engine.clone(), Default::default())
            .unwrap()
            .unwrap(),
    );
    assert!(matches!(
        restarted.start_snapshot("snap", Default::default()).await,
        Err(AppError::Conflict(_))
    ));
    assert_eq!(
        restarted.snapshot_status("snap").await.unwrap().status(),
        crate::backup::SnapshotState::Completed
    );
    restarted.stop().await;
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn shutdown_drains_snapshots_and_prevents_new_operations() {
    let (dir, engine, manager) = setup().await;
    manager
        .start_snapshot("snap", Default::default())
        .await
        .unwrap();
    // The current-thread runtime has not polled the spawned worker yet.
    assert_eq!(manager.operations.len(), 1);
    let mut stop = Box::pin(manager.stop());
    assert!(poll!(&mut stop).is_pending());
    timeout(LIMIT, stop).await.unwrap();
    assert_eq!(
        manager.snapshot_status("snap").await.unwrap().status(),
        crate::backup::SnapshotState::Completed
    );
    assert!(matches!(
        manager.start_snapshot("next", Default::default()).await,
        Err(AppError::Conflict(_))
    ));
    assert!(matches!(
        manager.restore_snapshot("snap", Default::default()).await,
        Err(AppError::Conflict(_))
    ));
    assert_eq!(dir.path().join("tmp").read_dir().unwrap().count(), 0);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn dropped_restore_request_finishes_install_and_releases_admission() {
    let (dir, engine, manager) = setup().await;
    let old = engine.get_index("idx").await.unwrap();
    manager
        .start_snapshot("snap", Default::default())
        .await
        .unwrap();
    timeout(LIMIT, async {
        while manager.snapshot_status("snap").await.unwrap().status()
            == crate::backup::SnapshotState::Running
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    old.put_document("new", json!({}), RefreshPolicy::WaitFor)
        .await
        .unwrap();
    let router = build_router(AppState {
        engine: engine.clone(),
        config: Default::default(),
        metrics: Default::default(),
        snapshots: Some(manager.clone()),
        version: "test".into(),
    });
    let request = axum::http::Request::post("/_snapshot/snap/_restore")
        .body(axum::body::Body::empty())
        .unwrap();
    // Poll through admission on the current-thread runtime, then disconnect
    // before the spawned restore worker can run.
    let mut request = Box::pin(router.oneshot(request));
    assert!(poll!(&mut request).is_pending());
    assert_eq!(manager.operations.len(), 1);
    drop(request);
    assert!(matches!(
        manager.start_snapshot("next", Default::default()).await,
        Err(AppError::Conflict(_))
    ));
    // The new index becomes visible before the worker finishes removing
    // the rollback directory. Admission stays exclusive through cleanup.
    timeout(LIMIT, async {
        loop {
            match manager.start_snapshot("next", Default::default()).await {
                Ok(()) => break,
                Err(AppError::Conflict(_)) => tokio::task::yield_now().await,
                Err(err) => panic!("unexpected admission error: {err}"),
            }
        }
    })
    .await
    .unwrap();
    let restored = timeout(LIMIT, engine.get_index("idx"))
        .await
        .unwrap()
        .unwrap();
    assert!(!Arc::ptr_eq(&restored, &old));
    assert!(matches!(
        old.put_document("late", json!({}), RefreshPolicy::WaitFor)
            .await,
        Err(AppError::IndexClosed(_))
    ));
    assert!(restored.get_document("late").await.unwrap().is_none());
    assert!(restored.get_document("new").await.unwrap().is_none());
    timeout(LIMIT, manager.stop()).await.unwrap();
    assert_eq!(dir.path().join("tmp").read_dir().unwrap().count(), 0);
    engine.shutdown().await.unwrap();
}
