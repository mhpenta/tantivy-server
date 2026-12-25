use crate::engine::IndexSelection;
use std::fs;
use std::sync::Arc;
use std::time::Duration;

use futures_util::poll;
use serde_json::json;
use tokio::time::timeout;
use tower::ServiceExt;

use crate::api::{build_router, AppState};
use crate::backup::BackupManager;
use crate::config::{BackupConfig, DataConfig, WriterConfig};
use crate::engine::index::load_metadata;
use crate::engine::writer::RefreshPolicy;
use crate::engine::{AliasOp, Engine};
use crate::error::AppError;
use crate::metrics::Metrics;

const LIMIT: Duration = Duration::from_secs(5);

async fn setup() -> (tempfile::TempDir, Arc<Engine>, Arc<BackupManager>) {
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
    let engine = Arc::new(Engine::open(data, writer).unwrap());
    engine
        .create_index("idx", Default::default())
        .await
        .unwrap();
    let cfg = BackupConfig {
        store: dir.path().join("backups").display().to_string(),
        temp_dir: dir.path().join("tmp").display().to_string(),
        ..Default::default()
    };
    let manager = BackupManager::from_config(cfg, engine.clone(), Arc::new(Metrics::new()))
        .unwrap()
        .unwrap();
    (dir, engine, Arc::new(manager))
}

#[tokio::test]
#[cfg(unix)]
async fn catalog_and_disk_size_skip_symlinks() -> crate::error::Result<()> {
    use std::os::unix::fs::symlink;

    let (dir, engine, _) = setup().await;
    let idx = engine.get_index("idx").await?;
    let before = engine.close_index("idx").await?.disk_size_bytes;
    let other = dir.path().join("other");
    fs::create_dir(&other)?;
    fs::write(other.join("data"), [0; 1024])?;
    symlink(&other, idx.dir.join("link"))?;
    symlink(&idx.dir, idx.dir.join("loop"))?;
    assert_eq!(idx.info().await.disk_size_bytes, before);
    engine.shutdown().await?;

    // The live directory is reachable only through a symlink at startup.
    let root = dir.path().join("second");
    fs::create_dir(&root)?;
    symlink(&idx.dir, root.join("idx"))?;
    let reopened = Engine::open(
        DataConfig {
            dir: root,
            ..Default::default()
        },
        Default::default(),
    )?;
    assert!(!reopened.index_exists(IndexSelection::One("idx")).await);
    reopened.shutdown().await
}

#[tokio::test]
async fn snapshot_selection_pins_only_requested_indexes() -> crate::error::Result<()> {
    let (dir, engine, _) = setup().await;
    engine.create_index("other", Default::default()).await?;
    engine
        .update_aliases(vec![AliasOp::Add {
            index: "idx".into(),
            alias: "current".into(),
        }])
        .await?;
    let other = engine.get_index("other").await?;
    // An unrelated index's state lock must not block a targeted snapshot.
    let gate = other.state.write().await;
    let selected = timeout(LIMIT, engine.snapshot_targets(IndexSelection::One("idx")))
        .await
        .unwrap()?;
    drop(gate);
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].name(), "idx");
    for invalid in [
        IndexSelection::One("current"),
        IndexSelection::One("missing"),
        IndexSelection::Names(&["idx".into(), "idx".into()]),
    ] {
        assert!(matches!(
            engine.snapshot_targets(invalid).await,
            Err(AppError::Invalid(_))
        ));
    }
    let names = ["other".into(), "idx".into()];
    for selection in [IndexSelection::All, IndexSelection::Names(&names)] {
        let handles = engine.snapshot_targets(selection).await?;
        assert_eq!(
            handles.iter().map(|h| h.name()).collect::<Vec<_>>(),
            ["idx", "other"]
        );
    }
    engine.delete_index("idx").await?;
    engine.create_index("idx", Default::default()).await?;
    assert!(matches!(
        selected[0].snapshot_copy(&dir.path().join("old")).await,
        Err(AppError::IndexNotFound(_))
    ));
    engine.shutdown().await
}

#[tokio::test]
async fn bulk_resolution_keeps_one_catalog_view_across_publications() -> crate::error::Result<()> {
    let (_dir, engine, _) = setup().await;
    let original = engine.get_index("idx").await?;
    let references = Arc::strong_count(&original);
    let before = engine.bulk_resolver().await;
    // A snapshot shares the registry instead of cloning every index handle.
    assert_eq!(Arc::strong_count(&original), references);
    engine
        .update_aliases(vec![AliasOp::Add {
            index: "idx".into(),
            alias: "current".into(),
        }])
        .await?;
    let aliased = engine.bulk_resolver().await;
    assert!(before.resolve("current").is_err());
    engine.delete_index("idx").await?;
    let deleted = engine.bulk_resolver().await;
    engine.create_index("idx", Default::default()).await?;
    let after = engine.bulk_resolver().await;

    assert!(Arc::ptr_eq(&aliased.resolve("current")?, &original));
    assert!(Arc::ptr_eq(&before.resolve("idx")?, &original));
    assert!(!original.is_open().await);
    assert!(deleted.resolve("idx").is_err());
    assert!(after.resolve("current").is_err());
    assert!(!Arc::ptr_eq(&after.resolve("idx")?, &original));
    engine.shutdown().await
}

#[tokio::test]
async fn filtered_alias_lookup_can_complete_ahead_of_a_queued_writer() {
    let (_dir, engine, _) = setup().await;
    let gate = engine.catalog.registry.write().await;
    let names = ["idx".to_owned()];
    let mut get = Box::pin(engine.get_aliases(IndexSelection::Names(&names), None));
    let mut writer = Box::pin(engine.catalog.registry.write());
    assert!(poll!(&mut get).is_pending());
    assert!(poll!(&mut writer).is_pending());
    drop(gate);
    let aliases = timeout(LIMIT, get).await.unwrap().unwrap();
    assert!(aliases.contains_key("idx"));
    drop(timeout(LIMIT, writer).await.unwrap());
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn lifecycle_is_consistent_when_info_queues_or_close_is_cancelled() {
    let (_dir, engine, _) = setup().await;
    let idx = engine.get_index("idx").await.unwrap();
    let names = ["idx".to_owned()];
    for opening in [false, true] {
        let gate = idx.state.read().await;
        let mut change = Box::pin(async {
            if opening {
                engine.open_index("idx").await
            } else {
                engine.close_index("idx").await
            }
        });
        let mut info = Box::pin(idx.info());
        let mut health = Box::pin(engine.health());
        let mut definitions = Box::pin(engine.index_definitions(IndexSelection::Names(&names)));
        assert!(poll!(&mut change).is_pending());
        assert!(poll!(&mut info).is_pending());
        assert!(poll!(&mut health).is_pending());
        assert!(poll!(&mut definitions).is_pending());
        // Neither reader may hold the registry while waiting on index state.
        assert!(engine.catalog.registry.try_write().is_ok());
        drop(gate);
        let (changed, observed, report, definitions) = timeout(LIMIT, async {
            tokio::join!(change, info, health, definitions)
        })
        .await
        .unwrap();
        assert_eq!(changed.unwrap().state, observed.state);
        assert_eq!(report.open_count, usize::from(opening));
        assert_eq!(definitions.unwrap()[0].uuid, observed.uuid);
        assert_eq!(load_metadata(&idx.dir).unwrap().closed, !opening);
    }
    let mut close = Box::pin(idx.ensure_closed());
    // If the blocking thread already finished there's nothing left to cancel.
    let _ = poll!(&mut close);
    drop(close);
    assert!(!timeout(LIMIT, idx.is_open()).await.unwrap());
    assert!(load_metadata(&idx.dir).unwrap().closed);
    idx.ensure_open().await.unwrap();
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn explicit_close_survives_restart_but_shutdown_leaves_open_indexes_open() {
    let (_dir, engine, _) = setup().await;
    let created = engine
        .create_index("archive", Default::default())
        .await
        .unwrap();
    assert!(created.disk_size_bytes > 0);
    let closed = engine.close_index("archive").await.unwrap();
    assert_eq!(closed.state, super::IndexStatus::Closed);
    assert_eq!(closed.uuid, created.uuid);
    assert!(closed.disk_size_bytes > 0);
    engine.shutdown().await.unwrap();

    let restarted =
        Engine::open(engine.data_cfg.clone(), engine.catalog.writer_cfg.clone()).unwrap();
    assert!(restarted.get_index("idx").await.unwrap().is_open().await);
    assert!(
        !restarted
            .get_index("archive")
            .await
            .unwrap()
            .is_open()
            .await
    );
    let opened = restarted.open_index("archive").await.unwrap();
    assert_eq!(opened.state, super::IndexStatus::Open);
    assert_eq!(opened.uuid, created.uuid);
    assert!(opened.disk_size_bytes > 0);
    restarted.shutdown().await.unwrap();
}

#[tokio::test]
async fn snapshot_admission_is_exclusive_and_checks_published_names_after_restart() {
    let (dir, engine, manager) = setup().await;
    // Neither worker can finish while snapshot_indexes is waiting for the catalog.
    let gate = engine.catalog.registry.write().await;
    let (a, b) = tokio::join!(
        manager.start_snapshot("snap", Default::default()),
        manager.start_snapshot("snap", Default::default())
    );
    assert!(matches!(
        (a, b),
        (Ok(()), Err(AppError::Conflict(_))) | (Err(AppError::Conflict(_)), Ok(()))
    ));
    drop(gate);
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
    let gate = engine.catalog.registry.write().await;
    manager
        .start_snapshot("snap", Default::default())
        .await
        .unwrap();
    let mut stop = Box::pin(manager.stop());
    assert!(poll!(&mut stop).is_pending());
    drop(gate);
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
    // Hold the old writer open while the restore queues for its state lock.
    let gate = old.state.read().await;
    let router = build_router(AppState {
        engine: engine.clone(),
        config: Default::default(),
        metrics: Default::default(),
        snapshots: Some(manager.clone()),
        version: "test".into(),
    });
    let request = http::Request::post("/_snapshot/snap/_restore")
        .body(axum::body::Body::empty())
        .unwrap();
    let restore = tokio::spawn(router.oneshot(request));
    timeout(LIMIT, async {
        while old.state.try_read().is_ok() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(engine.catalog.registry.try_write().is_ok());
    restore.abort();
    assert!(restore.await.unwrap_err().is_cancelled());
    assert!(matches!(
        manager.start_snapshot("next", Default::default()).await,
        Err(AppError::Conflict(_))
    ));
    drop(gate);
    assert!(matches!(
        timeout(LIMIT, old.ensure_open()).await.unwrap(),
        Err(AppError::IndexNotFound(_))
    ));
    let restored = timeout(LIMIT, engine.get_index("idx"))
        .await
        .unwrap()
        .unwrap();
    assert!(!Arc::ptr_eq(&restored, &old));
    assert!(matches!(
        old.writable_state().await,
        Err(AppError::IndexNotFound(_))
    ));
    assert!(restored.get_document("new").await.unwrap().is_none());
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
    timeout(LIMIT, manager.stop()).await.unwrap();
    assert_eq!(dir.path().join("tmp").read_dir().unwrap().count(), 0);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn failed_install_preserves_previous_index_and_cleans_staging() {
    let (dir, engine, _) = setup().await;
    let src = dir.path().join("bad");
    engine.snapshot_copy("idx", &src).await.unwrap();
    let old = engine.get_index("idx").await.unwrap();
    for closed in [false, true] {
        if closed {
            old.ensure_closed().await.unwrap();
        }
        // Force failure after staging validation so this exercises the actual
        // swap and rollback, including reopening a previously live writer.
        let gate = old.state.read().await;
        let fail_install = async {
            while old.state.try_read().is_ok() {
                tokio::task::yield_now().await;
            }
            let staged = engine
                .catalog
                .root_dir
                .read_dir()
                .unwrap()
                .map(|e| e.unwrap().path())
                .find(|p| {
                    p.file_name()
                        .unwrap()
                        .to_string_lossy()
                        .starts_with(".creating-restore-")
                })
                .unwrap();
            fs::remove_file(staged.join("meta.json")).unwrap();
            drop(gate);
        };
        let (result, ()) = timeout(LIMIT, async {
            tokio::join!(engine.restore_index("idx", &src), fail_install)
        })
        .await
        .unwrap();
        assert!(result.is_err());
        let current = engine.get_index("idx").await.unwrap();
        assert!(Arc::ptr_eq(&current, &old));
        assert_eq!(current.is_open().await, !closed);
        assert_eq!(load_metadata(&current.dir).unwrap().closed, closed);
        assert_eq!(dir.path().join("data").read_dir().unwrap().count(), 1);
    }
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn batch_install_failure_rolls_back_new_and_replaced_indexes() {
    let (dir, engine, _) = setup().await;
    let src = dir.path().join("source");
    engine.snapshot_copy("idx", &src).await.unwrap();
    let old = engine.get_index("idx").await.unwrap();
    old.put_document("live", json!({}), RefreshPolicy::WaitFor)
        .await
        .unwrap();
    let mut stages = Vec::new();
    for name in ["last", "idx", "added"] {
        stages.push(engine.stage_restore(name, src.clone()).await.unwrap());
    }
    // Force failure when opening the last replacement, after all validations.
    let root = &engine.catalog.root_dir;
    let last = fs::read_dir(root)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| load_metadata(p).is_ok_and(|meta| meta.name == "last"))
        .unwrap();
    fs::remove_file(last.join("meta.json")).unwrap();
    assert!(engine.restore_staged(stages).await.is_err());
    assert!(Arc::ptr_eq(&engine.get_index("idx").await.unwrap(), &old));
    assert!(old.get_document("live").await.unwrap().is_some());
    old.put_document("after", json!({}), RefreshPolicy::WaitFor)
        .await
        .unwrap();
    assert_eq!(fs::read_dir(root).unwrap().count(), 1);
    assert!(engine.get_index("added").await.is_err());
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn restart_reverts_an_interrupted_restore_batch() {
    let (_dir, engine, _) = setup().await;
    let root = &engine.catalog.root_dir;
    let pending = root.join(".restore-pending");
    let idx = engine.get_index("idx").await.unwrap();
    let stage = root.join(".creating-test");
    engine.snapshot_copy("idx", &stage).await.unwrap();
    idx.put_document("live", json!({}), RefreshPolicy::WaitFor)
        .await
        .unwrap();
    engine.shutdown().await.unwrap();
    fs::create_dir_all(pending.join("old")).unwrap();
    fs::create_dir_all(pending.join("new/added")).unwrap();
    fs::rename(&idx.dir, pending.join("old/idx")).unwrap();
    fs::rename(stage, &idx.dir).unwrap();
    fs::create_dir(root.join("added")).unwrap();
    let restarted =
        Engine::open(engine.data_cfg.clone(), engine.catalog.writer_cfg.clone()).unwrap();
    let restored = restarted.get_index("idx").await.unwrap();
    assert!(restored.get_document("live").await.unwrap().is_some());
    assert!(!root.join("added").exists());
    assert!(!pending.exists());
    restarted.shutdown().await.unwrap();
}

#[tokio::test]
async fn restart_recovers_the_original_between_restore_renames() {
    for prefix in [".rollback-", ".deleting-rollback-"] {
        let (_dir, engine, _) = setup().await;
        let root = &engine.catalog.root_dir;
        let label = "with-hyphens";
        engine
            .create_index(label, Default::default())
            .await
            .unwrap();
        let idx = engine.get_index(label).await.unwrap();
        idx.put_document("doc", json!({}), RefreshPolicy::WaitFor)
            .await
            .unwrap();
        engine
            .update_aliases(vec![AliasOp::Add {
                index: label.into(),
                alias: "live".into(),
            }])
            .await
            .unwrap();
        let stage = root.join(".creating-restore-test");
        engine.snapshot_copy("idx", &stage).await.unwrap();
        engine.shutdown().await.unwrap();
        let rollback = root.join(format!("{prefix}{label}-{}", uuid::Uuid::new_v4()));
        fs::rename(&idx.dir, &rollback).unwrap();

        let reopened =
            Engine::open(engine.data_cfg.clone(), engine.catalog.writer_cfg.clone()).unwrap();
        let recovered = reopened.get_index("live").await.unwrap();
        assert_eq!(recovered.dir, idx.dir);
        assert!(recovered.get_document("doc").await.unwrap().is_some());
        assert!(!rollback.exists() && !stage.exists());
        reopened.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn restart_keeps_installed_index_and_ignores_rollback_named_tombstones() {
    let (_dir, engine, _) = setup().await;
    let root = &engine.catalog.root_dir;
    let stale = root.join(format!(".rollback-idx-{}", uuid::Uuid::new_v4()));
    engine.snapshot_copy("idx", &stale).await.unwrap();
    let idx = engine.get_index("idx").await.unwrap();
    idx.put_document("new", json!({}), RefreshPolicy::WaitFor)
        .await
        .unwrap();
    engine
        .create_index("rollback-gone", Default::default())
        .await
        .unwrap();
    engine.shutdown().await.unwrap();
    let tombstone = root.join(format!(".deleting-rollback-gone-{}", uuid::Uuid::new_v4()));
    fs::rename(root.join("rollback-gone"), &tombstone).unwrap();

    let reopened =
        Engine::open(engine.data_cfg.clone(), engine.catalog.writer_cfg.clone()).unwrap();
    let current = reopened.get_index("idx").await.unwrap();
    assert!(current.get_document("new").await.unwrap().is_some());
    assert_eq!(reopened.list_index_infos().await.len(), 1);
    assert!(!stale.exists() && !tombstone.exists());
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn restart_preserves_fallback_for_unreadable_closed_install() {
    let (_dir, engine, _) = setup().await;
    let root = &engine.catalog.root_dir;
    let fallback = root.join(format!(".deleting-rollback-idx-{}", uuid::Uuid::new_v4()));
    engine.snapshot_copy("idx", &fallback).await.unwrap();
    let idx = engine.get_index("idx").await.unwrap();
    idx.ensure_closed().await.unwrap();
    fs::remove_file(idx.dir.join("meta.json")).unwrap();
    assert!(Engine::open(engine.data_cfg.clone(), engine.catalog.writer_cfg.clone()).is_err());
    assert!(fallback.join("meta.json").is_file());
}

#[tokio::test]
async fn closed_snapshot_requires_readable_metadata_and_segments() {
    let (dir, engine, _) = setup().await;
    let idx = engine.get_index("idx").await.unwrap();
    idx.put_document("doc", json!({}), RefreshPolicy::WaitFor)
        .await
        .unwrap();
    idx.ensure_closed().await.unwrap();
    let src = dir.path().join("closed");
    engine.snapshot_copy("idx", &src).await.unwrap();
    idx.ensure_open().await.unwrap();
    let store = src
        .read_dir()
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|ext| ext == "store"))
        .unwrap();
    let missing = dir.path().join("missing");
    for file in [src.join("meta.json"), store] {
        fs::rename(&file, &missing).unwrap();
        assert!(engine.restore_index("idx", &src).await.is_err());
        assert!(idx.get_document("doc").await.unwrap().is_some());
        fs::rename(&missing, &file).unwrap();
    }
    engine.restore_index("idx", &src).await.unwrap();
    let restored = engine.get_index("idx").await.unwrap();
    assert!(!restored.is_open().await);
    restored.ensure_open().await.unwrap();
    assert!(restored.get_document("doc").await.unwrap().is_some());
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn pending_delete_and_alias_changes_leave_other_indexes_available() {
    let (_dir, engine, _) = setup().await;
    engine
        .create_index("other", Default::default())
        .await
        .unwrap();
    let idx = engine.get_index("idx").await.unwrap();
    let gate = idx.state.read().await;
    let mut delete = Box::pin(engine.delete_index("idx"));
    let mut get = Box::pin(engine.get_aliases(IndexSelection::All, None));
    let mut update = Box::pin(engine.update_aliases(vec![AliasOp::Add {
        index: "idx".into(),
        alias: "alias".into(),
    }]));
    assert!(poll!(&mut delete).is_pending());
    assert!(poll!(&mut get).is_pending());
    assert!(poll!(&mut update).is_pending());
    assert!(engine.catalog.registry.try_write().is_ok());
    timeout(
        LIMIT,
        engine.search_es(IndexSelection::One("other"), json!({})),
    )
    .await
    .unwrap()
    .unwrap();
    drop(gate);
    timeout(LIMIT, delete).await.unwrap().unwrap();
    timeout(LIMIT, get).await.unwrap().unwrap();
    assert!(matches!(
        timeout(LIMIT, update).await.unwrap(),
        Err(AppError::IndexNotFound(_))
    ));
    engine.shutdown().await.unwrap();
}

#[test]
fn blocking_snapshot_owns_the_directory_even_after_cancellation() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(async {
            let (dir, engine, _) = setup().await;
            let idx = engine.get_index("idx").await.unwrap();
            let old = engine.close_index("idx").await.unwrap();
            // Keep the file copy queued until after its caller is dropped.
            let (release, wait) = std::sync::mpsc::channel();
            let worker = tokio::task::spawn_blocking(move || wait.recv_timeout(LIMIT).unwrap());
            let dest = dir.path().join("copy");
            let mut copy = Box::pin(engine.snapshot_copy("idx", &dest));
            assert!(poll!(&mut copy).is_pending());
            drop(copy);
            let mut delete = Box::pin(engine.delete_index("idx"));
            assert!(poll!(&mut delete).is_pending());
            release.send(()).unwrap();
            worker.await.unwrap();
            timeout(LIMIT, delete).await.unwrap().unwrap();
            let new = engine
                .create_index("idx", Default::default())
                .await
                .unwrap();
            assert_ne!(old.uuid, new.uuid);
            assert_eq!(load_metadata(&dest).unwrap().uuid, old.uuid);
            assert!(matches!(
                idx.snapshot_copy(&dest).await,
                Err(AppError::IndexNotFound(_))
            ));
            engine.shutdown().await.unwrap();
        });
}

#[tokio::test]
async fn deleted_shard_cannot_be_registered_in_a_late_scroll() {
    let (_dir, engine, _) = setup().await;
    engine
        .create_index("other", Default::default())
        .await
        .unwrap();
    let other = engine.get_index("other").await.unwrap();
    let gate = other.state.write().await;
    let names = ["idx".into(), "other".into()];
    let body = json!({"size":1});
    let mut search =
        Box::pin(engine.search_es_with_scroll(IndexSelection::Names(&names), body, Some("1m")));
    assert!(poll!(&mut search).is_pending());
    engine.delete_index("idx").await.unwrap();
    drop(gate);
    assert!(matches!(
        timeout(LIMIT, search).await.unwrap(),
        Err(AppError::ScrollNotFound)
    ));
    assert_eq!(engine.active_scroll_count(), 0);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn abandoned_pause_reopens_writer_and_deleted_handles_stay_retired() {
    let (_dir, engine, _) = setup().await;
    let idx = engine.get_index("idx").await.unwrap();
    let paused = idx.pause().await.unwrap();
    let mut reopen = Box::pin(idx.ensure_open());
    assert!(poll!(&mut reopen).is_pending());
    drop(paused);
    timeout(LIMIT, reopen).await.unwrap().unwrap();
    assert!(idx.is_open().await);
    idx.put_document("doc", json!({}), RefreshPolicy::WaitFor)
        .await
        .unwrap();
    engine.delete_index("idx").await.unwrap();
    engine
        .create_index("idx", Default::default())
        .await
        .unwrap();
    assert!(matches!(
        idx.ensure_open().await,
        Err(AppError::IndexNotFound(_))
    ));
    engine.shutdown().await.unwrap();
}

#[test]
fn cancelled_pause_keeps_the_lock_until_the_blocking_worker_reopens() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(async {
            let (_dir, engine, _) = setup().await;
            let idx = engine.get_index("idx").await.unwrap();
            let paused = idx.pause().await.unwrap();
            // Occupy the only blocking worker. Dropping the request must
            // return immediately without reopening or releasing the lock.
            let (started, ready) = tokio::sync::oneshot::channel();
            let (release, wait) = std::sync::mpsc::channel();
            let worker = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                wait.recv_timeout(LIMIT).unwrap();
            });
            ready.await.unwrap();
            drop(paused);
            assert!(idx.state.try_read().is_err());
            release.send(()).unwrap();
            worker.await.unwrap();
            assert!(timeout(LIMIT, idx.is_open()).await.unwrap());
            engine.shutdown().await.unwrap();
        });
}

#[tokio::test]
async fn failed_reopen_reports_both_errors_and_allows_recovery() -> crate::error::Result<()> {
    let (dir, engine, _) = setup().await;
    let idx = engine.get_index("idx").await?;
    let paused = idx.pause().await?;
    let offline = dir.path().join("offline");
    fs::rename(&idx.dir, &offline)?;
    let error = tokio::task::spawn_blocking(move || {
        paused.rollback_blocking(AppError::Conflict("swap failed".into()))
    })
    .await?;
    fs::rename(offline, &idx.dir)?;
    assert!(
        matches!(error, AppError::Internal(msg) if msg.contains("swap failed")
        && msg.contains("failed to reopen index 'idx'"))
    );
    assert!(!idx.is_open().await);
    assert!(!load_metadata(&idx.dir)?.closed);
    engine.close_index("idx").await?;
    assert!(load_metadata(&idx.dir)?.closed);
    idx.ensure_open().await?;
    assert!(idx.is_open().await);
    assert!(!load_metadata(&idx.dir)?.closed);
    engine.shutdown().await
}
