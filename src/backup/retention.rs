use chrono::{DateTime, Utc};
use std::collections::{HashMap, HashSet};

use super::manifest::{read_manifest, validate_snapshot_name, SnapshotFile};
use super::store::{BackupStore, ObjectInfo, StoreLayout};
use crate::error::{AppError, Result};

pub(super) struct BlobInventory {
    pub(super) known: HashMap<String, SnapshotFile>,
    pub(super) present: HashMap<String, u64>,
}

pub(super) struct SnapshotRef {
    pub(super) name: String,
    pub(super) updated: DateTime<Utc>,
}

pub(super) fn list_completed_snapshots(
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

pub(super) fn load_known_blobs(store: &BackupStore, layout: &StoreLayout) -> BlobInventory {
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

pub(super) fn enforce_retention(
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::BackupConfig;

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
