use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashSet;

use super::store::{BackupStore, StoreLayout};
use crate::error::{AppError, Result};

pub(super) const MAX_MANIFEST_BYTES: usize = 8 * 1024 * 1024;
pub(super) const SNAPSHOT_FORMAT_INCREMENTAL: u32 = 2;

/// Published inventory required to restore a snapshot.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotManifest {
    /// Storage format version. Older manifests may omit this field.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub format_version: u32,
    /// Snapshot name within the configured store.
    pub snapshot: String,
    /// UTC timestamp recorded for this snapshot.
    pub timestamp: DateTime<Utc>,
    /// Physical indexes included in this backup.
    pub indexes: Vec<ManifestIndex>,
}

/// Metadata and file inventory for one backed-up index.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestIndex {
    /// Physical index name.
    pub name: String,
    /// Persistent index identifier at backup time.
    pub uuid: String,
    /// Live document count when the index was copied.
    pub document_count: u64,
    /// Field definitions, when included in the manifest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mappings: Option<Value>,
    /// Individual files tracked by incremental snapshots.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<SnapshotFile>,
    /// Bytes newly written for this index.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub bytes_uploaded: u64,
    /// Bytes supplied by existing stored objects.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub bytes_reused: u64,
}

/// One file required to reconstruct an index directory.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotFile {
    /// Path relative to the index directory.
    pub rel_path: String,
    /// Location of the stored object within the backup store.
    pub object_path: String,
    /// Expected file length in bytes.
    pub size: u64,
    /// SHA-256 digest used to verify restored contents.
    pub checksum_sha256: String,
    /// Whether multiple snapshots can reference the same stored object.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub shared: bool,
}

fn is_zero_u32(v: &u32) -> bool {
    *v == 0
}

fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}

/// Check a snapshot name before using it in storage paths.
///
/// # Errors
///
/// Rejects empty or reserved names, surrounding whitespace, path separators and null bytes.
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

pub(super) fn read_manifest(
    store: &BackupStore,
    layout: &StoreLayout,
    name: &str,
) -> Result<SnapshotManifest> {
    let bytes = store.read_bytes(&layout.manifest_path(name), MAX_MANIFEST_BYTES)?;
    let manifest = serde_json::from_slice(&bytes)
        .map_err(|e| AppError::Internal(format!("parse snapshot '{name}' manifest: {e}")))?;
    validate_manifest(layout, name, &manifest)?;
    Ok(manifest)
}

pub(super) fn validate_rel_path(rel: &str) -> Result<()> {
    if rel.is_empty()
        || rel == "."
        || rel.starts_with('/')
        || rel.contains('\\')
        || rel.contains('\0')
        || rel
            .split('/')
            .any(|p| p == ".." || p == "." || p.is_empty())
    {
        return Err(AppError::Internal(format!("invalid relative path '{rel}'")));
    }
    Ok(())
}

fn validate_manifest(layout: &StoreLayout, name: &str, manifest: &SnapshotManifest) -> Result<()> {
    if manifest.snapshot != name || manifest.indexes.is_empty() {
        return Err(AppError::Internal(
            "invalid or empty snapshot manifest".into(),
        ));
    }
    let mut seen_idx = HashSet::new();
    for item in &manifest.indexes {
        if !seen_idx.insert(item.name.as_str()) || item.name.is_empty() || item.files.is_empty() {
            return Err(AppError::Internal(format!(
                "invalid manifest index entry '{}'",
                item.name
            )));
        }
        let mut seen_rel = HashSet::new();
        for f in &item.files {
            if !seen_rel.insert(f.rel_path.as_str()) {
                return Err(AppError::Internal(format!(
                    "duplicate manifest file '{}'",
                    f.rel_path
                )));
            }
            validate_rel_path(&f.rel_path)?;
            if f.checksum_sha256.len() != 64
                || !f.checksum_sha256.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return Err(AppError::Internal(format!(
                    "invalid manifest checksum for '{}'",
                    f.rel_path
                )));
            }
            if f.shared {
                let suffix = f
                    .object_path
                    .strip_prefix(&layout.blobs_prefix())
                    .ok_or_else(|| {
                        AppError::Internal(format!("invalid shared blob path '{}'", f.object_path))
                    })?;
                validate_rel_path(suffix)?;
            } else if f.object_path != layout.snapshot_file_path(name, &item.name, &f.rel_path) {
                return Err(AppError::Internal(format!(
                    "invalid snapshot file path '{}'",
                    f.object_path
                )));
            }
        }
    }
    Ok(())
}
