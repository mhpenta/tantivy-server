//! Persist index metadata, copy committed files and report disk usage.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tantivy::Searcher;

use crate::error::{AppError, Result};
use crate::schema::IndexSchemaSpec;

pub(crate) const META_FILE_NAME: &str = "tantivy_server_meta.json";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct IndexMetadata {
    pub(crate) format_version: u32,
    pub(crate) name: String,
    pub(crate) uuid: String,
    pub(crate) created_at: DateTime<Utc>,
    #[serde(default)]
    pub(crate) aliases: Vec<String>,
    #[serde(default)]
    pub(crate) settings: Value,
    #[serde(default)]
    pub(crate) mappings: Value,
    pub(crate) schema_spec: IndexSchemaSpec,
    #[serde(default)]
    pub(crate) closed: bool,
}

pub(crate) fn stage_metadata(dir: &Path, meta: &IndexMetadata) -> Result<tempfile::TempPath> {
    let tmp = dir.join(format!("{META_FILE_NAME}.tmp"));
    let bytes = serde_json::to_vec_pretty(meta).map_err(AppError::SerializeJson)?;
    fs::write(&tmp, bytes)?;
    Ok(tempfile::TempPath::try_from_path(tmp)?)
}

pub(crate) fn save_metadata(dir: &Path, meta: &IndexMetadata) -> Result<()> {
    let tmp = stage_metadata(dir, meta)?;
    fs::rename(tmp, dir.join(META_FILE_NAME))?;
    Ok(())
}

pub(crate) fn load_metadata(dir: &Path) -> Result<IndexMetadata> {
    let path = dir.join(META_FILE_NAME);
    let bytes = fs::read(&path).map_err(|source| AppError::ReadMetadata {
        path: path.clone(),
        source,
    })?;
    serde_json::from_slice(&bytes).map_err(|source| AppError::ParseMetadata { path, source })
}

pub(crate) fn copy_index_dir(src: &Path, dst: &Path) -> Result<()> {
    fs::create_dir_all(dst)?;
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let fname = entry.file_name();
        let name_str = fname.to_string_lossy();
        // Skip Tantivy runtime lock files and transient temp files.
        if name_str.ends_with(".lock") || name_str.ends_with(".tmp") {
            continue;
        }
        let src_path = entry.path();
        let dst_path = dst.join(&fname);
        let ft = entry.file_type()?;
        if ft.is_dir() {
            copy_index_dir(&src_path, &dst_path)?;
        } else if ft.is_file() {
            fs::copy(&src_path, &dst_path)?;
        }
    }
    Ok(())
}

/// Space occupied by each component across the current segments.
#[derive(Debug, Clone, Default, Serialize)]
pub struct ComponentUsage {
    /// Stored documents in bytes.
    pub store_in_bytes: u64,
    /// Inverted posting lists in bytes.
    pub postings_in_bytes: u64,
    /// Term position data in bytes.
    pub positions_in_bytes: u64,
    /// Term dictionaries in bytes.
    pub termdict_in_bytes: u64,
    /// Columnar values in bytes.
    pub fast_fields_in_bytes: u64,
    /// Field length data used for scoring, in bytes.
    pub fieldnorms_in_bytes: u64,
    /// Deletion markers in bytes.
    pub deletes_in_bytes: u64,
}

/// Storage attributable to one field across all segments.
#[derive(Debug, Clone, Default, Serialize)]
pub struct FieldDiskUsage {
    /// Combined size of the measured field components.
    pub total_in_bytes: u64,
    /// Field term dictionary size.
    pub termdict_in_bytes: u64,
    /// Field posting list size.
    pub postings_in_bytes: u64,
    /// Field term position size.
    pub positions_in_bytes: u64,
    /// Field column size.
    pub fast_fields_in_bytes: u64,
    /// Field length data size.
    pub fieldnorms_in_bytes: u64,
}

/// Space usage measured from a single reader view.
#[derive(Debug, Clone, Serialize)]
pub struct IndexDiskUsage {
    /// Total segment storage reported by Tantivy.
    pub store_size_in_bytes: u64,
    /// Live documents in this view.
    pub num_docs: u64,
    /// Deleted documents still present in these segments.
    pub deleted_docs: u64,
    /// Number of segments inspected.
    pub segments: usize,
    /// Storage broken down by component.
    pub components: ComponentUsage,
    /// Per-field storage keyed by field name.
    pub fields: BTreeMap<String, FieldDiskUsage>,
}

pub(super) fn compute_disk_usage(searcher: &Searcher) -> Result<IndexDiskUsage> {
    let usage = searcher.space_usage()?;
    let mut components = ComponentUsage::default();
    let mut fields: BTreeMap<String, FieldDiskUsage> = BTreeMap::new();
    let deleted_docs: u64 = searcher
        .segment_readers()
        .iter()
        .map(|r| r.num_deleted_docs() as u64)
        .sum();

    for seg in usage.segments() {
        components.store_in_bytes += seg.store().total().get_bytes();
        components.postings_in_bytes += seg.postings().total().get_bytes();
        components.positions_in_bytes += seg.positions().total().get_bytes();
        components.termdict_in_bytes += seg.termdict().total().get_bytes();
        components.fast_fields_in_bytes += seg.fast_fields().total().get_bytes();
        components.fieldnorms_in_bytes += seg.fieldnorms().total().get_bytes();
        components.deletes_in_bytes += seg.deletes().get_bytes();

        for f in seg.termdict().fields() {
            let b = f.total().get_bytes();
            let entry = fields.entry(f.field_name().to_owned()).or_default();
            entry.termdict_in_bytes += b;
            entry.total_in_bytes += b;
        }
        for f in seg.postings().fields() {
            let b = f.total().get_bytes();
            let entry = fields.entry(f.field_name().to_owned()).or_default();
            entry.postings_in_bytes += b;
            entry.total_in_bytes += b;
        }
        for f in seg.positions().fields() {
            let b = f.total().get_bytes();
            let entry = fields.entry(f.field_name().to_owned()).or_default();
            entry.positions_in_bytes += b;
            entry.total_in_bytes += b;
        }
        for f in seg.fast_fields().fields() {
            let b = f.total().get_bytes();
            let entry = fields.entry(f.field_name().to_owned()).or_default();
            entry.fast_fields_in_bytes += b;
            entry.total_in_bytes += b;
        }
        for f in seg.fieldnorms().fields() {
            let b = f.total().get_bytes();
            let entry = fields.entry(f.field_name().to_owned()).or_default();
            entry.fieldnorms_in_bytes += b;
            entry.total_in_bytes += b;
        }
    }

    Ok(IndexDiskUsage {
        store_size_in_bytes: usage.total().get_bytes(),
        num_docs: searcher.num_docs(),
        deleted_docs,
        segments: usage.segments().len(),
        components,
        fields,
    })
}

// Match copy_index_dir: count regular files and never follow symlinks.
pub(super) fn dir_size(path: &Path) -> std::io::Result<u64> {
    let mut total = 0u64;
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        let meta = entry.metadata()?;
        if meta.is_dir() {
            total += dir_size(&entry.path())?;
        } else if meta.is_file() {
            total += meta.len();
        }
    }
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::error::Error;

    #[test]
    fn metadata_errors_preserve_path_and_cause() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(META_FILE_NAME);
        let missing = load_metadata(dir.path()).unwrap_err();
        assert!(matches!(&missing, AppError::ReadMetadata { path: p, .. } if p == &path));
        assert!(missing.source().unwrap().is::<std::io::Error>());
        #[cfg(feature = "es-compat")]
        assert!(missing.status_and_type().internal);

        fs::write(&path, b"{")?;
        let malformed = load_metadata(dir.path()).unwrap_err();
        assert!(matches!(&malformed, AppError::ParseMetadata { path: p, .. } if p == &path));
        assert!(malformed.source().unwrap().is::<serde_json::Error>());
        #[cfg(feature = "es-compat")]
        assert!(malformed.status_and_type().internal);
        Ok(())
    }
}
