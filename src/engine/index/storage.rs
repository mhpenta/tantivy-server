//! Persist index metadata, copy committed files and report disk usage.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tantivy::Searcher;

use crate::engine::schema::IndexSchemaSpec;
use crate::error::{AppError, Result};

pub(in crate::engine) const META_FILE_NAME: &str = "tantivy_server_meta.json";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(in crate::engine) struct IndexMetadata {
    pub format_version: u32,
    pub name: String,
    pub uuid: String,
    pub created_at: DateTime<Utc>,
    #[serde(default)]
    pub aliases: Vec<String>,
    #[serde(default)]
    pub settings: Value,
    #[serde(default)]
    pub mappings: Value,
    pub schema_spec: IndexSchemaSpec,
    #[serde(default)]
    pub closed: bool,
}

pub(in crate::engine) fn stage_metadata(
    dir: &Path,
    meta: &IndexMetadata,
) -> Result<tempfile::TempPath> {
    let tmp = dir.join(format!("{META_FILE_NAME}.tmp"));
    let bytes = serde_json::to_vec_pretty(meta).map_err(AppError::SerializeJson)?;
    fs::write(&tmp, bytes)?;
    Ok(tempfile::TempPath::try_from_path(tmp)?)
}

pub(in crate::engine) fn save_metadata(dir: &Path, meta: &IndexMetadata) -> Result<()> {
    let tmp = stage_metadata(dir, meta)?;
    fs::rename(tmp, dir.join(META_FILE_NAME))?;
    Ok(())
}

pub(in crate::engine) fn load_metadata(dir: &Path) -> Result<IndexMetadata> {
    let path = dir.join(META_FILE_NAME);
    let bytes =
        fs::read(&path).map_err(|e| AppError::Internal(format!("read {}: {e}", path.display())))?;
    let meta: IndexMetadata = serde_json::from_slice(&bytes)
        .map_err(|e| AppError::Internal(format!("parse {}: {e}", path.display())))?;
    Ok(meta)
}

pub(in crate::engine) fn copy_index_dir(src: &Path, dst: &Path) -> Result<()> {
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

#[derive(Debug, Clone, Default, Serialize)]
pub struct ComponentUsage {
    pub store_in_bytes: u64,
    pub postings_in_bytes: u64,
    pub positions_in_bytes: u64,
    pub termdict_in_bytes: u64,
    pub fast_fields_in_bytes: u64,
    pub fieldnorms_in_bytes: u64,
    pub deletes_in_bytes: u64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct FieldDiskUsage {
    pub total_in_bytes: u64,
    pub termdict_in_bytes: u64,
    pub postings_in_bytes: u64,
    pub positions_in_bytes: u64,
    pub fast_fields_in_bytes: u64,
    pub fieldnorms_in_bytes: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct IndexDiskUsage {
    pub store_size_in_bytes: u64,
    pub num_docs: u64,
    pub deleted_docs: u64,
    pub segments: usize,
    pub components: ComponentUsage,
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

pub(super) fn dir_size(path: &Path) -> u64 {
    let mut total = 0u64;
    if let Ok(entries) = fs::read_dir(path) {
        for entry in entries.flatten() {
            // Reuse the size lookup for the file type. Only directories
            // and symlinks need a path or a second filesystem call.
            let Ok(meta) = entry.metadata() else { continue };
            if meta.is_dir() || (meta.is_symlink() && entry.path().is_dir()) {
                total += dir_size(&entry.path());
            } else {
                total += meta.len();
            }
        }
    }
    total
}
