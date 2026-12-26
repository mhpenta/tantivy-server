#[cfg(all(test, unix))]
mod cloud_tests;
mod command;
mod gcs;
mod s3;

use gcs::GcsStore;
use s3::S3Store;

use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use tempfile::NamedTempFile;

use crate::config::BackupConfig;
use crate::error::{AppError, Result};

const TEMP_FILE_PREFIX: &str = ".tmp-";

#[derive(Debug, Clone, serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(super) struct ObjectInfo {
    pub(super) key: String,
    pub(super) size: u64,
    #[serde(rename = "LastModified")]
    pub(super) updated: DateTime<Utc>,
}

/// Canonical forward-slash key layout for snapshot format v2 object stores.
#[derive(Debug, Clone)]
pub(super) struct StoreLayout {
    prefix: String,
}

impl StoreLayout {
    pub(super) fn new(prefix: &str) -> Self {
        Self {
            prefix: normalize_prefix(prefix),
        }
    }

    pub(super) fn root_prefix(&self) -> String {
        if self.prefix.is_empty() {
            String::new()
        } else {
            format!("{}/", self.prefix)
        }
    }

    fn join(&self, elems: &[&str]) -> String {
        let mut parts = Vec::with_capacity(elems.len() + 1);
        if !self.prefix.is_empty() {
            parts.push(self.prefix.as_str());
        }
        for e in elems {
            let trimmed = e.trim_matches('/');
            if !trimmed.is_empty() {
                parts.push(trimmed);
            }
        }
        parts.join("/")
    }

    pub(super) fn snapshot_prefix(&self, snapshot_name: &str) -> String {
        format!("{}/", self.join(&[snapshot_name]))
    }

    pub(super) fn manifest_path(&self, snapshot_name: &str) -> String {
        self.join(&[snapshot_name, "manifest.json"])
    }

    pub(super) fn snapshot_file_path(
        &self,
        snapshot_name: &str,
        index_name: &str,
        rel_path: &str,
    ) -> String {
        self.join(&[snapshot_name, index_name, rel_path])
    }

    pub(super) fn blobs_prefix(&self) -> String {
        format!("{}/", self.join(&["blobs"]))
    }

    pub(super) fn blob_path(&self, index_name: &str, generation: &str, filename: &str) -> String {
        let base = filename.rsplit('/').next().unwrap_or(filename);
        self.join(&["blobs", index_name, generation, base])
    }
}

fn normalize_prefix(p: &str) -> String {
    p.trim().trim_matches('/').to_string()
}

/// Pluggable object storage backend supporting local directories (`file://`, `local://`),
/// Google Cloud Storage (`gs://`, `gcs://`), and S3-compatible stores (`s3://`).
#[derive(Debug, Clone)]
pub(super) enum BackupStore {
    Local(LocalStore),
    Gcs(GcsStore),
    S3(S3Store),
}

impl BackupStore {
    pub(super) fn open(cfg: &BackupConfig) -> Result<Option<(Self, StoreLayout)>> {
        let timeout = cfg.command_timeout()?;
        let raw = cfg.store.trim();
        if raw.is_empty() {
            let bucket = cfg.gcs_bucket.trim();
            if bucket.is_empty() {
                return Ok(None);
            }
            return Ok(Some((
                BackupStore::Gcs(GcsStore {
                    bucket: bucket.to_string(),
                    timeout,
                }),
                StoreLayout::new(&cfg.gcs_prefix),
            )));
        }

        let Some((scheme, rest)) = raw.split_once("://") else {
            let local = LocalStore::open(PathBuf::from(raw))?;
            return Ok(Some((BackupStore::Local(local), StoreLayout::new(""))));
        };

        match scheme.to_ascii_lowercase().as_str() {
            "file" | "local" => {
                let path_str = if scheme.eq_ignore_ascii_case("file") {
                    rest.strip_prefix("localhost").unwrap_or(rest)
                } else {
                    rest
                };
                if path_str.trim().is_empty() {
                    return Err(AppError::Invalid(format!(
                        "backup.store '{raw}' requires a directory path"
                    )));
                }
                let local = LocalStore::open(PathBuf::from(path_str))?;
                Ok(Some((BackupStore::Local(local), StoreLayout::new(""))))
            }
            "gs" | "gcs" => {
                let (bucket, prefix) = split_bucket_prefix(rest, raw)?;
                Ok(Some((
                    BackupStore::Gcs(GcsStore { bucket, timeout }),
                    StoreLayout::new(&prefix),
                )))
            }
            "s3" => {
                let (bucket, prefix) = split_bucket_prefix(rest, raw)?;
                Ok(Some((
                    BackupStore::S3(S3Store::new(bucket, cfg, timeout)?),
                    StoreLayout::new(&prefix),
                )))
            }
            other => Err(AppError::Invalid(format!(
                "unsupported backup.store scheme '{other}' (expected file, local, gs, gcs, or s3)"
            ))),
        }
    }

    pub(super) fn put_bytes_if_absent(
        &self,
        key: &str,
        data: &[u8],
        content_type: &str,
    ) -> Result<()> {
        match self {
            Self::Local(s) => s.put_if_absent(key, |path| fs::write(path, data)),
            Self::Gcs(_) | Self::S3(_) => {
                let mut tmp = NamedTempFile::new()?;
                tmp.write_all(data)?;
                self.put_file_if_absent(key, tmp.path(), content_type)
            }
        }
    }

    pub(super) fn put_file_if_absent(
        &self,
        key: &str,
        src: &Path,
        content_type: &str,
    ) -> Result<()> {
        match self {
            BackupStore::Local(s) => s.put_if_absent(key, |path| fs::copy(src, path).map(|_| ())),
            BackupStore::Gcs(s) => s.put_file_if_absent(key, src, content_type),
            BackupStore::S3(s) => s.put_file_if_absent(key, src, content_type),
        }
    }

    pub(super) fn exists(&self, key: &str) -> Result<bool> {
        match self {
            Self::Local(s) => Ok(s.key_path(key)?.try_exists()?),
            Self::Gcs(s) => s.exists(key),
            Self::S3(s) => s.exists(key),
        }
    }

    pub(super) fn read_bytes(&self, key: &str, max_bytes: usize) -> Result<Vec<u8>> {
        match self {
            BackupStore::Local(s) => s.read_bytes(key, max_bytes),
            BackupStore::Gcs(s) => s.read_bytes(key, max_bytes),
            BackupStore::S3(s) => s.read_bytes(key, max_bytes),
        }
    }

    pub(super) fn copy_to_file(&self, key: &str, dst: &Path) -> Result<()> {
        match self {
            BackupStore::Local(s) => s.copy_to_file(key, dst),
            BackupStore::Gcs(s) => s.copy_to_file(key, dst),
            BackupStore::S3(s) => s.copy_to_file(key, dst),
        }
    }

    pub(super) fn list(&self, prefix: &str) -> Result<Vec<ObjectInfo>> {
        let mut objs = match self {
            BackupStore::Local(s) => s.list(prefix)?,
            BackupStore::Gcs(s) => s.list(prefix)?,
            BackupStore::S3(s) => s.list(prefix)?,
        };
        objs.sort_by(|a, b| b.updated.cmp(&a.updated).then_with(|| b.key.cmp(&a.key)));
        Ok(objs)
    }

    pub(super) fn delete(&self, key: &str) -> Result<()> {
        match self {
            BackupStore::Local(s) => s.delete(key),
            BackupStore::Gcs(s) => s.delete(key),
            BackupStore::S3(s) => s.delete(key),
        }
    }

    pub(super) fn delete_prefix(&self, prefix: &str) -> Result<()> {
        for obj in self.list(prefix)? {
            self.delete(&obj.key)?;
        }
        Ok(())
    }
}

fn split_bucket_prefix(rest: &str, raw: &str) -> Result<(String, String)> {
    let (bucket, prefix) = match rest.split_once('/') {
        Some((b, p)) => (b.trim(), p),
        None => (rest.trim(), ""),
    };
    if bucket.is_empty() {
        return Err(AppError::Invalid(format!(
            "backup.store '{raw}' requires a bucket name"
        )));
    }
    Ok((bucket.to_string(), normalize_prefix(prefix)))
}

// --- Local filesystem Store ---

#[derive(Debug, Clone)]
pub(super) struct LocalStore {
    root: PathBuf,
}

impl LocalStore {
    fn open(root: PathBuf) -> Result<Self> {
        fs::create_dir_all(&root)?;
        Ok(Self { root })
    }

    fn key_path(&self, key: &str) -> Result<PathBuf> {
        let clean = key.trim_start_matches('/');
        if clean.is_empty()
            || clean.contains('\\')
            || clean.contains('\0')
            || clean.split('/').any(|p| p == ".." || p == ".")
        {
            return Err(AppError::Invalid(format!("invalid object key '{key}'")));
        }
        Ok(self.root.join(clean))
    }

    fn put_if_absent(&self, key: &str, write: impl FnOnce(&Path) -> io::Result<()>) -> Result<()> {
        let target = self.key_path(key)?;
        let parent = target
            .parent()
            .ok_or_else(|| AppError::Invalid(format!("invalid object key '{key}'")))?;
        fs::create_dir_all(parent)?;
        // Stage on the target filesystem. Keep unfinished objects out of listings.
        let tmp = tempfile::Builder::new()
            .prefix(TEMP_FILE_PREFIX)
            .tempfile_in(parent)?
            .into_temp_path();
        write(&tmp)?;
        match fs::hard_link(&tmp, &target) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                Err(AppError::Conflict(format!("object '{key}' already exists")))
            }
            Err(e) => Err(e.into()),
        }
    }

    fn read_bytes(&self, key: &str, max_bytes: usize) -> Result<Vec<u8>> {
        let target = self.key_path(key)?;
        let file = File::open(target).map_err(|err| match err.kind() {
            io::ErrorKind::NotFound => AppError::NotFound(format!("object '{key}' not found")),
            _ => err.into(),
        })?;
        read_bounded(file, key, max_bytes)
    }

    fn copy_to_file(&self, key: &str, dst: &Path) -> Result<()> {
        let target = self.key_path(key)?;
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::copy(target, dst).map_err(|err| match err.kind() {
            io::ErrorKind::NotFound => AppError::NotFound(format!("object '{key}' not found")),
            _ => err.into(),
        })?;
        Ok(())
    }

    fn list(&self, prefix: &str) -> Result<Vec<ObjectInfo>> {
        let mut out = Vec::new();
        walk_local(&self.root, &self.root, prefix, &mut out)?;
        Ok(out)
    }

    fn delete(&self, key: &str) -> Result<()> {
        let target = self.key_path(key)?;
        match fs::remove_file(&target) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(AppError::from(e)),
        }
    }
}

fn walk_local(root: &Path, dir: &Path, prefix: &str, out: &mut Vec<ObjectInfo>) -> Result<()> {
    let entries = match fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(AppError::from(e)),
    };
    for entry in entries {
        let entry = entry?;
        let p = entry.path();
        let ft = entry.file_type()?;
        if ft.is_dir() {
            walk_local(root, &p, prefix, out)?;
        } else if ft.is_file() {
            // Snapshot and index directories may contain the staging prefix.
            if entry
                .file_name()
                .to_string_lossy()
                .starts_with(TEMP_FILE_PREFIX)
            {
                continue;
            }
            let rel = p
                .strip_prefix(root)
                .map_err(|e| AppError::Internal(e.to_string()))?;
            let key = rel.to_string_lossy().replace('\\', "/");
            if key.starts_with(prefix) {
                let meta = entry.metadata()?;
                let updated: DateTime<Utc> = meta
                    .modified()
                    .map(DateTime::<Utc>::from)
                    .unwrap_or_else(|_| Utc::now());
                out.push(ObjectInfo {
                    key,
                    size: meta.len(),
                    updated,
                });
            }
        }
    }
    Ok(())
}

fn check_size(key: &str, size: u64, max_bytes: usize) -> Result<()> {
    if size > max_bytes as u64 {
        return Err(AppError::Internal(format!(
            "object '{key}' exceeds maximum size ({max_bytes} bytes)"
        )));
    }
    Ok(())
}

// Enforce the limit again locally if the provider ignores the requested
// range or a file changes between the metadata check and the read.
fn read_bounded(file: File, key: &str, max_bytes: usize) -> Result<Vec<u8>> {
    check_size(key, file.metadata()?.len(), max_bytes)?;
    let mut bytes = Vec::new();
    file.take((max_bytes as u64).saturating_add(1))
        .read_to_end(&mut bytes)?;
    check_size(key, bytes.len() as u64, max_bytes)?;
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_copy_distinguishes_missing_objects_from_io_errors() -> Result<()> {
        let root = tempfile::tempdir()?;
        let store = LocalStore::open(root.path().to_owned())?;
        let dest = root.path().join("restored/file");
        assert!(matches!(
            store.copy_to_file("missing", &dest),
            Err(AppError::NotFound(_))
        ));
        fs::write(root.path().join("source"), b"content")?;
        store.copy_to_file("source", &dest)?;
        assert_eq!(fs::read(&dest)?, b"content");
        assert!(matches!(
            store.copy_to_file("source", &dest.join("child")),
            Err(AppError::Io(_))
        ));
        Ok(())
    }

    #[test]
    fn bounded_reads_accept_the_limit_and_reject_larger_files() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("manifest.json");
        fs::write(&path, b"1234")?;
        assert_eq!(read_bounded(File::open(&path)?, "manifest", 4)?, b"1234");
        File::options().write(true).open(&path)?.set_len(1 << 30)?;
        let error = read_bounded(File::open(&path)?, "manifest", 4).unwrap_err();
        assert!(error.to_string().contains("exceeds maximum size"));
        Ok(())
    }

    #[test]
    fn local_listing_skips_only_staged_files() -> Result<()> {
        let root = tempfile::tempdir()?;
        let store = LocalStore::open(root.path().to_owned())?;
        let key = ".tmp-daily/index.tmp-1/data.tmp-2";
        store.put_if_absent(key, |tmp| fs::write(tmp, "published"))?;
        store.put_if_absent("other/manifest.json", |tmp| {
            fs::write(tmp, "pending")?;
            let objects = store.list("").unwrap();
            assert_eq!(objects.len(), 1);
            assert_eq!(objects[0].key, key);
            Ok(())
        })?;
        Ok(())
    }

    #[test]
    fn local_upload_cleans_up_after_partial_writes_and_conflicts() -> Result<()> {
        let root = tempfile::tempdir()?;
        let store = LocalStore::open(root.path().to_owned())?;
        let key = "manifest.json";
        let failed = store.put_if_absent(key, |tmp| {
            fs::write(tmp, b"partial")?;
            Err(io::Error::other("interrupted upload"))
        });
        assert!(matches!(failed, Err(AppError::Io(_))));
        assert_eq!(fs::read_dir(root.path())?.count(), 0);

        store.put_if_absent(key, |tmp| fs::write(tmp, b"original"))?;
        let duplicate = store.put_if_absent(key, |tmp| fs::write(tmp, b"replacement"));
        assert!(matches!(duplicate, Err(AppError::Conflict(_))));
        assert_eq!(fs::read_dir(root.path())?.count(), 1);
        assert_eq!(store.read_bytes(key, 100)?, b"original");
        Ok(())
    }
}
