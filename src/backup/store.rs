use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::config::BackupConfig;
use crate::error::{AppError, Result};

#[derive(Debug, Clone)]
pub(super) struct ObjectInfo {
    pub key: String,
    pub size: u64,
    pub updated: DateTime<Utc>,
}

/// Canonical forward-slash key layout for snapshot format v2 object stores.
#[derive(Debug, Clone)]
pub(super) struct StoreLayout {
    prefix: String,
}

impl StoreLayout {
    pub fn new(prefix: &str) -> Self {
        Self {
            prefix: normalize_prefix(prefix),
        }
    }

    pub fn root_prefix(&self) -> String {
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

    pub fn snapshot_prefix(&self, snapshot_name: &str) -> String {
        format!("{}/", self.join(&[snapshot_name]))
    }

    pub fn manifest_path(&self, snapshot_name: &str) -> String {
        self.join(&[snapshot_name, "manifest.json"])
    }

    pub fn snapshot_file_path(
        &self,
        snapshot_name: &str,
        index_name: &str,
        rel_path: &str,
    ) -> String {
        self.join(&[snapshot_name, index_name, rel_path])
    }

    pub fn blobs_prefix(&self) -> String {
        format!("{}/", self.join(&["blobs"]))
    }

    pub fn blob_path(&self, index_name: &str, generation: &str, filename: &str) -> String {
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
    pub fn open(cfg: &BackupConfig) -> Result<Option<(Self, StoreLayout)>> {
        let raw = cfg.store.trim();
        if raw.is_empty() {
            let bucket = cfg.gcs_bucket.trim();
            if bucket.is_empty() {
                return Ok(None);
            }
            return Ok(Some((
                BackupStore::Gcs(GcsStore {
                    bucket: bucket.to_string(),
                }),
                StoreLayout::new(&cfg.gcs_prefix),
            )));
        }

        if !raw.contains("://") {
            let local = LocalStore::open(PathBuf::from(raw))?;
            return Ok(Some((BackupStore::Local(local), StoreLayout::new(""))));
        }

        let (scheme, rest) = raw.split_once("://").unwrap();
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
                    BackupStore::Gcs(GcsStore { bucket }),
                    StoreLayout::new(&prefix),
                )))
            }
            "s3" => {
                let (bucket, prefix) = split_bucket_prefix(rest, raw)?;
                Ok(Some((
                    BackupStore::S3(S3Store {
                        bucket,
                        endpoint: cfg.endpoint.trim().to_string(),
                        region: cfg.region.trim().to_string(),
                    }),
                    StoreLayout::new(&prefix),
                )))
            }
            other => Err(AppError::Invalid(format!(
                "unsupported backup.store scheme '{other}' (expected file, local, gs, gcs, or s3)"
            ))),
        }
    }

    pub fn put_bytes_if_absent(&self, key: &str, data: &[u8], content_type: &str) -> Result<()> {
        match self {
            BackupStore::Local(s) => s.put_bytes_if_absent(key, data),
            BackupStore::Gcs(s) => s.put_bytes_if_absent(key, data, content_type),
            BackupStore::S3(s) => s.put_bytes_if_absent(key, data, content_type),
        }
    }

    pub fn put_file_if_absent(&self, key: &str, src: &Path, content_type: &str) -> Result<()> {
        match self {
            BackupStore::Local(s) => s.put_file_if_absent(key, src),
            BackupStore::Gcs(s) => s.put_file_if_absent(key, src, content_type),
            BackupStore::S3(s) => s.put_file_if_absent(key, src, content_type),
        }
    }

    pub fn read_bytes(&self, key: &str, max_bytes: usize) -> Result<Vec<u8>> {
        match self {
            BackupStore::Local(s) => s.read_bytes(key, max_bytes),
            BackupStore::Gcs(s) => s.read_bytes(key, max_bytes),
            BackupStore::S3(s) => s.read_bytes(key, max_bytes),
        }
    }

    pub fn copy_to_file(&self, key: &str, dst: &Path) -> Result<()> {
        match self {
            BackupStore::Local(s) => s.copy_to_file(key, dst),
            BackupStore::Gcs(s) => s.copy_to_file(key, dst),
            BackupStore::S3(s) => s.copy_to_file(key, dst),
        }
    }

    pub fn list(&self, prefix: &str) -> Result<Vec<ObjectInfo>> {
        let mut objs = match self {
            BackupStore::Local(s) => s.list(prefix)?,
            BackupStore::Gcs(s) => s.list(prefix)?,
            BackupStore::S3(s) => s.list(prefix)?,
        };
        objs.sort_by(|a, b| b.updated.cmp(&a.updated).then_with(|| b.key.cmp(&a.key)));
        Ok(objs)
    }

    pub fn delete(&self, key: &str) -> Result<()> {
        match self {
            BackupStore::Local(s) => s.delete(key),
            BackupStore::Gcs(s) => s.delete(key),
            BackupStore::S3(s) => s.delete(key),
        }
    }

    pub fn delete_prefix(&self, prefix: &str) -> Result<()> {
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

    fn put_bytes_if_absent(&self, key: &str, data: &[u8]) -> Result<()> {
        let target = self.key_path(key)?;
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        let tmp = target.with_extension(format!("tmp-{}", Uuid::new_v4()));
        fs::write(&tmp, data)?;
        let res = fs::hard_link(&tmp, &target);
        let _ = fs::remove_file(&tmp);
        match res {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                Err(AppError::Conflict(format!("object '{key}' already exists")))
            }
            Err(e) => Err(AppError::from(e)),
        }
    }

    fn put_file_if_absent(&self, key: &str, src: &Path) -> Result<()> {
        let target = self.key_path(key)?;
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        let tmp = target.with_extension(format!("tmp-{}", Uuid::new_v4()));
        fs::copy(src, &tmp)?;
        let res = fs::hard_link(&tmp, &target);
        let _ = fs::remove_file(&tmp);
        match res {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                Err(AppError::Conflict(format!("object '{key}' already exists")))
            }
            Err(e) => Err(AppError::from(e)),
        }
    }

    fn read_bytes(&self, key: &str, max_bytes: usize) -> Result<Vec<u8>> {
        let target = self.key_path(key)?;
        let meta = match fs::metadata(&target) {
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(AppError::NotFound(format!("object '{key}' not found")));
            }
            Err(e) => return Err(AppError::from(e)),
        };
        if max_bytes > 0 && meta.len() as usize > max_bytes {
            return Err(AppError::Invalid(format!(
                "object '{key}' exceeds maximum size ({max_bytes} bytes)"
            )));
        }
        Ok(fs::read(&target)?)
    }

    fn copy_to_file(&self, key: &str, dst: &Path) -> Result<()> {
        let target = self.key_path(key)?;
        if !target.exists() {
            return Err(AppError::NotFound(format!("object '{key}' not found")));
        }
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::copy(&target, dst)?;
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
            let rel = p
                .strip_prefix(root)
                .map_err(|e| AppError::Internal(e.to_string()))?;
            let key = rel.to_string_lossy().replace('\\', "/");
            if key.starts_with(prefix) && !key.contains(".tmp-") {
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

// --- Google Cloud Storage Store (via `gcloud storage`, preserving GCE ADC / Workload Identity) ---

#[derive(Debug, Clone)]
pub(super) struct GcsStore {
    bucket: String,
}

impl GcsStore {
    fn uri(&self, key: &str) -> String {
        format!("gs://{}/{}", self.bucket, key.trim_start_matches('/'))
    }

    fn put_bytes_if_absent(&self, key: &str, data: &[u8], content_type: &str) -> Result<()> {
        let tmp = std::env::temp_dir().join(format!("tantivy-gcs-put-{}", Uuid::new_v4()));
        fs::write(&tmp, data)?;
        let res = self.put_file_if_absent(key, &tmp, content_type);
        let _ = fs::remove_file(&tmp);
        res
    }

    fn put_file_if_absent(&self, key: &str, src: &Path, content_type: &str) -> Result<()> {
        let mut cmd = Command::new("gcloud");
        cmd.args([
            "storage",
            "cp",
            "--if-generation-match=0",
            &format!("--content-type={content_type}"),
        ])
        .arg(src)
        .arg(self.uri(key));
        let out = cmd
            .output()
            .map_err(|e| AppError::Internal(format!("gcloud storage cp failed to spawn: {e}")))?;
        if out.status.success() {
            return Ok(());
        }
        let stderr = String::from_utf8_lossy(&out.stderr);
        if stderr.contains("PreconditionFailed") || stderr.contains("412") {
            return Err(AppError::Conflict(format!("object '{key}' already exists")));
        }
        Err(AppError::Internal(format!(
            "gcloud storage cp failed: {}",
            stderr.trim()
        )))
    }

    fn read_bytes(&self, key: &str, max_bytes: usize) -> Result<Vec<u8>> {
        let out = Command::new("gcloud")
            .args(["storage", "cat", &self.uri(key)])
            .output()
            .map_err(|e| AppError::Internal(format!("gcloud storage cat failed: {e}")))?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            if stderr.contains("matched no objects")
                || stderr.contains("404")
                || stderr.contains("NotFound")
            {
                return Err(AppError::NotFound(format!("object '{key}' not found")));
            }
            return Err(AppError::Internal(format!(
                "gcloud storage cat failed: {}",
                stderr.trim()
            )));
        }
        if max_bytes > 0 && out.stdout.len() > max_bytes {
            return Err(AppError::Invalid(format!(
                "object '{key}' exceeds maximum size ({max_bytes} bytes)"
            )));
        }
        Ok(out.stdout)
    }

    fn copy_to_file(&self, key: &str, dst: &Path) -> Result<()> {
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent)?;
        }
        let out = Command::new("gcloud")
            .args(["storage", "cp", &self.uri(key)])
            .arg(dst)
            .output()
            .map_err(|e| AppError::Internal(format!("gcloud storage cp failed: {e}")))?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            if stderr.contains("matched no objects") || stderr.contains("404") {
                return Err(AppError::NotFound(format!("object '{key}' not found")));
            }
            return Err(AppError::Internal(format!(
                "gcloud storage cp failed: {}",
                stderr.trim()
            )));
        }
        Ok(())
    }

    fn list(&self, prefix: &str) -> Result<Vec<ObjectInfo>> {
        let pattern = if prefix.is_empty() {
            format!("gs://{}/**", self.bucket)
        } else {
            format!("gs://{}/{}**", self.bucket, prefix.trim_start_matches('/'))
        };
        let out = Command::new("gcloud")
            .args(["storage", "ls", "-l", &pattern])
            .output()
            .map_err(|e| AppError::Internal(format!("gcloud storage ls failed: {e}")))?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            if stderr.contains("matched no objects")
                || stderr.contains("One or more URLs matched no objects")
            {
                return Ok(Vec::new());
            }
            return Err(AppError::Internal(format!(
                "gcloud storage ls failed: {}",
                stderr.trim()
            )));
        }
        let bucket_prefix = format!("gs://{}/", self.bucket);
        let stdout = String::from_utf8_lossy(&out.stdout);
        let mut objects = Vec::new();
        for line in stdout.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with("TOTAL:") {
                continue;
            }
            let parts: Vec<&str> = trimmed.split_whitespace().collect();
            if parts.len() < 3 {
                continue;
            }
            let Ok(size) = parts[0].parse::<u64>() else {
                continue;
            };
            let updated = DateTime::parse_from_rfc3339(parts[1])
                .map(|d| d.with_timezone(&Utc))
                .unwrap_or_else(|_| Utc::now());
            if let Some(key) = parts[2].strip_prefix(&bucket_prefix) {
                if !key.ends_with('/') {
                    objects.push(ObjectInfo {
                        key: key.to_string(),
                        size,
                        updated,
                    });
                }
            }
        }
        Ok(objects)
    }

    fn delete(&self, key: &str) -> Result<()> {
        let out = Command::new("gcloud")
            .args(["storage", "rm", &self.uri(key)])
            .output()
            .map_err(|e| AppError::Internal(format!("gcloud storage rm failed: {e}")))?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            if stderr.contains("matched no objects") || stderr.contains("404") {
                return Ok(());
            }
            return Err(AppError::Internal(format!(
                "gcloud storage rm failed: {}",
                stderr.trim()
            )));
        }
        Ok(())
    }
}

// --- S3-compatible Store (via `aws s3api`) ---

#[derive(Debug, Clone)]
pub(super) struct S3Store {
    bucket: String,
    endpoint: String,
    region: String,
}

impl S3Store {
    fn base_cmd(&self) -> Command {
        let mut cmd = Command::new("aws");
        cmd.arg("s3api");
        if !self.endpoint.is_empty() {
            cmd.args(["--endpoint-url", &self.endpoint]);
        }
        if !self.region.is_empty() {
            cmd.args(["--region", &self.region]);
        }
        cmd
    }

    fn put_bytes_if_absent(&self, key: &str, data: &[u8], content_type: &str) -> Result<()> {
        let tmp = std::env::temp_dir().join(format!("tantivy-s3-put-{}", Uuid::new_v4()));
        fs::write(&tmp, data)?;
        let res = self.put_file_if_absent(key, &tmp, content_type);
        let _ = fs::remove_file(&tmp);
        res
    }

    fn put_file_if_absent(&self, key: &str, src: &Path, content_type: &str) -> Result<()> {
        let mut cmd = self.base_cmd();
        cmd.args([
            "put-object",
            "--bucket",
            &self.bucket,
            "--key",
            key,
            "--content-type",
            content_type,
            "--if-none-match",
            "*",
            "--body",
        ])
        .arg(src);
        let out = cmd
            .output()
            .map_err(|e| AppError::Internal(format!("aws s3api put-object failed: {e}")))?;
        if out.status.success() {
            return Ok(());
        }
        let stderr = String::from_utf8_lossy(&out.stderr);
        if stderr.contains("PreconditionFailed") || stderr.contains("412") {
            return Err(AppError::Conflict(format!("object '{key}' already exists")));
        }
        Err(AppError::Internal(format!(
            "aws s3api put-object failed: {}",
            stderr.trim()
        )))
    }

    fn read_bytes(&self, key: &str, max_bytes: usize) -> Result<Vec<u8>> {
        let tmp = std::env::temp_dir().join(format!("tantivy-s3-get-{}", Uuid::new_v4()));
        let res = self.copy_to_file(key, &tmp);
        if let Err(e) = res {
            let _ = fs::remove_file(&tmp);
            return Err(e);
        }
        let bytes = fs::read(&tmp)?;
        let _ = fs::remove_file(&tmp);
        if max_bytes > 0 && bytes.len() > max_bytes {
            return Err(AppError::Invalid(format!(
                "object '{key}' exceeds maximum size ({max_bytes} bytes)"
            )));
        }
        Ok(bytes)
    }

    fn copy_to_file(&self, key: &str, dst: &Path) -> Result<()> {
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut cmd = self.base_cmd();
        cmd.args(["get-object", "--bucket", &self.bucket, "--key", key])
            .arg(dst);
        let out = cmd
            .output()
            .map_err(|e| AppError::Internal(format!("aws s3api get-object failed: {e}")))?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            if stderr.contains("NoSuchKey") || stderr.contains("404") {
                return Err(AppError::NotFound(format!("object '{key}' not found")));
            }
            return Err(AppError::Internal(format!(
                "aws s3api get-object failed: {}",
                stderr.trim()
            )));
        }
        Ok(())
    }

    fn list(&self, prefix: &str) -> Result<Vec<ObjectInfo>> {
        let mut cmd = self.base_cmd();
        cmd.args([
            "list-objects-v2",
            "--bucket",
            &self.bucket,
            "--prefix",
            prefix,
            "--output",
            "json",
        ]);
        let out = cmd
            .output()
            .map_err(|e| AppError::Internal(format!("aws s3api list-objects-v2 failed: {e}")))?;
        if !out.status.success() {
            return Err(AppError::Internal(format!(
                "aws s3api list-objects-v2 failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        let parsed: serde_json::Value = serde_json::from_slice(&out.stdout)?;
        let mut objects = Vec::new();
        if let Some(arr) = parsed.get("Contents").and_then(|v| v.as_array()) {
            for item in arr {
                let Some(key) = item.get("Key").and_then(|v| v.as_str()) else {
                    continue;
                };
                let size = item.get("Size").and_then(|v| v.as_u64()).unwrap_or(0);
                let updated = item
                    .get("LastModified")
                    .and_then(|v| v.as_str())
                    .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                    .map(|d| d.with_timezone(&Utc))
                    .unwrap_or_else(Utc::now);
                objects.push(ObjectInfo {
                    key: key.to_string(),
                    size,
                    updated,
                });
            }
        }
        Ok(objects)
    }

    fn delete(&self, key: &str) -> Result<()> {
        let mut cmd = self.base_cmd();
        cmd.args(["delete-object", "--bucket", &self.bucket, "--key", key]);
        let out = cmd
            .output()
            .map_err(|e| AppError::Internal(format!("aws s3api delete-object failed: {e}")))?;
        if !out.status.success() {
            return Err(AppError::Internal(format!(
                "aws s3api delete-object failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        Ok(())
    }
}
