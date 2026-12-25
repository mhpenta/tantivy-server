use std::fs;
use std::io::{BufRead, BufReader, Read};
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use super::{command::run, read_bounded, ObjectInfo};
use crate::error::{AppError, Result};

#[derive(Debug, Clone)]
pub(in crate::backup) struct GcsStore {
    pub(super) bucket: String,
    pub(super) timeout: Duration,
}

impl GcsStore {
    fn uri(&self, key: &str) -> String {
        format!("gs://{}/{}", self.bucket, key.trim_start_matches('/'))
    }

    fn object_size(&self, key: &str) -> Result<u64> {
        let out = run(
            Command::new("gcloud").args([
                "storage",
                "objects",
                "describe",
                &self.uri(key),
                "--raw",
                "--format=value(size)",
            ]),
            self.timeout,
        )?;
        let file = out.object("gcloud storage objects describe", key)?;
        std::io::read_to_string(file.take(64))?
            .trim()
            .parse()
            .map_err(|_| AppError::Internal(format!("invalid size for GCS object '{key}'")))
    }

    pub(super) fn exists(&self, key: &str) -> Result<bool> {
        match self.object_size(key) {
            Ok(_) => Ok(true),
            Err(AppError::NotFound(_)) => Ok(false),
            Err(err) => Err(err),
        }
    }

    pub(super) fn put_file_if_absent(
        &self,
        key: &str,
        src: &Path,
        content_type: &str,
    ) -> Result<()> {
        let mut cmd = Command::new("gcloud");
        cmd.args([
            "storage",
            "cp",
            "--if-generation-match=0",
            &format!("--content-type={content_type}"),
        ])
        .arg(src)
        .arg(self.uri(key));
        run(&mut cmd, self.timeout)?.created("gcloud storage cp", key)
    }

    pub(super) fn read_bytes(&self, key: &str, max_bytes: usize) -> Result<Vec<u8>> {
        // gcloud treats a range ending past EOF as an incomplete transfer.
        // Check the size first and request exactly that many bytes.
        let size = self.object_size(key)?;
        super::check_size(key, size, max_bytes)?;
        if size == 0 {
            return Ok(Vec::new());
        }
        let file = run(
            Command::new("gcloud").args([
                "storage",
                "cat",
                &format!("--range=0-{}", size - 1),
                &self.uri(key),
            ]),
            self.timeout,
        )?
        .object("gcloud storage cat", key)?;
        read_bounded(file, key, max_bytes)
    }

    pub(super) fn copy_to_file(&self, key: &str, dst: &Path) -> Result<()> {
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent)?;
        }
        run(
            Command::new("gcloud")
                .args(["storage", "cp", &self.uri(key)])
                .arg(dst),
            self.timeout,
        )?
        .object("gcloud storage cp", key)?;
        Ok(())
    }

    pub(super) fn list(&self, prefix: &str) -> Result<Vec<ObjectInfo>> {
        let pattern = format!("{}**", self.uri(prefix));
        let out = run(
            Command::new("gcloud").args(["storage", "ls", "-l", &pattern]),
            self.timeout,
        )?;
        if !out.status.success() && out.stderr.contains("matched no objects") {
            return Ok(Vec::new());
        }
        let file = out.checked("gcloud storage ls")?;
        parse_listing(BufReader::new(file), &self.uri(""), prefix)
    }

    pub(super) fn delete(&self, key: &str) -> Result<()> {
        let out = run(
            Command::new("gcloud").args(["storage", "rm", &self.uri(key)]),
            self.timeout,
        )?;
        if out.missing() {
            return Ok(());
        }
        out.checked("gcloud storage rm").map(drop)
    }
}

fn parse_listing(input: impl BufRead, bucket: &str, prefix: &str) -> Result<Vec<ObjectInfo>> {
    let mut objects = Vec::new();
    for line in input.lines() {
        let line = line?;
        let line = line.trim_start();
        if line.is_empty()
            || line.starts_with("TOTAL:")
            || (line.starts_with(bucket) && line.ends_with('/'))
        {
            continue;
        }
        // Only the size and timestamp are whitespace delimited. Preserve
        // all whitespace in the object key, including repeated spaces.
        let invalid = || AppError::Internal("invalid gcloud storage ls record".into());
        let (size, rest) = line.split_once(char::is_whitespace).ok_or_else(invalid)?;
        let (time, url) = rest
            .trim_start()
            .split_once(char::is_whitespace)
            .ok_or_else(invalid)?;
        let key = url
            .trim_start()
            .strip_prefix(bucket)
            .filter(|k| k.starts_with(prefix))
            .ok_or_else(invalid)?;
        if !key.ends_with('/') {
            objects.push(ObjectInfo {
                key: key.to_owned(),
                size: size.parse().map_err(|_| invalid())?,
                updated: time.parse().map_err(|_| invalid())?,
            });
        }
    }
    Ok(objects)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listing_preserves_object_names_and_rejects_partial_records() -> Result<()> {
        let line = "    123  2026-01-03T00:00:00Z   gs://test/a b/daily  1/manifest.json\nTOTAL: 1 objects, 123 bytes\n";
        let objects = parse_listing(line.as_bytes(), "gs://test/", "a b/")?;
        assert_eq!(objects.len(), 1);
        assert_eq!(objects[0].key, "a b/daily  1/manifest.json");
        assert_eq!(objects[0].size, 123);
        assert!(parse_listing(format!("{line}bad record").as_bytes(), "gs://test/", "").is_err());
        assert!(parse_listing(line.as_bytes(), "gs://test/", "another/").is_err());
        Ok(())
    }
}
