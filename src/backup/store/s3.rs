use std::ffi::OsString;
use std::fs::{self, File};
use std::io::{self, BufReader};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;
use tempfile::TempDir;

use super::{command::run, read_bounded, ObjectInfo};
use crate::config::BackupConfig;
use crate::error::{AppError, Result};

#[derive(Debug, Clone)]
pub(in crate::backup) struct S3Store {
    bucket: String,
    endpoint: String,
    region: String,
    timeout: Duration,
    path_config: Option<Arc<PathStyleConfig>>,
}

impl S3Store {
    pub(super) fn new(bucket: String, cfg: &BackupConfig, timeout: Duration) -> Result<Self> {
        let path_config = cfg
            .force_path_style
            .then(|| path_style_config(timeout))
            .transpose()?
            .map(Arc::new);
        Ok(Self {
            bucket,
            endpoint: cfg.endpoint.trim().to_owned(),
            region: cfg.region.trim().to_owned(),
            timeout,
            path_config,
        })
    }

    fn base_cmd(&self) -> Command {
        let mut cmd = Command::new("aws");
        cmd.arg("s3api").env("AWS_PAGER", "");
        if let Some(config) = &self.path_config {
            config.apply(&mut cmd);
        }
        if !self.endpoint.is_empty() {
            cmd.args(["--endpoint-url", &self.endpoint]);
        }
        if !self.region.is_empty() {
            cmd.args(["--region", &self.region]);
        }
        cmd
    }

    fn object_cmd(&self, operation: &str, key: &str) -> Command {
        let mut cmd = self.base_cmd();
        cmd.args([operation, "--bucket", &self.bucket, "--key", key]);
        cmd
    }

    pub(super) fn exists(&self, key: &str) -> Result<bool> {
        let out = run(&mut self.object_cmd("head-object", key), self.timeout)?;
        if out.missing() {
            return Ok(false);
        }
        out.checked("aws s3api head-object")?;
        Ok(true)
    }

    pub(super) fn put_file_if_absent(
        &self,
        key: &str,
        src: &Path,
        content_type: &str,
    ) -> Result<()> {
        let mut cmd = self.object_cmd("put-object", key);
        cmd.args([
            "--content-type",
            content_type,
            "--if-none-match",
            "*",
            "--body",
        ])
        .arg(src);
        run(&mut cmd, self.timeout)?.created("aws s3api put-object", key)
    }

    pub(super) fn read_bytes(&self, key: &str, max_bytes: usize) -> Result<Vec<u8>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("object");
        let mut cmd = self.object_cmd("get-object", key);
        cmd.args(["--range", &format!("bytes=0-{max_bytes}")])
            .arg(&path);
        run(&mut cmd, self.timeout)?.object("aws s3api get-object", key)?;
        read_bounded(File::open(path)?, key, max_bytes)
    }

    pub(super) fn copy_to_file(&self, key: &str, dst: &Path) -> Result<()> {
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent)?;
        }
        run(self.object_cmd("get-object", key).arg(dst), self.timeout)?
            .object("aws s3api get-object", key)?;
        Ok(())
    }

    pub(super) fn list(&self, prefix: &str) -> Result<Vec<ObjectInfo>> {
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
        let file = run(&mut cmd, self.timeout)?.checked("aws s3api list-objects-v2")?;
        #[derive(Deserialize)]
        struct Listing {
            #[serde(default, rename = "Contents")]
            contents: Vec<ObjectInfo>,
        }
        let listing: Listing = serde_json::from_reader(BufReader::new(file))
            .map_err(|e| AppError::Internal(format!("parse S3 object listing: {e}")))?;
        if listing
            .contents
            .iter()
            .any(|item| !item.key.starts_with(prefix))
        {
            return Err(AppError::Internal(
                "S3 listing returned an unexpected key".into(),
            ));
        }
        Ok(listing.contents)
    }

    pub(super) fn delete(&self, key: &str) -> Result<()> {
        run(&mut self.object_cmd("delete-object", key), self.timeout)?
            .checked("aws s3api delete-object")
            .map(drop)
    }
}

fn nonempty_env(name: &str) -> Option<OsString> {
    std::env::var_os(name).filter(|v| !v.is_empty())
}

#[derive(Debug)]
struct PathStyleConfig {
    dir: TempDir,
    profile: Option<OsString>,
}

impl PathStyleConfig {
    fn apply(&self, cmd: &mut Command) {
        // Use the same profile for setup and every S3 request. An inherited
        // empty profile can otherwise mask the fallback in the CLI.
        cmd.env("AWS_CONFIG_FILE", self.dir.path().join("config"))
            .env_remove("AWS_DEFAULT_PROFILE")
            .env_remove("AWS_PROFILE");
        if let Some(profile) = &self.profile {
            cmd.env("AWS_PROFILE", profile);
        }
    }
}

// Let the CLI update its own nested profile syntax on a private copy.
// Preserve role chains, region defaults and SSO profiles without changing
// any user file or the server's process-wide environment.
fn path_style_config(timeout: Duration) -> Result<PathStyleConfig> {
    let mut builder = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(fs::Permissions::from_mode(0o700));
    }
    let dir = builder.tempdir()?;
    let config = dir.path().join("config");
    let source = nonempty_env("AWS_CONFIG_FILE")
        .map(PathBuf::from)
        .map(
            |path| match (path.strip_prefix("~"), std::env::home_dir()) {
                (Ok(rest), Some(home)) => home.join(rest),
                _ => path,
            },
        )
        .or_else(|| std::env::home_dir().map(|home| home.join(".aws/config")));
    if let Some(source) = source {
        match File::open(source) {
            Ok(mut file) => {
                io::copy(&mut file, &mut File::create(&config)?)?;
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    let config = PathStyleConfig {
        dir,
        profile: nonempty_env("AWS_PROFILE").or_else(|| nonempty_env("AWS_DEFAULT_PROFILE")),
    };
    let mut cmd = Command::new("aws");
    config.apply(&mut cmd);
    cmd.env("AWS_PAGER", "")
        .args(["configure", "set", "s3.addressing_style", "path"]);
    if let Some(profile) = &config.profile {
        cmd.arg("--profile").arg(profile);
    }
    run(&mut cmd, timeout)?.checked("aws configure set s3.addressing_style")?;
    Ok(config)
}
