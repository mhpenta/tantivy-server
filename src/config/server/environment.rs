use std::ffi::OsString;
use std::path::PathBuf;

use super::{default_cache_dir, default_reload_secs, temp_dir_path, Config, TlsConfig};
use crate::error::{AppError, Result};

// An absent override keeps the configured value. Invalid text must fail
// startup without including its contents in the error (it may be a key).
fn env_text(get: &impl Fn(&str) -> Option<OsString>, name: &str) -> Result<Option<String>> {
    get(name)
        .map(|v| {
            v.into_string()
                .map_err(|_| AppError::Invalid(format!("invalid {name}: expected Unicode text")))
        })
        .transpose()
}

impl TlsConfig {
    // Apply environment values before validation so a deployment can supply
    // just the mode in YAML. Never carry settings across a mode change.
    pub(super) fn apply_env(&mut self, get: impl Fn(&str) -> Option<OsString>) -> Result<()> {
        let text = |name: &str| env_text(&get, name);
        if let Some(mode) = text("TANTIVY_SERVER_TLS_MODE")? {
            match mode.as_str() {
                "off" => *self = Self::Off,
                "manual" => {
                    if !matches!(self, Self::Manual { .. }) {
                        *self = Self::Manual {
                            cert_path: PathBuf::new(),
                            key_path: PathBuf::new(),
                            reload_interval_secs: default_reload_secs(),
                        };
                    }
                }
                "acme" => {
                    if !matches!(self, Self::Acme { .. }) {
                        *self = Self::Acme {
                            domain: String::new(),
                            email: None,
                            cache_dir: default_cache_dir(),
                            staging: false,
                        };
                    }
                }
                _ => {
                    return Err(AppError::Invalid(
                        "TANTIVY_SERVER_TLS_MODE must be off, manual or acme".into(),
                    ))
                }
            }
        }
        let cert = get("TANTIVY_SERVER_TLS_CERT_PATH");
        let key = get("TANTIVY_SERVER_TLS_KEY_PATH");
        let interval = text("TANTIVY_SERVER_TLS_RELOAD_INTERVAL_SECS")?;
        if let Self::Manual {
            cert_path,
            key_path,
            reload_interval_secs,
        } = self
        {
            if let Some(v) = cert {
                *cert_path = v.into();
            }
            if let Some(v) = key {
                *key_path = v.into();
            }
            if let Some(v) = interval {
                *reload_interval_secs = v.parse().map_err(|_| {
                    AppError::Invalid("invalid TANTIVY_SERVER_TLS_RELOAD_INTERVAL_SECS".into())
                })?;
            }
        } else if cert.is_some() || key.is_some() || interval.is_some() {
            return Err(AppError::Invalid(
                "TLS certificate, key and reload settings require manual mode".into(),
            ));
        }
        let host = text("TANTIVY_SERVER_TLS_DOMAIN")?;
        let contact = text("TANTIVY_SERVER_TLS_EMAIL")?;
        let cache = get("TANTIVY_SERVER_TLS_CACHE_DIR");
        let stage = text("TANTIVY_SERVER_TLS_STAGING")?;
        if let Self::Acme {
            domain,
            email,
            cache_dir,
            staging,
        } = self
        {
            if let Some(v) = host {
                *domain = v;
            }
            if let Some(v) = contact {
                *email = (!v.is_empty()).then_some(v);
            }
            if let Some(v) = cache {
                *cache_dir = v.into();
            }
            if let Some(v) = stage {
                *staging = parse_bool_env("TANTIVY_SERVER_TLS_STAGING", &v)?;
            }
        } else if host.is_some() || contact.is_some() || cache.is_some() || stage.is_some() {
            return Err(AppError::Invalid(
                "TLS domain, email, cache and staging settings require acme mode".into(),
            ));
        }
        Ok(())
    }
}

impl Config {
    pub(super) fn apply_env_overrides(
        &mut self,
        get: impl Fn(&str) -> Option<OsString>,
    ) -> Result<()> {
        self.tls.apply_env(&get)?;
        let text = |name: &str| env_text(&get, name);
        if let Some(v) = text("TANTIVY_SERVER_HOST")? {
            self.server.host = v;
        }
        if let Some(v) = text("TANTIVY_SERVER_PORT")? {
            self.server.port = v
                .parse()
                .map_err(|_| AppError::Invalid(format!("invalid TANTIVY_SERVER_PORT: {v}")))?;
        }
        if let Some(v) = text("TANTIVY_SERVER_REQUEST_TIMEOUT_SECS")? {
            self.server.request_timeout_secs = v.parse().map_err(|_| {
                AppError::Invalid(format!("invalid TANTIVY_SERVER_REQUEST_TIMEOUT_SECS: {v}"))
            })?;
        }
        if let Some(v) = text("TANTIVY_SERVER_REQUESTS_PER_SECOND")? {
            self.server.requests_per_second = v.parse().map_err(|_| {
                AppError::Invalid("invalid TANTIVY_SERVER_REQUESTS_PER_SECOND".into())
            })?;
        }
        if let Some(v) = text("TANTIVY_SERVER_MAX_CONCURRENT_REQUESTS")? {
            self.server.max_concurrent_requests = v.parse().map_err(|_| {
                AppError::Invalid("invalid TANTIVY_SERVER_MAX_CONCURRENT_REQUESTS".into())
            })?;
        }
        if let Some(v) = get("TANTIVY_SERVER_DATA_DIR") {
            self.data.dir = v.into();
        }
        if let Some(v) = get("TANTIVY_SERVER_DATA_REQUIRED_FILE") {
            self.data.required_file = (!v.is_empty()).then(|| v.into());
        }
        if let Some(v) = text("TANTIVY_SERVER_AUTH_ENABLED")? {
            self.auth.enabled = parse_bool_env("TANTIVY_SERVER_AUTH_ENABLED", &v)?;
        }
        for (name, keys) in [
            ("TANTIVY_SERVER_AUTH_API_KEYS", &mut self.auth.api_keys),
            (
                "TANTIVY_SERVER_AUTH_READ_ONLY_API_KEYS",
                &mut self.auth.read_only_api_keys,
            ),
        ] {
            let Some(v) = text(name)? else { continue };
            *keys = v
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
        }
        if let Some(v) = text("TANTIVY_SERVER_WRITER_HEAP_MB")? {
            self.writer.heap_mb = v.parse().map_err(|_| {
                AppError::Invalid(format!("invalid TANTIVY_SERVER_WRITER_HEAP_MB: {v}"))
            })?;
        }
        if let Some(v) = text("TANTIVY_SERVER_WRITER_NUM_THREADS")? {
            self.writer.num_threads = v.parse().map_err(|_| {
                AppError::Invalid(format!("invalid TANTIVY_SERVER_WRITER_NUM_THREADS: {v}"))
            })?;
        }
        if let Some(v) = text("TANTIVY_SERVER_WRITER_COMMIT_INTERVAL_MS")? {
            self.writer.commit_interval_ms = v.parse().map_err(|_| {
                AppError::Invalid(format!(
                    "invalid TANTIVY_SERVER_WRITER_COMMIT_INTERVAL_MS: {v}"
                ))
            })?;
        }
        if let Some(v) = text("TANTIVY_SERVER_LOGGING_LEVEL")? {
            self.logging.level = v;
        }
        if let Some(v) = text("TANTIVY_SERVER_LOGGING_FORMAT")? {
            self.logging.format = v.parse()?;
        }
        if let Some(v) = get("TANTIVY_SERVER_BACKUP_TEMP_DIR") {
            self.backup.temp_dir = temp_dir_path(&v);
        }
        if let Some(v) = text("TANTIVY_SERVER_BACKUP_STORE")? {
            self.backup.store = v;
        }
        if let Some(v) = text("TANTIVY_SERVER_BACKUP_ENDPOINT")? {
            self.backup.endpoint = v;
        }
        if let Some(v) = text("TANTIVY_SERVER_BACKUP_REGION")? {
            self.backup.region = v;
        }
        if let Some(v) = text("TANTIVY_SERVER_BACKUP_FORCE_PATH_STYLE")? {
            self.backup.force_path_style =
                parse_bool_env("TANTIVY_SERVER_BACKUP_FORCE_PATH_STYLE", &v)?;
        }
        if let Some(v) = text("TANTIVY_SERVER_BACKUP_COMMAND_TIMEOUT_SECS")? {
            self.backup.command_timeout_secs = v.parse().map_err(|_| {
                AppError::Invalid(format!(
                    "invalid TANTIVY_SERVER_BACKUP_COMMAND_TIMEOUT_SECS: {v}"
                ))
            })?;
        }
        if let Some(v) = text("TANTIVY_SERVER_BACKUP_GCS_BUCKET")? {
            self.backup.gcs_bucket = v;
        }
        if let Some(v) = text("TANTIVY_SERVER_BACKUP_GCS_PREFIX")? {
            self.backup.gcs_prefix = v;
        }
        if let Some(v) = text("TANTIVY_SERVER_BACKUP_SCHEDULE")? {
            self.backup.schedule = v;
        }
        if let Some(v) = text("TANTIVY_SERVER_BACKUP_RETENTION_COUNT")? {
            self.backup.retention_count = v.parse().map_err(|_| {
                AppError::Invalid(format!(
                    "invalid TANTIVY_SERVER_BACKUP_RETENTION_COUNT: {v}"
                ))
            })?;
        }
        Ok(())
    }
}

fn parse_bool_env(name: &str, v: &str) -> Result<bool> {
    match v.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" => Ok(true),
        "false" | "0" | "no" => Ok(false),
        _ => Err(AppError::Invalid(format!("invalid {name}: {v}"))),
    }
}
