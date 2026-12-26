mod environment;
#[cfg(test)]
mod tests;

use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_saphyr::{Error as YamlError, MergeKeyPolicy};

use super::{DataConfig, WriterConfig};
use crate::error::{AppError, Result};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    pub server: ServerConfig,
    pub tls: TlsConfig,
    pub data: DataConfig,
    pub writer: WriterConfig,
    pub auth: AuthConfig,
    pub cors: CorsConfig,
    pub backup: BackupConfig,
    pub logging: LoggingConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    pub host: String,
    pub port: u16,
    pub request_timeout_secs: u64,
    pub max_request_body_mb: usize,
    /// Global token bucket, with one second of burst capacity. Zero disables it.
    pub requests_per_second: u32,
    /// Maximum simultaneous HTTP handlers. Zero disables the cap.
    pub max_concurrent_requests: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 9200,
            request_timeout_secs: 30,
            max_request_body_mb: 100,
            requests_per_second: 0,
            max_concurrent_requests: 0,
        }
    }
}

/// The binary serves exactly one protocol on the configured TCP listener.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "lowercase", deny_unknown_fields)]
pub enum TlsConfig {
    #[default]
    Off,
    Manual {
        #[serde(default)]
        cert_path: PathBuf,
        #[serde(default)]
        key_path: PathBuf,
        #[serde(default = "default_reload_secs")]
        reload_interval_secs: u64,
    },
    Acme {
        #[serde(default)]
        domain: String,
        #[serde(default)]
        email: Option<String>,
        #[serde(default = "default_cache_dir")]
        cache_dir: PathBuf,
        #[serde(default)]
        staging: bool,
    },
}

fn default_reload_secs() -> u64 {
    30
}

fn default_cache_dir() -> PathBuf {
    PathBuf::from("./data/acme")
}

impl TlsConfig {
    fn validate(&self) -> Result<()> {
        let empty = |path: &Path| path.to_string_lossy().trim().is_empty();
        match self {
            Self::Off => {}
            Self::Manual {
                cert_path,
                key_path,
                reload_interval_secs,
            } => {
                if empty(cert_path) || empty(key_path) || *reload_interval_secs == 0 {
                    return Err(AppError::Invalid(
                        "manual TLS requires cert_path, key_path and a positive reload_interval_secs".into(),
                    ));
                }
            }
            Self::Acme {
                domain,
                email,
                cache_dir,
                ..
            } => {
                if !domain.contains('.')
                    || domain.ends_with('.')
                    || domain.contains('_')
                    || tokio_rustls::rustls::pki_types::DnsName::try_from(domain.as_str()).is_err()
                {
                    return Err(AppError::Invalid(
                        "tls.domain must be one DNS hostname".into(),
                    ));
                }
                if empty(cache_dir) {
                    return Err(AppError::Invalid("tls.cache_dir must not be empty".into()));
                }
                if email.as_deref().is_some_and(|e| {
                    e.contains([':', ' ']) || e.contains(char::is_control)
                        || !matches!(e.split_once('@'), Some((name, host)) if !name.is_empty() && !host.is_empty() && !host.contains('@'))
                }) {
                    return Err(AppError::Invalid("tls.email must be a plain email address".into()));
                }
            }
        }
        Ok(())
    }
}

impl ServerConfig {
    pub fn request_timeout(&self) -> Duration {
        Duration::from_secs(self.request_timeout_secs)
    }

    pub fn max_request_body_bytes(&self) -> usize {
        self.max_request_body_mb.saturating_mul(1024 * 1024)
    }
}

#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct AuthConfig {
    pub enabled: bool,
    /// Existing API keys retain administrative access.
    #[serde(alias = "admin_api_keys", deserialize_with = "deserialize_access_list")]
    pub api_keys: Vec<String>,
    #[serde(deserialize_with = "deserialize_access_list")]
    pub read_only_api_keys: Vec<String>,
}

impl std::fmt::Debug for AuthConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthConfig")
            .field("enabled", &self.enabled)
            .field("api_key_count", &self.api_keys.len())
            .field("read_only_api_key_count", &self.read_only_api_keys.len())
            .finish()
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct CorsConfig {
    /// Origins allowed to read responses in a browser. Empty allows none; `*` allows any.
    #[serde(deserialize_with = "deserialize_access_list")]
    pub allowed_origins: Vec<String>,
}

// Keep blank lists empty, but never turn a YAML null entry into the literal
// API key or browser origin "null" when null_as_string is enabled.
fn deserialize_access_list<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Vec<String>, D::Error> {
    Vec::<Option<String>>::deserialize(deserializer)?
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| serde::de::Error::custom("expected a list of non-null strings"))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct BackupConfig {
    /// Staging directory for snapshots and restores. Defaults to the system temp directory.
    #[serde(deserialize_with = "deserialize_temp_dir")]
    pub temp_dir: Option<PathBuf>,
    pub store: String,
    pub endpoint: String,
    pub region: String,
    pub force_path_style: bool,
    pub command_timeout_secs: u64,
    pub gcs_bucket: String,
    pub gcs_prefix: String,
    pub schedule: String,
    pub retention_count: usize,
}

// Older YAML and environment configurations use a blank value for the system default.
fn temp_dir_path(value: &std::ffi::OsStr) -> Option<PathBuf> {
    let path = value
        .to_str()
        .map_or(value, |s| std::ffi::OsStr::new(s.trim()));
    (!path.is_empty()).then(|| path.into())
}

fn deserialize_temp_dir<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<PathBuf>, D::Error> {
    let value = Option::<String>::deserialize(deserializer)?;
    Ok(value.and_then(|s| temp_dir_path(s.as_ref())))
}

impl Default for BackupConfig {
    fn default() -> Self {
        Self {
            temp_dir: None,
            store: String::new(),
            endpoint: String::new(),
            region: String::new(),
            force_path_style: false,
            command_timeout_secs: 300,
            gcs_bucket: String::new(),
            gcs_prefix: "snapshots".to_string(),
            schedule: String::new(),
            retention_count: 7,
        }
    }
}

impl BackupConfig {
    pub(crate) fn command_timeout(&self) -> Result<Duration> {
        if self.command_timeout_secs == 0 {
            return Err(AppError::Invalid(
                "backup.command_timeout_secs must be positive".into(),
            ));
        }
        Ok(Duration::from_secs(self.command_timeout_secs))
    }

    pub fn enabled(&self) -> bool {
        !self.store.trim().is_empty() || !self.gcs_bucket.trim().is_empty()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase", try_from = "String")]
pub enum LogFormat {
    Json,
    Text,
}

impl FromStr for LogFormat {
    type Err = AppError;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "json" => Ok(Self::Json),
            "text" => Ok(Self::Text),
            _ => Err(AppError::Invalid(
                "logging.format must be json or text".into(),
            )),
        }
    }
}

impl TryFrom<String> for LogFormat {
    type Error = AppError;

    fn try_from(value: String) -> Result<Self> {
        value.parse()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct LoggingConfig {
    pub level: String,
    pub format: LogFormat,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            level: "info".to_string(),
            format: LogFormat::Json,
        }
    }
}

impl Config {
    pub fn load(path: Option<&Path>) -> Result<Self> {
        let mut cfg = if let Some(p) = path {
            let raw = std::fs::read_to_string(p)
                .map_err(|e| AppError::Invalid(format!("read config {}: {e}", p.display())))?;
            Self::parse_yaml(&raw)
                .map_err(|e| AppError::Invalid(format!("parse config {}: {e}", p.display())))?
        } else {
            Config::default()
        };

        cfg.apply_env_overrides(|name| std::env::var_os(name))?;
        cfg.validate()?;
        Ok(cfg)
    }

    fn parse_yaml(raw: &str) -> Result<Self> {
        // Match the previous parser's scalar rules. In particular, a blank
        // optional string is empty and `<<` must not silently change settings.
        let options = serde_saphyr::options! {
            with_snippet: false,
            merge_keys: MergeKeyPolicy::AsOrdinary,
            null_as_string: true,
            strict_booleans: true,
            leading_zero_numbers_as_strings: true,
            allow_numeric_underscores: false,
            lowercase_radix_prefixes_only: true,
        };
        serde_saphyr::from_str_with_options(raw, options).map_err(|err| {
            // Even without a snippet, a parser message can include a secret
            // from the offending key or value. Only report safe diagnostics.
            let reason = match err.original_error() {
                YamlError::DuplicateMappingKey { .. } => "duplicate YAML key",
                YamlError::MultipleDocuments { .. } => "expected a single YAML document",
                YamlError::InvalidBooleanStrict { .. } => "expected true or false",
                YamlError::InvalidScalar { .. } => "invalid configuration value",
                _ => "invalid YAML or configuration value",
            };
            AppError::Invalid(match err.location() {
                Some(pos) => format!("{reason} at line {}, column {}", pos.line(), pos.column()),
                None => reason.into(),
            })
        })
    }

    pub fn validate(&self) -> Result<()> {
        self.backup.command_timeout()?;
        self.tls.validate()?;
        if self.server.max_concurrent_requests > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(AppError::Invalid(
                "server.max_concurrent_requests is too large".into(),
            ));
        }
        if self
            .data
            .dir
            .to_str()
            .is_some_and(|dir| dir.trim().is_empty())
        {
            return Err(AppError::Invalid("data.dir must not be empty".to_string()));
        }
        let admins = &self.auth.api_keys;
        let readers = &self.auth.read_only_api_keys;
        if self.auth.enabled && admins.is_empty() && readers.is_empty() {
            return Err(AppError::Invalid(
                "auth.enabled requires at least one API key".into(),
            ));
        }
        if admins
            .iter()
            .chain(readers)
            .any(|k| k.is_empty() || k.trim() != k)
        {
            return Err(AppError::Invalid(
                "API keys must be nonempty with no surrounding whitespace".into(),
            ));
        }
        if readers.iter().any(|key| admins.contains(key)) {
            return Err(AppError::Invalid(
                "an API key cannot have both roles".into(),
            ));
        }
        Ok(())
    }
}
