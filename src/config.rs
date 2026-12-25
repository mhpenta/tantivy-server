use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_saphyr::{Error as YamlError, MergeKeyPolicy};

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
    fn apply_env(&mut self, get: impl Fn(&str) -> Option<OsString>) -> Result<()> {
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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct DataConfig {
    pub dir: PathBuf,
    #[serde(deserialize_with = "deserialize_optional_path")]
    pub required_file: Option<PathBuf>,
    pub expected_indexes: Vec<String>,
}

impl Default for DataConfig {
    fn default() -> Self {
        Self {
            dir: PathBuf::from("./data/indexes"),
            required_file: None,
            expected_indexes: Vec::new(),
        }
    }
}

// Older configurations use an empty string to disable the readiness check.
fn deserialize_optional_path<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<PathBuf>, D::Error> {
    Ok(Option::<PathBuf>::deserialize(deserializer)?.filter(|path| !path.as_os_str().is_empty()))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct WriterConfig {
    pub heap_mb: usize,
    pub num_threads: usize,
    pub commit_interval_ms: u64,
    pub group_commit_window_ms: u64,
}

impl Default for WriterConfig {
    fn default() -> Self {
        Self {
            heap_mb: 128,
            num_threads: 2,
            commit_interval_ms: 500,
            group_commit_window_ms: 10,
        }
    }
}

impl WriterConfig {
    pub fn heap_bytes(&self) -> usize {
        self.heap_mb.max(15).saturating_mul(1024 * 1024)
    }

    pub fn num_threads(&self) -> usize {
        self.num_threads.clamp(1, 16)
    }

    pub fn commit_interval(&self) -> Duration {
        Duration::from_millis(self.commit_interval_ms.max(50))
    }

    pub fn group_commit_window(&self) -> Duration {
        Duration::from_millis(self.group_commit_window_ms)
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
    pub temp_dir: String,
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

impl Default for BackupConfig {
    fn default() -> Self {
        Self {
            temp_dir: String::new(),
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

    fn apply_env_overrides(&mut self, get: impl Fn(&str) -> Option<OsString>) -> Result<()> {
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
        if let Some(v) = text("TANTIVY_SERVER_BACKUP_TEMP_DIR")? {
            self.backup.temp_dir = v;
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

fn parse_bool_env(name: &str, v: &str) -> Result<bool> {
    match v.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" => Ok(true),
        "false" | "0" | "no" => Ok(false),
        _ => Err(AppError::Invalid(format!("invalid {name}: {v}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn environment_overrides_preserve_omitted_settings() {
        let mut cfg = Config::parse_yaml(
            "server: {port: 9300}\nauth: {api_keys: [original], read_only_api_keys: [reader]}",
        )
        .unwrap();
        cfg.apply_env_overrides(|name| match name {
            "TANTIVY_SERVER_AUTH_ENABLED" => Some("true".into()),
            "TANTIVY_SERVER_AUTH_API_KEYS" => Some("one, two".into()),
            _ => None,
        })
        .unwrap();
        cfg.validate().unwrap();
        assert!(cfg.auth.enabled);
        assert_eq!(cfg.auth.api_keys, ["one", "two"]);
        assert_eq!(cfg.auth.read_only_api_keys, ["reader"]);
        assert_eq!(cfg.server.port, 9300);
    }

    #[cfg(unix)]
    #[test]
    fn non_unicode_overrides_fail_without_exposing_values_but_paths_keep_their_bytes() {
        use std::os::unix::ffi::OsStringExt;

        let value = OsString::from_vec(b"secret-\xff".to_vec());
        for key in [
            "TANTIVY_SERVER_AUTH_ENABLED",
            "TANTIVY_SERVER_AUTH_API_KEYS",
            "TANTIVY_SERVER_AUTH_READ_ONLY_API_KEYS",
            "TANTIVY_SERVER_PORT",
            "TANTIVY_SERVER_BACKUP_STORE",
        ] {
            let err = Config::default()
                .apply_env_overrides(|name| (name == key).then(|| value.clone()))
                .unwrap_err();
            assert!(matches!(err, AppError::Invalid(ref msg) if msg.contains(key)));
            assert!(!err.to_string().contains("secret"));
        }

        let mut cfg = Config::default();
        cfg.apply_env_overrides(|name| (name == "TANTIVY_SERVER_DATA_DIR").then(|| value.clone()))
            .unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.data.dir.as_os_str(), value);
    }

    #[test]
    fn roles_and_request_limits() {
        let cfg = Config::parse_yaml(
            "auth: {enabled: true, admin_api_keys: [a], read_only_api_keys: [b]}\nserver: {requests_per_second: 30, max_concurrent_requests: 4}"
        ).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.auth.api_keys, ["a"]);
        assert_eq!(cfg.auth.read_only_api_keys, ["b"]);
        assert_eq!(cfg.server.requests_per_second, 30);
        assert_eq!(cfg.server.max_concurrent_requests, 4);
        Config::parse_yaml("auth: {enabled: true, read_only_api_keys: [reader]}")
            .unwrap()
            .validate()
            .unwrap();

        for raw in [
            "auth: {enabled: true, api_keys: [secret], read_only_api_keys: [secret]}",
            "auth: {enabled: true, read_only_api_keys: ['  ']}",
            "auth: {enabled: true, read_only_api_keys: [null]}",
            "auth: {api_keys: [a], admin_api_keys: [b]}",
            "server: {requests_per_second: -1}",
            "server: {max_concurrent_requests: -1}",
        ] {
            let err = Config::parse_yaml(raw)
                .and_then(|cfg| cfg.validate())
                .unwrap_err();
            assert!(!err.to_string().contains("secret"));
        }
    }

    #[test]
    fn tls_modes_and_validation() {
        let load = |s: &str| {
            let cfg = Config::parse_yaml(&format!("tls: {{{s}}}"))?;
            cfg.validate()?;
            Ok::<_, AppError>(cfg.tls)
        };
        assert!(matches!(load("mode: off").unwrap(), TlsConfig::Off));
        assert!(matches!(
            load("mode: manual, cert_path: cert.pem, key_path: key.pem").unwrap(),
            TlsConfig::Manual {
                reload_interval_secs: 30,
                ..
            }
        ));
        assert!(matches!(
            load("mode: acme, domain: search.example.com").unwrap(),
            TlsConfig::Acme {
                staging: false,
                email: None,
                ..
            }
        ));
        assert!(matches!(
            load("mode: acme, domain: search.example.com, staging: true, email: ops@example.com")
                .unwrap(),
            TlsConfig::Acme { staging: true, .. }
        ));
        for options in [
            "mode: invalid",
            "cert_path: a",
            "mode: manual",
            "mode: manual, cert_path: a",
            "mode: manual, cert_path: a, key_path: b, reload_interval_secs: 0",
            "mode: manual, cert_path: '', key_path: b",
            "mode: acme",
            "mode: acme, domain: localhost",
            "mode: acme, domain: 127.0.0.1",
            "mode: acme, domain: '*.example.com'",
            "mode: acme, domain: https://example.com",
            "mode: acme, domain: example.com, cache_dir: ''",
            "mode: acme, domain: example.com, email: malformed",
            "mode: acme, domain: example.com, stageing: true",
        ] {
            assert!(load(options).is_err(), "{options}");
        }
    }

    #[test]
    fn tls_environment_can_complete_or_replace_a_mode_without_implicit_fallback() {
        let load = |yaml: &str, vars: &[(&str, &str)]| {
            let mut tls = Config::parse_yaml(yaml)?.tls;
            tls.apply_env(|name| {
                vars.iter()
                    .find(|(key, _)| name == *key)
                    .map(|(_, v)| v.into())
            })?;
            tls.validate()?;
            Ok::<_, AppError>(tls)
        };
        let manual = "tls: {mode: manual, cert_path: chain.pem}";
        let tls = load(
            manual,
            &[
                ("TANTIVY_SERVER_TLS_MODE", "manual"),
                ("TANTIVY_SERVER_TLS_KEY_PATH", "key.pem"),
                ("TANTIVY_SERVER_TLS_RELOAD_INTERVAL_SECS", "12"),
            ],
        )
        .unwrap();
        assert!(
            matches!(tls, TlsConfig::Manual { cert_path, key_path, reload_interval_secs: 12 }
            if cert_path == Path::new("chain.pem") && key_path == Path::new("key.pem"))
        );
        let tls = load(
            manual,
            &[
                ("TANTIVY_SERVER_TLS_MODE", "acme"),
                ("TANTIVY_SERVER_TLS_DOMAIN", "search.example.org"),
                ("TANTIVY_SERVER_TLS_EMAIL", "ops@example.org"),
                ("TANTIVY_SERVER_TLS_CACHE_DIR", "cache"),
                ("TANTIVY_SERVER_TLS_STAGING", "true"),
            ],
        )
        .unwrap();
        assert!(
            matches!(tls, TlsConfig::Acme { domain, email, cache_dir, staging: true }
            if domain == "search.example.org" && email.as_deref() == Some("ops@example.org")
                && cache_dir == Path::new("cache"))
        );
        let tls = load(
            "",
            &[
                ("TANTIVY_SERVER_TLS_MODE", "manual"),
                ("TANTIVY_SERVER_TLS_CERT_PATH", "chain.pem"),
                ("TANTIVY_SERVER_TLS_KEY_PATH", "key.pem"),
            ],
        )
        .unwrap();
        assert!(matches!(
            tls,
            TlsConfig::Manual {
                reload_interval_secs: 30,
                ..
            }
        ));
        assert!(matches!(
            load(manual, &[("TANTIVY_SERVER_TLS_MODE", "off")]).unwrap(),
            TlsConfig::Off
        ));
        for vars in [
            vec![("TANTIVY_SERVER_TLS_MODE", "unknown")],
            vec![("TANTIVY_SERVER_TLS_CERT_PATH", "chain.pem")],
            vec![("TANTIVY_SERVER_TLS_MODE", "manual")],
            vec![("TANTIVY_SERVER_TLS_MODE", "acme")],
            vec![("TANTIVY_SERVER_TLS_DOMAIN", "example.org")],
            vec![
                ("TANTIVY_SERVER_TLS_MODE", "acme"),
                ("TANTIVY_SERVER_TLS_DOMAIN", "example.org"),
                ("TANTIVY_SERVER_TLS_STAGING", "invalid"),
            ],
        ] {
            assert!(load("", &vars).is_err());
        }
    }

    #[test]
    fn config_debug_omits_credentials() {
        let cfg = Config {
            auth: AuthConfig {
                enabled: true,
                api_keys: vec!["test-key-marker".into()],
                read_only_api_keys: vec!["test-key-marker-read".into()],
            },
            ..Default::default()
        };
        for debug in [format!("{:?}", cfg.auth), format!("{cfg:#?}")] {
            assert!(debug.contains("api_key_count: 1"));
            assert!(!debug.contains("test-key-marker"));
        }
    }

    #[test]
    fn cloud_command_timeout_is_positive_and_defaults_to_five_minutes() {
        let default = BackupConfig::default();
        assert_eq!(default.command_timeout().unwrap(), Duration::from_secs(300));
        let custom = Config::parse_yaml("backup: {command_timeout_secs: 7}").unwrap();
        assert_eq!(
            custom.backup.command_timeout().unwrap(),
            Duration::from_secs(7)
        );
        let invalid = Config::parse_yaml("backup: {command_timeout_secs: 0}").unwrap();
        assert!(invalid.validate().is_err());
    }

    #[test]
    fn log_formats_round_trip_and_reject_unknown_names() {
        assert_eq!(Config::default().logging.format, LogFormat::Json);
        for (name, format) in [("json", LogFormat::Json), ("text", LogFormat::Text)] {
            let raw = format!("logging:\n  format: {name}");
            let config = Config::parse_yaml(&raw).unwrap();
            assert_eq!(config.logging.format, format);
            assert_eq!(serde_json::to_value(format).unwrap(), name);
            assert_eq!(name.parse::<LogFormat>().unwrap(), format);
            assert_eq!(LogFormat::try_from(name.to_string()).unwrap(), format);
        }
        for invalid in ["", "unknown", "JSON", " text "] {
            assert!(invalid.parse::<LogFormat>().is_err());
        }
        assert!(Config::parse_yaml("logging:\n  format: unknown").is_err());
    }

    #[test]
    fn example_config_matches_the_safe_defaults() {
        let example = Config::parse_yaml(include_str!("../config.example.yaml")).unwrap();
        let defaults = Config::default();
        assert_eq!(
            serde_json::to_value(&example).unwrap(),
            serde_json::to_value(&defaults).unwrap()
        );
        assert_eq!(defaults.server.host, "127.0.0.1");
        assert!(defaults.cors.allowed_origins.is_empty());

        // The example must not ship a usable key: enabling auth alone has to fail.
        let mut enabled = example;
        enabled.auth.enabled = true;
        assert!(enabled.validate().is_err());
    }

    #[test]
    fn empty_config_files_use_defaults() {
        for raw in ["", "# only a comment\n", "server:\n  port: 9200\n"] {
            let config = Config::parse_yaml(raw).unwrap();
            assert_eq!(
                serde_json::to_value(config).unwrap(),
                serde_json::to_value(Config::default()).unwrap(),
                "{raw:?}"
            );
        }
    }

    #[test]
    fn yaml_errors_report_locations_without_configuration_contents() {
        let file = tempfile::NamedTempFile::new().unwrap();
        for raw in [
            "auth:\n  api_keys: [sensitive-example]\nlogging:\n  format: invalid",
            "logging:\n  format: sensitive-example",
            "sensitive-example: 1\nsensitive-example: 2",
            "auth:\n  api_keys: [sensitive-example",
        ] {
            std::fs::write(file.path(), raw).unwrap();
            let err = Config::load(Some(file.path())).unwrap_err().to_string();
            assert!(err.contains(&file.path().display().to_string()), "{err}");
            assert!(err.contains("line ") && err.contains("column "), "{err}");
            assert!(!err.contains("sensitive-example"), "{err}");
        }
    }

    #[test]
    fn blank_optional_settings_and_explicit_empty_values_are_equivalent() {
        let config = Config::parse_yaml(
            "data:
  required_file:
  expected_indexes:
backup:
  store:
  schedule:
  region: ''
auth:
  api_keys:
cors:
  allowed_origins:",
        )
        .unwrap();
        assert!(config.data.required_file.is_none());
        assert!(config.data.expected_indexes.is_empty());
        assert!(!config.backup.enabled());
        assert!(config.backup.schedule.is_empty());
        assert!(config.backup.region.is_empty());
        assert!(config.auth.api_keys.is_empty());
        assert!(config.cors.allowed_origins.is_empty());
    }

    #[test]
    fn data_paths_preserve_explicit_values_and_disable_blank_markers() {
        for raw in [
            "data: {}",
            "data: {required_file: ''}",
            "data: {required_file: null}",
        ] {
            let config = Config::parse_yaml(raw).unwrap();
            assert_eq!(config.data.dir, Path::new("./data/indexes"));
            assert_eq!(config.data.required_file, None);
        }
        let config =
            Config::parse_yaml("data: {dir: 'local indexes', required_file: 'root/ready'}")
                .unwrap();
        assert_eq!(config.data.dir, Path::new("local indexes"));
        assert_eq!(
            config.data.required_file.as_deref(),
            Some(Path::new("root/ready"))
        );
        for dir in ["", "   "] {
            let config = Config::parse_yaml(&format!("data: {{dir: '{dir}'}}")).unwrap();
            assert!(config.validate().is_err());
        }
    }

    #[test]
    fn null_entries_cannot_grant_access() {
        for raw in [
            "auth: {enabled: true, api_keys: [null]}",
            "auth: {api_keys: [test-key, ~]}",
            "cors: {allowed_origins: [null]}",
        ] {
            assert!(Config::parse_yaml(raw).is_err(), "{raw}");
        }
        let config = Config::parse_yaml(
            "auth: {api_keys: ['null', test-key]}\ncors: {allowed_origins: ['null']}",
        )
        .unwrap();
        assert_eq!(config.auth.api_keys, ["null", "test-key"]);
        assert_eq!(config.cors.allowed_origins, ["null"]);
    }

    #[test]
    fn yaml_keeps_explicit_settings_and_ignores_merge_keys() {
        let config = Config::parse_yaml(
            "defaults: &defaults {host: 0.0.0.0, port: 9300}\nserver: {<<: *defaults, port: 9400}",
        )
        .unwrap();
        assert_eq!(config.server.host, "127.0.0.1");
        assert_eq!(config.server.port, 9400);
    }

    #[test]
    fn yaml_rejects_ambiguous_booleans_numbers_and_duplicate_fields() {
        for raw in [
            "auth: {enabled: yes}",
            "auth: {enabled: off}",
            "auth: {enabled: true, enabled: false}",
            "server: {port: 9_200}",
            "server: {port: 09200}",
            "server: {port: 0X1234}",
        ] {
            assert!(Config::parse_yaml(raw).is_err(), "{raw}");
        }
    }
}
