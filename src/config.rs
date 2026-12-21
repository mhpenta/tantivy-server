use std::path::Path;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::error::{AppError, Result};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    pub server: ServerConfig,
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
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            host: "0.0.0.0".to_string(),
            port: 9200,
            request_timeout_secs: 30,
            max_request_body_mb: 100,
        }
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
    pub dir: String,
    pub required_file: String,
    pub expected_indexes: Vec<String>,
}

impl Default for DataConfig {
    fn default() -> Self {
        Self {
            dir: "./data/indexes".to_string(),
            required_file: String::new(),
            expected_indexes: Vec::new(),
        }
    }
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

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct AuthConfig {
    pub enabled: bool,
    pub api_keys: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct CorsConfig {
    pub allowed_origins: Vec<String>,
}

impl Default for CorsConfig {
    fn default() -> Self {
        Self {
            allowed_origins: vec!["*".to_string()],
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct BackupConfig {
    pub temp_dir: String,
    pub store: String,
    pub endpoint: String,
    pub region: String,
    pub force_path_style: bool,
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
            gcs_bucket: String::new(),
            gcs_prefix: "snapshots".to_string(),
            schedule: String::new(),
            retention_count: 7,
        }
    }
}

impl BackupConfig {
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

impl TryFrom<String> for LogFormat {
    type Error = AppError;

    fn try_from(value: String) -> Result<Self> {
        match value.as_str() {
            "json" => Ok(Self::Json),
            "text" => Ok(Self::Text),
            _ => Err(AppError::Invalid(format!(
                "logging.format must be json or text, got {value}"
            ))),
        }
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
            serde_yaml::from_str::<Config>(&raw)
                .map_err(|e| AppError::Invalid(format!("parse config {}: {e}", p.display())))?
        } else {
            Config::default()
        };

        cfg.apply_env_overrides()?;
        cfg.validate()?;
        Ok(cfg)
    }

    fn apply_env_overrides(&mut self) -> Result<()> {
        if let Ok(v) = std::env::var("TANTIVY_SERVER_HOST") {
            self.server.host = v;
        }
        if let Ok(v) = std::env::var("TANTIVY_SERVER_PORT") {
            self.server.port = v
                .parse()
                .map_err(|_| AppError::Invalid(format!("invalid TANTIVY_SERVER_PORT: {v}")))?;
        }
        if let Ok(v) = std::env::var("TANTIVY_SERVER_REQUEST_TIMEOUT_SECS") {
            self.server.request_timeout_secs = v.parse().map_err(|_| {
                AppError::Invalid(format!("invalid TANTIVY_SERVER_REQUEST_TIMEOUT_SECS: {v}"))
            })?;
        }
        if let Ok(v) = std::env::var("TANTIVY_SERVER_DATA_DIR") {
            self.data.dir = v;
        }
        if let Ok(v) = std::env::var("TANTIVY_SERVER_DATA_REQUIRED_FILE") {
            self.data.required_file = v;
        }
        if let Ok(v) = std::env::var("TANTIVY_SERVER_AUTH_ENABLED") {
            self.auth.enabled = parse_bool_env("TANTIVY_SERVER_AUTH_ENABLED", &v)?;
        }
        if let Ok(v) = std::env::var("TANTIVY_SERVER_AUTH_API_KEYS") {
            self.auth.api_keys = v
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
        }
        if let Ok(v) = std::env::var("TANTIVY_SERVER_WRITER_HEAP_MB") {
            self.writer.heap_mb = v.parse().map_err(|_| {
                AppError::Invalid(format!("invalid TANTIVY_SERVER_WRITER_HEAP_MB: {v}"))
            })?;
        }
        if let Ok(v) = std::env::var("TANTIVY_SERVER_WRITER_NUM_THREADS") {
            self.writer.num_threads = v.parse().map_err(|_| {
                AppError::Invalid(format!("invalid TANTIVY_SERVER_WRITER_NUM_THREADS: {v}"))
            })?;
        }
        if let Ok(v) = std::env::var("TANTIVY_SERVER_WRITER_COMMIT_INTERVAL_MS") {
            self.writer.commit_interval_ms = v.parse().map_err(|_| {
                AppError::Invalid(format!(
                    "invalid TANTIVY_SERVER_WRITER_COMMIT_INTERVAL_MS: {v}"
                ))
            })?;
        }
        if let Ok(v) = std::env::var("TANTIVY_SERVER_LOGGING_LEVEL") {
            self.logging.level = v;
        }
        if let Ok(v) = std::env::var("TANTIVY_SERVER_LOGGING_FORMAT") {
            self.logging.format = v.try_into()?;
        }
        if let Ok(v) = std::env::var("TANTIVY_SERVER_BACKUP_TEMP_DIR") {
            self.backup.temp_dir = v;
        }
        if let Ok(v) = std::env::var("TANTIVY_SERVER_BACKUP_STORE") {
            self.backup.store = v;
        }
        if let Ok(v) = std::env::var("TANTIVY_SERVER_BACKUP_ENDPOINT") {
            self.backup.endpoint = v;
        }
        if let Ok(v) = std::env::var("TANTIVY_SERVER_BACKUP_REGION") {
            self.backup.region = v;
        }
        if let Ok(v) = std::env::var("TANTIVY_SERVER_BACKUP_FORCE_PATH_STYLE") {
            self.backup.force_path_style =
                parse_bool_env("TANTIVY_SERVER_BACKUP_FORCE_PATH_STYLE", &v)?;
        }
        if let Ok(v) = std::env::var("TANTIVY_SERVER_BACKUP_GCS_BUCKET") {
            self.backup.gcs_bucket = v;
        }
        if let Ok(v) = std::env::var("TANTIVY_SERVER_BACKUP_GCS_PREFIX") {
            self.backup.gcs_prefix = v;
        }
        if let Ok(v) = std::env::var("TANTIVY_SERVER_BACKUP_SCHEDULE") {
            self.backup.schedule = v;
        }
        if let Ok(v) = std::env::var("TANTIVY_SERVER_BACKUP_RETENTION_COUNT") {
            self.backup.retention_count = v.parse().map_err(|_| {
                AppError::Invalid(format!("invalid TANTIVY_SERVER_BACKUP_RETENTION_COUNT: {v}"))
            })?;
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<()> {
        if self.data.dir.trim().is_empty() {
            return Err(AppError::Invalid("data.dir must not be empty".to_string()));
        }
        if self.auth.enabled && self.auth.api_keys.is_empty() {
            return Err(AppError::Invalid(
                "auth.enabled is true but auth.api_keys is empty".to_string(),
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
    fn log_formats_round_trip_and_reject_unknown_names() {
        assert_eq!(Config::default().logging.format, LogFormat::Json);
        for (name, format) in [("json", LogFormat::Json), ("text", LogFormat::Text)] {
            let raw = format!("logging:\n  format: {name}");
            let config: Config = serde_yaml::from_str(&raw).unwrap();
            assert_eq!(config.logging.format, format);
            assert_eq!(serde_json::to_value(format).unwrap(), name);
            assert_eq!(LogFormat::try_from(name.to_string()).unwrap(), format);
        }
        assert!(serde_yaml::from_str::<Config>("logging:\n  format: unknown").is_err());
    }
}
