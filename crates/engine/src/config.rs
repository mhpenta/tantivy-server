use std::path::PathBuf;
use std::time::Duration;

use serde::{Deserialize, Serialize};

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
