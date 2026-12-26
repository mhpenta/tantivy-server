use std::path::PathBuf;
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// Persistent storage and readiness checks for one engine.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct DataConfig {
    /// Root directory for index data. Defaults to `./data/indexes`.
    pub dir: PathBuf,
    /// Optional path that must exist for the engine to report ready.
    #[serde(deserialize_with = "deserialize_optional_path")]
    pub required_file: Option<PathBuf>,
    /// Physical indexes that must be present and open for readiness.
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

/// Per-index writer resources and commit scheduling.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct WriterConfig {
    /// Heap budget in MiB, shared by the indexing threads.
    pub heap_mb: usize,
    /// Requested worker count per writer.
    pub num_threads: usize,
    /// Interval between automatic commits in milliseconds.
    pub commit_interval_ms: u64,
    /// Time in milliseconds to coalesce writes awaiting a commit.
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
    /// Return the effective byte budget with a minimum of 15 MiB.
    pub fn heap_bytes(&self) -> usize {
        self.heap_mb.max(15).saturating_mul(1024 * 1024)
    }

    /// Return the worker count clamped to 1 through 16.
    pub fn num_threads(&self) -> usize {
        self.num_threads.clamp(1, 16)
    }

    /// Return the automatic commit interval with a 50 ms minimum.
    pub fn commit_interval(&self) -> Duration {
        Duration::from_millis(self.commit_interval_ms.max(50))
    }

    /// Return the delay for grouping commits. Zero disables the delay.
    pub fn group_commit_window(&self) -> Duration {
        Duration::from_millis(self.group_commit_window_ms)
    }
}
