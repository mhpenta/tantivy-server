#[cfg(feature = "es-compat")]
mod compat;
#[cfg(feature = "es-compat")]
pub use compat::ErrorInfo;

pub type Result<T> = std::result::Result<T, AppError>;

#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error("engine has shut down")]
    EngineShutdown,

    #[error("{0}")]
    Invalid(String),

    /// A well-formed query that cannot be compiled against this mapping.
    #[error("{0}")]
    QueryShard(String),

    #[error("{0}")]
    IllegalArgument(String),

    #[error("{0}")]
    RequestValidation(String),

    #[error("alias '{0}' must target exactly one index")]
    AmbiguousAlias(String),

    #[error("no such index [{0}]")]
    IndexNotFound(String),

    #[error("index [{0}] already exists")]
    IndexExists(String),

    #[error("index [{0}] is closed")]
    IndexClosed(String),

    #[error("failed to shut down index [{index}]: {source}")]
    IndexShutdown {
        index: String,
        #[source]
        source: Box<AppError>,
    },

    #[error("document [{1}] missing in index [{0}]")]
    DocumentNotFound(String, String),

    #[error("document [{1}] already exists in index [{0}]")]
    DocumentExists(String, String),

    #[error("{0}")]
    NotFound(String),

    #[error("{0}")]
    Conflict(String),

    #[error("No search context found for id")]
    ScrollNotFound,

    #[error("too many active scroll contexts")]
    TooManyScrolls,

    #[error("{0}")]
    ServiceUnavailable(String),

    #[error("request timeout exceeded")]
    Timeout,

    #[cfg(feature = "es-compat")]
    #[error("unauthorized")]
    Unauthorized,

    #[error("access denied")]
    Forbidden,

    #[cfg(feature = "es-compat")]
    #[error("{0}")]
    RequestLimit(&'static str),

    #[cfg(feature = "es-compat")]
    #[error("payload too large: {0}")]
    PayloadTooLarge(String),

    #[error("invalid stored source for {index}/{id}: {source}")]
    InvalidStoredSource {
        index: String,
        id: String,
        #[source]
        source: serde_json::Error,
    },

    #[error("spawn writer thread: {0}")]
    SpawnWriter(#[source] std::io::Error),

    #[error("corrupt stored document: {0}")]
    StoredJson(#[source] serde_json::Error),

    #[error("JSON serialization failed: {0}")]
    SerializeJson(#[source] serde_json::Error),

    #[error("filesystem error: {0}")]
    Io(#[from] std::io::Error),

    #[error("read {}: {source}", path.display())]
    ReadMetadata {
        path: std::path::PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("parse {}: {source}", path.display())]
    ParseMetadata {
        path: std::path::PathBuf,
        #[source]
        source: serde_json::Error,
    },

    #[error("index error: {0}")]
    Tantivy(#[source] std::sync::Arc<tantivy::TantivyError>),

    #[error("worker failed: {0}")]
    Worker(#[from] tokio::task::JoinError),

    #[error("internal error: {0}")]
    Internal(String),
}

impl From<tantivy::TantivyError> for AppError {
    fn from(err: tantivy::TantivyError) -> Self {
        match err {
            tantivy::TantivyError::InvalidArgument(msg) => AppError::Invalid(msg),
            other => AppError::Tantivy(other.into()),
        }
    }
}

impl AppError {
    /// Classify a request decoding error. Stored documents and serialization
    /// failures have separate error variants.
    pub fn invalid_json(err: serde_json::Error) -> Self {
        Self::Invalid(format!("json parse error: {err}"))
    }
}
