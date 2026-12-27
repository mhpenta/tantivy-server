#[cfg(feature = "es-compat")]
mod compat;
#[cfg(feature = "es-compat")]
pub use compat::ErrorInfo;

/// Result returned by engine operations.
pub type Result<T> = std::result::Result<T, AppError>;

/// Failures from request validation, index operations and storage.
#[derive(Debug, thiserror::Error)]
pub enum AppError {
    /// The engine was permanently stopped.
    #[error("engine has shut down")]
    EngineShutdown,

    /// Malformed input or an unsupported request option.
    #[error("{0}")]
    Invalid(String),

    /// A request could not be decoded. The source retains the JSON error location.
    #[error("json parse error: {0}")]
    InvalidJson(#[source] serde_json::Error),

    /// The requested offset and page size exceed the search window.
    #[error("from + size must not exceed {limit}")]
    ResultWindow {
        /// Number of hits to skip.
        from: usize,
        /// Requested page size.
        size: usize,
        /// Maximum combined offset and page size.
        limit: usize,
    },

    /// An option conflicts with scroll pagination.
    #[error("scroll cannot be combined with {0}")]
    ScrollConflict(&'static str),

    /// A returned document does not match the caller's Rust type.
    #[error("cannot decode document '{index}/{id}' into the requested type: {source}")]
    DocumentDecode {
        /// Physical index containing the document.
        index: String,
        /// Document ID within that index.
        id: String,
        /// Serde error describing the mismatch.
        #[source]
        source: serde_json::Error,
    },

    /// A named result could not be decoded into the requested Rust type.
    #[error("invalid aggregation result '{name}': {source}")]
    AggregationResult {
        /// Requested aggregation name.
        name: String,
        /// Decoding error, including the expected type.
        #[source]
        source: serde_json::Error,
    },

    /// A well-formed query that cannot be compiled against this mapping.
    #[error("{0}")]
    QueryShard(String),

    /// An argument or combination of options is invalid.
    #[error("{0}")]
    IllegalArgument(String),

    /// The request failed action-level validation.
    #[error("{0}")]
    RequestValidation(String),

    /// A single-target operation resolved to several indexes.
    #[error("alias '{0}' must target exactly one index")]
    AmbiguousAlias(String),

    /// The requested index or alias does not exist.
    #[error("no such index [{0}]")]
    IndexNotFound(String),

    /// An index already owns the requested name.
    #[error("index [{0}] already exists")]
    IndexExists(String),

    /// The operation needs an open reader or writer.
    #[error("index [{0}] is closed")]
    IndexClosed(String),

    /// An index failed to stop during engine shutdown.
    #[error("failed to shut down index [{index}]: {source}")]
    IndexShutdown {
        /// Name of the failing index.
        index: String,
        /// Underlying shutdown failure.
        #[source]
        source: Box<AppError>,
    },

    /// An update required an existing document. Carries the index and ID.
    #[error("document [{1}] missing in index [{0}]")]
    DocumentNotFound(String, String),

    /// A create would overwrite an existing document. Carries the index and ID.
    #[error("document [{1}] already exists in index [{0}]")]
    DocumentExists(String, String),

    /// A requested resource other than an index or document was absent.
    #[error("{0}")]
    NotFound(String),

    /// The current resource state prevents this operation.
    #[error("{0}")]
    Conflict(String),

    /// The cursor is unknown, expired or invalidated.
    #[error("No search context found for id")]
    ScrollNotFound,

    /// No more scroll contexts can be reserved.
    #[error("too many active scroll contexts")]
    TooManyScrolls,

    /// A required service is unavailable.
    #[error("{0}")]
    ServiceUnavailable(String),

    /// The request deadline elapsed while waiting for a result.
    #[error("request timeout exceeded")]
    Timeout,

    /// The adapter could not authenticate the request.
    #[cfg(feature = "es-compat")]
    #[error("unauthorized")]
    Unauthorized,

    /// The current access scope denies this operation.
    #[error("access denied")]
    Forbidden,

    /// The adapter rejected the request at its concurrency limit.
    #[cfg(feature = "es-compat")]
    #[error("{0}")]
    RequestLimit(&'static str),

    /// The request body exceeds the configured limit.
    #[cfg(feature = "es-compat")]
    #[error("payload too large: {0}")]
    PayloadTooLarge(String),

    /// Stored source could not be decoded for a specific document.
    #[error("invalid stored source for {index}/{id}: {source}")]
    InvalidStoredSource {
        /// Physical index containing the document.
        index: String,
        /// ID of the unreadable document.
        id: String,
        /// Source decoding failure.
        #[source]
        source: serde_json::Error,
    },

    /// The operating system could not start a writer thread.
    #[error("spawn writer thread: {0}")]
    SpawnWriter(#[source] std::io::Error),

    /// A stored JSON value is corrupt.
    #[error("corrupt stored document: {0}")]
    StoredJson(#[source] serde_json::Error),

    /// Encoding a JSON response or document failed.
    #[error("JSON serialization failed: {0}")]
    SerializeJson(#[source] serde_json::Error),

    /// A filesystem operation failed.
    #[error("filesystem error: {0}")]
    Io(#[from] std::io::Error),

    /// Index metadata could not be read.
    #[error("read {}: {source}", path.display())]
    ReadMetadata {
        /// Location of the metadata file.
        path: std::path::PathBuf,
        /// Failed filesystem operation.
        #[source]
        source: std::io::Error,
    },

    /// Index metadata could not be decoded.
    #[error("parse {}: {source}", path.display())]
    ParseMetadata {
        /// Location of the metadata file.
        path: std::path::PathBuf,
        /// Metadata decoding failure.
        #[source]
        source: serde_json::Error,
    },

    /// An underlying Tantivy operation failed.
    #[error("index error: {0}")]
    Tantivy(#[source] std::sync::Arc<tantivy::TantivyError>),

    /// A background task was cancelled or panicked.
    #[error("worker failed: {0}")]
    Worker(#[from] tokio::task::JoinError),

    /// An internal invariant or operation failed.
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
    /// Whether request syntax, options or a query failed validation.
    /// Adapters can use this to classify client input without parsing display messages.
    /// Missing resources, timeouts and result decoding failures are separate cases.
    pub fn is_validation_error(&self) -> bool {
        matches!(
            self,
            Self::Invalid(_)
                | Self::InvalidJson(_)
                | Self::ResultWindow { .. }
                | Self::ScrollConflict(_)
                | Self::QueryShard(_)
                | Self::IllegalArgument(_)
                | Self::RequestValidation(_)
                | Self::AmbiguousAlias(_)
        )
    }

    /// Classify a request decoding error. Stored documents and serialization
    /// failures have separate error variants.
    pub fn invalid_json(err: serde_json::Error) -> Self {
        Self::InvalidJson(err)
    }
}
