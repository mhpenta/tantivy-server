use super::AppError;
use http::StatusCode;

/// HTTP and Elasticsearch classification of an application error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ErrorInfo<'a> {
    /// HTTP response status.
    pub status: StatusCode,
    /// Elasticsearch exception type.
    pub kind: &'static str,
    /// Physical index or requested name, when applicable.
    pub index: Option<&'a str>,
    /// Whether the adapter should withhold implementation details from the client.
    pub internal: bool,
}

impl<'a> ErrorInfo<'a> {
    fn new(status: StatusCode, kind: &'static str) -> Self {
        Self {
            status,
            kind,
            index: None,
            internal: false,
        }
    }

    fn with_index(self, index: &'a str) -> Self {
        Self {
            index: Some(index),
            ..self
        }
    }
}

impl AppError {
    /// Classify this failure for an Elasticsearch-compatible HTTP response.
    pub fn status_and_type(&self) -> ErrorInfo<'_> {
        match self {
            AppError::Invalid(_)
            | AppError::InvalidJson(_)
            | AppError::ResultWindow { .. }
            | AppError::ScrollConflict(_)
            | AppError::QueryShard(_) => {
                ErrorInfo::new(StatusCode::BAD_REQUEST, "parsing_exception")
            }
            AppError::RequestValidation(_) => ErrorInfo::new(
                StatusCode::BAD_REQUEST,
                "action_request_validation_exception",
            ),
            AppError::IllegalArgument(_) | AppError::AmbiguousAlias(_) => {
                ErrorInfo::new(StatusCode::BAD_REQUEST, "illegal_argument_exception")
            }
            AppError::IndexNotFound(idx) => {
                ErrorInfo::new(StatusCode::NOT_FOUND, "index_not_found_exception").with_index(idx)
            }
            AppError::IndexExists(idx) => {
                ErrorInfo::new(StatusCode::BAD_REQUEST, "resource_already_exists_exception")
                    .with_index(idx)
            }
            AppError::IndexClosed(idx) => {
                ErrorInfo::new(StatusCode::BAD_REQUEST, "index_closed_exception").with_index(idx)
            }
            AppError::DocumentNotFound(idx, _) => {
                ErrorInfo::new(StatusCode::NOT_FOUND, "document_missing_exception").with_index(idx)
            }
            AppError::DocumentExists(idx, _) => {
                ErrorInfo::new(StatusCode::CONFLICT, "version_conflict_engine_exception")
                    .with_index(idx)
            }
            AppError::NotFound(_) => {
                ErrorInfo::new(StatusCode::NOT_FOUND, "resource_not_found_exception")
            }
            AppError::Conflict(_) => {
                ErrorInfo::new(StatusCode::CONFLICT, "illegal_state_exception")
            }
            AppError::ScrollNotFound => {
                ErrorInfo::new(StatusCode::NOT_FOUND, "search_context_missing_exception")
            }
            AppError::TooManyScrolls | AppError::RequestLimit(_) => {
                ErrorInfo::new(StatusCode::TOO_MANY_REQUESTS, "too_many_requests")
            }
            AppError::ServiceUnavailable(_) => {
                ErrorInfo::new(StatusCode::SERVICE_UNAVAILABLE, "snapshot_exception")
            }
            AppError::EngineShutdown => {
                ErrorInfo::new(StatusCode::SERVICE_UNAVAILABLE, "illegal_state_exception")
            }
            AppError::Timeout => ErrorInfo::new(StatusCode::GATEWAY_TIMEOUT, "timeout_exception"),
            AppError::Unauthorized => {
                ErrorInfo::new(StatusCode::UNAUTHORIZED, "security_exception")
            }
            AppError::Forbidden => ErrorInfo::new(StatusCode::FORBIDDEN, "security_exception"),
            AppError::PayloadTooLarge(_) => {
                ErrorInfo::new(StatusCode::PAYLOAD_TOO_LARGE, "content_too_long_exception")
            }
            AppError::IndexShutdown { .. }
            | AppError::DocumentDecode { .. }
            | AppError::AggregationResult { .. }
            | AppError::InvalidStoredSource { .. }
            | AppError::SpawnWriter(_)
            | AppError::StoredJson(_)
            | AppError::SerializeJson(_)
            | AppError::Io(_)
            | AppError::ReadMetadata { .. }
            | AppError::ParseMetadata { .. }
            | AppError::Tantivy(_)
            | AppError::Worker(_)
            | AppError::Internal(_) => ErrorInfo {
                internal: true,
                ..ErrorInfo::new(StatusCode::INTERNAL_SERVER_ERROR, "internal_server_error")
            },
        }
    }
}
