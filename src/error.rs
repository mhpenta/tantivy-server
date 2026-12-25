use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Serialize;

pub type Result<T> = std::result::Result<T, AppError>;

#[derive(Debug, thiserror::Error)]
pub enum AppError {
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

    #[error("unauthorized")]
    Unauthorized,

    #[error("this operation requires an administrative API key")]
    Forbidden,

    #[error("{0}")]
    RequestLimit(&'static str),

    #[error("payload too large: {0}")]
    PayloadTooLarge(String),

    #[error("corrupt stored document: {0}")]
    StoredJson(#[source] serde_json::Error),

    #[error("JSON serialization failed: {0}")]
    SerializeJson(#[source] serde_json::Error),

    #[error("filesystem error: {0}")]
    Io(#[from] std::io::Error),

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

#[derive(Debug, Serialize)]
struct EsErrorDetail<'a> {
    #[serde(rename = "type")]
    error_type: &'static str,
    reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    index: Option<&'a str>,
}

#[derive(Debug, Serialize)]
pub(crate) struct EsErrorResponse<'a> {
    error: EsErrorDetail<'a>,
    status: u16,
}

/// HTTP and Elasticsearch classification of an application error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ErrorInfo<'a> {
    pub status: StatusCode,
    pub kind: &'static str,
    pub index: Option<&'a str>,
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
    // JSON errors also come from storage and response serialization. Only
    // request decoders should report them as client errors.
    pub(crate) fn invalid_json(err: serde_json::Error) -> Self {
        Self::Invalid(format!("json parse error: {err}"))
    }

    pub fn status_and_type(&self) -> ErrorInfo<'_> {
        match self {
            AppError::Invalid(_) | AppError::QueryShard(_) => {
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
            AppError::Timeout => ErrorInfo::new(StatusCode::GATEWAY_TIMEOUT, "timeout_exception"),
            AppError::Unauthorized => {
                ErrorInfo::new(StatusCode::UNAUTHORIZED, "security_exception")
            }
            AppError::Forbidden => ErrorInfo::new(StatusCode::FORBIDDEN, "security_exception"),
            AppError::PayloadTooLarge(_) => {
                ErrorInfo::new(StatusCode::PAYLOAD_TOO_LARGE, "content_too_long_exception")
            }
            AppError::IndexShutdown { .. }
            | AppError::StoredJson(_)
            | AppError::SerializeJson(_)
            | AppError::Io(_)
            | AppError::Tantivy(_)
            | AppError::Worker(_)
            | AppError::Internal(_) => ErrorInfo {
                internal: true,
                ..ErrorInfo::new(StatusCode::INTERNAL_SERVER_ERROR, "internal_server_error")
            },
        }
    }
}

impl AppError {
    pub(crate) fn es_body(&self) -> EsErrorResponse<'_> {
        let ErrorInfo {
            status,
            kind,
            index,
            internal,
        } = self.status_and_type();
        let reason = if internal && !cfg!(debug_assertions) {
            "internal server error".to_string()
        } else {
            self.to_string()
        };
        EsErrorResponse {
            error: EsErrorDetail {
                error_type: kind,
                reason,
                index,
            },
            status: status.as_u16(),
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let info = self.status_and_type();
        let status = info.status;
        let internal_detail = info.internal.then(|| self.to_string());
        let body = self.es_body();
        let mut resp = (status, Json(body)).into_response();
        if let Some(detail) = internal_detail {
            resp.extensions_mut()
                .insert(crate::logging::LoggedError(detail));
        }
        resp
    }
}
