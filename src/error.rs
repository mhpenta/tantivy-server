use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Serialize;

pub type Result<T> = std::result::Result<T, AppError>;

#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error("{0}")]
    Invalid(String),

    #[error("alias '{0}' must target exactly one index")]
    AmbiguousAlias(String),

    #[error("no such index [{0}]")]
    IndexNotFound(String),

    #[error("index [{0}] already exists")]
    IndexExists(String),

    #[error("index [{0}] is closed")]
    IndexClosed(String),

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

    #[error("payload too large: {0}")]
    PayloadTooLarge(String),

    #[error("corrupt stored document: {0}")]
    StoredJson(#[source] serde_json::Error),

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

impl From<serde_json::Error> for AppError {
    fn from(err: serde_json::Error) -> Self {
        AppError::Invalid(format!("json parse error: {err}"))
    }
}

#[derive(Debug, Serialize)]
struct EsErrorDetail {
    #[serde(rename = "type")]
    error_type: &'static str,
    reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    index: Option<String>,
}

#[derive(Debug, Serialize)]
struct EsErrorResponse {
    error: EsErrorDetail,
    status: u16,
}

impl AppError {
    pub fn status_and_type(&self) -> (StatusCode, &'static str, Option<String>, bool) {
        match self {
            AppError::Invalid(_) => (StatusCode::BAD_REQUEST, "parsing_exception", None, false),
            AppError::AmbiguousAlias(_) => (
                StatusCode::BAD_REQUEST,
                "illegal_argument_exception",
                None,
                false,
            ),
            AppError::IndexNotFound(idx) => (
                StatusCode::NOT_FOUND,
                "index_not_found_exception",
                Some(idx.clone()),
                false,
            ),
            AppError::IndexExists(idx) => (
                StatusCode::BAD_REQUEST,
                "resource_already_exists_exception",
                Some(idx.clone()),
                false,
            ),
            AppError::IndexClosed(idx) => (
                StatusCode::BAD_REQUEST,
                "index_closed_exception",
                Some(idx.clone()),
                false,
            ),
            AppError::DocumentNotFound(idx, _) => (
                StatusCode::NOT_FOUND,
                "document_missing_exception",
                Some(idx.clone()),
                false,
            ),
            AppError::DocumentExists(idx, _) => (
                StatusCode::CONFLICT,
                "version_conflict_engine_exception",
                Some(idx.clone()),
                false,
            ),
            AppError::NotFound(_) => (
                StatusCode::NOT_FOUND,
                "resource_not_found_exception",
                None,
                false,
            ),
            AppError::Conflict(_) => (StatusCode::CONFLICT, "illegal_state_exception", None, false),
            AppError::ScrollNotFound => (
                StatusCode::NOT_FOUND,
                "search_context_missing_exception",
                None,
                false,
            ),
            AppError::TooManyScrolls => (
                StatusCode::TOO_MANY_REQUESTS,
                "too_many_requests",
                None,
                false,
            ),
            AppError::ServiceUnavailable(_) => (
                StatusCode::SERVICE_UNAVAILABLE,
                "snapshot_exception",
                None,
                false,
            ),
            AppError::Timeout => (
                StatusCode::GATEWAY_TIMEOUT,
                "timeout_exception",
                None,
                false,
            ),
            AppError::Unauthorized => (StatusCode::UNAUTHORIZED, "security_exception", None, false),
            AppError::PayloadTooLarge(_) => (
                StatusCode::PAYLOAD_TOO_LARGE,
                "content_too_long_exception",
                None,
                false,
            ),
            AppError::StoredJson(_)
            | AppError::Io(_)
            | AppError::Tantivy(_)
            | AppError::Worker(_)
            | AppError::Internal(_) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_server_error",
                None,
                true,
            ),
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, error_type, index, is_internal) = self.status_and_type();
        let internal_detail = if is_internal {
            Some(self.to_string())
        } else {
            None
        };
        let reason = if is_internal {
            #[cfg(debug_assertions)]
            {
                self.to_string()
            }
            #[cfg(not(debug_assertions))]
            {
                "internal server error".to_string()
            }
        } else {
            self.to_string()
        };
        let body = EsErrorResponse {
            error: EsErrorDetail {
                error_type,
                reason,
                index,
            },
            status: status.as_u16(),
        };
        let mut resp = (status, Json(body)).into_response();
        if let Some(detail) = internal_detail {
            resp.extensions_mut()
                .insert(crate::logging::LoggedError(detail));
        }
        resp
    }
}
