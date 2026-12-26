use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Serialize;

use crate::error::{AppError, ErrorInfo};

/// Convert an engine error to an Elasticsearch HTTP response, including
/// redaction of internal details and the request logging extension.
/// Handlers returning [`ApiResult`] can propagate engine errors with `?`.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct ApiError(#[from] pub AppError);

/// Result type for Axum handlers that can return an engine error.
pub type ApiResult<T> = std::result::Result<T, ApiError>;

#[derive(Debug, Serialize)]
struct EsErrorDetail<'a> {
    #[serde(rename = "type")]
    error_type: &'static str,
    reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    index: Option<&'a str>,
}

#[derive(Debug, Serialize)]
pub(super) struct EsErrorResponse<'a> {
    error: EsErrorDetail<'a>,
    status: u16,
}

pub(super) fn es_body(error: &AppError) -> EsErrorResponse<'_> {
    let ErrorInfo {
        status,
        kind,
        index,
        internal,
    } = error.status_and_type();
    let reason = if matches!(error, AppError::Forbidden) {
        "this operation requires an administrative API key".to_string()
    } else if internal && !cfg!(debug_assertions) {
        "internal server error".to_string()
    } else {
        error.to_string()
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

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let info = self.0.status_and_type();
        let status = info.status;
        let internal_detail = info.internal.then(|| self.to_string());
        let body = es_body(&self.0);
        let mut resp = (status, Json(body)).into_response();
        if let Some(detail) = internal_detail {
            resp.extensions_mut()
                .insert(crate::logging::LoggedError(detail));
        }
        resp
    }
}
