mod access;
mod bulk;
mod cluster;
mod diagnostics;
mod document;
mod error;
mod index;
mod json;
mod routes;
mod search;
mod snapshot;
mod v1;

use std::sync::Arc;
use std::time::Instant;

use axum::body::HttpBody;
use axum::extract::{DefaultBodyLimit, MatchedPath, Request, State};
use axum::http::{header, HeaderName, HeaderValue, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::Router;
use tower_http::catch_panic::CatchPanicLayer;
use tower_http::compression::CompressionLayer;
use tower_http::cors::{AllowHeaders, Any, CorsLayer};
use tower_http::decompression::RequestDecompressionLayer;
use tower_http::limit::RequestBodyLimitLayer;
use tower_http::timeout::TimeoutLayer;
use uuid::Uuid;

pub use error::{ApiError, ApiResult};

use crate::backup::BackupManager;
use crate::config::Config;
use crate::engine::{Engine, IndexSelection};
use crate::error::AppError;
use crate::logging::{extract_index_name, is_quiet_path, LoggedError, RequestId};
use crate::metrics::Metrics;

/// Services and configuration shared by HTTP handlers.
#[derive(Clone)]
pub struct AppState {
    /// Engine used for all index and search requests.
    pub engine: Engine,
    /// Validated server configuration.
    pub config: Arc<Config>,
    /// Request and operation counters.
    pub metrics: Arc<Metrics>,
    /// Snapshot service when a backup store is configured.
    pub snapshots: Option<Arc<BackupManager>>,
    /// Version advertised by the server.
    pub version: String,
}

impl std::fmt::Debug for AppState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Configuration can contain API keys.
        f.debug_struct("AppState")
            .field("version", &self.version)
            .field("engine", &self.engine)
            .field("snapshots", &self.snapshots)
            .finish_non_exhaustive()
    }
}

/// Reference-counted state shared across routes.
pub type SharedState = Arc<AppState>;

/// Build the HTTP routes and middleware using the supplied services.
pub fn build_router(state: AppState) -> Router {
    let state = Arc::new(state);
    let access = Arc::new(access::Access::new(&state.config));
    let cors = build_cors(&state.config.cors.allowed_origins);
    let max_body = state.config.server.max_request_body_bytes();
    let timeout = state.config.server.request_timeout();

    let timed_routes = routes::standard().layer(TimeoutLayer::with_status_code(
        StatusCode::GATEWAY_TIMEOUT,
        timeout,
    ));

    // Restore and force-merge are exempt from per-request timeout so large operations finish cleanly.
    routes::long_running()
        .merge(timed_routes)
        // Middleware stack (bottom layers run outermost / first on incoming requests)
        .layer(CatchPanicLayer::custom(handle_panic))
        .layer(middleware::from_fn_with_state(access, access::admit))
        .layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            request_observability_middleware,
        ))
        .layer(CompressionLayer::new())
        .layer(RequestDecompressionLayer::new())
        .layer(DefaultBodyLimit::max(max_body))
        .layer(RequestBodyLimitLayer::new(max_body))
        .layer(cors)
        .with_state(state)
}

fn build_cors(origins: &[String]) -> CorsLayer {
    let base = CorsLayer::new()
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::PATCH,
            Method::DELETE,
            Method::HEAD,
            Method::OPTIONS,
        ])
        // Browsers require Authorization to be named explicitly on preflight.
        .allow_headers(AllowHeaders::mirror_request());
    if origins.iter().any(|o| o == "*") {
        base.allow_origin(Any)
    } else {
        let parsed: Vec<HeaderValue> = origins
            .iter()
            .filter_map(|o| HeaderValue::from_str(o).ok())
            .collect();
        base.allow_origin(parsed)
    }
}

fn handle_panic(err: Box<dyn std::any::Any + Send + 'static>) -> Response {
    let detail = if let Some(s) = err.downcast_ref::<&str>() {
        format!("panic: {s}")
    } else if let Some(s) = err.downcast_ref::<String>() {
        format!("panic: {s}")
    } else {
        "panic: unknown payload".to_string()
    };
    ApiError(AppError::Internal(detail)).into_response()
}

async fn request_observability_middleware(
    State(state): State<SharedState>,
    mut req: Request,
    next: Next,
) -> Response {
    let request_id_header = HeaderName::from_static("x-request-id");
    let request_id = req
        .headers()
        .get(&request_id_header)
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty() && s.len() <= 128)
        .map(|s| s.to_string())
        .unwrap_or_else(|| Uuid::new_v4().to_string());

    req.extensions_mut().insert(RequestId(request_id.clone()));

    let started = Instant::now();
    let method = req.method().clone();
    let uri = req.uri().clone();
    let path = uri.path();
    let matched = req.extensions().get::<MatchedPath>().cloned();
    let route = matched.as_ref().map_or("unmatched", MatchedPath::as_str);
    let request_bytes = req
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);

    let mut resp = next.run(req).await;
    let duration = started.elapsed();
    let status = resp.status().as_u16();
    let response_bytes = resp
        .body()
        .size_hint()
        .exact()
        .or_else(|| {
            resp.headers()
                .get(header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u64>().ok())
        })
        .unwrap_or(0);
    let duration_ms = crate::millis(duration);
    let index = extract_index_name(path).unwrap_or_default();

    state
        .metrics
        .observe_request(method.as_str(), route, status, duration);

    let err_detail: Option<&str> = resp
        .extensions()
        .get::<LoggedError>()
        .map(|e| e.0.as_str())
        .or_else(|| {
            if status == StatusCode::GATEWAY_TIMEOUT.as_u16() {
                Some("request timed out")
            } else {
                None
            }
        });

    if status >= 500 {
        let error = err_detail.unwrap_or("internal server error");
        tracing::error!(
            request_id = %request_id,
            method = %method,
            route = %route,
            path = %path,
            status,
            duration_ms,
            request_bytes,
            response_bytes,
            index = %index,
            error = %error,
            "http request"
        );
    } else if is_quiet_path(path) && status < 400 {
        tracing::debug!(
            request_id = %request_id,
            method = %method,
            route = %route,
            path = %path,
            status,
            duration_ms,
            request_bytes,
            response_bytes,
            index = %index,
            "http request"
        );
    } else {
        tracing::info!(
            request_id = %request_id,
            method = %method,
            route = %route,
            path = %path,
            status,
            duration_ms,
            request_bytes,
            response_bytes,
            index = %index,
            "http request"
        );
    }

    resp.headers_mut().insert(
        HeaderName::from_static("x-elastic-product"),
        HeaderValue::from_static("Elasticsearch"),
    );
    if let Ok(val) = HeaderValue::from_str(&request_id) {
        resp.headers_mut().insert(request_id_header, val);
    }
    resp
}

/// Parse a path that explicitly supplies index or alias names.
///
/// # Errors
///
/// Rejects empty comma-separated components, including whitespace-only names.
pub fn split_index_names(raw: &str) -> crate::error::Result<Vec<String>> {
    let mut out = Vec::new();
    for part in raw.split(',') {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            return Err(AppError::Invalid(
                "index or alias name cannot be empty".into(),
            ));
        }
        if !out.iter().any(|x| x == trimmed) {
            out.push(trimmed.to_string());
        }
    }
    Ok(out)
}

// Wildcards are part of the HTTP syntax. A Rust caller selects all explicitly.
fn index_selection(names: &[String]) -> IndexSelection<'_> {
    match names {
        [name] if name == "_all" || name == "*" => IndexSelection::All,
        [name] => IndexSelection::One(name),
        names => IndexSelection::Names(names),
    }
}

/// Decode a raw URL segment. Axum's `Path` extractor already does this for handlers.
pub fn decode_path_segment(raw: &str) -> String {
    percent_encoding::percent_decode_str(raw)
        .decode_utf8_lossy()
        .into_owned()
}
