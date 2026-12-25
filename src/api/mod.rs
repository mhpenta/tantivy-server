mod bulk;
mod cluster;
mod diagnostics;
mod document;
mod index;
mod json;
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
use axum::routing::{delete, get, post, put};
use axum::Router;
use sha2::{Digest, Sha256};
use subtle::{Choice, ConstantTimeEq};
use tower_http::catch_panic::CatchPanicLayer;
use tower_http::compression::CompressionLayer;
use tower_http::cors::{AllowHeaders, Any, CorsLayer};
use tower_http::decompression::RequestDecompressionLayer;
use tower_http::limit::RequestBodyLimitLayer;
use tower_http::timeout::TimeoutLayer;
use uuid::Uuid;

use crate::backup::BackupManager;
use crate::config::Config;
use crate::engine::{Engine, IndexSelection};
use crate::error::AppError;
use crate::logging::{extract_index_name, is_quiet_path, LoggedError, RequestId};
use crate::metrics::Metrics;

#[derive(Clone)]
pub struct AppState {
    pub engine: Arc<Engine>,
    pub config: Arc<Config>,
    pub metrics: Arc<Metrics>,
    pub snapshots: Option<Arc<BackupManager>>,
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

pub type SharedState = Arc<AppState>;

pub fn build_router(state: AppState) -> Router {
    let state = Arc::new(state);
    let auth_keys: AuthKeys = state.config.auth.enabled.then(|| {
        state
            .config
            .auth
            .api_keys
            .iter()
            .map(|key| Sha256::digest(key.as_bytes()).into())
            .collect()
    });
    let cors = build_cors(&state.config.cors.allowed_origins);
    let max_body = state.config.server.max_request_body_bytes();
    let timeout = state.config.server.request_timeout();

    // Standard routes subject to the global request timeout.
    let timed_routes = Router::new()
        // Cluster & operational endpoints
        .route("/", get(cluster::root).head(cluster::head_root))
        .route("/_live", get(cluster::live))
        .route("/_ready", get(cluster::health))
        .route("/_health", get(cluster::health))
        .route("/_metrics", get(cluster::metrics))
        .route("/_cluster/health", get(cluster::cluster_health))
        .route(
            "/_cluster/health/{index}",
            get(cluster::cluster_health_index),
        )
        .route("/_nodes", get(cluster::nodes))
        .route("/_cat/indices", get(cluster::cat_indices))
        .route("/_stats", get(cluster::stats_all))
        .route(
            "/_disk_usage",
            get(index::disk_usage_all).post(index::disk_usage_all),
        )
        // Aliases (cluster-level)
        .route("/_alias", get(index::get_aliases_all))
        .route(
            "/_aliases",
            get(index::get_aliases_all).post(index::update_aliases),
        )
        .route(
            "/_alias/{alias}",
            get(index::get_alias_by_name).head(index::head_alias_by_name),
        )
        // Cluster-level bulk / search / scroll / count
        .route("/_bulk", post(document::bulk_all).put(document::bulk_all))
        .route(
            "/_msearch",
            get(search::msearch::all).post(search::msearch::all),
        )
        .route(
            "/{index}/_msearch",
            get(search::msearch::indexed).post(search::msearch::indexed),
        )
        .route("/_search", get(search::search_all).post(search::search_all))
        .route(
            "/_search/scroll",
            get(search::continue_scroll)
                .post(search::continue_scroll)
                .delete(search::clear_scroll),
        )
        .route(
            "/_search/scroll/{scroll_id}",
            delete(search::clear_scroll_by_id),
        )
        .route("/_count", get(search::count_all).post(search::count_all))
        .route(
            "/_field_caps",
            get(diagnostics::field_caps).post(diagnostics::field_caps),
        )
        .route(
            "/{index}/_field_caps",
            get(diagnostics::field_caps).post(diagnostics::field_caps),
        )
        .route(
            "/_analyze",
            get(diagnostics::analyze).post(diagnostics::analyze),
        )
        .route(
            "/{index}/_analyze",
            get(diagnostics::analyze).post(diagnostics::analyze),
        )
        .route(
            "/_validate/query",
            get(diagnostics::validate).post(diagnostics::validate),
        )
        .route(
            "/{index}/_validate/query",
            get(diagnostics::validate).post(diagnostics::validate),
        )
        // Snapshot list / trigger / status (restore is exempt from timeout below)
        .route("/_snapshot", get(snapshot::list_snapshots))
        .route("/_snapshot/{snapshot}", post(snapshot::create_snapshot))
        .route(
            "/_snapshot/{snapshot}/_status",
            get(snapshot::snapshot_status),
        )
        // Native /v1 API (registered before /{index}; "v1" is a reserved index name)
        .route("/v1/indexes", get(v1::list_indexes))
        .route(
            "/v1/indexes/{index}",
            put(v1::create_index)
                .get(v1::get_index)
                .delete(v1::delete_index),
        )
        .route("/v1/indexes/{index}/documents", post(v1::create_document))
        .route(
            "/v1/indexes/{index}/documents/{*id}",
            put(v1::put_document)
                .get(v1::get_document)
                .patch(v1::update_document)
                .delete(v1::delete_document),
        )
        .route(
            "/v1/indexes/{index}/delete_by_query",
            post(v1::delete_by_query),
        )
        .route("/v1/bulk", post(v1::bulk))
        .route("/v1/search", post(v1::search))
        // Index-level lifecycle & stats
        .route(
            "/{index}",
            put(index::create_index)
                .get(index::get_index)
                .head(index::head_index)
                .delete(index::delete_index),
        )
        .route("/{index}/_open", post(index::open_index))
        .route("/{index}/_close", post(index::close_index))
        .route("/{index}/_refresh", post(index::refresh_index))
        .route("/{index}/_stats", get(cluster::stats_index))
        .route(
            "/{index}/_disk_usage",
            get(index::disk_usage_index).post(index::disk_usage_index),
        )
        // Index-level aliases
        .route("/{index}/_alias", get(index::get_index_aliases))
        .route("/{index}/_aliases", get(index::get_index_aliases))
        .route(
            "/{index}/_alias/{alias}",
            get(index::get_index_alias)
                .head(index::head_index_alias)
                .put(index::put_index_alias)
                .post(index::put_index_alias)
                .delete(index::delete_index_alias),
        )
        .route(
            "/{index}/_aliases/{alias}",
            get(index::get_index_alias)
                .head(index::head_index_alias)
                .put(index::put_index_alias)
                .post(index::put_index_alias)
                .delete(index::delete_index_alias),
        )
        // Documents, bulk, delete_by_query
        .route(
            "/{index}/_bulk",
            post(document::bulk_index).put(document::bulk_index),
        )
        .route("/{index}/_delete_by_query", post(document::delete_by_query))
        .route("/{index}/_doc", post(document::create_auto_id))
        .route(
            "/{index}/_doc/{*id}",
            put(document::put_document)
                .post(document::put_document)
                .get(document::get_document)
                .delete(document::delete_document),
        )
        .route(
            "/{index}/_create/{*id}",
            put(document::create_document).post(document::create_document),
        )
        .route("/{index}/_update/{*id}", post(document::update_document))
        // Index-level search & count
        .route(
            "/{index}/_search",
            get(search::search_index).post(search::search_index),
        )
        .route(
            "/{index}/_count",
            get(search::count_index).post(search::count_index),
        )
        .layer(TimeoutLayer::with_status_code(
            StatusCode::GATEWAY_TIMEOUT,
            timeout,
        ));

    // Restore and force-merge are exempt from per-request timeout so large operations finish cleanly.
    Router::new()
        .route(
            "/_snapshot/{snapshot}/_restore",
            post(snapshot::restore_snapshot),
        )
        .route("/_forcemerge", post(index::forcemerge_all))
        .route("/{index}/_forcemerge", post(index::forcemerge_index))
        .merge(timed_routes)
        // Middleware stack (bottom layers run outermost / first on incoming requests)
        .layer(CatchPanicLayer::custom(handle_panic))
        .layer(middleware::from_fn_with_state(auth_keys, auth_middleware))
        .layer(middleware::from_fn_with_state(
            state.clone(),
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
    AppError::Internal(detail).into_response()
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
    let duration_ms = duration.as_millis() as u64;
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

// Precompute fixed-width values so neither key length nor a match's
// position in the configured list changes the comparison work.
type AuthKeys = Option<Arc<[[u8; 32]]>>;

async fn auth_middleware(State(keys): State<AuthKeys>, req: Request, next: Next) -> Response {
    let Some(keys) = keys else {
        return next.run(req).await;
    };
    let auth_header = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let token = auth_header
        .strip_prefix("Bearer ")
        .or_else(|| auth_header.strip_prefix("ApiKey "))
        .unwrap_or("")
        .trim();

    let candidate: [u8; 32] = Sha256::digest(token.as_bytes()).into();
    let mut matched = Choice::from(0);
    for key in keys.iter() {
        matched |= key.ct_eq(&candidate);
    }
    if token.is_empty() || !bool::from(matched) {
        return AppError::Unauthorized.into_response();
    }
    next.run(req).await
}

/// Parse a path that explicitly supplies index or alias names.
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
