pub mod cluster;
pub mod document;
pub mod index;
pub mod search;
pub mod snapshot;
pub mod v1;

use std::sync::Arc;
use std::time::Instant;

use axum::extract::{DefaultBodyLimit, MatchedPath, Request, State};
use axum::http::{header, HeaderName, HeaderValue, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use axum::Router;
use tower_http::compression::CompressionLayer;
use tower_http::cors::{Any, CorsLayer};
use tower_http::decompression::RequestDecompressionLayer;
use tower_http::limit::RequestBodyLimitLayer;
use tower_http::timeout::TimeoutLayer;
use uuid::Uuid;

use crate::backup::BackupManager;
use crate::config::Config;
use crate::engine::Engine;
use crate::error::AppError;
use crate::metrics::Metrics;

#[derive(Clone)]
pub struct AppState {
    pub engine: Arc<Engine>,
    pub config: Arc<Config>,
    pub metrics: Arc<Metrics>,
    pub snapshots: Option<Arc<BackupManager>>,
    pub version: String,
}

pub fn build_router(state: AppState) -> Router {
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
        .route("/_cluster/health/{index}", get(cluster::cluster_health_index))
        .route("/_nodes", get(cluster::nodes))
        .route("/_cat/indices", get(cluster::cat_indices))
        .route("/_stats", get(cluster::stats_all))
        // Aliases (cluster-level)
        .route("/_alias", get(index::get_aliases_all))
        .route("/_aliases", get(index::get_aliases_all).post(index::update_aliases))
        .route(
            "/_alias/{alias}",
            get(index::get_alias_by_name).head(index::head_alias_by_name),
        )
        // Cluster-level bulk / search / scroll / count
        .route("/_bulk", post(document::bulk_all).put(document::bulk_all))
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

    // Restore is exempt from per-request timeout so multi-GB restores can finish cleanly.
    Router::new()
        .route(
            "/_snapshot/{snapshot}/_restore",
            post(snapshot::restore_snapshot),
        )
        .merge(timed_routes)
        // Middleware stack (outermost runs first)
        .layer(middleware::from_fn_with_state(state.clone(), auth_middleware))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            metrics_middleware,
        ))
        .layer(middleware::from_fn(es_headers_and_request_id))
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
        .allow_headers(Any);
    if origins.is_empty() || origins.iter().any(|o| o == "*") {
        base.allow_origin(Any)
    } else {
        let parsed: Vec<HeaderValue> = origins
            .iter()
            .filter_map(|o| HeaderValue::from_str(o).ok())
            .collect();
        base.allow_origin(parsed)
    }
}

async fn metrics_middleware(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    let started = Instant::now();
    let method = req.method().as_str().to_string();
    let route = req
        .extensions()
        .get::<MatchedPath>()
        .map(|p| p.as_str().to_string())
        .unwrap_or_else(|| "unmatched".to_string());
    let resp = next.run(req).await;
    state
        .metrics
        .observe_request(&method, &route, resp.status().as_u16(), started.elapsed());
    resp
}

async fn es_headers_and_request_id(req: Request, next: Next) -> Response {
    let req_id_header = HeaderName::from_static("x-request-id");
    let req_id = req
        .headers()
        .get(&req_id_header)
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty() && s.len() <= 128)
        .map(|s| s.to_string())
        .unwrap_or_else(|| Uuid::new_v4().to_string());

    let mut resp = next.run(req).await;
    resp.headers_mut().insert(
        HeaderName::from_static("x-elastic-product"),
        HeaderValue::from_static("Elasticsearch"),
    );
    if let Ok(val) = HeaderValue::from_str(&req_id) {
        resp.headers_mut().insert(req_id_header, val);
    }
    resp
}

async fn auth_middleware(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    if !state.config.auth.enabled {
        return next.run(req).await;
    }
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

    if token.is_empty() || !state.config.auth.api_keys.iter().any(|k| k == token) {
        return AppError::Unauthorized.into_response();
    }
    next.run(req).await
}

pub fn split_index_names(raw: &str) -> Vec<String> {
    let mut out = Vec::new();
    for part in raw.split(',') {
        let trimmed = part.trim();
        if !trimmed.is_empty() && !out.iter().any(|x| x == trimmed) {
            out.push(trimmed.to_string());
        }
    }
    out
}

pub fn decode_path_segment(raw: &str) -> String {
    percent_encoding::percent_decode_str(raw)
        .decode_utf8_lossy()
        .into_owned()
}
