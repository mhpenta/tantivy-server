//! Elasticsearch and V1 HTTP compatibility tests.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tempfile::TempDir;
use tower::ServiceExt;

use tantivy_server::api::{build_router, AppState};
use tantivy_server::backup::BackupManager;
use tantivy_server::config::{BackupConfig, Config, DataConfig, WriterConfig};
use tantivy_server::engine::Engine;
use tantivy_server::metrics::Metrics;

mod access;
mod bulk;
mod dates;
mod deletions;
mod diagnostics;
mod documents;
mod http;
mod indices;
mod queries;
mod query_options;
mod reports;
mod research;
mod search;
mod snapshots;
mod storage;
mod v1;

fn test_app(dir: &TempDir) -> (axum::Router, Arc<Engine>) {
    test_app_with_backup(dir, None)
}

fn test_app_with_backup(
    dir: &TempDir,
    backup_cfg: Option<BackupConfig>,
) -> (axum::Router, Arc<Engine>) {
    test_app_with_data(
        DataConfig {
            dir: dir.path().to_path_buf(),
            ..Default::default()
        },
        backup_cfg,
    )
}

fn test_app_with_data(
    data: DataConfig,
    backup_cfg: Option<BackupConfig>,
) -> (axum::Router, Arc<Engine>) {
    let mut cfg = Config {
        data,
        writer: WriterConfig {
            heap_mb: 32,
            num_threads: 1,
            commit_interval_ms: 200,
            group_commit_window_ms: 2,
        },
        ..Default::default()
    };
    if let Some(b) = backup_cfg {
        cfg.backup = b;
    }
    let metrics = Arc::new(Metrics::new());
    let engine = Arc::new(Engine::open(cfg.data.clone(), cfg.writer.clone()).expect("open engine"));
    let snapshots = BackupManager::from_config(
        cfg.backup.clone(),
        Arc::clone(&engine),
        Arc::clone(&metrics),
    )
    .expect("init backup manager")
    .map(Arc::new);
    let router = build_router(AppState {
        engine: Arc::clone(&engine),
        config: Arc::new(cfg),
        metrics,
        snapshots,
        version: "test".to_string(),
    });
    (router, engine)
}

async fn send_json(
    app: &axum::Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value, axum::http::HeaderMap) {
    let req_body = match body {
        Some(v) => Body::from(serde_json::to_vec(&v).unwrap()),
        None => Body::empty(),
    };
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .body(req_body)
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or_else(|e| {
            panic!(
                "invalid json ({status}): {e} body={}",
                String::from_utf8_lossy(&bytes)
            )
        })
    };
    (status, json, headers)
}

async fn send_raw(
    app: &axum::Router,
    method: Method,
    uri: &str,
    body: &str,
) -> (StatusCode, Value) {
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/x-ndjson")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json: Value = serde_json::from_slice(&bytes).unwrap();
    (status, json)
}

async fn request_ok(app: &axum::Router, method: Method, uri: &str, body: Option<Value>) -> Value {
    let (status, response, _) = send_json(app, method, uri, body).await;
    assert!(
        status.is_success(),
        "{uri} returned {status} with {response}"
    );
    response
}

async fn seed(app: &axum::Router, name: &str) {
    let mapping = json!({"mappings":{"properties":{
        "body":{"type":"text"}, "company_id":{"type":"long"},
        "company":{"properties":{"name":{"type":"keyword"}, "ticker":{"type":"keyword"}}}
    }}});
    request_ok(app, Method::PUT, &format!("/{name}"), Some(mapping)).await;
    let data = r#"{"index":{"_id":"a"}}
{"company_id":1,"body":"risk risk risk risk risk","company":{"name":"Acme","ticker":"ACME"},"owners":[{"name":"Nancy","other":1},{"name":"Sam","other":2}]}
{"index":{"_id":"b"}}
{"company_id":2,"body":"risk in the market outlook plus some more really long text with terms and earnings of the fiscal year"}
{"index":{"_id":"c"}}
{"company_id":3,"body":"market earnings"}
"#;
    let (s, bulk) = send_raw(
        app,
        Method::POST,
        &format!("/{name}/_bulk?refresh=true"),
        data,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(bulk["errors"], false, "{bulk}");
}
