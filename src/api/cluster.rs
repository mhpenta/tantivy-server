use axum::extract::{Path, State};
use axum::http::{header, StatusCode};
use axum::response::IntoResponse;
use axum::Json;
use serde_json::{json, Map, Value};

use crate::api::{index_selection, split_index_names, SharedState};
use crate::engine::index::IndexStatus;
use crate::error::Result;

const BUILD_HASH: &str = env!("TANTIVY_SERVER_GIT_REVISION");

pub async fn root(State(state): State<SharedState>) -> Json<Value> {
    Json(json!({
        "name": "tantivy-server",
        "cluster_name": "tantivy-server",
        "tagline": "You Know, for Search",
        "version": {
            "number": "8.13.0",
            "build_flavor": "tantivy-server",
            "build_hash": BUILD_HASH,
            "server_version": state.version,
            "lucene_version": "tantivy-0.27"
        }
    }))
}

pub async fn head_root() -> StatusCode {
    StatusCode::OK
}

pub async fn live() -> Json<Value> {
    Json(json!({ "status": "alive" }))
}

pub async fn metrics(State(state): State<SharedState>) -> impl IntoResponse {
    let infos = state.engine.list_index_infos().await;
    let active_scrolls = state.engine.active_scroll_count();
    let out = state.metrics.render_prometheus(&infos, active_scrolls);
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        out,
    )
}

pub async fn health(State(state): State<SharedState>) -> impl IntoResponse {
    let report = state.engine.health().await;
    let status = if report.ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (status, Json(report))
}

pub async fn cluster_health(State(state): State<SharedState>) -> Json<Value> {
    let report = state.engine.health().await;
    Json(json!({
        "cluster_name": "tantivy-server",
        "status": report.status,
        "timed_out": false,
        "number_of_nodes": 1,
        "number_of_data_nodes": 1,
        "active_primary_shards": report.open_count,
        "active_shards": report.open_count,
        "relocating_shards": 0,
        "initializing_shards": 0,
        "unassigned_shards": 0
    }))
}

pub async fn cluster_health_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
) -> Result<Json<Value>> {
    let names = split_index_names(&index)?;
    let resolved = state
        .engine
        .resolve_index_names(index_selection(&names))
        .await?;
    Ok(Json(json!({
        "cluster_name": "tantivy-server",
        "status": "green",
        "timed_out": false,
        "number_of_nodes": 1,
        "number_of_data_nodes": 1,
        "active_primary_shards": resolved.len(),
        "active_shards": resolved.len()
    })))
}

pub async fn nodes(State(state): State<SharedState>) -> Json<Value> {
    Json(json!({
        "_nodes": { "total": 1, "successful": 1, "failed": 0 },
        "cluster_name": "tantivy-server",
        "nodes": {
            "local": {
                "name": "tantivy-server",
                "version": state.version,
                "build_hash": BUILD_HASH
            }
        }
    }))
}

pub async fn cat_indices(State(state): State<SharedState>) -> Json<Value> {
    let infos = state.engine.list_index_infos().await;
    let rows: Vec<Value> = infos
        .into_iter()
        .map(|i| {
            json!({
                "health": if i.state == IndexStatus::Open { "green" } else { "yellow" },
                "status": i.state,
                "index": i.name,
                "uuid": i.uuid,
                "pri": "1",
                "rep": "0",
                "docs.count": i.doc_count.to_string(),
                "store.size": format!("{}b", i.disk_size_bytes)
            })
        })
        .collect();
    Json(Value::Array(rows))
}

pub async fn stats_all(State(state): State<SharedState>) -> Json<Value> {
    let infos = state.engine.list_index_infos().await;
    Json(format_stats(infos))
}

pub async fn stats_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
) -> Result<Json<Value>> {
    let names = split_index_names(&index)?;
    let infos = state.engine.index_infos(index_selection(&names)).await?;
    Ok(Json(format_stats(infos)))
}

fn format_stats(infos: Vec<crate::engine::index::IndexInfo>) -> Value {
    let mut total_docs = 0u64;
    let mut total_deleted = 0u64;
    let mut total_segments = 0usize;
    let mut total_bytes = 0u64;
    let mut indices_obj = Map::new();
    for info in infos {
        total_docs += info.doc_count;
        total_deleted += info.deleted_docs;
        total_segments += info.segment_count;
        total_bytes += info.disk_size_bytes;
        indices_obj.insert(
            info.name,
            json!({
                "uuid": info.uuid,
                "primaries": {
                    "docs": { "count": info.doc_count, "deleted": info.deleted_docs },
                    "store": { "size_in_bytes": info.disk_size_bytes },
                    "segments": { "count": info.segment_count }
                },
                "total": {
                    "docs": { "count": info.doc_count, "deleted": info.deleted_docs },
                    "store": { "size_in_bytes": info.disk_size_bytes },
                    "segments": { "count": info.segment_count }
                }
            }),
        );
    }
    json!({
        "_shards": { "total": indices_obj.len(), "successful": indices_obj.len(), "failed": 0 },
        "_all": {
            "primaries": {
                "docs": { "count": total_docs, "deleted": total_deleted },
                "store": { "size_in_bytes": total_bytes },
                "segments": { "count": total_segments }
            },
            "total": {
                "docs": { "count": total_docs, "deleted": total_deleted },
                "store": { "size_in_bytes": total_bytes },
                "segments": { "count": total_segments }
            }
        },
        "indices": indices_obj
    })
}
