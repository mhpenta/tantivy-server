use std::time::Instant;

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::api::{decode_path_segment, AppState};
use crate::engine::index::{BulkAction, IndexInfo};
use crate::engine::writer::RefreshPolicy;
use crate::engine::CreateIndexRequest;
use crate::error::{AppError, Result};

fn render_v1_index(info: IndexInfo) -> Value {
    json!({
        "format_version": 1,
        "name": info.name,
        "uuid": info.uuid,
        "state": info.state,
        "doc_count": info.doc_count,
        "disk_size_bytes": info.disk_size_bytes,
        "created_at": info.created_at,
        "settings": info.settings,
        "mappings": info.mappings
    })
}

pub async fn list_indexes(State(state): State<AppState>) -> Json<Value> {
    let infos = state.engine.list_index_infos().await;
    let out: Vec<Value> = infos.into_iter().map(render_v1_index).collect();
    Json(Value::Array(out))
}

pub async fn create_index(
    State(state): State<AppState>,
    Path(index): Path<String>,
    body: Bytes,
) -> Result<(StatusCode, Json<Value>)> {
    let req: CreateIndexRequest = if body.is_empty() {
        CreateIndexRequest::default()
    } else {
        serde_json::from_slice(&body)?
    };
    let info = state.engine.create_index(&index, req).await?;
    Ok((StatusCode::CREATED, Json(render_v1_index(info))))
}

pub async fn get_index(
    State(state): State<AppState>,
    Path(index): Path<String>,
) -> Result<Json<Value>> {
    let managed = state.engine.get_index(&index).await?;
    let info = managed.info().await;
    Ok(Json(render_v1_index(info)))
}

pub async fn delete_index(
    State(state): State<AppState>,
    Path(index): Path<String>,
) -> Result<StatusCode> {
    state.engine.delete_index(&index).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn create_document(
    State(state): State<AppState>,
    Path(index): Path<String>,
    body: Bytes,
) -> Result<(StatusCode, Json<Value>)> {
    let id = Uuid::new_v4().to_string();
    write_document(state, index, id, body).await
}

pub async fn put_document(
    State(state): State<AppState>,
    Path((index, raw_id)): Path<(String, String)>,
    body: Bytes,
) -> Result<(StatusCode, Json<Value>)> {
    let id = decode_path_segment(&raw_id);
    write_document(state, index, id, body).await
}

async fn write_document(
    state: AppState,
    index: String,
    id: String,
    body: Bytes,
) -> Result<(StatusCode, Json<Value>)> {
    let source: Value = serde_json::from_slice(&body)?;
    if !source.is_object() {
        return Err(AppError::Invalid("document body must be a JSON object".into()));
    }
    let managed = state.engine.get_index(&index).await?;
    let created = managed
        .put_document(&id, source, false, RefreshPolicy::WaitFor)
        .await?;
    state.metrics.record_index_operation(&index, "index");
    let (status, result) = if created {
        (StatusCode::CREATED, "created")
    } else {
        (StatusCode::OK, "updated")
    };
    Ok((
        status,
        Json(json!({
            "index": index,
            "id": id,
            "result": result
        })),
    ))
}

pub async fn get_document(
    State(state): State<AppState>,
    Path((index, raw_id)): Path<(String, String)>,
) -> Result<Json<Value>> {
    let id = decode_path_segment(&raw_id);
    let managed = state.engine.get_index(&index).await?;
    let doc = managed
        .get_document(&id)
        .await?
        .ok_or_else(|| AppError::DocumentNotFound(index.clone(), id.clone()))?;
    Ok(Json(json!({
        "index": index,
        "id": id,
        "source": doc
    })))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct V1UpdateRequest {
    doc: Value,
    #[serde(default)]
    upsert: bool,
}

pub async fn update_document(
    State(state): State<AppState>,
    Path((index, raw_id)): Path<(String, String)>,
    body: Bytes,
) -> Result<Json<Value>> {
    let id = decode_path_segment(&raw_id);
    let req: V1UpdateRequest = serde_json::from_slice(&body)?;
    if !req.doc.is_object() {
        return Err(AppError::Invalid("doc must be a JSON object".into()));
    }
    let managed = state.engine.get_index(&index).await?;
    let created = managed
        .update_document(&id, req.doc, req.upsert, RefreshPolicy::WaitFor)
        .await?;
    state.metrics.record_index_operation(&index, "update");
    Ok(Json(json!({
        "index": index,
        "id": id,
        "result": if created { "created" } else { "updated" }
    })))
}

pub async fn delete_document(
    State(state): State<AppState>,
    Path((index, raw_id)): Path<(String, String)>,
) -> Result<Json<Value>> {
    let id = decode_path_segment(&raw_id);
    let managed = state.engine.get_index(&index).await?;
    let existed = managed.delete_document(&id, RefreshPolicy::WaitFor).await?;
    if existed {
        state.metrics.record_index_operation(&index, "delete");
    }
    Ok(Json(json!({
        "index": index,
        "id": id,
        "result": if existed { "deleted" } else { "not_found" }
    })))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct V1DeleteByQueryRequest {
    query: Value,
}

pub async fn delete_by_query(
    State(state): State<AppState>,
    Path(index): Path<String>,
    body: Bytes,
) -> Result<Json<Value>> {
    let req: V1DeleteByQueryRequest = serde_json::from_slice(&body)?;
    let started = Instant::now();
    let managed = state.engine.get_index(&index).await?;
    let deleted = managed
        .delete_by_query(&req.query, RefreshPolicy::WaitFor)
        .await?;
    if deleted > 0 {
        state.metrics.record_index_operation(&index, "delete_by_query");
    }
    Ok(Json(json!({
        "took_ms": started.elapsed().as_millis() as u64,
        "deleted": deleted,
        "total": deleted
    })))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct V1BulkRequest {
    operations: Vec<V1BulkOp>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct V1BulkOp {
    action: String,
    index: String,
    #[serde(default)]
    id: String,
    #[serde(default)]
    document: Option<Value>,
}

pub async fn bulk(State(state): State<AppState>, body: Bytes) -> Result<Json<Value>> {
    let started = Instant::now();
    let req: V1BulkRequest = serde_json::from_slice(&body)?;
    let mut grouped: Vec<(String, Vec<BulkAction>)> = Vec::new();
    for (i, op) in req.operations.into_iter().enumerate() {
        if op.index.trim().is_empty() {
            return Err(AppError::Invalid(format!("operation {i}: index is required")));
        }
        let action = match op.action.as_str() {
            "index" => {
                let doc = op.document.ok_or_else(|| {
                    AppError::Invalid(format!("operation {i}: index requires document"))
                })?;
                if !doc.is_object() {
                    return Err(AppError::Invalid(format!(
                        "operation {i}: document must be a JSON object"
                    )));
                }
                let id = if op.id.is_empty() {
                    Uuid::new_v4().to_string()
                } else {
                    op.id
                };
                BulkAction::Index { id, source: doc }
            }
            "create" => {
                let doc = op.document.ok_or_else(|| {
                    AppError::Invalid(format!("operation {i}: create requires document"))
                })?;
                if !doc.is_object() {
                    return Err(AppError::Invalid(format!(
                        "operation {i}: document must be a JSON object"
                    )));
                }
                let id = if op.id.is_empty() {
                    Uuid::new_v4().to_string()
                } else {
                    op.id
                };
                BulkAction::Create { id, source: doc }
            }
            "delete" => {
                if op.id.is_empty() {
                    return Err(AppError::Invalid(format!(
                        "operation {i}: delete requires an id"
                    )));
                }
                BulkAction::Delete { id: op.id }
            }
            other => {
                return Err(AppError::Invalid(format!(
                    "operation {i}: unsupported action '{other}'"
                )));
            }
        };
        if let Some(last) = grouped.last_mut() {
            if last.0 == op.index {
                last.1.push(action);
                continue;
            }
        }
        grouped.push((op.index, vec![action]));
    }

    let results = state.engine.bulk_multi(grouped, RefreshPolicy::WaitFor).await?;
    let mut has_errors = false;
    let mut items = Vec::with_capacity(results.len());
    for r in results {
        if r.error.is_some() {
            has_errors = true;
        } else {
            state
                .metrics
                .record_index_operation(&r.index, &format!("bulk_{}", r.action));
        }
        let mut obj = serde_json::Map::new();
        obj.insert("action".into(), Value::String(r.action));
        obj.insert("index".into(), Value::String(r.index));
        obj.insert("id".into(), Value::String(r.id));
        obj.insert("status".into(), json!(r.status));
        if let Some(res) = r.result {
            obj.insert("result".into(), Value::String(res));
        }
        if let Some(err) = r.error {
            obj.insert("error".into(), err);
        }
        items.push(Value::Object(obj));
    }

    Ok(Json(json!({
        "took_ms": started.elapsed().as_millis() as u64,
        "errors": has_errors,
        "items": items
    })))
}

pub async fn search(State(state): State<AppState>, body: Bytes) -> Result<Json<Value>> {
    let req_val: Value = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&body)?
    };
    let obj = req_val
        .as_object()
        .ok_or_else(|| AppError::Invalid("v1 search body must be a JSON object".into()))?;
    let indexes: Vec<String> = obj
        .get("indexes")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect()
        })
        .unwrap_or_default();

    let es_resp = state.engine.search_es(&indexes, &req_val).await?;
    state.metrics.record_search(&indexes);

    let took_ms = es_resp.get("took").and_then(|v| v.as_u64()).unwrap_or(0);
    let total = es_resp["hits"]["total"]["value"].as_u64().unwrap_or(0);
    let max_score = es_resp["hits"].get("max_score").cloned();
    let raw_hits = es_resp["hits"]["hits"]
        .as_array()
        .cloned()
        .unwrap_or_default();

    let mut v1_hits = Vec::with_capacity(raw_hits.len());
    for h in raw_hits {
        let mut item = serde_json::Map::new();
        if let Some(idx) = h.get("_index") {
            item.insert("index".into(), idx.clone());
        }
        if let Some(id) = h.get("_id") {
            item.insert("id".into(), id.clone());
        }
        item.insert(
            "score".into(),
            h.get("_score")
                .and_then(|v| v.as_f64())
                .map(|s| json!(s))
                .unwrap_or_else(|| json!(0.0)),
        );
        if let Some(src) = h.get("_source") {
            if !src.as_object().map_or(false, |m| m.is_empty()) {
                item.insert("source".into(), src.clone());
            }
        }
        if let Some(hl) = h.get("highlight") {
            item.insert("highlight".into(), hl.clone());
        }
        if let Some(sort) = h.get("sort") {
            item.insert("sort".into(), sort.clone());
        }
        if let Some(fields) = h.get("fields").and_then(|v| v.as_object()) {
            if let Some(first_arr) = fields.values().next().and_then(|v| v.as_array()) {
                if let Some(first_val) = first_arr.first() {
                    let s = match first_val {
                        Value::String(st) => st.clone(),
                        other => other.to_string(),
                    };
                    item.insert("collapse_key".into(), Value::String(s));
                }
            }
        }
        if let Some(ih) = h.get("inner_hits") {
            item.insert("inner_hits".into(), ih.clone());
        }
        v1_hits.push(Value::Object(item));
    }

    let mut out = serde_json::Map::new();
    out.insert("took_ms".into(), json!(took_ms));
    out.insert("total".into(), json!(total));
    if let Some(ms) = max_score {
        if !ms.is_null() {
            out.insert("max_score".into(), ms);
        }
    }
    out.insert("hits".into(), Value::Array(v1_hits));
    if let Some(aggs) = es_resp.get("aggregations") {
        out.insert("aggregations".into(), aggs.clone());
    }
    Ok(Json(Value::Object(out)))
}
