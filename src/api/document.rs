use std::collections::BTreeMap;
use std::time::Instant;

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use uuid::Uuid;

use crate::api::{decode_path_segment, AppState};
use crate::engine::index::BulkAction;
use crate::engine::writer::RefreshPolicy;
use crate::error::{AppError, Result};

#[derive(Debug, Deserialize, Default)]
pub struct RefreshQuery {
    pub refresh: Option<String>,
}

pub async fn create_auto_id(
    State(state): State<AppState>,
    Path(index): Path<String>,
    Query(q): Query<RefreshQuery>,
    Json(source): Json<Value>,
) -> Result<(StatusCode, Json<Value>)> {
    let id = Uuid::new_v4().to_string();
    let refresh = RefreshPolicy::from_param(q.refresh.as_deref(), true)?;
    let managed = state.engine.get_index(&index).await?;
    managed.put_document(&id, source, false, refresh).await?;
    state.metrics.record_index_operation(&managed.name, "index");
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "_index": managed.name,
            "_id": id,
            "result": "created"
        })),
    ))
}

pub async fn put_document(
    State(state): State<AppState>,
    Path((index, raw_id)): Path<(String, String)>,
    Query(q): Query<RefreshQuery>,
    Json(source): Json<Value>,
) -> Result<(StatusCode, Json<Value>)> {
    let id = decode_path_segment(&raw_id);
    let refresh = RefreshPolicy::from_param(q.refresh.as_deref(), true)?;
    let managed = state.engine.get_index(&index).await?;
    let created = managed.put_document(&id, source, false, refresh).await?;
    state.metrics.record_index_operation(&managed.name, "index");
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((
        status,
        Json(json!({
            "_index": managed.name,
            "_id": id,
            "result": if created { "created" } else { "updated" }
        })),
    ))
}

pub async fn create_document(
    State(state): State<AppState>,
    Path((index, raw_id)): Path<(String, String)>,
    Query(q): Query<RefreshQuery>,
    Json(source): Json<Value>,
) -> Result<(StatusCode, Json<Value>)> {
    let id = decode_path_segment(&raw_id);
    let refresh = RefreshPolicy::from_param(q.refresh.as_deref(), true)?;
    let managed = state.engine.get_index(&index).await?;
    managed.put_document(&id, source, true, refresh).await?;
    state.metrics.record_index_operation(&managed.name, "create");
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "_index": managed.name,
            "_id": id,
            "result": "created"
        })),
    ))
}

pub async fn get_document(
    State(state): State<AppState>,
    Path((index, raw_id)): Path<(String, String)>,
) -> Result<(StatusCode, Json<Value>)> {
    let id = decode_path_segment(&raw_id);
    let managed = state.engine.get_index(&index).await?;
    match managed.get_document(&id).await? {
        Some(source) => Ok((
            StatusCode::OK,
            Json(json!({
                "_index": managed.name,
                "_id": id,
                "found": true,
                "_source": source
            })),
        )),
        None => Ok((
            StatusCode::NOT_FOUND,
            Json(json!({
                "_index": managed.name,
                "_id": id,
                "found": false
            })),
        )),
    }
}

pub async fn delete_document(
    State(state): State<AppState>,
    Path((index, raw_id)): Path<(String, String)>,
    Query(q): Query<RefreshQuery>,
) -> Result<(StatusCode, Json<Value>)> {
    let id = decode_path_segment(&raw_id);
    let refresh = RefreshPolicy::from_param(q.refresh.as_deref(), true)?;
    let managed = state.engine.get_index(&index).await?;
    let existed = managed.delete_document(&id, refresh).await?;
    if existed {
        state.metrics.record_index_operation(&managed.name, "delete");
    }
    let status = if existed {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    Ok((
        status,
        Json(json!({
            "_index": managed.name,
            "_id": id,
            "result": if existed { "deleted" } else { "not_found" }
        })),
    ))
}

pub async fn update_document(
    State(state): State<AppState>,
    Path((index, raw_id)): Path<(String, String)>,
    Query(q): Query<RefreshQuery>,
    Json(body): Json<Value>,
) -> Result<Json<Value>> {
    let id = decode_path_segment(&raw_id);
    let refresh = RefreshPolicy::from_param(q.refresh.as_deref(), true)?;
    let obj = body
        .as_object()
        .ok_or_else(|| AppError::Invalid("update body must be an object".into()))?;
    let doc = obj
        .get("doc")
        .cloned()
        .ok_or_else(|| AppError::Invalid("update body requires 'doc'".into()))?;
    let upsert = obj
        .get("doc_as_upsert")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let managed = state.engine.get_index(&index).await?;
    let created = managed.update_document(&id, doc, upsert, refresh).await?;
    state.metrics.record_index_operation(&managed.name, "update");
    Ok(Json(json!({
        "_index": managed.name,
        "_id": id,
        "result": if created { "created" } else { "updated" }
    })))
}

pub async fn bulk_all(
    State(state): State<AppState>,
    Query(q): Query<RefreshQuery>,
    body: Bytes,
) -> Result<Json<Value>> {
    execute_bulk(state, None, q.refresh.as_deref(), body).await
}

pub async fn bulk_index(
    State(state): State<AppState>,
    Path(index): Path<String>,
    Query(q): Query<RefreshQuery>,
    body: Bytes,
) -> Result<Json<Value>> {
    execute_bulk(state, Some(index), q.refresh.as_deref(), body).await
}

async fn execute_bulk(
    state: AppState,
    default_index: Option<String>,
    refresh_param: Option<&str>,
    body: Bytes,
) -> Result<Json<Value>> {
    let started = Instant::now();
    // Default bulk refresh is WaitFor unless caller explicitly requests refresh=false
    // (guarantees durability by default while letting backfills opt into refresh=false).
    let refresh = RefreshPolicy::from_param(refresh_param, true)?;

    let text = std::str::from_utf8(&body)
        .map_err(|_| AppError::Invalid("bulk payload must be valid UTF-8".into()))?;
    let lines: Vec<&str> = text.lines().filter(|l| !l.trim().is_empty()).collect();
    if lines.is_empty() {
        return Err(AppError::Invalid("bulk payload is empty".into()));
    }

    let mut grouped: BTreeMap<String, Vec<BulkAction>> = BTreeMap::new();
    let mut i = 0usize;

    while i < lines.len() {
        let meta_val: Value = serde_json::from_str(lines[i])
            .map_err(|e| AppError::Invalid(format!("bulk action line {}: {e}", i + 1)))?;
        let meta_obj = meta_val.as_object().ok_or_else(|| {
            AppError::Invalid(format!("bulk action line {} must be an object", i + 1))
        })?;
        if meta_obj.len() != 1 {
            return Err(AppError::Invalid(format!(
                "bulk action line {} must have exactly one action key",
                i + 1
            )));
        }
        let (action_name, spec) = meta_obj.iter().next().unwrap();
        let spec_obj = spec.as_object().ok_or_else(|| {
            AppError::Invalid(format!("bulk action metadata on line {} must be object", i + 1))
        })?;

        let idx_name = spec_obj
            .get("_index")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .or_else(|| default_index.clone())
            .ok_or_else(|| {
                AppError::Invalid(format!("bulk action line {} missing _index", i + 1))
            })?;

        let id = spec_obj
            .get("_id")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .unwrap_or_else(|| Uuid::new_v4().to_string());

        i += 1;

        match action_name.as_str() {
            "delete" => {
                grouped
                    .entry(idx_name)
                    .or_default()
                    .push(BulkAction::Delete { id });
            }
            "index" | "create" => {
                if i >= lines.len() {
                    return Err(AppError::Invalid(format!(
                        "bulk {action_name} missing document body"
                    )));
                }
                let doc: Value = serde_json::from_str(lines[i])
                    .map_err(|e| AppError::Invalid(format!("bulk doc line {}: {e}", i + 1)))?;
                i += 1;
                let act = if action_name == "create" {
                    BulkAction::Create { id, source: doc }
                } else {
                    BulkAction::Index { id, source: doc }
                };
                grouped.entry(idx_name).or_default().push(act);
            }
            "update" => {
                if i >= lines.len() {
                    return Err(AppError::Invalid("bulk update missing document body".into()));
                }
                let body_val: Value = serde_json::from_str(lines[i])
                    .map_err(|e| AppError::Invalid(format!("bulk update line {}: {e}", i + 1)))?;
                i += 1;
                let doc = body_val
                    .get("doc")
                    .cloned()
                    .ok_or_else(|| AppError::Invalid("bulk update body requires 'doc'".into()))?;
                let upsert = body_val
                    .get("doc_as_upsert")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                grouped
                    .entry(idx_name)
                    .or_default()
                    .push(BulkAction::Update { id, doc, upsert });
            }
            other => {
                return Err(AppError::Invalid(format!(
                    "unsupported bulk action '{other}'"
                )))
            }
        }
    }

    let results = state
        .engine
        .bulk_multi(grouped.into_iter().collect(), refresh)
        .await?;

    let mut has_errors = false;
    let items: Vec<Value> = results
        .into_iter()
        .map(|r| {
            if r.error.is_some() {
                has_errors = true;
            } else {
                state
                    .metrics
                    .record_index_operation(&r.index, &format!("bulk_{}", r.action));
            }
            let mut inner = Map::new();
            inner.insert("_index".into(), Value::String(r.index));
            inner.insert("_id".into(), Value::String(r.id));
            inner.insert("status".into(), json!(r.status));
            if let Some(res) = r.result {
                inner.insert("result".into(), Value::String(res));
            }
            if let Some(err) = r.error {
                inner.insert("error".into(), err);
            }
            let mut wrapper = Map::new();
            wrapper.insert(r.action, Value::Object(inner));
            Value::Object(wrapper)
        })
        .collect();

    Ok(Json(json!({
        "took": started.elapsed().as_millis() as u64,
        "errors": has_errors,
        "items": items
    })))
}

pub async fn delete_by_query(
    State(state): State<AppState>,
    Path(index): Path<String>,
    Query(q): Query<RefreshQuery>,
    Json(body): Json<Value>,
) -> Result<Json<Value>> {
    let started = Instant::now();
    let refresh = RefreshPolicy::from_param(q.refresh.as_deref(), true)?;
    let query_val = body
        .get("query")
        .ok_or_else(|| AppError::Invalid("delete_by_query requires 'query'".into()))?;
    let managed = state.engine.get_index(&index).await?;
    let deleted = managed.delete_by_query(query_val, refresh).await?;
    if deleted > 0 {
        state
            .metrics
            .record_index_operation(&managed.name, "delete_by_query");
    }
    Ok(Json(json!({
        "took": started.elapsed().as_millis() as u64,
        "timed_out": false,
        "total": deleted,
        "deleted": deleted,
        "failures": []
    })))
}
