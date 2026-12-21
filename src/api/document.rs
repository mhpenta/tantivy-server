use std::time::Instant;

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use uuid::Uuid;

use super::json::EsJson;
use crate::api::{decode_path_segment, SharedState};
use crate::engine::writer::RefreshPolicy;
use crate::engine::{
    index::{BulkAction, BulkItemResult},
    BulkRequest, WriteOutcome,
};
use crate::error::{AppError, Result};

#[derive(Debug, Deserialize, Default)]
pub struct RefreshQuery {
    pub refresh: Option<String>,
}

pub async fn create_auto_id(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    Query(q): Query<RefreshQuery>,
    Json(source): Json<Value>,
) -> Result<(StatusCode, Json<Value>)> {
    let id = Uuid::new_v4().to_string();
    let refresh = RefreshPolicy::from_param(q.refresh.as_deref(), true)?;
    let write = state
        .engine
        .write_document(&index, BulkAction::Index { id, source }, refresh)
        .await?;
    state.metrics.record_index_operation(&write.index, "index");
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "_index": write.index,
            "_id": write.id,
            "result": "created"
        })),
    ))
}

pub async fn put_document(
    State(state): State<SharedState>,
    Path((index, raw_id)): Path<(String, String)>,
    Query(q): Query<RefreshQuery>,
    Json(source): Json<Value>,
) -> Result<(StatusCode, Json<Value>)> {
    let id = decode_path_segment(&raw_id);
    let refresh = RefreshPolicy::from_param(q.refresh.as_deref(), true)?;
    let write = state
        .engine
        .write_document(&index, BulkAction::Index { id, source }, refresh)
        .await?;
    let created = write.outcome == WriteOutcome::Created;
    state.metrics.record_index_operation(&write.index, "index");
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((
        status,
        Json(json!({
            "_index": write.index,
            "_id": write.id,
            "result": if created { "created" } else { "updated" }
        })),
    ))
}

pub async fn create_document(
    State(state): State<SharedState>,
    Path((index, raw_id)): Path<(String, String)>,
    Query(q): Query<RefreshQuery>,
    Json(source): Json<Value>,
) -> Result<(StatusCode, Json<Value>)> {
    let id = decode_path_segment(&raw_id);
    let refresh = RefreshPolicy::from_param(q.refresh.as_deref(), true)?;
    let write = state
        .engine
        .write_document(&index, BulkAction::Create { id, source }, refresh)
        .await?;
    state.metrics.record_index_operation(&write.index, "create");
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "_index": write.index,
            "_id": write.id,
            "result": "created"
        })),
    ))
}

pub async fn get_document(
    State(state): State<SharedState>,
    Path((index, raw_id)): Path<(String, String)>,
) -> Result<(StatusCode, Json<Value>)> {
    let id = decode_path_segment(&raw_id);
    let read = state.engine.get_document(&index, id).await?;
    let source = read.source;
    let mut response = Map::with_capacity(4);
    response.insert("_index".into(), Value::String(read.index));
    response.insert("_id".into(), Value::String(read.id));
    response.insert("found".into(), Value::Bool(source.is_some()));
    let status = if let Some(doc) = source {
        response.insert("_source".into(), doc);
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    Ok((status, Json(Value::Object(response))))
}

pub async fn delete_document(
    State(state): State<SharedState>,
    Path((index, raw_id)): Path<(String, String)>,
    Query(q): Query<RefreshQuery>,
) -> Result<(StatusCode, Json<Value>)> {
    let id = decode_path_segment(&raw_id);
    let refresh = RefreshPolicy::from_param(q.refresh.as_deref(), true)?;
    let write = state
        .engine
        .write_document(&index, BulkAction::Delete { id }, refresh)
        .await?;
    let existed = write.outcome == WriteOutcome::Deleted;
    if existed {
        state.metrics.record_index_operation(&write.index, "delete");
    }
    let status = if existed {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    Ok((
        status,
        Json(json!({
            "_index": write.index,
            "_id": write.id,
            "result": if existed { "deleted" } else { "not_found" }
        })),
    ))
}

#[derive(Deserialize)]
pub(super) struct UpdateRequest {
    doc: Value,
    #[serde(default)]
    doc_as_upsert: bool,
}

pub async fn update_document(
    State(state): State<SharedState>,
    Path((index, raw_id)): Path<(String, String)>,
    Query(q): Query<RefreshQuery>,
    EsJson(body): EsJson<UpdateRequest>,
) -> Result<Json<Value>> {
    let id = decode_path_segment(&raw_id);
    let refresh = RefreshPolicy::from_param(q.refresh.as_deref(), true)?;
    let write = state
        .engine
        .write_document(
            &index,
            BulkAction::Update {
                id,
                doc: body.doc,
                upsert: body.doc_as_upsert,
            },
            refresh,
        )
        .await?;
    let created = write.outcome == WriteOutcome::Created;
    state.metrics.record_index_operation(&write.index, "update");
    Ok(Json(json!({
        "_index": write.index,
        "_id": write.id,
        "result": if created { "created" } else { "updated" }
    })))
}

pub async fn bulk_all(
    State(state): State<SharedState>,
    Query(q): Query<RefreshQuery>,
    body: Bytes,
) -> Result<Json<Value>> {
    execute_bulk(state, None, q.refresh.as_deref(), body).await
}

pub async fn bulk_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    Query(q): Query<RefreshQuery>,
    body: Bytes,
) -> Result<Json<Value>> {
    execute_bulk(state, Some(index), q.refresh.as_deref(), body).await
}

async fn execute_bulk(
    state: SharedState,
    default_index: Option<String>,
    refresh_param: Option<&str>,
    body: Bytes,
) -> Result<Json<Value>> {
    let started = Instant::now();
    // Default bulk refresh is WaitFor unless caller explicitly requests refresh=false
    // (guarantees durability by default while letting backfills opt into refresh=false).
    let refresh = RefreshPolicy::from_param(refresh_param, true)?;

    let request = crate::blocking(move || parse_bulk(body, default_index)).await?;
    let results = state.engine.bulk(request, refresh).await?;
    crate::blocking(move || {
        let mut has_errors = false;
        let mut items = Vec::with_capacity(results.len());
        for r in results.into_iter().map(BulkItemResult::from) {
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
            items.push(Value::Object(wrapper));
        }

        let mut response =
            json!({"took": started.elapsed().as_millis() as u64, "errors": has_errors});
        response["items"] = Value::Array(items);
        Ok(Json(response))
    })
    .await
}

fn parse_bulk(body: Bytes, default_index: Option<String>) -> Result<BulkRequest> {
    let text = std::str::from_utf8(&body)
        .map_err(|_| AppError::Invalid("bulk payload must be valid UTF-8".into()))?;
    let mut lines = text
        .lines()
        .filter(|l| !l.trim().is_empty())
        .enumerate()
        .peekable();
    if lines.peek().is_none() {
        return Err(AppError::Invalid("bulk payload is empty".into()));
    }

    let mut request = BulkRequest::default();
    while let Some((i, line)) = lines.next() {
        let mut meta_val: Value = serde_json::from_str(line)
            .map_err(|e| AppError::Invalid(format!("bulk action line {}: {e}", i + 1)))?;
        let meta_obj = meta_val.as_object_mut().ok_or_else(|| {
            AppError::Invalid(format!("bulk action line {} must be an object", i + 1))
        })?;
        if meta_obj.len() != 1 {
            return Err(AppError::Invalid(format!(
                "bulk action line {} must have exactly one action key",
                i + 1
            )));
        }
        let (action_name, spec) = meta_obj.iter_mut().next().unwrap();
        let spec_obj = spec.as_object_mut().ok_or_else(|| {
            AppError::Invalid(format!(
                "bulk action metadata on line {} must be object",
                i + 1
            ))
        })?;

        let id = match spec_obj.get_mut("_id").map(Value::take) {
            Some(Value::String(id)) => id,
            _ => Uuid::new_v4().to_string(),
        };

        let idx_name = spec_obj
            .get("_index")
            .and_then(Value::as_str)
            .or(default_index.as_deref())
            .ok_or_else(|| {
                AppError::Invalid(format!("bulk action line {} missing _index", i + 1))
            })?;
        let action = match action_name.as_str() {
            "delete" => BulkAction::Delete { id },
            "index" | "create" => {
                let Some((i, line)) = lines.next() else {
                    return Err(AppError::Invalid(format!(
                        "bulk {action_name} missing document body"
                    )));
                };
                let doc: Value = serde_json::from_str(line)
                    .map_err(|e| AppError::Invalid(format!("bulk doc line {}: {e}", i + 1)))?;
                if action_name == "create" {
                    BulkAction::Create { id, source: doc }
                } else {
                    BulkAction::Index { id, source: doc }
                }
            }
            "update" => {
                let Some((i, line)) = lines.next() else {
                    return Err(AppError::Invalid(
                        "bulk update missing document body".into(),
                    ));
                };
                let mut body_val: Value = serde_json::from_str(line)
                    .map_err(|e| AppError::Invalid(format!("bulk update line {}: {e}", i + 1)))?;
                let doc = body_val
                    .get_mut("doc")
                    .map(Value::take)
                    .ok_or_else(|| AppError::Invalid("bulk update body requires 'doc'".into()))?;
                let upsert = body_val
                    .get("doc_as_upsert")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                BulkAction::Update { id, doc, upsert }
            }
            other => {
                return Err(AppError::Invalid(format!(
                    "unsupported bulk action '{other}'"
                )))
            }
        };
        request.push(idx_name, action);
    }
    Ok(request)
}

#[derive(Deserialize)]
pub(super) struct DeleteByQuery {
    query: Value,
}

pub async fn delete_by_query(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    Query(q): Query<RefreshQuery>,
    EsJson(body): EsJson<DeleteByQuery>,
) -> Result<Json<Value>> {
    let started = Instant::now();
    let refresh = RefreshPolicy::from_param(q.refresh.as_deref(), true)?;
    let write = state
        .engine
        .delete_by_query(&index, &body.query, refresh)
        .await?;
    let deleted = write.deleted;
    if deleted > 0 {
        state
            .metrics
            .record_index_operation(&write.index, "delete_by_query");
    }
    Ok(Json(json!({
        "took": started.elapsed().as_millis() as u64,
        "timed_out": false,
        "total": deleted,
        "deleted": deleted,
        "failures": []
    })))
}
