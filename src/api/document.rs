use std::num::NonZeroU64;
use std::time::Instant;

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use uuid::Uuid;

use super::bulk::{record_bulk_operation, EsBulkItem};
use super::json::{EsJson, EsQuery, QueryValue};
use crate::api::{write_result_label, SharedState};
use crate::engine::writer::RefreshPolicy;
use crate::engine::{
    index::BulkAction, BulkRequest, DeleteByQueryResult, Engine, WriteOutcome, WriteResult,
};
use crate::error::{AppError, Result};

#[derive(Debug, Deserialize, Default)]
pub struct RefreshQuery {
    pub refresh: Option<String>,
}

impl RefreshQuery {
    fn policy(&self) -> Result<RefreshPolicy> {
        RefreshPolicy::parse_or(self.refresh.as_deref(), RefreshPolicy::WaitFor)
    }
}

#[derive(Serialize)]
pub(super) struct EsWriteResponse {
    #[serde(rename = "_index")]
    index: String,
    #[serde(rename = "_id")]
    id: String,
    result: &'static str,
}

impl From<WriteResult> for EsWriteResponse {
    fn from(write: WriteResult) -> Self {
        Self {
            index: write.index,
            id: write.id,
            result: write_result_label(write.outcome),
        }
    }
}

// Both create routes always report "created", including the auto-ID index operation.
fn created_response(write: WriteResult) -> (StatusCode, Json<EsWriteResponse>) {
    let response = EsWriteResponse {
        index: write.index,
        id: write.id,
        result: write_result_label(WriteOutcome::Created),
    };
    (StatusCode::CREATED, Json(response))
}

pub async fn create_auto_id(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    Query(q): Query<RefreshQuery>,
    Json(source): Json<Value>,
) -> Result<(StatusCode, Json<EsWriteResponse>)> {
    let id = Uuid::new_v4().to_string();
    let refresh = q.policy()?;
    let write = state
        .engine
        .write_document(&index, BulkAction::Index { id, source }, refresh)
        .await?;
    state.metrics.record_index_operation(&write.index, "index");
    Ok(created_response(write))
}

pub async fn put_document(
    State(state): State<SharedState>,
    Path((index, id)): Path<(String, String)>,
    Query(q): Query<RefreshQuery>,
    Json(source): Json<Value>,
) -> Result<(StatusCode, Json<EsWriteResponse>)> {
    let refresh = q.policy()?;
    let write = state
        .engine
        .write_document(&index, BulkAction::Index { id, source }, refresh)
        .await?;
    state.metrics.record_index_operation(&write.index, "index");
    let status = if write.outcome == WriteOutcome::Created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(write.into())))
}

pub async fn create_document(
    State(state): State<SharedState>,
    Path((index, id)): Path<(String, String)>,
    Query(q): Query<RefreshQuery>,
    Json(source): Json<Value>,
) -> Result<(StatusCode, Json<EsWriteResponse>)> {
    let refresh = q.policy()?;
    let write = state
        .engine
        .write_document(&index, BulkAction::Create { id, source }, refresh)
        .await?;
    state.metrics.record_index_operation(&write.index, "create");
    Ok(created_response(write))
}

pub async fn get_document(
    State(state): State<SharedState>,
    Path((index, id)): Path<(String, String)>,
) -> Result<(StatusCode, Json<Value>)> {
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
    Path((index, id)): Path<(String, String)>,
    Query(q): Query<RefreshQuery>,
) -> Result<(StatusCode, Json<EsWriteResponse>)> {
    let refresh = q.policy()?;
    let write = state
        .engine
        .write_document(&index, BulkAction::Delete { id }, refresh)
        .await?;
    let status = if write.outcome == WriteOutcome::Deleted {
        state.metrics.record_index_operation(&write.index, "delete");
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    Ok((status, Json(write.into())))
}

#[derive(Deserialize)]
pub(super) struct UpdateRequest {
    doc: Value,
    #[serde(default)]
    doc_as_upsert: bool,
}

pub async fn update_document(
    State(state): State<SharedState>,
    Path((index, id)): Path<(String, String)>,
    Query(q): Query<RefreshQuery>,
    EsJson(body): EsJson<UpdateRequest>,
) -> Result<Json<EsWriteResponse>> {
    let refresh = q.policy()?;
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
    state.metrics.record_index_operation(&write.index, "update");
    Ok(Json(write.into()))
}

#[derive(Serialize)]
pub(super) struct EsBulkResponse {
    took: u64,
    errors: bool,
    items: Vec<EsBulkItem>,
}

pub async fn bulk_all(
    State(state): State<SharedState>,
    Query(q): Query<RefreshQuery>,
    body: Bytes,
) -> Result<Json<EsBulkResponse>> {
    execute_bulk(state, None, q.policy()?, body).await
}

pub async fn bulk_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    Query(q): Query<RefreshQuery>,
    body: Bytes,
) -> Result<Json<EsBulkResponse>> {
    execute_bulk(state, Some(index), q.policy()?, body).await
}

async fn execute_bulk(
    state: SharedState,
    default_index: Option<String>,
    refresh: RefreshPolicy,
    body: Bytes,
) -> Result<Json<EsBulkResponse>> {
    let started = Instant::now();
    let request = crate::blocking(move || parse_bulk(body, default_index)).await?;
    let results = state.engine.bulk(request, refresh).await?;
    crate::blocking(move || {
        let mut errors = false;
        let mut items = Vec::with_capacity(results.len());
        for item in results {
            record_bulk_operation(&state.metrics, &item);
            errors |= item.outcome.is_err();
            items.push(EsBulkItem::from(item));
        }

        Ok(Json(EsBulkResponse {
            took: started.elapsed().as_millis() as u64,
            errors,
            items,
        }))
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
            Some(Value::String(id)) if !id.is_empty() => id,
            Some(Value::Number(id)) if id.is_i64() || id.is_u64() => id.to_string(),
            Some(_) => {
                return Err(AppError::Invalid(format!(
                    "bulk action line {}: _id must be a nonempty string or integer",
                    i + 1
                )))
            }
            None if matches!(action_name.as_str(), "update" | "delete") => {
                return Err(AppError::Invalid(format!(
                    "bulk action line {}: {action_name} requires _id",
                    i + 1
                )))
            }
            None => Uuid::new_v4().to_string(),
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
#[serde(deny_unknown_fields)]
pub(super) struct DeleteByQuery {
    query: QueryValue,
    // Only omission means unlimited. In particular, reject explicit JSON null.
    #[serde(default, deserialize_with = "parse_delete_limit")]
    max_docs: Option<NonZeroU64>,
}

fn parse_delete_limit<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<NonZeroU64>, D::Error> {
    NonZeroU64::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DeleteParams {
    refresh: Option<String>,
    max_docs: Option<NonZeroU64>,
}

impl DeleteByQuery {
    pub(super) async fn execute(
        self,
        engine: &Engine,
        index: &str,
        params: DeleteParams,
    ) -> Result<DeleteByQueryResult> {
        if let (Some(url), Some(body)) = (params.max_docs, self.max_docs) {
            if url != body {
                return Err(AppError::Invalid(
                    "max_docs differs between the URL and request body".into(),
                ));
            }
        }
        let refresh = RefreshPolicy::parse_or(params.refresh.as_deref(), RefreshPolicy::WaitFor)?;
        engine
            .delete_by_query_with_limit(
                index,
                &self.query.0,
                params.max_docs.or(self.max_docs),
                refresh,
            )
            .await
    }
}

pub async fn delete_by_query(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    EsQuery(params): EsQuery<DeleteParams>,
    EsJson(body): EsJson<DeleteByQuery>,
) -> Result<Json<Value>> {
    let started = Instant::now();
    let write = body.execute(&state.engine, &index, params).await?;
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
