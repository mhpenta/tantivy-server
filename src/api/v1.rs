use std::time::Instant;

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use super::json::{AppJson, DefaultJson};
use crate::api::{decode_path_segment, SharedState};
use crate::engine::index::{BulkAction, BulkItemResult, IndexInfo, IndexStatus};
use crate::engine::writer::RefreshPolicy;
use crate::engine::{
    search::SearchHit, BulkRequest, CreateIndexRequest, SearchRequest, SearchResponse, TotalHits,
    WriteOutcome,
};
use crate::error::{AppError, Result};

#[derive(Serialize)]
pub(super) struct V1Index {
    format_version: u8,
    name: String,
    uuid: String,
    state: IndexStatus,
    doc_count: u64,
    disk_size_bytes: u64,
    created_at: chrono::DateTime<chrono::Utc>,
    settings: Value,
    mappings: Value,
}

impl From<IndexInfo> for V1Index {
    fn from(info: IndexInfo) -> Self {
        Self {
            format_version: 1,
            name: info.name,
            uuid: info.uuid,
            state: info.state,
            doc_count: info.doc_count,
            disk_size_bytes: info.disk_size_bytes,
            created_at: info.created_at,
            settings: info.settings,
            mappings: info.mappings,
        }
    }
}

pub async fn list_indexes(State(state): State<SharedState>) -> Json<Vec<V1Index>> {
    let infos = state.engine.list_index_infos().await;
    Json(infos.into_iter().map(V1Index::from).collect())
}

pub async fn create_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    DefaultJson(req): DefaultJson<CreateIndexRequest>,
) -> Result<(StatusCode, Json<V1Index>)> {
    let info = state.engine.create_index(&index, req).await?;
    Ok((StatusCode::CREATED, Json(info.into())))
}

pub async fn get_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
) -> Result<Json<V1Index>> {
    let info = state.engine.index_info(&index).await?;
    Ok(Json(info.into()))
}

pub async fn delete_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
) -> Result<StatusCode> {
    state.engine.delete_index(&index).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn create_document(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    AppJson(source): AppJson<Value>,
) -> Result<(StatusCode, Json<Value>)> {
    let id = Uuid::new_v4().to_string();
    write_document(state, index, id, source).await
}

pub async fn put_document(
    State(state): State<SharedState>,
    Path((index, raw_id)): Path<(String, String)>,
    AppJson(source): AppJson<Value>,
) -> Result<(StatusCode, Json<Value>)> {
    let id = decode_path_segment(&raw_id);
    write_document(state, index, id, source).await
}

async fn write_document(
    state: SharedState,
    index: String,
    id: String,
    source: Value,
) -> Result<(StatusCode, Json<Value>)> {
    if !source.is_object() {
        return Err(AppError::Invalid(
            "document body must be a JSON object".into(),
        ));
    }
    let write = state
        .engine
        .write_document(
            &index,
            BulkAction::Index { id, source },
            RefreshPolicy::WaitFor,
        )
        .await?;
    let created = write.outcome == WriteOutcome::Created;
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
            "id": write.id,
            "result": result
        })),
    ))
}

pub async fn get_document(
    State(state): State<SharedState>,
    Path((index, raw_id)): Path<(String, String)>,
) -> Result<Json<Value>> {
    let id = decode_path_segment(&raw_id);
    let read = state.engine.get_document(&index, id).await?;
    let id = read.id;
    let Some(doc) = read.source else {
        return Err(AppError::DocumentNotFound(index, id));
    };
    let mut response = serde_json::Map::with_capacity(3);
    response.insert("index".into(), Value::String(index));
    response.insert("id".into(), Value::String(id));
    response.insert("source".into(), doc);
    Ok(Json(Value::Object(response)))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct V1UpdateRequest {
    doc: Value,
    #[serde(default)]
    upsert: bool,
}

pub async fn update_document(
    State(state): State<SharedState>,
    Path((index, raw_id)): Path<(String, String)>,
    AppJson(req): AppJson<V1UpdateRequest>,
) -> Result<Json<Value>> {
    let id = decode_path_segment(&raw_id);
    if !req.doc.is_object() {
        return Err(AppError::Invalid("doc must be a JSON object".into()));
    }
    let write = state
        .engine
        .write_document(
            &index,
            BulkAction::Update {
                id,
                doc: req.doc,
                upsert: req.upsert,
            },
            RefreshPolicy::WaitFor,
        )
        .await?;
    let created = write.outcome == WriteOutcome::Created;
    state.metrics.record_index_operation(&index, "update");
    Ok(Json(json!({
        "index": index,
        "id": write.id,
        "result": if created { "created" } else { "updated" }
    })))
}

pub async fn delete_document(
    State(state): State<SharedState>,
    Path((index, raw_id)): Path<(String, String)>,
) -> Result<Json<Value>> {
    let id = decode_path_segment(&raw_id);
    let write = state
        .engine
        .write_document(&index, BulkAction::Delete { id }, RefreshPolicy::WaitFor)
        .await?;
    let existed = write.outcome == WriteOutcome::Deleted;
    if existed {
        state.metrics.record_index_operation(&index, "delete");
    }
    Ok(Json(json!({
        "index": index,
        "id": write.id,
        "result": if existed { "deleted" } else { "not_found" }
    })))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct V1DeleteByQueryRequest {
    query: Value,
}

pub async fn delete_by_query(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    AppJson(req): AppJson<V1DeleteByQueryRequest>,
) -> Result<Json<Value>> {
    let started = Instant::now();
    let deleted = state
        .engine
        .delete_by_query(&index, &req.query, RefreshPolicy::WaitFor)
        .await?
        .deleted;
    if deleted > 0 {
        state
            .metrics
            .record_index_operation(&index, "delete_by_query");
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
    action: V1BulkAction,
    index: String,
    #[serde(default)]
    id: String,
    #[serde(default)]
    document: Option<Value>,
}

#[derive(Debug, Deserialize, Clone, Copy)]
#[serde(rename_all = "snake_case")]
enum V1BulkAction {
    Index,
    Create,
    Delete,
}

pub async fn bulk(State(state): State<SharedState>, body: Bytes) -> Result<Json<Value>> {
    let started = Instant::now();
    let grouped = crate::blocking(move || parse_bulk(body)).await?;
    let results = state.engine.bulk(grouped, RefreshPolicy::WaitFor).await?;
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

        let mut response =
            json!({"took_ms": started.elapsed().as_millis() as u64, "errors": has_errors});
        response["items"] = Value::Array(items);
        Ok(Json(response))
    })
    .await
}

fn parse_bulk(body: Bytes) -> Result<BulkRequest> {
    let req: V1BulkRequest = serde_json::from_slice(&body)?;
    let mut grouped = BulkRequest::default();
    for (i, op) in req.operations.into_iter().enumerate() {
        if op.index.trim().is_empty() {
            return Err(AppError::Invalid(format!(
                "operation {i}: index is required"
            )));
        }
        let action = match op.action {
            V1BulkAction::Index | V1BulkAction::Create => {
                let doc = op.document.filter(Value::is_object).ok_or_else(|| {
                    AppError::Invalid(format!("operation {i}: document must be a JSON object"))
                })?;
                let id = if op.id.is_empty() {
                    Uuid::new_v4().to_string()
                } else {
                    op.id
                };
                if matches!(op.action, V1BulkAction::Create) {
                    BulkAction::Create { id, source: doc }
                } else {
                    BulkAction::Index { id, source: doc }
                }
            }
            V1BulkAction::Delete => {
                if op.id.is_empty() {
                    return Err(AppError::Invalid(format!(
                        "operation {i}: delete requires an id"
                    )));
                }
                BulkAction::Delete { id: op.id }
            }
        };
        grouped.push(&op.index, action);
    }
    Ok(grouped)
}

#[derive(Default, Deserialize)]
pub(super) struct V1Search {
    #[serde(default)]
    indexes: Vec<String>,
    #[serde(flatten)]
    body: serde_json::Map<String, Value>,
}

#[derive(Serialize)]
pub(super) struct V1SearchResponse {
    took_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    total: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_score: Option<f64>,
    hits: Vec<V1Hit>,
    #[serde(skip_serializing_if = "Option::is_none")]
    aggregations: Option<serde_json::Map<String, Value>>,
}

#[derive(Serialize)]
struct V1Hit {
    index: String,
    id: String,
    score: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    source: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    highlight: Option<std::collections::BTreeMap<String, Vec<String>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sort: Option<Vec<Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    collapse_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    inner_hits: Option<serde_json::Map<String, Value>>,
}

impl From<SearchHit> for V1Hit {
    fn from(hit: SearchHit) -> Self {
        let collapse_key = hit
            .collapse
            .and_then(|field| field.key.to_es_field_value())
            .map(|v| match v {
                Value::String(s) => s,
                other => other.to_string(),
            });
        Self {
            index: hit.index,
            id: hit.id,
            score: hit.score.unwrap_or_default(),
            source: hit
                .source
                .filter(|v| !v.as_object().is_some_and(|obj| obj.is_empty())),
            highlight: hit.highlight,
            sort: hit
                .sort
                .map(|values| values.into_iter().map(|v| v.to_json()).collect()),
            collapse_key,
            inner_hits: hit.inner_hits.map(super::search::render_inner_hits),
        }
    }
}

impl From<SearchResponse> for V1SearchResponse {
    fn from(response: SearchResponse) -> Self {
        Self {
            took_ms: response.took_ms,
            total: response.total.map(|total| match total {
                TotalHits::Exact(n) | TotalHits::AtLeast(n) => n,
            }),
            max_score: response.max_score,
            hits: response.hits.into_iter().map(V1Hit::from).collect(),
            aggregations: response.aggregations,
        }
    }
}

pub async fn search(
    State(state): State<SharedState>,
    DefaultJson(req): DefaultJson<V1Search>,
) -> Result<Json<V1SearchResponse>> {
    let request = SearchRequest::from_body(Value::Object(req.body))?;
    let response = state.engine.search(&req.indexes, request).await?;
    state.metrics.record_search(&req.indexes);
    Ok(Json(response.into()))
}
