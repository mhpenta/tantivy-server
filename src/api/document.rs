use std::num::NonZeroU64;
use std::time::Instant;

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use uuid::Uuid;

use super::bulk::{parse_bulk_prepared, record_bulk_operations, EsBulkItems, EsBulkResponse};
use super::json::{EsJson, EsQuery, QueryValue};
use crate::api::SharedState;
use crate::engine::writer::RefreshPolicy;
use crate::engine::{index::BulkAction, DeleteByQueryResult, Engine, WriteOutcome, WriteResult};
use crate::error::{AppError, Result};

#[derive(Debug, Deserialize, Default)]
pub struct RefreshQuery {
    pub refresh: Option<String>,
}

impl RefreshQuery {
    fn policy(&self) -> Result<RefreshPolicy> {
        RefreshPolicy::from_param(self.refresh.as_deref(), RefreshPolicy::WaitFor)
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
            result: write.outcome.label(),
        }
    }
}

// Both create routes always report "created", including the auto-ID index operation.
fn created_response(write: WriteResult) -> (StatusCode, Json<EsWriteResponse>) {
    let response = EsWriteResponse {
        index: write.index,
        id: write.id,
        result: WriteOutcome::Created.label(),
    };
    (StatusCode::CREATED, Json(response))
}

pub async fn create_auto_id(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    EsQuery(q): EsQuery<RefreshQuery>,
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
    EsQuery(q): EsQuery<RefreshQuery>,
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
    EsQuery(q): EsQuery<RefreshQuery>,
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
    EsQuery(q): EsQuery<RefreshQuery>,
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
    pub(super) doc: Value,
    #[serde(default)]
    pub(super) doc_as_upsert: bool,
}

pub async fn update_document(
    State(state): State<SharedState>,
    Path((index, id)): Path<(String, String)>,
    EsQuery(q): EsQuery<RefreshQuery>,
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

pub async fn bulk_all(
    State(state): State<SharedState>,
    EsQuery(q): EsQuery<RefreshQuery>,
    body: Bytes,
) -> Result<Json<EsBulkResponse>> {
    execute_bulk(state, None, q.policy()?, body).await
}

pub async fn bulk_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    EsQuery(q): EsQuery<RefreshQuery>,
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
    let resolver = state.engine.bulk_resolver().await;
    let plan = crate::blocking(move || parse_bulk_prepared(body, default_index, resolver)).await?;
    let results = state.engine.execute_prepared_bulk(plan, refresh).await?;
    record_bulk_operations(&state.metrics, &results);
    let errors = results.iter().any(|item| item.outcome.is_err());
    Ok(Json(EsBulkResponse {
        took: started.elapsed().as_millis() as u64,
        errors,
        items: EsBulkItems(results),
    }))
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
        let refresh = RefreshPolicy::from_param(params.refresh.as_deref(), RefreshPolicy::WaitFor)?;
        engine
            .delete_by_query_with_limit(
                index,
                self.query.0,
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
