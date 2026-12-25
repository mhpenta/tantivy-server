use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Map, Value};

use super::json::{DefaultJson, EsJson, EsQuery};
use crate::api::{split_index_names, SharedState};
use crate::engine::index::IndexDiskUsage;
use crate::engine::writer::ForceMergeOptions;
use crate::engine::{AliasOp, AliasOptions, CreateIndexRequest};
use crate::error::Result;

pub async fn create_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    DefaultJson(req): DefaultJson<CreateIndexRequest>,
) -> Result<Json<Value>> {
    let created = state.engine.create_managed_index(&index, req).await?;
    Ok(Json(json!({
        "acknowledged": true,
        "shards_acknowledged": true,
        "index": created.name()
    })))
}

pub async fn delete_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
) -> Result<Json<Value>> {
    state.engine.delete_index(&index).await?;
    Ok(Json(json!({ "acknowledged": true })))
}

pub async fn head_index(State(state): State<SharedState>, Path(index): Path<String>) -> StatusCode {
    let names = split_index_names(&index);
    if state.engine.index_exists(&names).await {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    }
}

pub async fn get_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
) -> Result<Json<Value>> {
    let names = split_index_names(&index);
    let definitions = state.engine.index_definitions(&names).await?;
    let mut out = Map::with_capacity(definitions.len());
    for definition in definitions {
        let mut aliases = Map::with_capacity(definition.aliases.len());
        for alias in definition.aliases {
            aliases.insert(alias, json!({}));
        }
        let settings = json!({
            "index": {
                "uuid": definition.uuid,
                "number_of_shards": "1",
                "number_of_replicas": "0",
                "creation_date": definition.created_at.timestamp_millis().to_string()
            }
        });
        let mut row = Map::with_capacity(3);
        row.insert("aliases".into(), Value::Object(aliases));
        row.insert("mappings".into(), definition.mappings);
        row.insert("settings".into(), settings);
        out.insert(definition.name, Value::Object(row));
    }
    Ok(Json(Value::Object(out)))
}

pub async fn open_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
) -> Result<Json<Value>> {
    state.engine.open_managed_index(&index).await?;
    Ok(Json(json!({ "acknowledged": true })))
}

pub async fn close_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
) -> Result<Json<Value>> {
    state.engine.close_managed_index(&index).await?;
    Ok(Json(json!({ "acknowledged": true })))
}

pub async fn refresh_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
) -> Result<Json<Value>> {
    let names = split_index_names(&index);
    let refreshed = state.engine.refresh(&names).await?;
    Ok(Json(json!({
        "_shards": { "total": refreshed, "successful": refreshed, "failed": 0 }
    })))
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForceMergeParams {
    pub max_num_segments: Option<NonZeroUsize>,
    #[serde(default)]
    pub only_expunge_deletes: bool,
    pub flush: Option<bool>,
}

impl ForceMergeParams {
    fn into_options(self) -> ForceMergeOptions {
        ForceMergeOptions {
            max_num_segments: self.max_num_segments,
            only_expunge_deletes: self.only_expunge_deletes,
            flush: self.flush.unwrap_or(true),
        }
    }
}

pub async fn forcemerge_all(
    State(state): State<SharedState>,
    EsQuery(params): EsQuery<ForceMergeParams>,
) -> Result<Json<Value>> {
    let merged = state.engine.force_merge(&[], params.into_options()).await?;
    Ok(Json(json!({
        "_shards": { "total": merged, "successful": merged, "failed": 0 }
    })))
}

pub async fn forcemerge_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    EsQuery(params): EsQuery<ForceMergeParams>,
) -> Result<Json<Value>> {
    let names = split_index_names(&index);
    let merged = state
        .engine
        .force_merge(&names, params.into_options())
        .await?;
    Ok(Json(json!({
        "_shards": { "total": merged, "successful": merged, "failed": 0 }
    })))
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiskUsageParams {
    #[serde(default)]
    pub run_expensive_tasks: Option<bool>,
    #[serde(default)]
    pub flush: bool,
}

pub async fn disk_usage_all(
    State(state): State<SharedState>,
    EsQuery(params): EsQuery<DiskUsageParams>,
) -> Result<Json<BTreeMap<String, IndexDiskUsage>>> {
    let _ = params.run_expensive_tasks;
    state.engine.disk_usage(&[], params.flush).await.map(Json)
}

pub async fn disk_usage_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    EsQuery(params): EsQuery<DiskUsageParams>,
) -> Result<Json<BTreeMap<String, IndexDiskUsage>>> {
    let _ = params.run_expensive_tasks;
    let names = split_index_names(&index);
    state
        .engine
        .disk_usage(&names, params.flush)
        .await
        .map(Json)
}

pub async fn get_aliases_all(State(state): State<SharedState>) -> Result<Json<Value>> {
    let map = state.engine.get_aliases(None, None).await?;
    Ok(Json(Value::Object(map)))
}

pub async fn get_alias_by_name(
    State(state): State<SharedState>,
    Path(alias): Path<String>,
) -> Result<Json<Value>> {
    let aliases = split_index_names(&alias);
    let map = state.engine.get_aliases(None, Some(&aliases)).await?;
    Ok(Json(Value::Object(map)))
}

pub async fn head_alias_by_name(
    State(state): State<SharedState>,
    Path(alias): Path<String>,
) -> StatusCode {
    let aliases = split_index_names(&alias);
    if state.engine.get_aliases(None, Some(&aliases)).await.is_ok() {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    }
}

pub async fn get_index_aliases(
    State(state): State<SharedState>,
    Path(index): Path<String>,
) -> Result<Json<Value>> {
    let indexes = split_index_names(&index);
    let map = state.engine.get_aliases(Some(&indexes), None).await?;
    Ok(Json(Value::Object(map)))
}

pub async fn get_index_alias(
    State(state): State<SharedState>,
    Path((index, alias)): Path<(String, String)>,
) -> Result<Json<Value>> {
    let indexes = split_index_names(&index);
    let aliases = split_index_names(&alias);
    let map = state
        .engine
        .get_aliases(Some(&indexes), Some(&aliases))
        .await?;
    Ok(Json(Value::Object(map)))
}

pub async fn head_index_alias(
    State(state): State<SharedState>,
    Path((index, alias)): Path<(String, String)>,
) -> StatusCode {
    let indexes = split_index_names(&index);
    let aliases = split_index_names(&alias);
    if state
        .engine
        .get_aliases(Some(&indexes), Some(&aliases))
        .await
        .is_ok()
    {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    }
}

pub async fn put_index_alias(
    State(state): State<SharedState>,
    Path((index, alias)): Path<(String, String)>,
    _: EsQuery<AliasOptions>,
    _: DefaultJson<AliasOptions>,
) -> Result<Json<Value>> {
    state
        .engine
        .update_aliases(vec![AliasOp::Add { index, alias }])
        .await?;
    Ok(Json(json!({ "acknowledged": true })))
}

pub async fn delete_index_alias(
    State(state): State<SharedState>,
    Path((index, alias)): Path<(String, String)>,
) -> Result<Json<Value>> {
    state
        .engine
        .update_aliases(vec![AliasOp::Remove { index, alias }])
        .await?;
    Ok(Json(json!({ "acknowledged": true })))
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AliasActions {
    actions: Vec<AliasOp>,
}

pub async fn update_aliases(
    State(state): State<SharedState>,
    _: EsQuery<AliasOptions>,
    EsJson(body): EsJson<AliasActions>,
) -> Result<Json<Value>> {
    state.engine.update_aliases(body.actions).await?;
    Ok(Json(json!({ "acknowledged": true })))
}
