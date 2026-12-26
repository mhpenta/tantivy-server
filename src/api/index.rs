use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Map, Value};

use super::json::{DefaultJson, EsJson, EsQuery};
use super::{index_selection, split_index_names, ApiResult, SharedState};
use crate::engine::{
    compat::AliasOptions, AliasOp, CreateIndexRequest, FlushPolicy, ForceMergeOptions,
    IndexDiskUsage, IndexSelection,
};

pub(super) async fn create_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    DefaultJson(req): DefaultJson<CreateIndexRequest>,
) -> ApiResult<Json<Value>> {
    let created = state.engine.create_managed_index(&index, req).await?;
    Ok(Json(json!({
        "acknowledged": true,
        "shards_acknowledged": true,
        "index": created.name()
    })))
}

pub(super) async fn delete_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
) -> ApiResult<Json<Value>> {
    state.engine.delete_index(&index).await?;
    Ok(Json(json!({ "acknowledged": true })))
}

pub(super) async fn head_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
) -> ApiResult<StatusCode> {
    let names = split_index_names(&index)?;
    if state.engine.index_exists(index_selection(&names)).await {
        Ok(StatusCode::OK)
    } else {
        Ok(StatusCode::NOT_FOUND)
    }
}

pub(super) async fn get_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
) -> ApiResult<Json<Value>> {
    let names = split_index_names(&index)?;
    let definitions = state
        .engine
        .index_definitions(index_selection(&names))
        .await?;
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

pub(super) async fn open_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
) -> ApiResult<Json<Value>> {
    state.engine.open_managed_index(&index).await?;
    Ok(Json(json!({ "acknowledged": true })))
}

pub(super) async fn close_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
) -> ApiResult<Json<Value>> {
    state.engine.close_managed_index(&index).await?;
    Ok(Json(json!({ "acknowledged": true })))
}

pub(super) async fn refresh_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
) -> ApiResult<Json<Value>> {
    let names = split_index_names(&index)?;
    let refreshed = state.engine.refresh(index_selection(&names)).await?;
    Ok(Json(json!({
        "_shards": { "total": refreshed, "successful": refreshed, "failed": 0 }
    })))
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ForceMergeParams {
    max_num_segments: Option<NonZeroUsize>,
    #[serde(default)]
    only_expunge_deletes: bool,
    flush: Option<bool>,
}

impl ForceMergeParams {
    fn into_options(self) -> ForceMergeOptions {
        ForceMergeOptions {
            max_num_segments: self.max_num_segments,
            only_expunge_deletes: self.only_expunge_deletes,
            flush: self
                .flush
                .map(flush_policy)
                .unwrap_or_else(|| ForceMergeOptions::default().flush),
        }
    }
}

pub(super) async fn forcemerge_all(
    State(state): State<SharedState>,
    EsQuery(params): EsQuery<ForceMergeParams>,
) -> ApiResult<Json<Value>> {
    let merged = state
        .engine
        .force_merge(IndexSelection::All, params.into_options())
        .await?;
    Ok(Json(json!({
        "_shards": { "total": merged, "successful": merged, "failed": 0 }
    })))
}

pub(super) async fn forcemerge_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    EsQuery(params): EsQuery<ForceMergeParams>,
) -> ApiResult<Json<Value>> {
    let names = split_index_names(&index)?;
    let merged = state
        .engine
        .force_merge(index_selection(&names), params.into_options())
        .await?;
    Ok(Json(json!({
        "_shards": { "total": merged, "successful": merged, "failed": 0 }
    })))
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DiskUsageParams {
    // Accepted for Elasticsearch compatibility. Measurement is always available.
    #[serde(rename = "run_expensive_tasks")]
    _run_expensive_tasks: Option<bool>,
    #[serde(default)]
    flush: bool,
}

fn flush_policy(flush: bool) -> FlushPolicy {
    if flush {
        FlushPolicy::FlushPending
    } else {
        FlushPolicy::CommittedOnly
    }
}

pub(super) async fn disk_usage_all(
    State(state): State<SharedState>,
    EsQuery(params): EsQuery<DiskUsageParams>,
) -> ApiResult<Json<BTreeMap<String, IndexDiskUsage>>> {
    state
        .engine
        .disk_usage(IndexSelection::All, flush_policy(params.flush))
        .await
        .map(Json)
        .map_err(Into::into)
}

pub(super) async fn disk_usage_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    EsQuery(params): EsQuery<DiskUsageParams>,
) -> ApiResult<Json<BTreeMap<String, IndexDiskUsage>>> {
    let names = split_index_names(&index)?;
    state
        .engine
        .disk_usage(index_selection(&names), flush_policy(params.flush))
        .await
        .map(Json)
        .map_err(Into::into)
}

pub(super) async fn get_aliases_all(State(state): State<SharedState>) -> ApiResult<Json<Value>> {
    let map = state.engine.get_aliases(IndexSelection::All, None).await?;
    Ok(Json(Value::Object(map)))
}

pub(super) async fn get_alias_by_name(
    State(state): State<SharedState>,
    Path(alias): Path<String>,
) -> ApiResult<Json<Value>> {
    let aliases = split_index_names(&alias)?;
    let map = state
        .engine
        .get_aliases(IndexSelection::All, Some(&aliases))
        .await?;
    Ok(Json(Value::Object(map)))
}

pub(super) async fn head_alias_by_name(
    State(state): State<SharedState>,
    Path(alias): Path<String>,
) -> ApiResult<StatusCode> {
    let aliases = split_index_names(&alias)?;
    if state
        .engine
        .get_aliases(IndexSelection::All, Some(&aliases))
        .await
        .is_ok()
    {
        Ok(StatusCode::OK)
    } else {
        Ok(StatusCode::NOT_FOUND)
    }
}

pub(super) async fn get_index_aliases(
    State(state): State<SharedState>,
    Path(index): Path<String>,
) -> ApiResult<Json<Value>> {
    let indexes = split_index_names(&index)?;
    let map = state
        .engine
        .get_aliases(index_selection(&indexes), None)
        .await?;
    Ok(Json(Value::Object(map)))
}

pub(super) async fn get_index_alias(
    State(state): State<SharedState>,
    Path((index, alias)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    let indexes = split_index_names(&index)?;
    let aliases = split_index_names(&alias)?;
    let map = state
        .engine
        .get_aliases(index_selection(&indexes), Some(&aliases))
        .await?;
    Ok(Json(Value::Object(map)))
}

pub(super) async fn head_index_alias(
    State(state): State<SharedState>,
    Path((index, alias)): Path<(String, String)>,
) -> ApiResult<StatusCode> {
    let indexes = split_index_names(&index)?;
    let aliases = split_index_names(&alias)?;
    if state
        .engine
        .get_aliases(index_selection(&indexes), Some(&aliases))
        .await
        .is_ok()
    {
        Ok(StatusCode::OK)
    } else {
        Ok(StatusCode::NOT_FOUND)
    }
}

pub(super) async fn put_index_alias(
    State(state): State<SharedState>,
    Path((index, alias)): Path<(String, String)>,
    _: EsQuery<AliasOptions>,
    _: DefaultJson<AliasOptions>,
) -> ApiResult<Json<Value>> {
    state
        .engine
        .update_aliases(vec![AliasOp::Add { index, alias }])
        .await?;
    Ok(Json(json!({ "acknowledged": true })))
}

pub(super) async fn delete_index_alias(
    State(state): State<SharedState>,
    Path((index, alias)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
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

pub(super) async fn update_aliases(
    State(state): State<SharedState>,
    _: EsQuery<AliasOptions>,
    EsJson(body): EsJson<AliasActions>,
) -> ApiResult<Json<Value>> {
    state.engine.update_aliases(body.actions).await?;
    Ok(Json(json!({ "acknowledged": true })))
}
