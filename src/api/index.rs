use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use serde_json::{json, Map, Value};

use crate::api::{split_index_names, SharedState};
use crate::engine::{AliasOp, CreateIndexRequest};
use crate::error::{AppError, Result};

pub async fn create_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    body: Bytes,
) -> Result<Json<Value>> {
    let req: CreateIndexRequest = if body.is_empty() {
        CreateIndexRequest::default()
    } else {
        serde_json::from_slice(&body)?
    };
    let info = state.engine.create_index(&index, req).await?;
    Ok(Json(json!({
        "acknowledged": true,
        "shards_acknowledged": true,
        "index": info.name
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
    let resolved = state.engine.resolve_index_names(&names).await?;
    let mut out = Map::new();
    for name in resolved {
        let managed = state.engine.get_index(&name).await?;
        let info = managed.info().await;
        let mut alias_map = Map::new();
        for a in info.aliases {
            alias_map.insert(a, json!({}));
        }
        out.insert(
            info.name,
            json!({
                "aliases": alias_map,
                "mappings": info.mappings,
                "settings": {
                    "index": {
                        "uuid": info.uuid,
                        "number_of_shards": "1",
                        "number_of_replicas": "0",
                        "creation_date": info.created_at.timestamp_millis().to_string()
                    }
                }
            }),
        );
    }
    Ok(Json(Value::Object(out)))
}

pub async fn open_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
) -> Result<Json<Value>> {
    let managed = state.engine.get_index(&index).await?;
    managed.open().await?;
    Ok(Json(json!({ "acknowledged": true })))
}

pub async fn close_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
) -> Result<Json<Value>> {
    let managed = state.engine.get_index(&index).await?;
    state.engine.close_scrolls_for_index(&managed.name);
    managed.close().await?;
    Ok(Json(json!({ "acknowledged": true })))
}

pub async fn refresh_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
) -> Result<Json<Value>> {
    let names = split_index_names(&index);
    let resolved = state.engine.resolve_index_names(&names).await?;
    for name in &resolved {
        let managed = state.engine.get_index(name).await?;
        managed.flush().await?;
    }
    Ok(Json(json!({
        "_shards": { "total": resolved.len(), "successful": resolved.len(), "failed": 0 }
    })))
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

pub async fn update_aliases(
    State(state): State<SharedState>,
    Json(body): Json<Value>,
) -> Result<Json<Value>> {
    let actions = body
        .get("actions")
        .and_then(|v| v.as_array())
        .ok_or_else(|| AppError::Invalid("actions array is required".into()))?;

    let mut ops = Vec::with_capacity(actions.len());
    for action in actions {
        let obj = action
            .as_object()
            .ok_or_else(|| AppError::Invalid("alias action must be an object".into()))?;
        if let Some(add) = obj.get("add").and_then(|v| v.as_object()) {
            let index = add
                .get("index")
                .and_then(|v| v.as_str())
                .ok_or_else(|| AppError::Invalid("add action requires 'index'".into()))?;
            let alias = add
                .get("alias")
                .and_then(|v| v.as_str())
                .ok_or_else(|| AppError::Invalid("add action requires 'alias'".into()))?;
            ops.push(AliasOp::Add {
                index: index.to_string(),
                alias: alias.to_string(),
            });
        } else if let Some(rem) = obj.get("remove").and_then(|v| v.as_object()) {
            let index = rem
                .get("index")
                .and_then(|v| v.as_str())
                .ok_or_else(|| AppError::Invalid("remove action requires 'index'".into()))?;
            let alias = rem
                .get("alias")
                .and_then(|v| v.as_str())
                .ok_or_else(|| AppError::Invalid("remove action requires 'alias'".into()))?;
            ops.push(AliasOp::Remove {
                index: index.to_string(),
                alias: alias.to_string(),
            });
        } else {
            return Err(AppError::Invalid(
                "unsupported alias action (expected add or remove)".into(),
            ));
        }
    }

    state.engine.update_aliases(ops).await?;
    Ok(Json(json!({ "acknowledged": true })))
}
