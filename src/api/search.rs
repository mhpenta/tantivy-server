use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Map, Value};

use crate::api::{split_index_names, SharedState};
use crate::engine::schema::parse_es_duration;
use crate::error::{AppError, Result};

#[derive(Debug, Deserialize, Default)]
pub struct SearchQueryParams {
    pub q: Option<String>,
    pub from: Option<u64>,
    pub size: Option<u64>,
    pub track_total_hits: Option<String>,
    pub track_scores: Option<String>,
    pub min_score: Option<String>,
    pub timeout: Option<String>,
    pub scroll: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
pub struct ScrollQueryParams {
    pub scroll: Option<String>,
    pub scroll_id: Option<String>,
}

pub async fn search_all(
    State(state): State<SharedState>,
    Query(params): Query<SearchQueryParams>,
    body: Bytes,
) -> Result<Json<Value>> {
    let req = merge_search_body(params, &body)?;
    let resp = state.engine.search_es(&[], &req).await?;
    state.metrics.record_search(&[]);
    Ok(Json(resp))
}

pub async fn search_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    Query(params): Query<SearchQueryParams>,
    body: Bytes,
) -> Result<Json<Value>> {
    let names = split_index_names(&index);
    let req = merge_search_body(params, &body)?;
    let resp = state.engine.search_es(&names, &req).await?;
    state.metrics.record_search(&names);
    Ok(Json(resp))
}

pub async fn continue_scroll(
    State(state): State<SharedState>,
    Query(params): Query<ScrollQueryParams>,
    body: Bytes,
) -> Result<Json<Value>> {
    let obj = if body.is_empty() {
        Map::new()
    } else {
        let v: Value = serde_json::from_slice(&body)?;
        v.as_object()
            .cloned()
            .ok_or_else(|| AppError::Invalid("scroll body must be a JSON object".into()))?
    };

    for k in obj.keys() {
        if k != "scroll_id" && k != "scroll" {
            return Err(AppError::Invalid(format!(
                "scroll: unsupported option '{k}'"
            )));
        }
    }

    let mut scroll_id = match obj.get("scroll_id").filter(|v| !v.is_null()) {
        Some(v) => v
            .as_str()
            .ok_or_else(|| AppError::Invalid("scroll_id must be a string".into()))?
            .trim()
            .to_string(),
        None => String::new(),
    };
    if let Some(q_id) = params.scroll_id {
        scroll_id = q_id.trim().to_string();
    }
    if scroll_id.is_empty() {
        return Err(AppError::Invalid("scroll_id is required".into()));
    }

    let mut ttl = match obj.get("scroll").filter(|v| !v.is_null()) {
        Some(Value::String(s)) => Some(parse_es_duration(s)?),
        Some(_) => return Err(AppError::Invalid("scroll must be a duration string".into())),
        None => None,
    };
    if let Some(q_scroll) = params.scroll {
        ttl = Some(parse_es_duration(&q_scroll)?);
    }

    let resp = state.engine.continue_scroll(&scroll_id, ttl).await?;
    state.metrics.record_search(&[]);
    Ok(Json(resp))
}

pub async fn clear_scroll(State(state): State<SharedState>, body: Bytes) -> Result<Json<Value>> {
    clear_scroll_inner(state, None, body).await
}

pub async fn clear_scroll_by_id(
    State(state): State<SharedState>,
    Path(scroll_id): Path<String>,
    body: Bytes,
) -> Result<Json<Value>> {
    clear_scroll_inner(state, Some(scroll_id), body).await
}

async fn clear_scroll_inner(
    state: SharedState,
    path_id: Option<String>,
    body: Bytes,
) -> Result<Json<Value>> {
    let mut ids: Vec<String> = Vec::new();
    let mut all = false;

    if let Some(pid) = path_id {
        let trimmed = pid.trim();
        if trimmed == "_all" {
            all = true;
        } else if !trimmed.is_empty() {
            for part in trimmed.split(',') {
                let p = part.trim();
                if p.is_empty() {
                    return Err(AppError::Invalid("scroll_id contains an empty entry".into()));
                }
                if p == "_all" {
                    all = true;
                } else {
                    ids.push(p.to_string());
                }
            }
        }
    }

    if !body.is_empty() {
        let v: Value = serde_json::from_slice(&body)?;
        let obj = v
            .as_object()
            .ok_or_else(|| AppError::Invalid("clear_scroll body must be an object".into()))?;
        for k in obj.keys() {
            if k != "scroll_id" {
                return Err(AppError::Invalid(format!(
                    "clear_scroll: unsupported option '{k}'"
                )));
            }
        }
        if let Some(raw) = obj.get("scroll_id").filter(|v| !v.is_null()) {
            match raw {
                Value::String(s) => {
                    let t = s.trim();
                    if t.is_empty() {
                        return Err(AppError::Invalid("scroll_id must not be empty".into()));
                    }
                    if t == "_all" {
                        all = true;
                    } else {
                        ids.push(t.to_string());
                    }
                }
                Value::Array(arr) => {
                    if arr.is_empty() {
                        return Err(AppError::Invalid(
                            "scroll_id array must not be empty".into(),
                        ));
                    }
                    for item in arr {
                        let s = item
                            .as_str()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .ok_or_else(|| {
                                AppError::Invalid(
                                    "scroll_id array entries must be non-empty strings".into(),
                                )
                            })?;
                        if s == "_all" {
                            all = true;
                        } else {
                            ids.push(s.to_string());
                        }
                    }
                }
                _ => {
                    return Err(AppError::Invalid(
                        "scroll_id must be a string or array of strings".into(),
                    ));
                }
            }
        }
    }

    if !all && ids.is_empty() {
        return Err(AppError::Invalid("scroll_id is required".into()));
    }

    let (freed, found) = state.engine.clear_scroll(&ids, all);
    if !all && !found {
        return Err(AppError::ScrollNotFound);
    }
    Ok(Json(json!({
        "succeeded": true,
        "num_freed": freed
    })))
}

pub async fn count_all(State(state): State<SharedState>, body: Bytes) -> Result<Json<Value>> {
    execute_count(state, &[], &body).await
}

pub async fn count_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    body: Bytes,
) -> Result<Json<Value>> {
    let names = split_index_names(&index);
    execute_count(state, &names, &body).await
}

async fn execute_count(state: SharedState, names: &[String], body: &Bytes) -> Result<Json<Value>> {
    let parsed: Option<Value> = if body.is_empty() {
        None
    } else {
        let v: Value = serde_json::from_slice(body)?;
        v.get("query").cloned()
    };
    let resolved = state.engine.resolve_index_names(names).await?;
    let mut total = 0u64;
    for name in &resolved {
        let managed = state.engine.get_index(name).await?;
        total += managed.count(parsed.as_ref()).await?;
    }
    Ok(Json(json!({
        "count": total,
        "_shards": {
            "total": resolved.len(),
            "successful": resolved.len(),
            "skipped": 0,
            "failed": 0
        }
    })))
}

fn merge_search_body(params: SearchQueryParams, body: &Bytes) -> Result<Value> {
    let mut obj = if body.is_empty() {
        Map::new()
    } else {
        let v: Value = serde_json::from_slice(body)?;
        v.as_object().cloned().unwrap_or_default()
    };

    if let Some(q) = params.q {
        obj.insert(
            "query".into(),
            json!({ "query_string": { "query": q } }),
        );
    }
    if let Some(from) = params.from {
        obj.insert("from".into(), json!(from));
    }
    if let Some(size) = params.size {
        obj.insert("size".into(), json!(size));
    }
    if let Some(tth) = params.track_total_hits {
        if tth.eq_ignore_ascii_case("true") {
            obj.insert("track_total_hits".into(), Value::Bool(true));
        } else if tth.eq_ignore_ascii_case("false") {
            obj.insert("track_total_hits".into(), Value::Bool(false));
        } else if let Ok(n) = tth.parse::<u64>() {
            obj.insert("track_total_hits".into(), json!(n));
        } else {
            return Err(AppError::Invalid(format!(
                "invalid track_total_hits query parameter '{tth}'"
            )));
        }
    }
    if let Some(ts) = params.track_scores {
        if ts.eq_ignore_ascii_case("true") {
            obj.insert("track_scores".into(), Value::Bool(true));
        } else if ts.eq_ignore_ascii_case("false") {
            obj.insert("track_scores".into(), Value::Bool(false));
        } else {
            return Err(AppError::Invalid(format!(
                "invalid track_scores query parameter '{ts}'"
            )));
        }
    }
    if let Some(ms) = params.min_score {
        let parsed: f64 = ms
            .trim()
            .parse()
            .map_err(|_| AppError::Invalid(format!("invalid min_score '{ms}'")))?;
        if !parsed.is_finite() || parsed < 0.0 {
            return Err(AppError::Invalid(
                "min_score must be a finite nonnegative number".into(),
            ));
        }
        obj.insert("min_score".into(), json!(parsed));
    }
    if let Some(t) = params.timeout {
        obj.insert("timeout".into(), Value::String(t));
    }
    if let Some(scroll) = params.scroll {
        obj.insert("_scroll_ttl".into(), Value::String(scroll));
    }

    Ok(Value::Object(obj))
}
