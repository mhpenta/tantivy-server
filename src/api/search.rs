use axum::extract::{Path, Query, State};
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Map, Value};

use super::json::DefaultJson;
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
#[serde(deny_unknown_fields)]
pub struct ScrollBody {
    pub scroll: Option<String>,
    pub scroll_id: Option<String>,
}

pub async fn search_all(
    State(state): State<SharedState>,
    Query(params): Query<SearchQueryParams>,
    DefaultJson(body): DefaultJson<Map<String, Value>>,
) -> Result<Json<Value>> {
    let (req, scroll) = merge_search_body(params, body)?;
    let resp = state
        .engine
        .search_es_with_scroll(&[], &req, scroll.as_deref())
        .await?;
    state.metrics.record_search(&[]);
    Ok(Json(resp))
}

pub async fn search_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    Query(params): Query<SearchQueryParams>,
    DefaultJson(body): DefaultJson<Map<String, Value>>,
) -> Result<Json<Value>> {
    let names = split_index_names(&index);
    let (req, scroll) = merge_search_body(params, body)?;
    let resp = state
        .engine
        .search_es_with_scroll(&names, &req, scroll.as_deref())
        .await?;
    state.metrics.record_search(&names);
    Ok(Json(resp))
}

#[derive(Deserialize)]
pub(super) struct ScrollQueryParams {
    scroll: Option<String>,
    scroll_id: Option<String>,
}

pub async fn continue_scroll(
    State(state): State<SharedState>,
    Query(params): Query<ScrollQueryParams>,
    DefaultJson(body): DefaultJson<ScrollBody>,
) -> Result<Json<Value>> {
    let id = params.scroll_id.or(body.scroll_id);
    let id = id
        .as_deref()
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .ok_or_else(|| AppError::Invalid("scroll_id is required".into()))?;
    let ttl = body.scroll.as_deref().map(parse_es_duration).transpose()?;
    let ttl = params
        .scroll
        .as_deref()
        .map(parse_es_duration)
        .transpose()?
        .or(ttl);
    let resp = state.engine.continue_scroll(id, ttl).await?;
    state.metrics.record_search(&[]);
    Ok(Json(resp))
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ScrollIds {
    One(String),
    Many(Vec<String>),
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ClearScroll {
    scroll_id: Option<ScrollIds>,
}

pub async fn clear_scroll(
    State(state): State<SharedState>,
    DefaultJson(body): DefaultJson<ClearScroll>,
) -> Result<Json<Value>> {
    clear_scroll_inner(&state, None, body)
}

pub async fn clear_scroll_by_id(
    State(state): State<SharedState>,
    Path(scroll_id): Path<String>,
    DefaultJson(body): DefaultJson<ClearScroll>,
) -> Result<Json<Value>> {
    clear_scroll_inner(&state, Some(&scroll_id), body)
}

fn clear_scroll_inner(
    state: &SharedState,
    path: Option<&str>,
    body: ClearScroll,
) -> Result<Json<Value>> {
    let mut ids = match body.scroll_id {
        Some(ScrollIds::One(id)) => vec![id],
        Some(ScrollIds::Many(ids)) if ids.is_empty() => {
            return Err(AppError::Invalid(
                "scroll_id array must not be empty".into(),
            ));
        }
        Some(ScrollIds::Many(ids)) => ids,
        None => Vec::new(),
    };
    if let Some(path) = path.map(str::trim).filter(|s| !s.is_empty()) {
        ids.extend(path.split(',').map(str::to_owned));
    }
    if ids.is_empty() {
        return Err(AppError::Invalid("scroll_id is required".into()));
    }
    for id in &mut ids {
        let trimmed = id.trim();
        if trimmed.is_empty() {
            return Err(AppError::Invalid("scroll_id must not be empty".into()));
        }
        if trimmed.len() != id.len() {
            *id = trimmed.to_owned();
        }
    }
    let freed = state
        .engine
        .clear_scroll(&ids, ids.iter().any(|id| id == "_all"))?;
    Ok(Json(json!({"succeeded": true, "num_freed": freed})))
}

#[derive(Default, Deserialize)]
pub(super) struct CountRequest {
    query: Option<Value>,
}

pub async fn count_all(
    State(state): State<SharedState>,
    DefaultJson(body): DefaultJson<CountRequest>,
) -> Result<Json<Value>> {
    execute_count(state, &[], body).await
}

pub async fn count_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    DefaultJson(body): DefaultJson<CountRequest>,
) -> Result<Json<Value>> {
    let names = split_index_names(&index);
    execute_count(state, &names, body).await
}

async fn execute_count(
    state: SharedState,
    names: &[String],
    body: CountRequest,
) -> Result<Json<Value>> {
    let resolved = state.engine.resolve_index_names(names).await?;
    let mut total = 0u64;
    for name in &resolved {
        let managed = state.engine.get_index(name).await?;
        total += managed.count(body.query.as_ref()).await?;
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

fn merge_search_body(
    params: SearchQueryParams,
    mut obj: Map<String, Value>,
) -> Result<(Value, Option<String>)> {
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
    Ok((Value::Object(obj), params.scroll))
}
