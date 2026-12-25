use axum::extract::{Path, State};
use axum::{Extension, Json};
use serde::Deserialize;
use serde_json::{json, Map, Value};

pub(super) mod msearch;
mod response;
use response::EsSearchResponse;

use super::json::{DefaultJson, EsQuery, QueryValue, SearchBody};
use crate::api::{index_selection, split_index_names, SharedState};
use crate::engine::{
    schema::parse_es_duration, IndexSelection, ScrollAccess, ScrollSelection, SearchRequest,
};
use crate::error::{AppError, Result};

#[derive(Debug, Deserialize, Default)]
pub struct SearchQueryParams {
    pub q: Option<String>,
    pub include_named_queries_score: Option<String>,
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
    Extension(access): Extension<ScrollAccess>,
    EsQuery(params): EsQuery<SearchQueryParams>,
    DefaultJson(SearchBody(body)): DefaultJson<SearchBody>,
) -> Result<Json<EsSearchResponse>> {
    let req = merge_search_body(params, body)?;
    let resp = state
        .engine
        .search_as(IndexSelection::All, req, access)
        .await?;
    state.metrics.record_search(IndexSelection::All);
    Ok(Json(resp.into()))
}

pub async fn search_index(
    State(state): State<SharedState>,
    Extension(access): Extension<ScrollAccess>,
    Path(index): Path<String>,
    EsQuery(params): EsQuery<SearchQueryParams>,
    DefaultJson(SearchBody(body)): DefaultJson<SearchBody>,
) -> Result<Json<EsSearchResponse>> {
    let names = split_index_names(&index)?;
    let req = merge_search_body(params, body)?;
    let selection = index_selection(&names);
    let resp = state.engine.search_as(selection, req, access).await?;
    state.metrics.record_search(selection);
    Ok(Json(resp.into()))
}

#[derive(Deserialize)]
pub(super) struct ScrollQueryParams {
    scroll: Option<String>,
    scroll_id: Option<String>,
}

pub async fn continue_scroll(
    State(state): State<SharedState>,
    Extension(access): Extension<ScrollAccess>,
    EsQuery(params): EsQuery<ScrollQueryParams>,
    DefaultJson(body): DefaultJson<ScrollBody>,
) -> Result<Json<EsSearchResponse>> {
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
    let resp = state.engine.scroll_page_as(id, ttl, access).await?;
    state.metrics.record_search(IndexSelection::All);
    Ok(Json(resp.into()))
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
    Extension(access): Extension<ScrollAccess>,
    DefaultJson(body): DefaultJson<ClearScroll>,
) -> Result<Json<Value>> {
    clear_scroll_inner(&state, access, None, body)
}

pub async fn clear_scroll_by_id(
    State(state): State<SharedState>,
    Extension(access): Extension<ScrollAccess>,
    Path(scroll_id): Path<String>,
    DefaultJson(body): DefaultJson<ClearScroll>,
) -> Result<Json<Value>> {
    clear_scroll_inner(&state, access, Some(&scroll_id), body)
}

fn clear_scroll_inner(
    state: &SharedState,
    access: ScrollAccess,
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
    let selection = if ids.iter().any(|id| id == "_all") {
        ScrollSelection::All
    } else {
        ScrollSelection::Ids(&ids)
    };
    let freed = state.engine.clear_scroll_as(selection, access)?;
    Ok(Json(json!({"succeeded": true, "num_freed": freed})))
}

#[derive(Default, Deserialize)]
pub(super) struct CountRequest {
    query: Option<QueryValue>,
}

#[derive(Deserialize)]
pub(super) struct CountQueryParams {
    q: Option<String>,
}

pub(super) fn query_string(q: String) -> Value {
    json!({ "query_string": { "query": q } })
}

pub async fn count_all(
    State(state): State<SharedState>,
    EsQuery(params): EsQuery<CountQueryParams>,
    DefaultJson(body): DefaultJson<CountRequest>,
) -> Result<Json<Value>> {
    execute_count(state, IndexSelection::All, params, body).await
}

pub async fn count_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    EsQuery(params): EsQuery<CountQueryParams>,
    DefaultJson(body): DefaultJson<CountRequest>,
) -> Result<Json<Value>> {
    let names = split_index_names(&index)?;
    execute_count(state, index_selection(&names), params, body).await
}

async fn execute_count(
    state: SharedState,
    selection: IndexSelection<'_>,
    params: CountQueryParams,
    body: CountRequest,
) -> Result<Json<Value>> {
    let query = params
        .q
        .map(query_string)
        .or_else(|| body.query.map(|q| q.0));
    let result = state.engine.count(selection, query).await?;
    let total = result.count;
    Ok(Json(json!({
        "count": total,
        "_shards": {
            "total": result.targets,
            "successful": result.targets,
            "skipped": 0,
            "failed": 0
        }
    })))
}

fn merge_search_body(
    params: SearchQueryParams,
    mut obj: Map<String, Value>,
) -> Result<SearchRequest> {
    if obj.contains_key("include_named_queries_score") {
        return Err(AppError::Invalid(
            "include_named_queries_score is a URL parameter only, omit it to receive names".into(),
        ));
    }
    if params
        .include_named_queries_score
        .as_deref()
        .is_some_and(|v| v != "false")
    {
        return Err(AppError::Invalid(
            "per-clause scores are unsupported, omit include_named_queries_score".into(),
        ));
    }
    if let Some(q) = params.q {
        obj.insert("query".into(), query_string(q));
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
    let mut request = SearchRequest::from_body(Value::Object(obj))?;
    request.scroll_ttl = params
        .scroll
        .as_deref()
        .map(parse_es_duration)
        .transpose()?;
    Ok(request)
}
