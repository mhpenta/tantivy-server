use axum::extract::{Path, Query, State};
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Map, Value};

pub(super) mod msearch;
mod response;
use response::EsSearchResponse;

use super::json::{DefaultJson, QueryValue, SearchBody};
use crate::api::{split_index_names, SharedState};
use crate::engine::{
    schema::parse_es_duration,
    scroll::ScrollSelection,
    search::{InnerHits, SearchHit},
    Engine, SearchRequest, SearchResponse, TotalHits,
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
    Query(params): Query<SearchQueryParams>,
    DefaultJson(SearchBody(body)): DefaultJson<SearchBody>,
) -> Result<Json<EsSearchResponse>> {
    let req = merge_search_body(params, body)?;
    let resp = state.engine.search(&[], req).await?;
    state.metrics.record_search(&[]);
    Ok(Json(resp.into()))
}

pub async fn search_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    Query(params): Query<SearchQueryParams>,
    DefaultJson(SearchBody(body)): DefaultJson<SearchBody>,
) -> Result<Json<EsSearchResponse>> {
    let names = split_index_names(&index);
    let req = merge_search_body(params, body)?;
    let resp = state.engine.search(&names, req).await?;
    state.metrics.record_search(&names);
    Ok(Json(resp.into()))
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
    let resp = state.engine.scroll_page(id, ttl).await?;
    state.metrics.record_search(&[]);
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
    let selection = if ids.iter().any(|id| id == "_all") {
        ScrollSelection::All
    } else {
        ScrollSelection::Ids(&ids)
    };
    let freed = state.engine.clear_scroll_selection(selection)?;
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
    Query(params): Query<CountQueryParams>,
    DefaultJson(body): DefaultJson<CountRequest>,
) -> Result<Json<Value>> {
    execute_count(state, &[], params, body).await
}

pub async fn count_index(
    State(state): State<SharedState>,
    Path(index): Path<String>,
    Query(params): Query<CountQueryParams>,
    DefaultJson(body): DefaultJson<CountRequest>,
) -> Result<Json<Value>> {
    let names = split_index_names(&index);
    execute_count(state, &names, params, body).await
}

async fn execute_count(
    state: SharedState,
    names: &[String],
    params: CountQueryParams,
    body: CountRequest,
) -> Result<Json<Value>> {
    let query = params
        .q
        .map(query_string)
        .or_else(|| body.query.map(|q| q.0));
    let result = state.engine.count(names, query.as_ref()).await?;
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

// Library callers and top_hits aggregations need owned JSON. Move the source
// into the output here to avoid copying it through serde_json::to_value.
impl SearchHit {
    pub fn to_es_json(self) -> Value {
        let mut obj = Map::new();
        obj.insert("_index".into(), Value::String(self.index));
        obj.insert("_id".into(), Value::String(self.id));
        obj.insert("_score".into(), Value::from(self.score));
        if !self.matched_queries.is_empty() {
            obj.insert("matched_queries".into(), json!(self.matched_queries));
        }
        if let Some(src) = self.source {
            obj.insert("_source".into(), src);
        }
        if let Some(field) = self.collapse {
            if let Some(value) = field.key.into_es_field_value() {
                let mut fields = Map::new();
                fields.insert(field.name, Value::Array(vec![value]));
                obj.insert("fields".into(), Value::Object(fields));
            }
        }
        if let Some(hl) = self.highlight {
            obj.insert("highlight".into(), Value::from_iter(hl));
        }
        if let Some(sort) = self.sort {
            obj.insert("sort".into(), Value::from(sort));
        }
        if let Some(ih) = self.inner_hits {
            obj.insert("inner_hits".into(), Value::Object(render_inner_hits(ih)));
        }
        Value::Object(obj)
    }
}

// Both APIs expose the Elasticsearch layout for nested hits.
pub(super) fn render_inner_hits(
    groups: std::collections::BTreeMap<String, InnerHits>,
) -> Map<String, Value> {
    groups.into_iter().map(|(name, group)| {
        let mut page = json!({"hits":{"total":{"value":group.total,"relation":"eq"},"max_score":group.max_score}});
        page["hits"]["hits"] = Value::Array(group.hits.into_iter().map(SearchHit::to_es_json).collect());
        (name, page)
    }).collect()
}

fn render_es(response: SearchResponse) -> Value {
    let SearchResponse {
        hits,
        total,
        max_score,
        aggregations: aggs,
        scroll_id,
        took_ms,
        targets: shards,
    } = response;
    let hits_json: Vec<Value> = hits.into_iter().map(|h| h.to_es_json()).collect();
    let mut hits_obj = Map::new();
    if let Some(total) = total {
        let (val, rel) = match total {
            TotalHits::Exact(n) => (n, "eq"),
            TotalHits::AtLeast(n) => (n, "gte"),
        };
        hits_obj.insert("total".into(), json!({ "value": val, "relation": rel }));
    }
    hits_obj.insert("max_score".into(), Value::from(max_score));
    hits_obj.insert("hits".into(), Value::Array(hits_json));

    let mut resp = Map::new();
    if let Some(id) = scroll_id {
        resp.insert("_scroll_id".into(), Value::String(id));
    }
    resp.insert("took".into(), json!(took_ms));
    resp.insert("timed_out".into(), json!(false));
    resp.insert(
        "_shards".into(),
        json!({
            "total": shards,
            "successful": shards,
            "skipped": 0,
            "failed": 0
        }),
    );
    resp.insert("hits".into(), Value::Object(hits_obj));
    if let Some(a) = aggs {
        resp.insert("aggregations".into(), Value::Object(a));
    }
    Value::Object(resp)
}

// Existing library clients can still request the Elasticsearch wire format.
impl Engine {
    pub async fn search_es(&self, names: &[String], body: &Value) -> Result<Value> {
        self.search_es_with_scroll(names, body, None).await
    }

    pub async fn search_es_with_scroll(
        &self,
        names: &[String],
        body: &Value,
        scroll: Option<&str>,
    ) -> Result<Value> {
        let mut request = SearchRequest::from_body(body.clone())?;
        request.scroll_ttl = scroll.map(parse_es_duration).transpose()?;
        self.search(names, request).await.map(render_es)
    }

    pub async fn continue_scroll(
        &self,
        id: &str,
        ttl: Option<std::time::Duration>,
    ) -> Result<Value> {
        self.scroll_page(id, ttl).await.map(render_es)
    }
}
