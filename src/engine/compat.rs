//! Elasticsearch-compatible library methods and shared wire conversions.
//! The HTTP handlers serialize search results directly. Library callers and
//! top_hits need owned JSON, so move the source values into that representation.
use serde::Serialize;
use serde_json::{json, Map, Value};

use super::{
    schema::parse_es_duration, BulkAction, BulkItem, BulkItemResult, BulkRequest, Engine,
    IndexSelection, InnerHits, ManagedIndex, Operation, RefreshPolicy, SearchHit, SearchRequest,
    SearchResponse, TotalHits, WriteOutcome,
};
use crate::error::{AppError, Result};

impl SearchHit {
    /// Consume this hit and move its stored source into an Elasticsearch hit.
    pub fn into_es_json(self) -> Value {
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
pub(crate) fn render_inner_hits(
    groups: std::collections::BTreeMap<String, InnerHits>,
) -> Map<String, Value> {
    groups
        .into_iter()
        .map(|(name, group)| {
            (
                name,
                render_hit_group(group.total, group.max_score, group.hits),
            )
        })
        .collect()
}

pub(super) fn render_hit_group(
    total: u64,
    max_score: Option<f64>,
    hits: impl IntoIterator<Item = SearchHit>,
) -> Value {
    let mut page = json!({
        "hits": {
            "total": {"value": total, "relation": "eq"},
            "max_score": max_score
        }
    });
    page["hits"]["hits"] = hits_json(hits);
    page
}

fn hits_json(hits: impl IntoIterator<Item = SearchHit>) -> Value {
    Value::Array(hits.into_iter().map(SearchHit::into_es_json).collect())
}

pub(crate) fn render_es(response: SearchResponse) -> Value {
    let SearchResponse {
        hits,
        total,
        max_score,
        aggregations: aggs,
        scroll_id,
        took_ms,
        targets: shards,
    } = response;
    let mut hits_obj = Map::new();
    if let Some(total) = total {
        let (val, rel) = match total {
            TotalHits::Exact(n) => (n, "eq"),
            TotalHits::AtLeast(n) => (n, "gte"),
        };
        hits_obj.insert("total".into(), json!({ "value": val, "relation": rel }));
    }
    hits_obj.insert("max_score".into(), Value::from(max_score));
    hits_obj.insert("hits".into(), hits_json(hits));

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

// Library callers can also request the Elasticsearch wire format.
impl Engine {
    /// Consume an Elasticsearch request body and return its JSON response.
    pub async fn search_es(&self, selection: IndexSelection<'_>, body: Value) -> Result<Value> {
        self.search_es_with_scroll(selection, body, None).await
    }

    /// Start a scroll when a keep-alive duration such as `"1m"` is supplied.
    pub async fn search_es_with_scroll(
        &self,
        selection: IndexSelection<'_>,
        body: Value,
        scroll: Option<&str>,
    ) -> Result<Value> {
        let mut request = SearchRequest::from_body(body)?;
        request.scroll_ttl = scroll.map(parse_es_duration).transpose()?;
        self.search(selection, request).await.map(render_es)
    }

    /// Retrieve the next scroll page as Elasticsearch JSON.
    pub async fn continue_scroll(
        &self,
        id: &str,
        ttl: Option<std::time::Duration>,
    ) -> Result<Value> {
        self.scroll_page(id, ttl).await.map(render_es)
    }
}

impl WriteOutcome {
    pub(crate) fn label(self) -> &'static str {
        match self {
            WriteOutcome::Created => "created",
            WriteOutcome::Updated => "updated",
            WriteOutcome::Deleted => "deleted",
            WriteOutcome::Missing => "not_found",
        }
    }
}

impl Operation {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Index => "index",
            Self::Create => "create",
            Self::Update => "update",
            Self::Delete => "delete",
        }
    }
}

#[derive(Serialize)]
pub(crate) struct BulkDetailRef<'a> {
    #[serde(rename = "_index")]
    index: &'a str,
    #[serde(rename = "_id")]
    id: &'a str,
    status: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<Value>,
}

impl<'a> From<&'a BulkItem> for BulkDetailRef<'a> {
    fn from(item: &'a BulkItem) -> Self {
        let index = &item.index;
        let id = &item.id;
        match &item.outcome {
            Ok(outcome) => {
                let status = match outcome {
                    WriteOutcome::Created => 201,
                    WriteOutcome::Updated | WriteOutcome::Deleted => 200,
                    WriteOutcome::Missing => 404,
                };
                Self {
                    index,
                    id,
                    status,
                    result: Some(outcome.label()),
                    error: None,
                }
            }
            Err(err) => {
                let info = err.status_and_type();
                let (kind, reason) = match err.as_ref() {
                    AppError::DocumentExists(..) => (
                        "version_conflict_engine_exception",
                        "document already exists".to_owned(),
                    ),
                    AppError::DocumentNotFound(..) => (info.kind, "document missing".to_owned()),
                    AppError::Invalid(_)
                        if matches!(
                            item.action,
                            Operation::Index | Operation::Create | Operation::Update
                        ) =>
                    {
                        ("mapper_parsing_exception", err.to_string())
                    }
                    _ if info.internal => {
                        tracing::error!(index=%item.index,error=%err,"bulk operation failed");
                        (info.kind, "internal server error".to_owned())
                    }
                    _ => (info.kind, err.to_string()),
                };
                Self {
                    index,
                    id,
                    status: info.status.as_u16(),
                    result: None,
                    error: Some(json!({"type":kind,"reason":reason})),
                }
            }
        }
    }
}

// V1 and library callers use a flat item with owned strings.
impl From<BulkItem> for BulkItemResult {
    fn from(item: BulkItem) -> Self {
        let BulkDetailRef {
            status,
            result,
            error,
            ..
        } = BulkDetailRef::from(&item);
        Self {
            action: item.action.label().into(),
            index: item.index.to_string(),
            id: item.id,
            status,
            result: result.map(String::from),
            error,
        }
    }
}

impl ManagedIndex {
    /// Apply actions to this concrete index and return flat per-item results.
    pub async fn bulk(
        &self,
        actions: Vec<BulkAction>,
        refresh: RefreshPolicy,
    ) -> Result<Vec<BulkItemResult>> {
        let items = self.bulk_items(actions, refresh).await?;
        crate::blocking(move || Ok(items.into_iter().map(Into::into).collect())).await
    }
}

impl Engine {
    /// Resolve the groups together and return flat results in request order.
    pub async fn bulk_multi(
        &self,
        grouped: Vec<(String, Vec<BulkAction>)>,
        refresh: RefreshPolicy,
    ) -> Result<Vec<BulkItemResult>> {
        let request = crate::blocking(move || {
            let mut request = BulkRequest::default();
            for (name, actions) in grouped {
                for action in actions {
                    request.push(&name, action);
                }
            }
            Ok(request)
        })
        .await?;
        let items = self.bulk(request, refresh).await?;
        crate::blocking(move || Ok(items.into_iter().map(Into::into).collect())).await
    }
}
