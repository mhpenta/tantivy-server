//! Elasticsearch-compatible library methods and shared wire conversions.
//! The HTTP handlers serialize search results directly. Library callers and
//! top_hits need owned JSON, so move the source values into that representation.
#[cfg(feature = "es-compat")]
pub(crate) mod bulk;
pub use crate::{catalog::AliasOptions, schema::parse_es_duration};
#[cfg(feature = "es-compat")]
pub use bulk::BulkDetailRef;
use serde_json::{json, Map, Value};

use super::{
    Engine, IndexSelection, InnerHits, SearchHit, SearchRequest, SearchResponse, TotalHits,
};
use crate::error::Result;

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

/// Consume nested hits and group them by name using the Elasticsearch layout.
pub fn render_inner_hits(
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

impl SearchResponse {
    /// Move the page and its stored sources into Elasticsearch JSON.
    pub fn into_es_json(self) -> Value {
        let SearchResponse {
            hits,
            total,
            max_score,
            aggregations: aggs,
            scroll_id,
            took_ms,
            targets: shards,
        } = self;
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
}

// Library callers can also request the Elasticsearch wire format.
impl Engine {
    /// Consume an Elasticsearch request body and return its JSON response.
    ///
    /// # Errors
    ///
    /// Returns an error if decoding, resolving targets or executing the search fails.
    pub async fn search_es(&self, selection: IndexSelection<'_>, body: Value) -> Result<Value> {
        self.search_es_with_scroll(selection, body, None).await
    }

    /// Start a scroll when a keep-alive duration such as `"1m"` is supplied.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid body or keep-alive, an unavailable scroll slot or a failed search.
    pub async fn search_es_with_scroll(
        &self,
        selection: IndexSelection<'_>,
        body: Value,
        scroll: Option<&str>,
    ) -> Result<Value> {
        let mut request = SearchRequest::from_body(body)?;
        request.scroll_ttl = scroll.map(parse_es_duration).transpose()?;
        self.search(selection, request)
            .await
            .map(SearchResponse::into_es_json)
    }

    /// Retrieve the next scroll page as Elasticsearch JSON.
    ///
    /// # Errors
    ///
    /// Returns an error if the scroll expired, the keep-alive is invalid or the next page cannot be read.
    pub async fn continue_scroll(
        &self,
        id: &str,
        ttl: Option<std::time::Duration>,
    ) -> Result<Value> {
        self.scroll_page(id, ttl)
            .await
            .map(SearchResponse::into_es_json)
    }
}
