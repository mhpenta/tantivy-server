//! Elasticsearch HTTP responses serialize directly from owned search results.

use std::collections::BTreeMap;

use serde::Serialize;
use serde_json::{Map, Value};

use crate::engine::{InnerHits, SearchHit, SearchResponse, SortValue, TotalHits};

#[derive(Serialize)]
pub(in crate::api) struct EsSearchResponse {
    #[serde(rename = "_scroll_id", skip_serializing_if = "Option::is_none")]
    scroll_id: Option<String>,
    took: u64,
    timed_out: bool,
    #[serde(rename = "_shards")]
    shards: ShardCounts,
    hits: HitPage,
    #[serde(skip_serializing_if = "Option::is_none")]
    aggregations: Option<Map<String, Value>>,
}

#[derive(Serialize)]
struct ShardCounts {
    total: usize,
    successful: usize,
    skipped: usize,
    failed: usize,
}

impl From<SearchResponse> for EsSearchResponse {
    fn from(response: SearchResponse) -> Self {
        Self {
            scroll_id: response.scroll_id,
            took: response.took_ms,
            timed_out: false,
            shards: ShardCounts {
                total: response.targets,
                successful: response.targets,
                skipped: 0,
                failed: 0,
            },
            hits: HitPage::new(response.total, response.max_score, response.hits),
            aggregations: response.aggregations,
        }
    }
}

#[derive(Serialize)]
struct HitTotal {
    value: u64,
    relation: &'static str,
}

impl From<TotalHits> for HitTotal {
    fn from(total: TotalHits) -> Self {
        match total {
            TotalHits::Exact(value) => Self {
                value,
                relation: "eq",
            },
            TotalHits::AtLeast(value) => Self {
                value,
                relation: "gte",
            },
        }
    }
}

#[derive(Serialize)]
struct HitPage {
    #[serde(skip_serializing_if = "Option::is_none")]
    total: Option<HitTotal>,
    // Untracked scores are explicit nulls, while an untracked total is omitted.
    max_score: Option<f64>,
    hits: Vec<Hit>,
}

impl HitPage {
    fn new(total: Option<TotalHits>, max_score: Option<f64>, hits: Vec<SearchHit>) -> Self {
        Self {
            total: total.map(HitTotal::from),
            max_score,
            hits: hits.into_iter().map(Hit::from).collect(),
        }
    }
}

#[derive(Serialize)]
struct InnerHitGroup {
    hits: HitPage,
}

impl From<InnerHits> for InnerHitGroup {
    fn from(group: InnerHits) -> Self {
        Self {
            hits: HitPage::new(
                Some(TotalHits::Exact(group.total)),
                group.max_score,
                group.hits,
            ),
        }
    }
}

#[derive(Serialize)]
struct Hit {
    #[serde(rename = "_index")]
    index: String,
    #[serde(rename = "_id")]
    id: String,
    #[serde(rename = "_score")]
    score: Option<f64>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    matched_queries: Vec<std::sync::Arc<str>>,
    #[serde(rename = "_source", skip_serializing_if = "Option::is_none")]
    source: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    fields: Option<BTreeMap<String, [Value; 1]>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    highlight: Option<BTreeMap<String, Vec<String>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sort: Option<Vec<SortValue>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    inner_hits: Option<BTreeMap<String, InnerHitGroup>>,
}

impl From<SearchHit> for Hit {
    fn from(hit: SearchHit) -> Self {
        Self {
            index: hit.index,
            id: hit.id,
            score: hit.score,
            matched_queries: hit.matched_queries,
            source: hit.source,
            fields: hit.collapse.and_then(|field| {
                let value = field.key.into_es_field_value()?;
                Some(BTreeMap::from([(field.name, [value])]))
            }),
            highlight: hit.highlight,
            sort: hit.sort,
            inner_hits: hit.inner_hits.map(|groups| {
                groups
                    .into_iter()
                    .map(|(name, group)| (name, InnerHitGroup::from(group)))
                    .collect()
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{
        CollapseKey, CollapsedField, Engine, IndexSelection, Query, RefreshPolicy, SearchRequest,
    };
    use serde_json::json;

    fn assert_same_json(page: impl Fn() -> SearchResponse) {
        let library = page().into_es_json();
        let http = EsSearchResponse::from(page());
        assert_eq!(
            serde_json::to_string(&http).unwrap(),
            serde_json::to_string(&library).unwrap()
        );
    }

    #[test]
    fn empty_pages_match_library_for_each_total_mode() {
        for total in [
            None,
            Some(TotalHits::Exact(0)),
            Some(TotalHits::AtLeast(10)),
        ] {
            assert_same_json(|| SearchResponse {
                took_ms: 1,
                targets: 2,
                scroll_id: Some("cursor".into()),
                total,
                max_score: None,
                hits: vec![],
                aggregations: None,
            });
        }
    }

    #[tokio::test]
    async fn collapsed_pages_and_inner_hits_match_library() -> crate::error::Result<()> {
        let dir = tempfile::tempdir()?;
        let engine = Engine::open(
            crate::config::DataConfig {
                dir: dir.path().into(),
                ..Default::default()
            },
            Default::default(),
        )?;
        let index = engine
            .create_managed_index("reports", Default::default())
            .await?;
        index
            .put_document(
                "a",
                json!({"form":"10-X", "sections":[{"text":"café"}]}),
                RefreshPolicy::WaitFor,
            )
            .await?;
        index
            .put_document("b", json!({}), RefreshPolicy::WaitFor)
            .await?;
        let page = engine
            .search(
                IndexSelection::One("reports"),
                SearchRequest::new(Query::match_all()).with_sort(crate::engine::Sort::asc("_id")),
            )
            .await?;
        let mut hits = page.hits.into_iter();
        let mut parent = hits.next().unwrap();
        parent.score = Some(2.5);
        parent.sort = None;
        let mut child = hits.next().unwrap();
        child.source = None;
        child.score = None;
        child.matched_queries = vec!["child".into()];
        child.sort = Some(vec![
            SortValue::I64(i64::MAX),
            SortValue::F64(-0.5),
            SortValue::Missing,
            SortValue::Str("b".into()),
        ]);
        child.highlight = Some(BTreeMap::from([(
            "text".into(),
            vec!["<em>café</em>".into()],
        )]));
        for key in [
            CollapseKey::Missing,
            CollapseKey::Str("10-X".into()),
            CollapseKey::I64(42),
            CollapseKey::F64Bits(2.5_f64.to_bits()),
            CollapseKey::DateNs(123_456_789),
        ] {
            assert_same_json(|| {
                let group = InnerHits {
                    total: 5,
                    max_score: None,
                    hits: vec![child.clone()],
                };
                let mut hit = parent.clone();
                hit.collapse = Some(CollapsedField {
                    name: "group".into(),
                    key: key.clone(),
                });
                hit.inner_hits = Some(BTreeMap::from([("members".into(), group)]));
                SearchResponse {
                    took_ms: 3,
                    targets: 2,
                    scroll_id: None,
                    total: Some(TotalHits::AtLeast(1)),
                    max_score: Some(2.5),
                    hits: vec![hit],
                    aggregations: Some(Map::from_iter([("forms".into(), json!({"buckets":[]}))])),
                }
            });
        }
        engine.shutdown().await
    }
}
