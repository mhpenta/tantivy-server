use super::{search::SearchHit, TrackTotalHits};
use serde_json::{Map, Value};

#[derive(Default)]
pub(super) struct SearchResult {
    pub(super) hits: Vec<SearchHit>,
    pub(super) total: u64,
    pub(super) max_score: Option<f64>,
    pub(super) aggs: Option<Map<String, Value>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TotalHits {
    Exact(u64),
    AtLeast(u64),
}

#[derive(Debug)]
pub struct SearchResponse {
    pub took_ms: u64,
    pub targets: usize,
    pub scroll_id: Option<String>,
    pub total: Option<TotalHits>,
    pub max_score: Option<f64>,
    pub hits: Vec<SearchHit>,
    pub aggregations: Option<Map<String, Value>>,
}

impl SearchResult {
    pub(super) fn finish(
        self,
        took_ms: u64,
        targets: usize,
        tracking: TrackTotalHits,
    ) -> SearchResponse {
        let total = match tracking {
            TrackTotalHits::Enabled(false) | TrackTotalHits::Threshold(0) => None,
            TrackTotalHits::Threshold(limit) if self.total > limit => {
                Some(TotalHits::AtLeast(limit))
            }
            _ => Some(TotalHits::Exact(self.total)),
        };
        SearchResponse {
            took_ms,
            targets,
            scroll_id: None,
            total,
            max_score: self.max_score,
            hits: self.hits,
            aggregations: self.aggs,
        }
    }
}
