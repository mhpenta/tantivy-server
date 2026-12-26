use super::{search::SearchHit, TrackTotalHits};
use serde_json::{Map, Value};

#[derive(Default)]
pub(super) struct SearchResult {
    pub(super) hits: Vec<SearchHit>,
    pub(super) total: u64,
    pub(super) max_score: Option<f64>,
    pub(super) aggs: Option<Map<String, Value>>,
}

/// Hit count with the precision requested by [`TrackTotalHits`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TotalHits {
    /// All matches were counted.
    Exact(u64),
    /// The reported value is a lower bound.
    AtLeast(u64),
}

impl TrackTotalHits {
    pub(super) fn report(self, total: u64) -> Option<TotalHits> {
        match self {
            Self::Enabled(false) | Self::Threshold(0) => None,
            Self::Threshold(limit) if total > limit => Some(TotalHits::AtLeast(limit)),
            _ => Some(TotalHits::Exact(total)),
        }
    }
}

/// A page of search results, including optional cursor and aggregation data.
#[derive(Debug)]
pub struct SearchResponse {
    /// Elapsed search time in milliseconds.
    pub took_ms: u64,
    /// Number of physical indexes searched.
    pub targets: usize,
    /// Cursor for the next scroll page, when scrolling.
    pub scroll_id: Option<String>,
    /// Match count before pagination, omitted when counting is disabled.
    pub total: Option<TotalHits>,
    /// Highest reported score, when available.
    pub max_score: Option<f64>,
    /// This page's hits in result order.
    pub hits: Vec<SearchHit>,
    /// Raw named results. Use [`Self::aggregation`] for typed access.
    pub aggregations: Option<Map<String, Value>>,
}

impl SearchResult {
    pub(super) fn finish(
        self,
        took_ms: u64,
        targets: usize,
        tracking: TrackTotalHits,
    ) -> SearchResponse {
        SearchResponse {
            took_ms,
            targets,
            scroll_id: None,
            total: tracking.report(self.total),
            max_score: self.max_score,
            hits: self.hits,
            aggregations: self.aggs,
        }
    }
}
