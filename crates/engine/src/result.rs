use super::{
    search::{Deadline, DecodeProjected, HitSource, SearchHit},
    InnerHits, TrackTotalHits,
};
use crate::error::Result;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use std::time::Instant;

#[derive(Default)]
pub(super) struct SearchResult {
    pub(super) hits: Vec<SearchHit<HitSource>>,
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
pub struct SearchResponse<T = Value> {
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
    pub hits: Vec<SearchHit<T>>,
    /// Raw named results. Use [`Self::aggregation`] for typed access.
    pub aggregations: Option<Map<String, Value>>,
}

pub(crate) fn decode_hits<T: DeserializeOwned>(
    hits: impl IntoIterator<Item = SearchHit<HitSource>>,
    projected: DecodeProjected<T>,
    deadline: Deadline,
) -> Result<Vec<SearchHit<T>>> {
    hits.into_iter()
        .map(|hit| hit.decode(projected, deadline))
        .collect()
}

impl SearchHit<HitSource> {
    fn decode<T: DeserializeOwned>(
        self,
        projected: DecodeProjected<T>,
        deadline: Deadline,
    ) -> Result<SearchHit<T>> {
        deadline.check()?;
        let source = self
            .source
            .map(|source| source.decode(&self.index, &self.id, projected))
            .transpose()?;
        let inner_hits = self
            .inner_hits
            .map(|groups| {
                groups
                    .into_iter()
                    .map(|(name, group)| {
                        Ok((
                            name,
                            InnerHits {
                                hits: decode_hits(group.hits, projected, deadline)?,
                                total: group.total,
                                max_score: group.max_score,
                            },
                        ))
                    })
                    .collect::<Result<_>>()
            })
            .transpose()?;
        Ok(SearchHit {
            addr: self.addr,
            matched_queries: self.matched_queries,
            index: self.index,
            id: self.id,
            score: self.score,
            source,
            sort: self.sort,
            highlight: self.highlight,
            collapse: self.collapse,
            inner_hits,
        })
    }
}

impl SearchResult {
    pub(super) fn finish<T: DeserializeOwned>(
        self,
        started: Instant,
        targets: usize,
        tracking: TrackTotalHits,
        projected: DecodeProjected<T>,
        deadline: Deadline,
    ) -> Result<SearchResponse<T>> {
        let hits = decode_hits(self.hits, projected, deadline)?;
        Ok(SearchResponse {
            took_ms: crate::millis(started.elapsed()),
            targets,
            scroll_id: None,
            total: tracking.report(self.total),
            max_score: self.max_score,
            hits,
            aggregations: self.aggs,
        })
    }
}
