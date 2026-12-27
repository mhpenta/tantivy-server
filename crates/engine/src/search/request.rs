//! Owned search parameters for the embedded and Elasticsearch entry points.

use super::{collapse::CollapseInput, Collapse, Sort, SortValue, SourceFilter};
use crate::aggregation::Aggregations;
use crate::error::{AppError, Result};
use crate::{highlight::HighlightRequest, schema::parse_es_duration, Query};
use serde::Deserialize;
use serde_json::{Map, Value};
use std::time::Duration;

/// How much precision to report for match counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
pub enum TrackTotalHits {
    /// Request exact totals or omit totals entirely.
    Enabled(bool),
    /// Report a lower bound above this threshold. Zero disables totals.
    Threshold(u64),
}

impl TrackTotalHits {
    pub(crate) fn enabled(self) -> bool {
        !matches!(self, Self::Enabled(false) | Self::Threshold(0))
    }
}

impl Default for TrackTotalHits {
    fn default() -> Self {
        Self::Enabled(true)
    }
}

#[derive(Clone, Copy, Deserialize)]
#[serde(untagged)]
enum SearchTimeout<'a> {
    Duration(&'a str),
    Millis(u64),
}

impl SearchTimeout<'_> {
    fn duration(self) -> Result<Duration> {
        let duration = match self {
            Self::Duration(raw) => parse_es_duration(raw)?,
            Self::Millis(ms) => Duration::from_millis(ms),
        };
        validate_timeout(duration)?;
        Ok(duration)
    }
}

fn validate_timeout(timeout: Duration) -> Result<()> {
    if timeout.is_zero() {
        return Err(AppError::Invalid("timeout must be positive".into()));
    }
    Ok(())
}

// Decode scalar options separately so the DSL clauses can move out of the body.
#[derive(Deserialize)]
struct SearchOptions<'a> {
    from: Option<usize>,
    size: Option<usize>,
    #[serde(default)]
    track_total_hits: TrackTotalHits,
    track_scores: Option<bool>,
    min_score: Option<f64>,
    #[serde(borrow)]
    timeout: Option<SearchTimeout<'a>>,
}

const DEFAULT_SEARCH_SIZE: usize = 10;

/// A search with the same defaults as an empty Elasticsearch request body.
///
/// Use [`Self::new`] with a typed query or [`Self::from_body`] to adapt
/// an Elasticsearch request. Builder methods consume and return the request.
#[must_use]
#[derive(Debug, Clone)]
pub struct SearchRequest {
    pub(crate) query: Option<Query>,
    /// Restricts hits and their total without narrowing the aggregation input.
    pub(crate) post_filter: Option<Query>,
    pub(crate) from: usize,
    pub(crate) size: usize,
    pub(crate) track_total_hits: TrackTotalHits,
    /// If provided, the timeout must be positive.
    pub(crate) timeout: Option<Duration>,
    pub(crate) scroll_ttl: Option<Duration>,
    pub(crate) track_scores: bool,
    pub(crate) min_score: Option<f64>,
    pub(crate) sort: Vec<Sort>,
    pub(crate) search_after: Option<Vec<SortValue>>,
    pub(crate) source_filter: SourceFilter,
    pub(crate) highlight: Option<HighlightRequest>,
    pub(crate) collapse: Option<CollapseInput>,
    pub(crate) aggregations: Option<Aggregations>,
}

impl Default for SearchRequest {
    fn default() -> Self {
        Self {
            query: None,
            post_filter: None,
            from: 0,
            size: DEFAULT_SEARCH_SIZE,
            track_total_hits: TrackTotalHits::default(),
            timeout: None,
            scroll_ttl: None,
            track_scores: false,
            min_score: None,
            sort: Vec::new(),
            search_after: None,
            source_filter: SourceFilter::All,
            highlight: None,
            collapse: None,
            aggregations: None,
        }
    }
}

impl SearchRequest {
    /// Start a search for an owned query, returning the first ten hits by relevance.
    pub fn new(query: impl Into<Query>) -> Self {
        Self::default().with_query(query)
    }

    /// Replace the query while preserving all other search options.
    pub fn with_query(mut self, query: impl Into<Query>) -> Self {
        self.query = Some(query.into());
        self
    }

    /// Restrict hits and their total without narrowing the aggregation input.
    pub fn with_post_filter(mut self, query: impl Into<Query>) -> Self {
        self.post_filter = Some(query.into());
        self
    }

    /// Skip this many hits. The offset plus page size cannot exceed 10,000.
    pub fn with_offset(mut self, from: usize) -> Self {
        self.from = from;
        self
    }

    /// Set the page size. Use zero for a count or aggregations without hits.
    pub fn with_size(mut self, size: usize) -> Self {
        self.size = size;
        self
    }

    /// Append a sort key. Supply a unique last key when paginating tied hits.
    pub fn with_sort(mut self, sort: Sort) -> Self {
        self.sort.push(sort);
        self
    }

    /// Continue after the last hit's complete [`sort`](super::SearchHit::sort)
    /// vector. Keep the same selection, query and sort keys between pages.
    pub fn with_search_after(mut self, cursor: impl Into<Vec<SortValue>>) -> Self {
        self.search_after = Some(cursor.into());
        self
    }

    /// Set the total hit counting policy. Defaults to exact totals.
    pub fn with_track_total_hits(mut self, track: TrackTotalHits) -> Self {
        self.track_total_hits = track;
        self
    }

    /// Request scores even when sorting exclusively by field values.
    pub fn with_track_scores(mut self, track: bool) -> Self {
        self.track_scores = track;
        self
    }

    /// Exclude hits below a finite, non-negative score.
    pub fn with_min_score(mut self, score: f64) -> Self {
        self.min_score = Some(score);
        self
    }

    /// Set a positive deadline for this search, including the initial scroll page.
    /// Workers check the deadline during collection and between hits. An
    /// operation in progress may finish after the caller receives a timeout.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Open a scroll with this keep-alive duration. Incompatible with a
    /// nonzero offset, search_after, aggregations and collapse.
    pub fn with_scroll(mut self, ttl: Duration) -> Self {
        self.scroll_ttl = Some(ttl);
        self
    }

    /// Choose which parts of the stored document to return.
    pub fn with_source_filter(mut self, filter: SourceFilter) -> Self {
        self.source_filter = filter;
        self
    }

    /// Replace the fields and fragment options used for highlighting.
    pub fn with_highlight(mut self, highlight: HighlightRequest) -> Self {
        self.highlight = Some(highlight);
        self
    }

    /// Return one representative per group with optional named inner hits.
    /// Replaces any earlier typed or raw collapse definition.
    pub fn with_collapse(mut self, collapse: Collapse) -> Self {
        self.collapse = Some(CollapseInput::Typed(Box::new(collapse)));
        self
    }

    /// Accept an Elasticsearch collapse clause alongside typed queries.
    pub fn with_raw_collapse(mut self, collapse: Value) -> Self {
        self.collapse = (!collapse.is_null()).then_some(CollapseInput::Raw(collapse));
        self
    }

    /// Add or replace a named aggregation alongside any existing definitions.
    pub fn with_aggregation(
        mut self,
        name: impl Into<String>,
        aggregation: impl Into<crate::Aggregation>,
    ) -> Self {
        self.aggregations
            .get_or_insert_with(|| Aggregations::Typed(Default::default()))
            .insert(name.into(), aggregation.into());
        self
    }

    /// Replace all aggregation definitions with a map of Elasticsearch clauses.
    pub fn with_raw_aggregations(mut self, aggregations: Map<String, Value>) -> Self {
        self.aggregations = Some(Aggregations::Raw(aggregations));
        self
    }

    /// Return the requested page length.
    pub fn size(&self) -> usize {
        self.size
    }
    /// Return the number of hits to skip.
    pub fn offset(&self) -> usize {
        self.from
    }
    /// Return the current total hit reporting policy.
    pub fn track_total_hits(&self) -> TrackTotalHits {
        self.track_total_hits
    }
    /// Borrow the projection applied to stored source.
    pub fn source_filter(&self) -> &SourceFilter {
        &self.source_filter
    }

    /// Decode an Elasticsearch search body, moving DSL clauses into the request.
    ///
    /// # Errors
    /// Returns an error for malformed request options. Schema-dependent checks
    /// and raw clause compilation happen when the request is executed.
    pub fn from_body(mut body: Value) -> Result<Self> {
        let SearchOptions {
            from,
            size,
            track_total_hits,
            track_scores,
            min_score,
            timeout,
        } = SearchOptions::deserialize(&body).map_err(AppError::invalid_json)?;
        let timeout = timeout.map(SearchTimeout::duration).transpose()?;
        let obj = body
            .as_object_mut()
            .ok_or_else(|| AppError::Invalid("search body must be a JSON object".into()))?;
        let search_after = match obj.remove("search_after") {
            None => None,
            Some(Value::Array(values)) => Some(
                values
                    .into_iter()
                    .map(SortValue::from_es)
                    .collect::<Result<_>>()?,
            ),
            Some(_) => return Err(AppError::Invalid("search_after must be an array".into())),
        };
        let aggregations = match obj.remove("aggs").or_else(|| obj.remove("aggregations")) {
            Some(Value::Object(aggs)) => Some(Aggregations::Raw(aggs)),
            None | Some(Value::Null) => None,
            Some(_) => return Err(AppError::Invalid("aggregations must be an object".into())),
        };
        Ok(Self {
            from: from.unwrap_or(0),
            size: size.unwrap_or(DEFAULT_SEARCH_SIZE),
            track_total_hits,
            track_scores: track_scores.unwrap_or_default(),
            min_score,
            query: obj.remove("query").map(Query::raw),
            post_filter: obj.remove("post_filter").map(Query::raw),
            sort: obj
                .get("sort")
                .map(Sort::parse_es)
                .transpose()?
                .unwrap_or_default(),
            collapse: obj
                .remove("collapse")
                .filter(|v| !v.is_null())
                .map(CollapseInput::Raw),
            source_filter: SourceFilter::from_es(obj.get("_source"))?,
            highlight: obj
                .get("highlight")
                .map(HighlightRequest::from_es_value)
                .transpose()?,
            search_after,
            aggregations,
            timeout,
            scroll_ttl: None,
        })
    }

    pub(crate) fn requires_scoring_for_filter(&self) -> bool {
        self.min_score.is_some()
            || self
                .query
                .as_ref()
                .is_some_and(Query::needs_scoring_for_filter)
    }

    pub(crate) fn validate_deadline(&self) -> Result<()> {
        if let Some(timeout) = self.timeout {
            validate_timeout(timeout)?;
        }
        Ok(())
    }
}
