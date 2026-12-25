use super::{
    highlight::HighlightRequest, schema::parse_es_duration, scroll::ScrollManager,
    search::SourceFilter,
};
use crate::error::{AppError, Result};
use serde::{Deserialize, Deserializer};
use serde_json::{Map, Value};
use std::time::Duration;

// These optional scalar settings have historically ignored values of the
// wrong type. Only use this with an already parsed JSON value.
pub(super) fn or_default<'de, D, T>(deserializer: D) -> std::result::Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Ok(T::deserialize(deserializer).unwrap_or_default())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
pub enum TrackTotalHits {
    Enabled(bool),
    Threshold(u64),
}

impl TrackTotalHits {
    pub(super) fn enabled(self) -> bool {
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
#[derive(Debug)]
pub struct SearchRequest {
    pub query: Option<Value>,
    /// Restricts hits and their total without narrowing the aggregation input.
    pub post_filter: Option<Value>,
    pub from: usize,
    pub size: usize,
    pub track_total_hits: TrackTotalHits,
    /// If provided, the timeout must be positive.
    pub timeout: Option<Duration>,
    pub scroll_ttl: Option<Duration>,
    pub track_scores: bool,
    pub min_score: Option<f64>,
    pub sort: Option<Value>,
    pub search_after: Option<Vec<Value>>,
    pub source_filter: SourceFilter,
    pub highlight: Option<HighlightRequest>,
    pub collapse: Option<Value>,
    pub aggregations: Option<Map<String, Value>>,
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
            sort: None,
            search_after: None,
            source_filter: SourceFilter::All,
            highlight: None,
            collapse: None,
            aggregations: None,
        }
    }
}

impl SearchRequest {
    /// Decode the envelope once. Move the schema-dependent DSL clauses to the
    /// planner without copying them or translating via a response format.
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
            Some(Value::Array(values)) => Some(values),
            Some(_) => return Err(AppError::Invalid("search_after must be an array".into())),
        };
        let aggregations = match obj.remove("aggs").or_else(|| obj.remove("aggregations")) {
            Some(Value::Object(aggs)) => Some(aggs),
            None | Some(Value::Null) => None,
            Some(_) => return Err(AppError::Invalid("aggregations must be an object".into())),
        };
        Ok(Self {
            from: from.unwrap_or(0),
            size: size.unwrap_or(DEFAULT_SEARCH_SIZE),
            track_total_hits,
            track_scores: track_scores.unwrap_or_default(),
            min_score,
            query: obj.remove("query"),
            post_filter: obj.remove("post_filter"),
            sort: obj.remove("sort"),
            collapse: obj.remove("collapse").filter(|v| !v.is_null()),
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

    pub(super) fn requires_scoring_for_filter(&self) -> bool {
        self.min_score.is_some()
            || super::index::query_needs_scoring_for_filter(self.query.as_ref())
    }

    pub(super) fn validate(&self) -> Result<()> {
        if let Some(timeout) = self.timeout {
            validate_timeout(timeout)?;
        }
        if let Some(aggs) = &self.aggregations {
            super::agg::validate_screens(aggs)?;
        }
        if self.from.saturating_add(self.size) > 10_000 {
            return Err(AppError::Invalid(
                "from + size must not exceed 10000".into(),
            ));
        }
        if self.min_score.is_some_and(|ms| !ms.is_finite() || ms < 0.0) {
            return Err(AppError::Invalid(
                "min_score must be a finite nonnegative number".into(),
            ));
        }
        if let Some(ttl) = self.scroll_ttl {
            ScrollManager::validate_ttl(ttl)?;
            if self.from > 0 {
                return Err(AppError::Invalid(
                    "scroll cannot be combined with from > 0".into(),
                ));
            }
            if self.search_after.is_some() {
                return Err(AppError::Invalid(
                    "scroll cannot be combined with search_after".into(),
                ));
            }
            if self.collapse.is_some() {
                return Err(AppError::Invalid(
                    "scroll cannot be combined with collapse".into(),
                ));
            }
            if self.aggregations.as_ref().is_some_and(|a| !a.is_empty()) {
                return Err(AppError::Invalid(
                    "scroll cannot be combined with aggregations".into(),
                ));
            }
        }
        Ok(())
    }
}
