//! Typed aggregation requests and result decoding.
//!
//! Use [`SearchRequest::with_aggregation`](crate::SearchRequest::with_aggregation)
//! repeatedly to combine metrics and buckets. The same collectors execute raw
//! and typed definitions. Decode only the named result you need.
//!
//! ```
//! use serde::Deserialize;
//! use tantivy_server_engine::{Aggregation, Result, SearchRequest, SearchResponse};
//! use tantivy_server_engine::aggregation::{BucketOrder, Buckets, Metric};
//!
//! let request = SearchRequest::default().with_size(0).with_aggregation(
//!     "by_category",
//!     Aggregation::terms("category", 10)
//!         .with_order(BucketOrder::KeyAsc)
//!         .with_aggregation("mean", Aggregation::avg("price")),
//! );
//!
//! #[derive(Deserialize)]
//! struct Prices {
//!     mean: Metric,
//! }
//!
//! fn report(response: &SearchResponse) -> Result<()> {
//!     if let Some(groups) = response.aggregation::<Buckets<&str, Prices>>("by_category")? {
//!         for group in groups.buckets {
//!             println!("{} {:?}", group.key, group.aggregations.mean.value);
//!         }
//!     }
//!     Ok(())
//! }
//! ```

mod input;
use input::Named;
pub(crate) use input::{Aggregations, Definition, Definitions, Input};

use crate::{AppError, Result, SearchResponse};
use serde::Deserialize;
use serde_json::{Map, Value};

/// Ordering for term and date buckets. Tied counts use ascending key order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BucketOrder {
    /// Most documents first.
    CountDesc,
    /// Fewest documents first.
    CountAsc,
    /// Increasing key order.
    KeyAsc,
    /// Decreasing key order.
    KeyDesc,
}

/// Calendar unit used to group timestamps in a date histogram.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CalendarInterval {
    /// One calendar second.
    Second,
    /// One calendar minute.
    Minute,
    /// One calendar hour.
    Hour,
    /// One calendar day.
    Day,
    /// One calendar week.
    Week,
    /// One calendar month.
    Month,
    /// One calendar quarter.
    Quarter,
    /// One calendar year.
    Year,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum NumericMetric {
    Min,
    Max,
    Avg,
    Sum,
    Stats,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum MetricKind {
    Cardinality,
    ValueCount,
    Numeric(NumericMetric),
}

#[derive(Debug, Clone)]
pub(crate) enum TypedAggregation {
    Metric { field: String, kind: MetricKind },
    Bucket(BucketAggregation),
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum BucketKind {
    Terms { size: usize },
    Calendar { interval: CalendarInterval },
}

/// A single aggregation definition. The enclosing request supplies its name.
#[derive(Debug, Clone)]
#[must_use]
pub struct Aggregation(pub(crate) Input<TypedAggregation, Value>);

impl Aggregation {
    fn metric(kind: MetricKind, field: String) -> Self {
        Self(Input::Typed(TypedAggregation::Metric { field, kind }))
    }

    /// Smallest numeric value, or null for no values.
    pub fn min(field: impl Into<String>) -> Self {
        Self::metric(MetricKind::Numeric(NumericMetric::Min), field.into())
    }

    /// Largest numeric value, or null for no values.
    pub fn max(field: impl Into<String>) -> Self {
        Self::metric(MetricKind::Numeric(NumericMetric::Max), field.into())
    }

    /// Arithmetic mean of numeric values.
    pub fn avg(field: impl Into<String>) -> Self {
        Self::metric(MetricKind::Numeric(NumericMetric::Avg), field.into())
    }

    /// Sum of numeric values.
    pub fn sum(field: impl Into<String>) -> Self {
        Self::metric(MetricKind::Numeric(NumericMetric::Sum), field.into())
    }

    /// Collect count, sum, minimum, maximum and mean in one [`Stats`] result.
    pub fn stats(field: impl Into<String>) -> Self {
        Self::metric(MetricKind::Numeric(NumericMetric::Stats), field.into())
    }

    /// Count field values, including repetitions. Decode with `Metric<u64>`.
    pub fn value_count(field: impl Into<String>) -> Self {
        Self::metric(MetricKind::ValueCount, field.into())
    }

    /// Estimate the number of distinct values. Decode with `Metric<u64>`.
    pub fn cardinality(field: impl Into<String>) -> Self {
        Self::metric(MetricKind::Cardinality, field.into())
    }

    /// Return up to `size` distinct terms, ordered by descending document count by default.
    pub fn terms(field: impl Into<String>, size: usize) -> BucketAggregation {
        BucketAggregation::new(BucketKind::Terms { size }, field.into())
    }

    /// Group dates by calendar boundaries, ordered by ascending start time.
    pub fn date_histogram(
        field: impl Into<String>,
        interval: CalendarInterval,
    ) -> BucketAggregation {
        BucketAggregation::new(BucketKind::Calendar { interval }, field.into())
    }

    /// Use a raw definition for other aggregation kinds, including nested ones.
    pub fn raw(definition: Value) -> Self {
        Self(Input::Raw(definition))
    }
}

/// A terms or calendar bucket definition with optional nested aggregations.
#[derive(Debug, Clone)]
#[must_use]
pub struct BucketAggregation {
    pub(crate) kind: BucketKind,
    pub(crate) field: String,
    pub(crate) min_doc_count: Option<u64>,
    pub(crate) order: Option<BucketOrder>,
    children: Named,
}

impl BucketAggregation {
    fn new(kind: BucketKind, field: String) -> Self {
        Self {
            kind,
            field,
            min_doc_count: None,
            order: None,
            children: Named::new(),
        }
    }

    pub(crate) fn children(&self) -> Option<Definitions<'_>> {
        (!self.children.is_empty()).then_some(Definitions::Typed(&self.children))
    }

    /// Exclude buckets with fewer than this many matching documents.
    pub fn with_min_doc_count(mut self, minimum: u64) -> Self {
        self.min_doc_count = Some(minimum);
        self
    }

    /// Choose which buckets come first.
    pub fn with_order(mut self, order: BucketOrder) -> Self {
        self.order = Some(order);
        self
    }

    /// Add or replace a named aggregation computed within each bucket.
    pub fn with_aggregation(
        mut self,
        name: impl Into<String>,
        child: impl Into<Aggregation>,
    ) -> Self {
        self.children.insert(name.into(), child.into());
        self
    }
}

impl From<BucketAggregation> for Aggregation {
    fn from(bucket: BucketAggregation) -> Self {
        Self(Input::Typed(TypedAggregation::Bucket(bucket)))
    }
}

/// A single numeric result. Use `Metric<u64>` to retain exact integer counts.
#[derive(Debug, Deserialize, PartialEq)]
pub struct Metric<T = f64> {
    /// A null metric (for example the minimum of an empty set) becomes `None`.
    #[serde(
        deserialize_with = "Option::deserialize",
        bound(deserialize = "T: Deserialize<'de>")
    )]
    pub value: Option<T>,
}

/// Combined numeric statistics. Empty sets have no minimum, maximum or mean.
#[derive(Debug, Deserialize, PartialEq)]
pub struct Stats {
    /// Number of values contributing to the statistics.
    pub count: u64,
    /// Sum of all values.
    pub sum: f64,
    /// Minimum observed value.
    pub min: Option<f64>,
    /// Maximum observed value.
    pub max: Option<f64>,
    /// Arithmetic mean.
    pub avg: Option<f64>,
}

/// Ordered buckets. Use a borrowed `&str` key for keywords or `i64` for epoch milliseconds.
/// Supply a deserializable struct as `A` to decode nested results by name.
#[derive(Debug, Deserialize, PartialEq)]
pub struct Buckets<K, A = Map<String, Value>> {
    /// Buckets in the requested order.
    pub buckets: Vec<Bucket<K, A>>,
    /// Combined count of omitted terms, when reported by a terms collector.
    pub sum_other_doc_count: Option<u64>,
    /// Upper bound on the per-term count error, when available.
    pub doc_count_error_upper_bound: Option<u64>,
}

/// One term or calendar interval and its child results.
#[derive(Debug, Deserialize, PartialEq)]
pub struct Bucket<K, A = Map<String, Value>> {
    /// Term value or start of the interval.
    pub key: K,
    /// Formatted label if the collector supplied one.
    pub key_as_string: Option<String>,
    /// Number of matching documents in this bucket.
    pub doc_count: u64,
    /// Results nested under this bucket, decoded using the requested type.
    #[serde(flatten)]
    pub aggregations: A,
}

impl<D> SearchResponse<D> {
    /// Decode one named result directly from the response. Missing names yield `None`.
    /// Use [`Metric`], [`Stats`], [`Buckets`] or your own deserializable type.
    ///
    /// # Errors
    ///
    /// Returns [`AppError::AggregationResult`] if the result exists but has the wrong shape.
    pub fn aggregation<'a, T: Deserialize<'a>>(&'a self, name: &str) -> Result<Option<T>> {
        self.aggregations
            .as_ref()
            .and_then(|values| values.get(name))
            .map(T::deserialize)
            .transpose()
            .map_err(|source| AppError::AggregationResult {
                name: name.to_owned(),
                source,
            })
    }
}
