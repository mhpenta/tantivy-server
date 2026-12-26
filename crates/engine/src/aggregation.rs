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

use crate::{AppError, Result, SearchResponse};
use serde::Deserialize;
use serde_json::{Map, Value};

pub use crate::agg::{dates::CalendarInterval, BucketOrder};

/// A single aggregation definition. The enclosing request supplies its name.
#[derive(Debug, Clone)]
#[must_use]
pub struct Aggregation(pub(crate) Value);

impl Aggregation {
    fn metric(kind: &str, field: String) -> Self {
        let options = Map::from_iter([("field".into(), field.into())]);
        Self(Value::Object(Map::from_iter([(
            kind.into(),
            Value::Object(options),
        )])))
    }

    /// Smallest numeric value, or null for no values.
    pub fn min(field: impl Into<String>) -> Self {
        Self::metric("min", field.into())
    }

    /// Largest numeric value, or null for no values.
    pub fn max(field: impl Into<String>) -> Self {
        Self::metric("max", field.into())
    }

    /// Arithmetic mean of numeric values.
    pub fn avg(field: impl Into<String>) -> Self {
        Self::metric("avg", field.into())
    }

    /// Sum of numeric values.
    pub fn sum(field: impl Into<String>) -> Self {
        Self::metric("sum", field.into())
    }

    /// Collect count, sum, minimum, maximum and mean in one [`Stats`] result.
    pub fn stats(field: impl Into<String>) -> Self {
        Self::metric("stats", field.into())
    }

    /// Count field values, including repetitions. Decode with `Metric<u64>`.
    pub fn value_count(field: impl Into<String>) -> Self {
        Self::metric("value_count", field.into())
    }

    /// Estimate the number of distinct values. Decode with `Metric<u64>`.
    pub fn cardinality(field: impl Into<String>) -> Self {
        Self::metric("cardinality", field.into())
    }

    /// Return up to `size` distinct terms, ordered by descending document count by default.
    pub fn terms(field: impl Into<String>, size: usize) -> BucketAggregation {
        BucketAggregation::new("terms", field.into()).option("size", size)
    }

    /// Group dates by calendar boundaries, ordered by ascending start time.
    pub fn date_histogram(
        field: impl Into<String>,
        interval: CalendarInterval,
    ) -> BucketAggregation {
        BucketAggregation::new("date_histogram", field.into())
            .option("calendar_interval", interval.as_str())
    }

    /// Use a raw definition for other aggregation kinds, including nested ones.
    pub fn raw(definition: Value) -> Self {
        Self(definition)
    }
}

/// A terms or calendar bucket definition with optional nested aggregations.
#[derive(Debug, Clone)]
#[must_use]
pub struct BucketAggregation {
    kind: &'static str,
    options: Map<String, Value>,
    children: Map<String, Value>,
}

impl BucketAggregation {
    fn new(kind: &'static str, field: String) -> Self {
        Self {
            kind,
            options: Map::from_iter([("field".into(), field.into())]),
            children: Map::new(),
        }
    }

    fn option(mut self, key: &str, value: impl Into<Value>) -> Self {
        self.options.insert(key.into(), value.into());
        self
    }

    /// Exclude buckets with fewer than this many matching documents.
    pub fn with_min_doc_count(self, minimum: u64) -> Self {
        self.option("min_doc_count", minimum)
    }

    /// Choose which buckets come first.
    pub fn with_order(self, order: BucketOrder) -> Self {
        let (key, direction) = match order {
            BucketOrder::CountAsc => ("_count", "asc"),
            BucketOrder::CountDesc => ("_count", "desc"),
            BucketOrder::KeyAsc => ("_key", "asc"),
            BucketOrder::KeyDesc => ("_key", "desc"),
        };
        self.option(
            "order",
            Value::Object(Map::from_iter([(key.into(), direction.into())])),
        )
    }

    /// Add or replace a named aggregation computed within each bucket.
    pub fn with_aggregation(
        mut self,
        name: impl Into<String>,
        child: impl Into<Aggregation>,
    ) -> Self {
        self.children.insert(name.into(), child.into().0);
        self
    }
}

impl From<BucketAggregation> for Aggregation {
    fn from(bucket: BucketAggregation) -> Self {
        let mut definition = Map::new();
        definition.insert(bucket.kind.into(), Value::Object(bucket.options));
        if !bucket.children.is_empty() {
            definition.insert("aggs".into(), Value::Object(bucket.children));
        }
        Self(Value::Object(definition))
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

impl SearchResponse {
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
