//! Borrow field and bucket options for the local collectors. Keep the original
//! definition intact for options that Tantivy handles itself.

use std::cmp::Ordering;

use serde::{Deserialize, Deserializer};
use serde_json::{Map, Value};

use super::sub_aggs;

use crate::schema::CompiledSchema;

// These optional scalar settings have historically ignored values of the
// wrong type. Only use this with an already parsed JSON value.
pub(super) fn or_default<'de, D, T>(deserializer: D) -> std::result::Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Ok(T::deserialize(deserializer).unwrap_or_default())
}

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

impl BucketOrder {
    fn first(raw: Option<&Value>) -> Option<(&str, Option<&str>)> {
        let (key, direction) = raw?.as_object()?.iter().next()?;
        Some((key, direction.as_str()))
    }

    pub(super) fn for_terms(raw: Option<&Value>) -> Self {
        match Self::first(raw) {
            Some(("_key", Some(dir))) if dir.eq_ignore_ascii_case("desc") => Self::KeyDesc,
            Some(("_key", _)) => Self::KeyAsc,
            Some((_, Some(dir))) if !dir.eq_ignore_ascii_case("desc") => Self::CountAsc,
            _ => Self::CountDesc,
        }
    }

    pub(super) fn for_histogram(raw: Option<&Value>) -> Self {
        match Self::first(raw) {
            Some(("_count", Some(dir))) if dir.eq_ignore_ascii_case("desc") => Self::CountDesc,
            Some(("_count", _)) => Self::CountAsc,
            Some(("_key", Some(dir))) if dir.eq_ignore_ascii_case("desc") => Self::KeyDesc,
            _ => Self::KeyAsc,
        }
    }

    pub(super) fn compare(self, count: Ordering, key: impl FnOnce() -> Ordering) -> Ordering {
        match self {
            Self::CountDesc => count.reverse().then_with(key),
            Self::CountAsc => count.then_with(key),
            Self::KeyAsc => key(),
            Self::KeyDesc => key().reverse(),
        }
    }
}

#[derive(Deserialize)]
struct TermsInput<'a> {
    field: &'a str,
    #[serde(default, deserialize_with = "or_default")]
    size: Option<usize>,
    #[serde(default, deserialize_with = "or_default")]
    min_doc_count: Option<u64>,
}

#[derive(Clone, Copy)]
pub(super) struct TermsOptions<'a> {
    pub(super) field: &'a str,
    pub(super) size: usize,
    pub(super) min_doc_count: u64,
    pub(super) order: BucketOrder,
    pub(super) children: Option<&'a Map<String, Value>>,
    pub(super) supports_fast_path: bool,
}

impl<'a> TermsOptions<'a> {
    fn parse(obj: &'a Map<String, Value>) -> Option<Self> {
        let raw = obj.get("terms")?.as_object()?;
        let input = TermsInput::deserialize(raw).ok()?;
        let order = raw.get("order");
        // Custom ordering and extra options on fast fields must reach Tantivy.
        // Stored fields historically accept these with the local defaults.
        let supports_fast_path = raw
            .keys()
            .all(|key| matches!(key.as_str(), "field" | "size" | "min_doc_count" | "order"))
            && order.and_then(Value::as_object).is_none_or(|spec| {
                spec.len() == 1 && (spec.contains_key("_count") || spec.contains_key("_key"))
            });
        Some(Self {
            field: input.field,
            size: input.size.unwrap_or(10),
            min_doc_count: input.min_doc_count.unwrap_or(1),
            order: BucketOrder::for_terms(order),
            children: sub_aggs(obj),
            supports_fast_path,
        })
    }
}

#[derive(Clone, Copy)]
pub(super) enum NumericMetric {
    Min,
    Max,
    Avg,
    Sum,
    Stats,
}

#[derive(Clone, Copy)]
pub(super) enum MetricKind {
    Cardinality,
    ValueCount,
    Numeric(NumericMetric),
}

impl MetricKind {
    // Preserve the lookup order for definitions with more than one metric.
    const METRICS: [(&'static str, Self); 7] = [
        ("cardinality", Self::Cardinality),
        ("value_count", Self::ValueCount),
        ("min", Self::Numeric(NumericMetric::Min)),
        ("max", Self::Numeric(NumericMetric::Max)),
        ("avg", Self::Numeric(NumericMetric::Avg)),
        ("sum", Self::Numeric(NumericMetric::Sum)),
        ("stats", Self::Numeric(NumericMetric::Stats)),
    ];

    pub(super) fn supported(obj: &Map<String, Value>) -> bool {
        Self::METRICS
            .iter()
            .any(|(name, _)| obj.contains_key(*name))
    }
}

#[derive(Clone, Copy)]
pub(super) enum FieldAggregation<'a> {
    Terms(TermsOptions<'a>),
    Metric { field: &'a str, kind: MetricKind },
}

impl<'a> FieldAggregation<'a> {
    pub(super) fn parse(obj: &'a Map<String, Value>) -> Option<Self> {
        if let Some(terms) = TermsOptions::parse(obj) {
            return Some(Self::Terms(terms));
        }
        MetricKind::METRICS.into_iter().find_map(|(name, kind)| {
            let field = obj.get(name)?.get("field")?.as_str()?;
            Some(Self::Metric { field, kind })
        })
    }

    pub(super) fn needs_source(&self, schema: &CompiledSchema) -> bool {
        schema
            .field_handle(self.field())
            .is_none_or(|field| !schema.tantivy_schema.get_field_entry(field).is_fast())
    }

    pub(super) fn field(&self) -> &'a str {
        match self {
            Self::Terms(terms) => terms.field,
            Self::Metric { field, .. } => field,
        }
    }
}
