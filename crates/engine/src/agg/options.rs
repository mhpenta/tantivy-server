//! Borrow field and bucket options for the local collectors. Keep the original
//! definition intact for options that Tantivy handles itself.

use std::cmp::Ordering;

use serde::{Deserialize, Deserializer};
use serde_json::{Map, Value};

use crate::aggregation::{
    BucketAggregation, BucketKind, BucketOrder, CalendarInterval, Definition, Definitions, Input,
    MetricKind, NumericMetric, TypedAggregation,
};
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
    pub(super) children: Option<Definitions<'a>>,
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
    pub(super) fn from_definition(def: Definition<'a>) -> Option<Self> {
        match def {
            Input::Typed(TypedAggregation::Metric { field, kind }) => {
                Some(Self::Metric { field, kind: *kind })
            }
            Input::Typed(TypedAggregation::Bucket(bucket)) => match bucket.kind {
                BucketKind::Terms { size } => Some(Self::Terms(TermsOptions {
                    field: &bucket.field,
                    size,
                    min_doc_count: bucket.min_doc_count.unwrap_or(1),
                    order: bucket.order.unwrap_or(BucketOrder::CountDesc),
                    children: bucket.children(),
                    supports_fast_path: true,
                })),
                BucketKind::Calendar { .. } => None,
            },
            Input::Raw(raw) => Self::parse(raw.as_object()?),
        }
    }

    fn parse(obj: &'a Map<String, Value>) -> Option<Self> {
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

pub(super) fn sub_aggs(obj: &Map<String, Value>) -> Option<Definitions<'_>> {
    obj.get("aggs")
        .or_else(|| obj.get("aggregations"))
        .and_then(Value::as_object)
        .filter(|aggs| !aggs.is_empty())
        .map(Definitions::Raw)
}

fn is_custom(obj: &Map<String, Value>) -> bool {
    obj.contains_key("significant_text")
        || obj.contains_key("filters")
        || obj.contains_key("composite")
        || obj.contains_key("filter")
        || obj.contains_key("top_hits")
        || obj.contains_key("date_range")
        || obj
            .get("date_histogram")
            .and_then(Value::as_object)
            .is_some_and(|dh| dh.contains_key("calendar_interval"))
}

pub(super) enum CustomAggregation<'a> {
    Raw(&'a Map<String, Value>),
    Calendar(&'a BucketAggregation, CalendarInterval),
}

impl<'a> Definition<'a> {
    pub(super) fn field(self) -> Option<&'a str> {
        match self {
            Input::Typed(TypedAggregation::Metric { field, .. }) => Some(field),
            Input::Typed(TypedAggregation::Bucket(bucket)) => Some(&bucket.field),
            Input::Raw(raw) => raw
                .as_object()?
                .values()
                .find_map(|opts| opts.get("field")?.as_str()),
        }
    }

    pub(super) fn custom(self) -> Option<CustomAggregation<'a>> {
        match self {
            Input::Typed(TypedAggregation::Metric { .. }) => None,
            Input::Typed(TypedAggregation::Bucket(bucket)) => match bucket.kind {
                BucketKind::Terms { .. } => None,
                BucketKind::Calendar { interval } => {
                    Some(CustomAggregation::Calendar(bucket, interval))
                }
            },
            Input::Raw(raw) => raw
                .as_object()
                .filter(|obj| is_custom(obj))
                .map(CustomAggregation::Raw),
        }
    }

    pub(super) fn children(self) -> Option<Definitions<'a>> {
        match self {
            Input::Typed(TypedAggregation::Metric { .. }) => None,
            Input::Typed(TypedAggregation::Bucket(bucket)) => bucket.children(),
            Input::Raw(raw) => sub_aggs(raw.as_object()?),
        }
    }
}

pub(super) fn needs_custom_execution(subs: Definitions<'_>, schema: &CompiledSchema) -> bool {
    subs.iter().any(|(_, def)| {
        def.custom().is_some()
            || FieldAggregation::from_definition(def).is_some_and(|agg| agg.needs_source(schema))
            || def
                .children()
                .is_some_and(|nested| needs_custom_execution(nested, schema))
    })
}
