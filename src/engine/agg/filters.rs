//! Named, possibly overlapping research screens. Each filter is evaluated
//! against the same parent query and pinned readers as a single filter bucket.
use super::{filter_bucket, sub_aggs, AggContext, PartialAggregation};
use crate::error::{AppError, Result};
use serde_json::{json, Map, Value};

const MAX_FILTERS: usize = 64;

pub(super) fn execute(
    obj: &Map<String, Value>,
    shards: &[AggContext<'_>],
) -> Result<PartialAggregation<Value>> {
    let raw = obj["filters"]
        .as_object()
        .ok_or_else(|| AppError::Invalid("filters aggregation requires an object".into()))?;
    for k in raw.keys() {
        if !matches!(
            k.as_str(),
            "filters" | "other_bucket" | "other_bucket_key" | "keyed"
        ) {
            return Err(AppError::Invalid(format!(
                "unsupported filters option '{k}'"
            )));
        }
    }
    let named = raw
        .get("filters")
        .and_then(Value::as_object)
        .ok_or_else(|| {
            AppError::Invalid("filters.filters requires a keyed object of queries".into())
        })?;
    if !(1..=MAX_FILTERS).contains(&named.len()) {
        return Err(AppError::Invalid(format!(
            "filters requires 1-{MAX_FILTERS} named queries"
        )));
    }
    let boolean = |key: &str, default: bool| match raw.get(key) {
        None => Ok(default),
        Some(v) => v
            .as_bool()
            .ok_or_else(|| AppError::Invalid(format!("filters.{key} must be boolean"))),
    };
    let keyed = boolean("keyed", true)?;
    let other = boolean("other_bucket", raw.contains_key("other_bucket_key"))?;
    let other_key = match raw.get("other_bucket_key") {
        None => "_other_",
        Some(v) => v.as_str().filter(|s| !s.is_empty()).ok_or_else(|| {
            AppError::Invalid("filters.other_bucket_key must be a nonempty string".into())
        })?,
    };
    if other && named.contains_key(other_key) {
        return Err(AppError::Invalid(
            "other_bucket_key conflicts with a named filter".into(),
        ));
    }
    let subs = sub_aggs(obj);
    if subs.is_some_and(|s| s.contains_key("doc_count") || (!keyed && s.contains_key("key"))) {
        return Err(AppError::Invalid(
            "filter sub-aggregation name conflicts with a bucket field".into(),
        ));
    }
    let mut buckets = Map::new();
    // Elasticsearch emits named filters alphabetically, then the remainder.
    let mut ordered = named.iter().collect::<Vec<_>>();
    ordered.sort_unstable_by_key(|(name, _)| *name);
    for (key, q) in ordered {
        if key.is_empty() || q.as_object().is_none_or(Map::is_empty) {
            return Err(AppError::Invalid(
                "each filter requires a name and a nonempty query object".into(),
            ));
        }
        buckets.insert(
            key.clone(),
            Value::Object(filter_bucket(q, subs, shards, true)?),
        );
    }
    if other {
        let excluded = json!({"bool":{"must_not":named.values().collect::<Vec<_>>()}});
        buckets.insert(
            other_key.into(),
            Value::Object(filter_bucket(&excluded, subs, shards, true)?),
        );
    }
    let buckets = if keyed {
        Value::Object(buckets)
    } else {
        Value::Array(
            buckets
                .into_iter()
                .map(|(name, mut bucket)| {
                    bucket["key"] = Value::String(name);
                    bucket
                })
                .collect(),
        )
    };
    // Summing overlapping counts would inflate the parent's hit count.
    Ok(PartialAggregation {
        value: Value::from_iter([("buckets", buckets)]),
        total: None,
    })
}
