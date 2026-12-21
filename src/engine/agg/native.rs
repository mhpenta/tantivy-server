use std::collections::BTreeMap;

use serde_json::{json, Map, Value};
use tantivy::aggregation::agg_req::Aggregations;
use tantivy::aggregation::agg_result::{
    AggregationResult, BucketEntries, BucketResult, MetricResult,
};
use tantivy::aggregation::intermediate_agg_result::IntermediateAggregationResults;
use tantivy::aggregation::{AggregationCollector, DistributedAggregationCollector};
use tantivy::collector::Count;

use super::{terms, AggContext};
use crate::engine::search::ScoringCollector;
use crate::error::{AppError, Result};

pub(super) fn execute(
    definitions: Map<String, Value>,
    shards: &[AggContext<'_>],
    need_count: bool,
    out: &mut Map<String, Value>,
) -> Result<Option<u64>> {
    let tantivy_aggs: Aggregations = serde_json::from_value(Value::Object(definitions))
        .map_err(|e| AppError::Invalid(format!("invalid aggregation definition: {e}")))?;
    let (result, count) = if let [ctx] = shards {
        let collector = AggregationCollector::from_aggs(tantivy_aggs, Default::default());
        collect(collector, *ctx, need_count)?
    } else {
        let mut merged = IntermediateAggregationResults::default();
        let mut total = 0;
        for ctx in shards {
            let collector = DistributedAggregationCollector::from_aggs(
                tantivy_aggs.clone(),
                Default::default(),
            );
            let (partial, count) = collect(collector, *ctx, need_count)?;
            total += count.unwrap_or_default();
            merged.merge_fruits(partial)?;
        }
        (
            merged.into_final_result(tantivy_aggs, Default::default())?,
            need_count.then_some(total),
        )
    };
    for (name, aggregation) in result.0 {
        out.insert(name, format_tantivy_agg_result(aggregation));
    }
    Ok(count)
}

fn collect<C: tantivy::collector::Collector>(
    collector: C,
    ctx: AggContext<'_>,
    need_count: bool,
) -> Result<(C::Fruit, Option<u64>)> {
    let AggContext {
        searcher,
        query: base_query,
        force_scoring,
        ..
    } = ctx;
    let (result, count) = if need_count {
        let (n, result) = if force_scoring {
            searcher.search(base_query, &ScoringCollector((Count, collector)))
        } else {
            searcher.search(base_query, &(Count, collector))
        }?;
        (result, Some(n as u64))
    } else {
        let result = if force_scoring {
            searcher.search(base_query, &ScoringCollector(collector))
        } else {
            searcher.search(base_query, &collector)
        }?;
        (result, None)
    };
    Ok((result, count))
}

pub(super) fn supports(obj: &Map<String, Value>) -> bool {
    obj.contains_key("terms")
        || obj.contains_key("cardinality")
        || obj.contains_key("range")
        || obj.contains_key("date_histogram")
        || obj.contains_key("histogram")
        || obj.contains_key("min")
        || obj.contains_key("max")
        || obj.contains_key("avg")
        || obj.contains_key("sum")
        || obj.contains_key("stats")
        || obj.contains_key("extended_stats")
        || obj.contains_key("percentiles")
        || obj.contains_key("value_count")
}

pub(super) fn normalize(def: &Value) -> Result<Value> {
    let mut normalized = def.clone();
    normalize_in_place(&mut normalized)?;
    Ok(normalized)
}

fn normalize_in_place(def: &mut Value) -> Result<()> {
    let obj = def
        .as_object_mut()
        .ok_or_else(|| AppError::Invalid("aggregation must be an object".into()))?;

    // For nested date_histogram inside a native agg (e.g. terms -> date_histogram),
    // translate calendar_interval values to fixed_interval.
    if let Some(dh) = obj
        .get_mut("date_histogram")
        .and_then(|v| v.as_object_mut())
    {
        if let Some(cal) = dh.get("calendar_interval").and_then(|v| v.as_str()) {
            let fixed = match cal.trim() {
                "1s" | "second" => Some("1s"),
                "1m" | "minute" => Some("1m"),
                "1h" | "hour" => Some("1h"),
                "1d" | "day" => Some("1d"),
                "1w" | "week" => Some("7d"),
                "1M" | "month" => Some("30d"),
                "1q" | "quarter" => Some("90d"),
                "1y" | "year" => Some("365d"),
                _ => None,
            };
            if let Some(f) = fixed {
                dh.remove("calendar_interval");
                dh.insert("fixed_interval".into(), Value::String(f.to_string()));
            }
        }
    }

    for key in ["aggs", "aggregations"] {
        if let Some(subs) = obj.get_mut(key).and_then(Value::as_object_mut) {
            for sub in subs.values_mut() {
                normalize_in_place(sub)?;
            }
        }
    }
    Ok(())
}

fn format_tantivy_agg_result(res: AggregationResult) -> Value {
    match res {
        AggregationResult::MetricResult(metric) => match metric {
            MetricResult::Count(m) => json!({ "value": m.value.unwrap_or(0.0) as u64 }),
            MetricResult::Average(m) => json!({ "value": m.value }),
            MetricResult::Sum(m) => json!({ "value": m.value }),
            MetricResult::Min(m) => json!({ "value": m.value }),
            MetricResult::Max(m) => json!({ "value": m.value }),
            MetricResult::Stats(s) => json!({
                "count": s.count,
                "min": s.min,
                "max": s.max,
                "avg": s.avg,
                "sum": s.sum
            }),
            MetricResult::ExtendedStats(s) => serde_json::to_value(s).unwrap_or(Value::Null),
            MetricResult::Percentiles(p) => serde_json::to_value(p).unwrap_or(Value::Null),
            MetricResult::Cardinality(c) => json!({ "value": c.value.unwrap_or(0.0) as u64 }),
            MetricResult::TopHits(t) => serde_json::to_value(t).unwrap_or(Value::Null),
        },
        AggregationResult::BucketResult(bucket) => match bucket {
            BucketResult::Terms {
                buckets,
                sum_other_doc_count,
                doc_count_error_upper_bound,
            } => {
                let items: Vec<Value> = buckets
                    .into_iter()
                    .map(|b| {
                        let mut m = Map::new();
                        m.insert("key".into(), key_to_json(b.key));
                        m.insert("doc_count".into(), json!(b.doc_count));
                        for (sub_k, sub_v) in b.sub_aggregation.0 {
                            m.insert(sub_k, format_tantivy_agg_result(sub_v));
                        }
                        Value::Object(m)
                    })
                    .collect();
                terms::response(
                    items,
                    sum_other_doc_count,
                    doc_count_error_upper_bound.unwrap_or(0),
                )
            }
            BucketResult::Range { buckets } => format_range_buckets(buckets),
            BucketResult::Histogram { buckets } => format_range_buckets(buckets),
            BucketResult::Composite { buckets, after_key } => {
                let mut m = Map::new();
                if !after_key.is_empty() {
                    m.insert(
                        "after_key".into(),
                        serde_json::to_value(after_key).unwrap_or(Value::Null),
                    );
                }
                let items: Vec<Value> = buckets
                    .into_iter()
                    .map(|b| serde_json::to_value(b).unwrap_or(Value::Null))
                    .collect();
                m.insert("buckets".into(), Value::Array(items));
                Value::Object(m)
            }
            other => serde_json::to_value(other).unwrap_or(Value::Null),
        },
    }
}

fn format_range_buckets<T: serde::Serialize>(buckets: BucketEntries<T>) -> Value {
    match buckets {
        BucketEntries::Vec(v) => json!({ "buckets": v }),
        BucketEntries::HashMap(m) => {
            let ordered: BTreeMap<_, _> = m.into_iter().collect();
            json!({ "buckets": ordered })
        }
    }
}

fn key_to_json(key: tantivy::aggregation::Key) -> Value {
    match key {
        tantivy::aggregation::Key::Str(s) => Value::String(s),
        tantivy::aggregation::Key::I64(n) => json!(n),
        tantivy::aggregation::Key::U64(n) => json!(n),
        tantivy::aggregation::Key::F64(f) => json!(f),
    }
}
