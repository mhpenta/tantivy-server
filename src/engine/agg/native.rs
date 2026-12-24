use std::collections::BTreeMap;

use serde_json::{json, Map, Value};
use tantivy::aggregation::agg_req::Aggregations;
use tantivy::aggregation::agg_result::{
    AggregationResult, AggregationResults, BucketEntries, BucketResult, MetricResult,
};
use tantivy::aggregation::intermediate_agg_result::IntermediateAggregationResults;
use tantivy::aggregation::{AggregationCollector, DistributedAggregationCollector};
use tantivy::collector::Count;

use super::{dates::CalendarInterval, options::MetricKind, terms, AggContext};
use crate::engine::search::{run_search_with_executor, ScoringCollector};
use crate::error::{AppError, Result};

pub(super) fn build_collector(definitions: Map<String, Value>) -> Result<AggregationCollector> {
    let tantivy_aggs: Aggregations = serde_json::from_value(Value::Object(definitions))
        .map_err(|e| AppError::Invalid(format!("invalid aggregation definition: {e}")))?;
    Ok(AggregationCollector::from_aggs(
        tantivy_aggs,
        Default::default(),
    ))
}

pub(super) fn write_results(result: AggregationResults, out: &mut Map<String, Value>) {
    for (name, aggregation) in result.0 {
        out.insert(name, format_tantivy_agg_result(aggregation));
    }
}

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
    write_results(result, out);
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
        executor,
        ..
    } = ctx;
    let (result, count) = if need_count {
        let (n, result) = if force_scoring {
            run_search_with_executor(
                searcher,
                base_query,
                &ScoringCollector((Count, collector)),
                executor,
            )
        } else {
            run_search_with_executor(searcher, base_query, &(Count, collector), executor)
        }?;
        (result, Some(n as u64))
    } else {
        let result = if force_scoring {
            run_search_with_executor(searcher, base_query, &ScoringCollector(collector), executor)
        } else {
            run_search_with_executor(searcher, base_query, &collector, executor)
        }?;
        (result, None)
    };
    Ok((result, count))
}

pub(super) fn supports(obj: &Map<String, Value>) -> bool {
    obj.contains_key("terms")
        || MetricKind::supported(obj)
        || obj.contains_key("range")
        || obj.contains_key("date_histogram")
        || obj.contains_key("histogram")
        || obj.contains_key("extended_stats")
        || obj.contains_key("percentiles")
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
        if let Some(interval) = dh
            .get("calendar_interval")
            .and_then(Value::as_str)
            .and_then(|raw| raw.parse::<CalendarInterval>().ok())
        {
            dh.remove("calendar_interval");
            dh.insert(
                "fixed_interval".into(),
                Value::String(interval.fixed_interval().into()),
            );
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
