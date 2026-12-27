use std::collections::BTreeMap;

use serde_json::{json, Map, Value};
use tantivy::aggregation::agg_req::{Aggregation, AggregationVariants as Variant, Aggregations};
use tantivy::aggregation::agg_result::{
    AggregationResult, AggregationResults, BucketEntries, BucketResult, MetricResult,
};
use tantivy::aggregation::bucket::{
    CustomOrder, DateHistogramAggregationReq, Order, OrderTarget, TermsAggregation,
};
use tantivy::aggregation::intermediate_agg_result::IntermediateAggregationResults;
use tantivy::aggregation::metric::{
    AverageAggregation, CardinalityAggregationReq, CountAggregation, MaxAggregation,
    MinAggregation, StatsAggregation, SumAggregation,
};
use tantivy::aggregation::{AggregationCollector, DistributedAggregationCollector};
use tantivy::collector::Count;

use super::{terms, AggContext};
use crate::aggregation::{
    BucketKind, BucketOrder, CalendarInterval, Definition, Input, MetricKind, NumericMetric,
    TypedAggregation,
};
use crate::error::{AppError, Result};
use crate::search::{run_search_with_executor, ScoringCollector};

pub(super) fn build_collector(definitions: Aggregations) -> AggregationCollector {
    AggregationCollector::from_aggs(definitions, Default::default())
}

pub(super) fn write_results(
    result: AggregationResults,
    out: &mut Map<String, Value>,
) -> Result<()> {
    for (name, aggregation) in result.0 {
        out.insert(name, format_tantivy_agg_result(aggregation)?);
    }
    Ok(())
}

pub(super) fn execute(
    tantivy_aggs: Aggregations,
    shards: &[AggContext<'_>],
    need_count: bool,
    out: &mut Map<String, Value>,
) -> Result<Option<u64>> {
    let (result, count) = if let [ctx] = shards {
        let collector = build_collector(tantivy_aggs);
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
    write_results(result, out)?;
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

// Only raw clauses go through Tantivy's JSON decoder. The typed path keeps
// the distinction between an omitted option and an explicit value.
pub(super) fn definition(def: Definition<'_>) -> Result<Aggregation> {
    match def {
        Input::Raw(value) => {
            let mut normalized = value.clone();
            normalize_in_place(&mut normalized)?;
            serde_json::from_value(normalized)
                .map_err(|e| AppError::Invalid(format!("invalid aggregation definition: {e}")))
        }
        Input::Typed(TypedAggregation::Metric { field, kind }) => Ok(Aggregation {
            agg: metric(*kind, field.clone()),
            sub_aggregation: Aggregations::default(),
        }),
        Input::Typed(TypedAggregation::Bucket(bucket)) => {
            let field = bucket.field.clone();
            let min_doc_count = bucket.min_doc_count;
            let agg = match bucket.kind {
                BucketKind::Terms { size } => Variant::Terms(TermsAggregation {
                    field,
                    size: Some(u32::try_from(size).map_err(|_| {
                        AppError::Invalid("terms size exceeds the native collector limit".into())
                    })?),
                    min_doc_count,
                    order: bucket.order.map(order),
                    ..Default::default()
                }),
                // A calendar bucket nested in a native collector uses the
                // same fixed interval as a normalized JSON request.
                BucketKind::Calendar { interval } => {
                    Variant::DateHistogram(DateHistogramAggregationReq {
                        field,
                        fixed_interval: Some(interval.fixed_interval().into()),
                        min_doc_count,
                        ..Default::default()
                    })
                }
            };
            let mut sub_aggregation = Aggregations::default();
            if let Some(children) = bucket.children() {
                for (name, child) in children.iter() {
                    sub_aggregation.insert(name.to_owned(), definition(child)?);
                }
            }
            Ok(Aggregation {
                agg,
                sub_aggregation,
            })
        }
    }
}

fn metric(kind: MetricKind, field: String) -> Variant {
    match kind {
        MetricKind::Cardinality => {
            Variant::Cardinality(CardinalityAggregationReq::from_field_name(field))
        }
        MetricKind::ValueCount => Variant::Count(CountAggregation::from_field_name(field)),
        MetricKind::Numeric(numeric) => match numeric {
            NumericMetric::Min => Variant::Min(MinAggregation::from_field_name(field)),
            NumericMetric::Max => Variant::Max(MaxAggregation::from_field_name(field)),
            NumericMetric::Avg => Variant::Average(AverageAggregation::from_field_name(field)),
            NumericMetric::Sum => Variant::Sum(SumAggregation::from_field_name(field)),
            NumericMetric::Stats => Variant::Stats(StatsAggregation::from_field_name(field)),
        },
    }
}

fn order(value: BucketOrder) -> CustomOrder {
    let (target, order) = match value {
        BucketOrder::KeyAsc => (OrderTarget::Key, Order::Asc),
        BucketOrder::KeyDesc => (OrderTarget::Key, Order::Desc),
        BucketOrder::CountAsc => (OrderTarget::Count, Order::Asc),
        BucketOrder::CountDesc => (OrderTarget::Count, Order::Desc),
    };
    CustomOrder { target, order }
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

fn to_json(value: impl serde::Serialize) -> Result<Value> {
    serde_json::to_value(value).map_err(AppError::SerializeJson)
}

fn format_tantivy_agg_result(res: AggregationResult) -> Result<Value> {
    Ok(match res {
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
            MetricResult::ExtendedStats(s) => to_json(s)?,
            MetricResult::Percentiles(p) => to_json(p)?,
            MetricResult::Cardinality(c) => json!({ "value": c.value.unwrap_or(0.0) as u64 }),
            MetricResult::TopHits(t) => to_json(t)?,
        },
        AggregationResult::BucketResult(bucket) => match bucket {
            BucketResult::Terms {
                buckets,
                sum_other_doc_count,
                doc_count_error_upper_bound,
            } => {
                let mut items = Vec::with_capacity(buckets.len());
                for bucket in buckets {
                    let mut item = Map::new();
                    item.insert("key".into(), key_to_json(bucket.key));
                    item.insert("doc_count".into(), bucket.doc_count.into());
                    write_results(bucket.sub_aggregation, &mut item)?;
                    items.push(Value::Object(item));
                }
                terms::response(
                    items,
                    sum_other_doc_count,
                    doc_count_error_upper_bound.unwrap_or(0),
                )
            }
            BucketResult::Range { buckets } => format_range_buckets(buckets)?,
            BucketResult::Histogram { buckets } => format_range_buckets(buckets)?,
            BucketResult::Composite { buckets, after_key } => {
                let mut m = Map::new();
                if !after_key.is_empty() {
                    m.insert("after_key".into(), to_json(after_key)?);
                }
                m.insert("buckets".into(), to_json(buckets)?);
                Value::Object(m)
            }
            other => to_json(other)?,
        },
    })
}

fn format_range_buckets<T: serde::Serialize>(buckets: BucketEntries<T>) -> Result<Value> {
    let buckets = match buckets {
        BucketEntries::Vec(v) => to_json(v)?,
        BucketEntries::HashMap(m) => to_json(BTreeMap::from_iter(m))?,
    };
    Ok(Value::from_iter([("buckets", buckets)]))
}

fn key_to_json(key: tantivy::aggregation::Key) -> Value {
    match key {
        tantivy::aggregation::Key::Str(s) => Value::String(s),
        tantivy::aggregation::Key::I64(n) => json!(n),
        tantivy::aggregation::Key::U64(n) => json!(n),
        tantivy::aggregation::Key::F64(f) => json!(f),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_bucket_serialization_errors_reach_the_caller() {
        // JSON object keys cannot be arrays.
        let bucket = BTreeMap::from([([1, 2], 3)]);
        let result = format_range_buckets(BucketEntries::Vec(vec![bucket]));
        assert!(matches!(result, Err(AppError::SerializeJson(_))));
    }
}
