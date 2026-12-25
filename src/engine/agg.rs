//! Route each aggregation to its collector and scope nested queries to their parent buckets.

mod composite;
pub(super) mod dates;
mod fast_batch;
mod filters;
mod native;
mod options;
mod significant;
mod stored;
mod terms;
mod top_hits;

use std::sync::Arc;

use serde_json::{json, Map, Value};
use tantivy::collector::Count;
use tantivy::query::{BooleanQuery, Occur, Query};
use tantivy::{Executor, Index, Searcher};

use self::options::FieldAggregation;
use crate::engine::fast_field_cache::FastFieldCache;
use crate::engine::query::{compile_query, CompiledQuery};
use crate::engine::schema::CompiledSchema;
use crate::engine::search::{
    execute_single_index_hits, execute_single_index_hits_with_collector, run_search_with_executor,
    HitResult, ScoringCollector, SearchContext,
};
use crate::error::{AppError, Result};

#[derive(Clone, Copy)]
pub(super) struct AggContext<'a> {
    pub(super) query: &'a dyn Query,
    pub(super) searcher: &'a Searcher,
    pub(super) schema: &'a CompiledSchema,
    pub(super) index: &'a Index,
    pub(super) index_name: &'a str,
    pub(super) compiled: Option<&'a CompiledQuery>,
    pub(super) force_scoring: bool,
    pub(super) fast_field_cache: Option<&'a Arc<FastFieldCache>>,
    pub(super) executor: Option<&'a Executor>,
}

impl AggContext<'_> {
    fn now_ms(&self) -> i64 {
        self.compiled
            .map_or_else(|| chrono::Utc::now().timestamp_millis(), |q| q.now_ms)
    }
}

// Some aggregation passes can supply the parent count at no extra cost.
// A missing count is distinct from a query that matched zero documents.
struct PartialAggregation<T> {
    value: T,
    total: Option<u64>,
}

pub(super) struct CountedAggregations {
    pub(super) values: Map<String, Value>,
    pub(super) total: u64,
}

/// Reduce all matching shards before formatting the response.
pub(super) fn execute_aggregations(
    aggs_raw: &Map<String, Value>,
    shards: &[AggContext<'_>],
) -> Result<Map<String, Value>> {
    Ok(execute_aggregations_inner(aggs_raw, shards, false)?.value)
}

/// Execute aggregations AND return the total document count for `base_query` in a single
/// search pass whenever possible (used when `size == 0` and `track_total_hits == true`).
pub(super) fn execute_aggregations_with_count(
    aggs_raw: &Map<String, Value>,
    shards: &[AggContext<'_>],
    track_total_hits: bool,
) -> Result<CountedAggregations> {
    let partial = execute_aggregations_inner(aggs_raw, shards, track_total_hits)?;
    let total = match (track_total_hits, partial.total) {
        (false, _) => 0,
        (true, Some(count)) => count,
        (true, None) => count_shards(shards)?,
    };
    Ok(CountedAggregations {
        values: partial.value,
        total,
    })
}

struct ClassifiedAggs<'a> {
    fast_batch: Vec<(&'a str, fast_batch::FastAggSpec<'a>)>,
    stored_fallback: Vec<(&'a str, FieldAggregation<'a>)>,
    native_json: Map<String, Value>,
    custom: Vec<(&'a String, &'a Map<String, Value>)>,
}

fn classify_aggregations<'a>(
    aggs_raw: &'a Map<String, Value>,
    shards: &[AggContext<'_>],
) -> Result<ClassifiedAggs<'a>> {
    let first_schema = shards
        .first()
        .ok_or_else(|| AppError::Invalid("no aggregation targets".into()))?
        .schema;
    let mut fast_batch = Vec::new();
    let mut stored_fallback = Vec::new();
    let mut native_json = Map::new();
    let mut custom = Vec::new();

    for (name, def) in aggs_raw {
        let obj = def
            .as_object()
            .ok_or_else(|| AppError::Invalid(format!("aggregation '{name}' must be an object")))?;
        let schema = if shards.len() > 1 {
            aggregation_schema(obj, shards)?.unwrap_or(first_schema)
        } else {
            first_schema
        };
        if is_custom(obj) {
            custom.push((name, obj));
            continue;
        }
        if let Some(agg) = FieldAggregation::parse(obj) {
            if agg.needs_source(schema) {
                stored_fallback.push((name.as_str(), agg));
                continue;
            }
            if let Some(spec) = fast_batch::classify(agg, obj, schema, shards.len() > 1) {
                fast_batch.push((name.as_str(), spec));
                continue;
            }
        }
        if native::supports(obj) {
            native_json.insert(name.clone(), native::normalize(def)?);
        } else {
            return Err(AppError::Invalid(format!(
                "unsupported aggregation '{name}'"
            )));
        }
    }

    Ok(ClassifiedAggs {
        fast_batch,
        stored_fallback,
        native_json,
        custom,
    })
}

/// Execute single-shard hits (`size > 0`, no `collapse`, no `post_filter`) and fast/native
/// aggregations in a SINGLE Tantivy search pass via tuple collectors, then run any remaining
/// stored-source fallback or custom aggregations.
pub(super) fn execute_hits_and_aggregations(
    ctx: SearchContext<'_>,
    aggs_raw: &Map<String, Value>,
    agg_ctx: AggContext<'_>,
    executor: Option<&Executor>,
) -> Result<(HitResult, Map<String, Value>)> {
    let shards = [agg_ctx];
    let ClassifiedAggs {
        fast_batch,
        stored_fallback,
        native_json,
        custom,
    } = classify_aggregations(aggs_raw, &shards)?;

    let mut out = Map::with_capacity(aggs_raw.len());
    let mut precollected_stored_addrs = None;
    let capture_limit = (!stored_fallback.is_empty()).then_some(stored::MAX_STORED_AGG_DOCS);

    let hit_result = match (!fast_batch.is_empty(), !native_json.is_empty()) {
        (true, true) => {
            let fast_col = fast_batch::build_collector(&fast_batch, agg_ctx, false, capture_limit);
            let native_col = native::build_collector(native_json)?;
            let (hits, (fast_fruit, native_res)) =
                execute_single_index_hits_with_collector(ctx, (fast_col, native_col), executor)?;
            let batch = fast_batch::finish_single_shard(
                &fast_batch,
                agg_ctx,
                fast_fruit,
                capture_limit.is_some(),
            )?;
            out.extend(batch.values);
            if !stored_fallback.is_empty() {
                precollected_stored_addrs = Some((batch.stored_addrs, batch.total));
            }
            native::write_results(native_res, &mut out)?;
            hits
        }
        (true, false) => {
            let fast_col = fast_batch::build_collector(&fast_batch, agg_ctx, false, capture_limit);
            let (hits, fast_fruit) =
                execute_single_index_hits_with_collector(ctx, fast_col, executor)?;
            let batch = fast_batch::finish_single_shard(
                &fast_batch,
                agg_ctx,
                fast_fruit,
                capture_limit.is_some(),
            )?;
            out.extend(batch.values);
            if !stored_fallback.is_empty() {
                precollected_stored_addrs = Some((batch.stored_addrs, batch.total));
            }
            hits
        }
        (false, true) => {
            let native_col = native::build_collector(native_json)?;
            let (hits, native_res) =
                execute_single_index_hits_with_collector(ctx, native_col, executor)?;
            native::write_results(native_res, &mut out)?;
            hits
        }
        (false, false) => execute_single_index_hits(ctx, executor)?,
    };

    if !stored_fallback.is_empty() {
        let result = match precollected_stored_addrs {
            Some((addrs, total)) => {
                stored::execute_with_addrs(&stored_fallback, &shards, addrs, total)?
            }
            None => stored::execute(&stored_fallback, &shards)?,
        };
        out.extend(result.values);
    }

    for (name, def) in custom {
        let result = execute_custom_agg(def, &shards)?;
        out.insert(name.clone(), result.value);
    }

    Ok((hit_result, out))
}

fn execute_aggregations_inner(
    aggs_raw: &Map<String, Value>,
    shards: &[AggContext<'_>],
    need_count: bool,
) -> Result<PartialAggregation<Map<String, Value>>> {
    let ClassifiedAggs {
        fast_batch: fast_batch_aggs,
        stored_fallback: stored_fallback_aggs,
        native_json: native_aggs_json,
        custom: custom_aggs,
    } = classify_aggregations(aggs_raw, shards)?;

    let mut out = Map::new();
    let mut counted_total: Option<u64> = None;
    let mut precollected_stored_addrs = None;

    // 1. Run all cached fast-field `terms` and `cardinality` aggregations in a SINGLE pass
    //    (also capturing `DocAddress`es for any co-occurring stored-source aggregations and
    //    counting `total_matches` in that same pass).
    if !fast_batch_aggs.is_empty() {
        let capture_limit =
            (!stored_fallback_aggs.is_empty()).then_some(stored::MAX_STORED_AGG_DOCS);
        let batch = fast_batch::execute(&fast_batch_aggs, shards, capture_limit)?;
        counted_total = Some(batch.total);
        out.extend(batch.values);
        if !stored_fallback_aggs.is_empty() {
            precollected_stored_addrs = Some((batch.stored_addrs, batch.total));
        }
    }

    // 2. Run native Tantivy aggregations in a single fast-field pass (combined with Count if needed).
    if !native_aggs_json.is_empty() {
        let count = native::execute(
            native_aggs_json,
            shards,
            need_count && counted_total.is_none(),
            &mut out,
        )?;
        counted_total = counted_total.or(count);
    }

    // 3. Run stored-`_source` fallback aggregations for fields without fast fields (e.g. `fid`
    //    or `chunk_idx` with `doc_values: false`) in a single stored-doc pass, reusing any
    //    `DocAddress`es already captured during step 1.
    if !stored_fallback_aggs.is_empty() {
        let result = match precollected_stored_addrs {
            Some((addrs, total)) => {
                stored::execute_with_addrs(&stored_fallback_aggs, shards, addrs, total)?
            }
            None => stored::execute(&stored_fallback_aggs, shards)?,
        };
        counted_total.get_or_insert(result.total);
        out.extend(result.values);
    }

    // 4. Run custom aggregations (`filter`, `top_hits`, calendar `date_histogram`, `date_range`).
    for (name, def) in custom_aggs {
        let result = execute_custom_agg(def, shards)?;
        counted_total = counted_total.or(result.total);
        out.insert(name.clone(), result.value);
    }

    Ok(PartialAggregation {
        value: out,
        total: counted_total,
    })
}

// A field may be unmapped on the first shard. Pick its mapped schema
// independently of index order. A stored-only mapping needs the source
// fallback across the whole request, even if another shard has doc values.
fn aggregation_schema<'a>(
    obj: &Map<String, Value>,
    shards: &[AggContext<'a>],
) -> Result<Option<&'a CompiledSchema>> {
    let Some(field) = obj.values().find_map(|opts| opts.get("field")?.as_str()) else {
        return Ok(None);
    };
    let mut mapped = shards
        .iter()
        .filter_map(|ctx| ctx.schema.field_spec(field).map(|spec| (ctx.schema, spec)));
    let Some((mut schema, first)) = mapped.next() else {
        return Ok(None);
    };
    for (other, spec) in mapped {
        if spec.kind != first.kind || spec.source_path != first.source_path {
            return Err(AppError::Invalid(format!(
                "incompatible mappings for aggregation field '{field}'"
            )));
        }
        if !spec.fast {
            schema = other;
        }
    }
    Ok(Some(schema))
}

fn bucket_response(buckets: Vec<Value>) -> Value {
    let mut out = Map::new();
    out.insert("buckets".into(), Value::Array(buckets));
    Value::Object(out)
}

fn sub_aggs(obj: &Map<String, Value>) -> Option<&Map<String, Value>> {
    obj.get("aggs")
        .or_else(|| obj.get("aggregations"))
        .and_then(Value::as_object)
        .filter(|aggs| !aggs.is_empty())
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

fn needs_custom_execution(subs: &Map<String, Value>, schema: &CompiledSchema) -> bool {
    subs.values().filter_map(Value::as_object).any(|obj| {
        is_custom(obj)
            || FieldAggregation::parse(obj).is_some_and(|agg| agg.needs_source(schema))
            || sub_aggs(obj).is_some_and(|nested| needs_custom_execution(nested, schema))
    })
}

// Both clauses contribute to scoring for nested top_hits.
fn bucket_query(parent: &dyn Query, filter: Box<dyn Query>) -> BooleanQuery {
    BooleanQuery::new(vec![
        (Occur::Must, parent.box_clone()),
        (Occur::Must, filter),
    ])
}

fn count_shards(shards: &[AggContext<'_>]) -> Result<u64> {
    shards.iter().try_fold(0, |total, ctx| {
        let count = if ctx.force_scoring {
            run_search_with_executor(
                ctx.searcher,
                ctx.query,
                &ScoringCollector(Count),
                ctx.executor,
            )?
        } else {
            run_search_with_executor(ctx.searcher, ctx.query, &Count, ctx.executor)?
        };
        Ok(total + count as u64)
    })
}

// A bucket must use the field handles and parent query of each shard. Only
// the reduced bucket set is paged, so no shard can drop a global winner.
fn children(
    shards: &[AggContext<'_>],
    subs: &Map<String, Value>,
    filter: impl Fn(AggContext<'_>) -> Result<Box<dyn Query>>,
) -> Result<Map<String, Value>> {
    if let [ctx] = shards {
        let query = bucket_query(ctx.query, filter(*ctx)?);
        return execute_aggregations(
            subs,
            &[AggContext {
                query: &query,
                ..*ctx
            }],
        );
    }
    let queries = shards
        .iter()
        .map(|ctx| Ok(bucket_query(ctx.query, filter(*ctx)?)))
        .collect::<Result<Vec<_>>>()?;
    let scoped = shards
        .iter()
        .zip(&queries)
        .map(|(ctx, query)| AggContext { query, ..*ctx })
        .collect::<Vec<_>>();
    execute_aggregations(subs, &scoped)
}

fn execute_custom_agg(
    obj: &Map<String, Value>,
    shards: &[AggContext<'_>],
) -> Result<PartialAggregation<Value>> {
    if let Some(dh_obj) = obj.get("date_histogram").and_then(Value::as_object) {
        return dates::histogram(dh_obj, sub_aggs(obj), shards);
    }

    if let Some(dr_obj) = obj.get("date_range").and_then(Value::as_object) {
        return dates::range(dr_obj, sub_aggs(obj), shards);
    }

    if let Some(raw) = obj.get("significant_text") {
        return significant::execute(raw, shards);
    }
    if obj.contains_key("filters") {
        return filters::execute(obj, shards);
    }
    if obj.contains_key("composite") {
        return composite::execute(obj, shards);
    }
    if let Some(query) = obj.get("filter") {
        return Ok(PartialAggregation {
            value: Value::Object(filter_bucket(query, sub_aggs(obj), shards, false)?),
            total: None,
        });
    }
    if let Some(raw) = obj.get("top_hits").and_then(Value::as_object) {
        return top_hits::execute(raw, shards);
    }

    Err(AppError::Invalid("unsupported custom aggregation".into()))
}

fn filter_bucket(
    filter_q_raw: &Value,
    subs: Option<&Map<String, Value>>,
    shards: &[AggContext<'_>],
    keyed: bool,
) -> Result<Map<String, Value>> {
    let scoring = super::index::query_needs_scoring_for_filter(Some(filter_q_raw));
    let compile = |ctx: &AggContext<'_>| {
        compile_query(
            filter_q_raw,
            ctx.schema,
            ctx.index,
            ctx.fast_field_cache,
            false,
            ctx.now_ms(),
        )
    };
    let collect = |scoped: &[AggContext<'_>]| match subs {
        Some(subs) => execute_aggregations_with_count(subs, scoped, true),
        None => Ok(CountedAggregations {
            values: Map::new(),
            total: count_shards(scoped)?,
        }),
    };
    // Keyed screens restrict membership without changing the parent score.
    let scope = |ctx: &AggContext<'_>, filter: Box<dyn Query>| {
        let filter: Box<dyn Query> = if keyed {
            Box::new(tantivy::query::ConstScoreQuery::new(filter, 0.0))
        } else {
            filter
        };
        bucket_query(ctx.query, filter)
    };
    let children = if let [ctx] = shards {
        let filter = compile(ctx)?;
        filter.execute(|query| {
            let query = scope(ctx, query.box_clone());
            collect(&[AggContext {
                query: &query,
                force_scoring: ctx.force_scoring || scoring,
                ..*ctx
            }])
        })?
    } else {
        let filters = shards.iter().map(compile).collect::<Result<Vec<_>>>()?;
        let queries = shards
            .iter()
            .zip(&filters)
            .map(|(ctx, filter)| scope(ctx, filter.query.box_clone()))
            .collect::<Vec<_>>();
        let scoped = shards
            .iter()
            .zip(&queries)
            .map(|(ctx, query)| AggContext {
                query,
                force_scoring: ctx.force_scoring || scoring,
                ..*ctx
            })
            .collect::<Vec<_>>();
        CompiledQuery::execute_all(&filters, || collect(&scoped))?
    };
    let mut bucket = Map::new();
    bucket.insert("doc_count".into(), json!(children.total));
    bucket.extend(children.values);

    Ok(bucket)
}

// Validate these shapes before routing to a native or custom collector. In
// particular, an empty parent must not mask an unsupported nested composite.
pub(super) fn validate_screens(aggs: &Map<String, Value>) -> Result<()> {
    fn visit(aggs: &Map<String, Value>, root: bool, fanout: usize) -> Result<()> {
        for raw in aggs.values() {
            let Some(obj) = raw.as_object() else {
                continue;
            };
            if obj.contains_key("significant_text") && (!root || obj.len() != 1) {
                return Err(AppError::Invalid(
                    "significant_text requires a top-level aggregation without children".into(),
                ));
            }
            let mut next = fanout;
            if obj.contains_key("filters") || obj.contains_key("composite") {
                let kind = if obj.contains_key("filters") {
                    "filters"
                } else {
                    "composite"
                };
                if obj
                    .keys()
                    .any(|k| k != kind && k != "aggs" && k != "aggregations")
                    || (obj.contains_key("aggs") && obj.contains_key("aggregations"))
                {
                    return Err(AppError::Invalid(format!(
                        "unsupported or conflicting {kind} aggregation options"
                    )));
                }
                if let Some(sub) = obj.get("aggs").or_else(|| obj.get("aggregations")) {
                    if !sub.is_object() {
                        return Err(AppError::Invalid(
                            "sub-aggregations must be an object".into(),
                        ));
                    }
                }
                if kind == "composite" && (!root || sub_aggs(obj).is_some()) {
                    return Err(AppError::Invalid(
                        "composite must be a top-level aggregation without children".into(),
                    ));
                }
                if let Some(named) = obj
                    .get("filters")
                    .and_then(|f| f.get("filters"))
                    .and_then(Value::as_object)
                {
                    next = fanout.saturating_mul(named.len() + 1);
                    if next > 1024 {
                        return Err(AppError::Invalid(
                            "nested filters exceed the bucket limit".into(),
                        ));
                    }
                }
            }
            if let Some(sub) = sub_aggs(obj) {
                visit(sub, false, next)?;
            }
        }
        Ok(())
    }
    visit(aggs, true, 1)
}
