//! Route each aggregation to its collector and scope nested queries to their parent buckets.

mod composite;
mod dates;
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
use tantivy::aggregation::agg_req::Aggregations as NativeAggregations;
use tantivy::collector::Count;
use tantivy::query::{BooleanQuery, Occur, Query};
use tantivy::{Executor, Index, Searcher};

use self::options::{sub_aggs, CustomAggregation, FieldAggregation};
use crate::aggregation::{Definitions, Input};
use crate::error::{AppError, Result};
use crate::fast_field_cache::FastFieldCache;
use crate::query::{compile_query, CompiledQuery};
use crate::schema::CompiledSchema;
use crate::search::{
    execute_single_index_hits, execute_single_index_hits_with_collector, run_search_with_executor,
    HitResult, ScoringCollector, SearchContext,
};

#[derive(Clone, Copy)]
pub(super) struct AggContext<'a> {
    pub(super) deadline: crate::search::Deadline,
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
    definitions: Definitions<'_>,
    shards: &[AggContext<'_>],
) -> Result<Map<String, Value>> {
    Ok(execute_aggregations_inner(definitions, shards, false)?.value)
}

/// Execute aggregations AND return the total document count for `base_query` in a single
/// search pass whenever possible (used when `size == 0` and `track_total_hits == true`).
pub(super) fn execute_aggregations_with_count(
    definitions: Definitions<'_>,
    shards: &[AggContext<'_>],
    track_total_hits: bool,
) -> Result<CountedAggregations> {
    let partial = execute_aggregations_inner(definitions, shards, track_total_hits)?;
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
    native_aggs: NativeAggregations,
    custom: Vec<(&'a str, CustomAggregation<'a>)>,
}

fn classify_aggregations<'a>(
    definitions: Definitions<'a>,
    shards: &[AggContext<'_>],
) -> Result<ClassifiedAggs<'a>> {
    let first_schema = shards
        .first()
        .ok_or_else(|| AppError::Invalid("no aggregation targets".into()))?
        .schema;
    let mut fast_batch = Vec::new();
    let mut stored_fallback = Vec::new();
    let mut native_aggs = NativeAggregations::default();
    let mut custom = Vec::new();

    for (name, def) in definitions.iter() {
        let raw = match def {
            Input::Raw(value) => Some(value.as_object().ok_or_else(|| {
                AppError::Invalid(format!("aggregation '{name}' must be an object"))
            })?),
            Input::Typed(_) => None,
        };
        let schema = if shards.len() > 1 {
            aggregation_schema(def.field(), shards)?.unwrap_or(first_schema)
        } else {
            first_schema
        };
        if let Some(agg) = def.custom() {
            custom.push((name, agg));
            continue;
        }
        if let Some(agg) = FieldAggregation::from_definition(def) {
            if agg.needs_source(schema) {
                stored_fallback.push((name, agg));
                continue;
            }
            if let Some(spec) = fast_batch::classify(agg, raw, schema, shards.len() > 1) {
                fast_batch.push((name, spec));
                continue;
            }
        }
        if raw.is_some_and(|obj| !native::supports(obj)) {
            return Err(AppError::Invalid(format!(
                "unsupported aggregation '{name}'"
            )));
        }
        native_aggs.insert(name.to_owned(), native::definition(def)?);
    }

    Ok(ClassifiedAggs {
        fast_batch,
        stored_fallback,
        native_aggs,
        custom,
    })
}

/// Execute single-shard hits (`size > 0`, no `collapse`, no `post_filter`) and fast/native
/// aggregations in a SINGLE Tantivy search pass via tuple collectors, then run any remaining
/// stored-source fallback or custom aggregations.
pub(super) fn execute_hits_and_aggregations(
    ctx: SearchContext<'_>,
    definitions: Definitions<'_>,
    agg_ctx: AggContext<'_>,
    executor: Option<&Executor>,
) -> Result<(HitResult, Map<String, Value>)> {
    let shards = [agg_ctx];
    let ClassifiedAggs {
        fast_batch,
        stored_fallback,
        native_aggs,
        custom,
    } = classify_aggregations(definitions, &shards)?;

    let mut out = Map::with_capacity(definitions.len());
    let mut precollected_stored_addrs = None;
    let capture_limit = (!stored_fallback.is_empty()).then_some(stored::MAX_STORED_AGG_DOCS);

    let hit_result = match (!fast_batch.is_empty(), !native_aggs.is_empty()) {
        (true, true) => {
            let fast_col = fast_batch::build_collector(&fast_batch, agg_ctx, false, capture_limit);
            let native_col = native::build_collector(native_aggs);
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
            let native_col = native::build_collector(native_aggs);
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
        ctx.hit.deadline.check()?;
        let result = execute_custom_agg(def, &shards)?;
        out.insert(name.to_owned(), result.value);
    }

    Ok((hit_result, out))
}

fn execute_aggregations_inner(
    definitions: Definitions<'_>,
    shards: &[AggContext<'_>],
    need_count: bool,
) -> Result<PartialAggregation<Map<String, Value>>> {
    if let Some(first) = shards.first() {
        first.deadline.check()?;
    }
    let ClassifiedAggs {
        fast_batch: fast_batch_aggs,
        stored_fallback: stored_fallback_aggs,
        native_aggs,
        custom: custom_aggs,
    } = classify_aggregations(definitions, shards)?;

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
    if !native_aggs.is_empty() {
        let count = native::execute(
            native_aggs,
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
        shards[0].deadline.check()?;
        let result = execute_custom_agg(def, shards)?;
        counted_total = counted_total.or(result.total);
        out.insert(name.to_owned(), result.value);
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
    field: Option<&str>,
    shards: &[AggContext<'a>],
) -> Result<Option<&'a CompiledSchema>> {
    let Some(field) = field else {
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
    subs: Definitions<'_>,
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
    def: CustomAggregation<'_>,
    shards: &[AggContext<'_>],
) -> Result<PartialAggregation<Value>> {
    let obj = match def {
        CustomAggregation::Calendar(bucket, interval) => {
            return dates::calendar(bucket, interval, shards)
        }
        CustomAggregation::Raw(obj) => obj,
    };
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
    subs: Option<Definitions<'_>>,
    shards: &[AggContext<'_>],
    keyed: bool,
) -> Result<Map<String, Value>> {
    let scoring = super::query::raw_needs_scoring_for_filter(filter_q_raw);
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
pub(super) fn validate_screens(aggs: Definitions<'_>) -> Result<()> {
    fn visit(aggs: Definitions<'_>, root: bool, fanout: usize) -> Result<()> {
        for (_, def) in aggs.iter() {
            let next = match def {
                Input::Raw(Value::Object(obj)) => validate_raw_screen(obj, root, fanout)?,
                _ => fanout,
            };
            if let Some(sub) = def.children() {
                visit(sub, false, next)?;
            }
        }
        Ok(())
    }
    visit(aggs, true, 1)
}

fn validate_raw_screen(obj: &Map<String, Value>, root: bool, fanout: usize) -> Result<usize> {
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
    Ok(next)
}
