//! Route each aggregation to its collector and scope nested queries to their parent buckets.

mod dates;
mod native;
mod stored;
mod terms;

use std::sync::Arc;

use serde_json::{json, Map, Value};
use tantivy::collector::Count;
use tantivy::query::{BooleanQuery, Occur, Query};
use tantivy::schema::Field;
use tantivy::{Index, Searcher};

use crate::engine::fast_field_cache::FastFieldCache;
use crate::engine::highlight::HighlightRequest;
use crate::engine::query::{compile_es_query_with_cache, CompiledQuery, HighlightSpec};
use crate::engine::schema::CompiledSchema;
use crate::engine::search::{
    execute_single_index_hits, HitContext, ScoringCollector, SearchContext, SortSpec, SourceFilter,
};
use crate::error::{AppError, Result};

#[derive(Clone, Copy)]
pub(super) struct AggContext<'a> {
    pub(super) query: &'a dyn Query,
    pub(super) searcher: &'a Searcher,
    pub(super) schema: &'a CompiledSchema,
    pub(super) index: &'a Index,
    pub(super) index_name: &'a str,
    pub(super) hl_spec: Option<&'a HighlightSpec>,
    pub(super) force_scoring: bool,
    pub(super) fast_field_cache: Option<&'a Arc<FastFieldCache>>,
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

fn execute_aggregations_inner(
    aggs_raw: &Map<String, Value>,
    shards: &[AggContext<'_>],
    need_count: bool,
) -> Result<PartialAggregation<Map<String, Value>>> {
    let first_schema = shards
        .first()
        .ok_or_else(|| AppError::Invalid("no aggregation targets".into()))?
        .schema;
    let mut fast_terms_aggs = Vec::new();
    let mut stored_fallback_aggs = Vec::new();
    let mut native_aggs_json = Map::new();
    let mut custom_aggs = Vec::new();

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
            custom_aggs.push((name, obj));
        } else if let Some(terms) = terms::fast_terms(obj, schema, shards.len() > 1) {
            fast_terms_aggs.push((name, terms));
        } else if let Some(target) = stored::target(obj, schema) {
            stored_fallback_aggs.push((name.as_str(), target));
        } else if native::supports(obj) {
            native_aggs_json.insert(name.clone(), native::normalize(def)?);
        } else {
            return Err(AppError::Invalid(format!(
                "unsupported aggregation '{name}'"
            )));
        }
    }

    let mut out = Map::new();
    let mut counted_total: Option<u64> = None;

    // 1. Run cached fast-field `terms` aggregations (avoids Tantivy's uncached column opens
    //    and counts `total_matches` in the same pass).
    for (name, terms) in fast_terms_aggs {
        let result = terms.execute(shards)?;
        counted_total = counted_total.or(result.total);
        out.insert(name.clone(), result.value);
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
    //    with `doc_values: false`) in a single stored-doc pass.
    if !stored_fallback_aggs.is_empty() {
        let result = stored::execute(&stored_fallback_aggs, shards)?;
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

fn fast_field(schema: &CompiledSchema, name: &str) -> Option<Field> {
    schema
        .field_handle(name)
        .filter(|&field| schema.tantivy_schema.get_field_entry(field).is_fast())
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
    obj.contains_key("filter")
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
            || stored::target(obj, schema).is_some()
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
            ctx.searcher.search(ctx.query, &ScoringCollector(Count))?
        } else {
            ctx.searcher.search(ctx.query, &Count)?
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
    if let Some(dh_obj) = obj.get("date_histogram").and_then(|v| v.as_object()) {
        return dates::histogram(dh_obj, obj, shards);
    }

    if let Some(dr_obj) = obj.get("date_range").and_then(|v| v.as_object()) {
        return dates::range(dr_obj, obj, shards);
    }

    if let Some(filter_q_raw) = obj.get("filter") {
        let scoring = super::index::query_needs_scoring_for_filter(Some(filter_q_raw));
        let compile = |ctx: &AggContext<'_>| {
            compile_es_query_with_cache(
                filter_q_raw,
                ctx.schema,
                ctx.index,
                ctx.fast_field_cache.cloned(),
            )
        };
        let collect = |scoped: &[AggContext<'_>]| match sub_aggs(obj) {
            Some(subs) => execute_aggregations_with_count(subs, scoped, true),
            None => Ok(CountedAggregations {
                values: Map::new(),
                total: count_shards(scoped)?,
            }),
        };
        let children = if let [ctx] = shards {
            let filter = compile(ctx)?;
            filter.execute(|query| {
                let query = bucket_query(ctx.query, query.box_clone());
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
                .map(|(ctx, filter)| bucket_query(ctx.query, filter.query.box_clone()))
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
        return Ok(PartialAggregation {
            value: Value::Object(bucket),
            total: None,
        });
    }

    if let Some(th) = obj.get("top_hits").and_then(|v| v.as_object()) {
        let size = th
            .get("size")
            .and_then(|v| v.as_u64())
            .unwrap_or(3)
            .min(100) as usize;
        let from = th.get("from").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
        let window = from.saturating_add(size);
        let (sort_specs, has_explicit_sort) = match th.get("sort") {
            Some(s) => (SortSpec::parse_es_sort(s, shards[0].schema)?, true),
            None => (vec![SortSpec::Score { desc: true }], false),
        };
        let source_filter = SourceFilter::from_es(th.get("_source"))?;
        let th_hl_req = match th.get("highlight") {
            Some(h) if !h.is_null() => Some(HighlightRequest::from_es_value(h)?),
            _ => None,
        };

        let mut hits = Vec::new();
        let mut total = 0;
        let mut max_score: Option<f64> = None;
        for &AggContext {
            searcher,
            schema,
            index_name,
            hl_spec,
            query,
            force_scoring,
            fast_field_cache,
            ..
        } in shards
        {
            let local;
            let specs = match th.get("sort") {
                Some(sort) if !std::ptr::eq(schema, shards[0].schema) => {
                    local = SortSpec::parse_es_sort(sort, schema)?;
                    SortSpec::check_compatible(&sort_specs, &local)?;
                    &local
                }
                _ => &sort_specs,
            };
            let part = execute_single_index_hits(
                SearchContext {
                    hit: HitContext {
                        searcher,
                        schema,
                        index_name,
                        source_filter: &source_filter,
                        hl_req: th_hl_req.as_ref(),
                        hl_spec,
                    },
                    query,
                    from: 0,
                    size: window.min(searcher.num_docs() as usize),
                    track_total_hits: true,
                    track_scores: false,
                    force_scoring_for_filter: force_scoring,
                    sort_specs: specs,
                    has_explicit_sort,
                    search_after: None,
                    collapse: None,
                    fast_field_cache,
                },
                None,
            )?;

            total += part.total;
            if let Some(s) = part.max_score {
                max_score = Some(max_score.map_or(s, |m| m.max(s)));
            }
            hits.extend(part.hits);
        }
        if shards.len() > 1 {
            hits.sort_by(|a, b| match (&a.sort, &b.sort) {
                (Some(a), Some(b)) => super::search::cmp_sort_keys(a, b, &sort_specs),
                _ => b
                    .score
                    .unwrap_or_default()
                    .total_cmp(&a.score.unwrap_or_default())
                    .then_with(|| a.id.cmp(&b.id)),
            });
        }
        let hits_json: Vec<Value> = hits
            .into_iter()
            .skip(from)
            .take(size)
            .map(|h| h.to_es_json())
            .collect();
        return Ok(PartialAggregation {
            value: json!({
                "hits": {
                    "total": { "value": total, "relation": "eq" },
                    "max_score": max_score,
                    "hits": hits_json
                }
            }),
            total: Some(total),
        });
    }

    Err(AppError::Invalid("unsupported custom aggregation".into()))
}
