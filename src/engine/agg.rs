//! Route each aggregation to its collector and scope nested queries to their parent buckets.

mod dates;
mod merge;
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
use crate::engine::query::{compile_es_query_with_cache, HighlightSpec};
use crate::engine::schema::CompiledSchema;
use crate::engine::search::{
    execute_single_index_hits, HitContext, ScoringCollector, SearchContext, SortSpec, SourceFilter,
};
use crate::error::{AppError, Result};

pub use merge::merge_multi_index_aggs;

#[derive(Clone, Copy)]
pub(super) struct AggContext<'a> {
    pub(super) searcher: &'a Searcher,
    pub(super) schema: &'a CompiledSchema,
    pub(super) index: &'a Index,
    pub(super) index_name: &'a str,
    pub(super) hl_spec: Option<&'a HighlightSpec>,
    pub(super) force_scoring: bool,
    pub(super) fast_field_cache: Option<&'a Arc<FastFieldCache>>,
}

/// Execute ES-style `aggs` / `aggregations` on a single index and return ES-formatted JSON map.
pub(super) fn execute_aggregations(
    aggs_raw: &Map<String, Value>,
    base_query: &dyn Query,
    ctx: AggContext<'_>,
) -> Result<Map<String, Value>> {
    let (out, _) = execute_aggregations_inner(aggs_raw, base_query, ctx, false)?;
    Ok(out)
}

/// Execute aggregations AND return the total document count for `base_query` in a single
/// search pass whenever possible (used when `size == 0` and `track_total_hits == true`).
pub(super) fn execute_aggregations_with_count(
    aggs_raw: &Map<String, Value>,
    base_query: &dyn Query,
    ctx: AggContext<'_>,
    track_total_hits: bool,
) -> Result<(Map<String, Value>, u64)> {
    let (out, counted) = execute_aggregations_inner(aggs_raw, base_query, ctx, track_total_hits)?;
    let total = match (track_total_hits, counted) {
        (false, _) => 0,
        (true, Some(count)) => count,
        (true, None) => ctx.count(base_query)?,
    };
    Ok((out, total))
}

fn execute_aggregations_inner(
    aggs_raw: &Map<String, Value>,
    base_query: &dyn Query,
    ctx: AggContext<'_>,
    need_count: bool,
) -> Result<(Map<String, Value>, Option<u64>)> {
    let schema = ctx.schema;
    let mut fast_terms_aggs = Vec::new();
    let mut stored_fallback_aggs = Vec::new();
    let mut native_aggs_json = Map::new();
    let mut custom_aggs = Vec::new();

    for (name, def) in aggs_raw {
        let obj = def
            .as_object()
            .ok_or_else(|| AppError::Invalid(format!("aggregation '{name}' must be an object")))?;
        if is_custom(obj) {
            custom_aggs.push((name, obj));
        } else if let Some(terms) = terms::fast_terms(obj, schema) {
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
        let (val, total) = terms.execute(base_query, ctx)?;
        counted_total.get_or_insert(total);
        out.insert(name.clone(), val);
    }

    // 2. Run native Tantivy aggregations in a single fast-field pass (combined with Count if needed).
    if !native_aggs_json.is_empty() {
        let count = native::execute(
            native_aggs_json,
            base_query,
            ctx,
            need_count && counted_total.is_none(),
            &mut out,
        )?;
        counted_total = counted_total.or(count);
    }

    // 3. Run stored-`_source` fallback aggregations for fields without fast fields (e.g. `fid`
    //    with `doc_values: false`) in a single stored-doc pass.
    if !stored_fallback_aggs.is_empty() {
        let (fallback_out, total) = stored::execute(&stored_fallback_aggs, base_query, ctx)?;
        counted_total.get_or_insert(total);
        out.extend(fallback_out);
    }

    // 4. Run custom aggregations (`filter`, `top_hits`, calendar `date_histogram`, `date_range`).
    for (name, def) in custom_aggs {
        let (val, maybe_total) = execute_custom_agg(def, base_query, ctx)?;
        if let Some(t) = maybe_total {
            counted_total.get_or_insert(t);
        }
        out.insert(name.clone(), val);
    }

    Ok((out, counted_total))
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

impl AggContext<'_> {
    fn count(self, query: &dyn Query) -> Result<u64> {
        let count = if self.force_scoring {
            self.searcher.search(query, &ScoringCollector(Count))?
        } else {
            self.searcher.search(query, &Count)?
        };
        Ok(count as u64)
    }

    fn add_sub_aggs(
        self,
        bucket: &mut Map<String, Value>,
        subs: &Map<String, Value>,
        parent: &dyn Query,
        filter: Box<dyn Query>,
    ) -> Result<()> {
        let query = bucket_query(parent, filter);
        bucket.extend(execute_aggregations(subs, &query, self)?);
        Ok(())
    }
}

fn execute_custom_agg(
    obj: &Map<String, Value>,
    base_query: &dyn Query,
    ctx: AggContext<'_>,
) -> Result<(Value, Option<u64>)> {
    let AggContext {
        searcher,
        schema,
        index,
        index_name,
        hl_spec,
        force_scoring,
        fast_field_cache,
    } = ctx;
    if let Some(dh_obj) = obj.get("date_histogram").and_then(|v| v.as_object()) {
        return dates::histogram(dh_obj, obj, base_query, ctx);
    }

    if let Some(dr_obj) = obj.get("date_range").and_then(|v| v.as_object()) {
        return dates::range(dr_obj, obj, base_query, ctx);
    }

    if let Some(filter_q_raw) = obj.get("filter") {
        let compiled_filter =
            compile_es_query_with_cache(filter_q_raw, schema, index, fast_field_cache.cloned())?;
        let query = bucket_query(base_query, compiled_filter.query);
        // Reuse a child collector's count for this filter when available.
        let (children, doc_count) = match sub_aggs(obj) {
            Some(subs) => execute_aggregations_with_count(subs, &query, ctx, true)?,
            None => (Map::new(), ctx.count(&query)?),
        };
        let mut bucket = Map::new();
        bucket.insert("doc_count".into(), json!(doc_count));
        bucket.extend(children);
        return Ok((Value::Object(bucket), None));
    }

    if let Some(th) = obj.get("top_hits").and_then(|v| v.as_object()) {
        let size = th
            .get("size")
            .and_then(|v| v.as_u64())
            .unwrap_or(3)
            .min(100) as usize;
        let from = th.get("from").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
        let (sort_specs, has_explicit_sort) = match th.get("sort") {
            Some(s) => (SortSpec::parse_es_sort(s, schema)?, true),
            None => (vec![SortSpec::Score { desc: true }], false),
        };
        let source_filter = SourceFilter::from_es(th.get("_source"))?;
        let th_hl_req = match th.get("highlight") {
            Some(h) if !h.is_null() => Some(HighlightRequest::from_es_value(h)?),
            _ => None,
        };

        let (hits, total, max_score) = execute_single_index_hits(SearchContext {
            hit: HitContext {
                searcher,
                schema,
                index_name,
                source_filter: &source_filter,
                hl_req: th_hl_req.as_ref(),
                hl_spec,
            },
            query: base_query,
            from,
            size,
            track_total_hits: true,
            track_scores: false,
            force_scoring_for_filter: force_scoring,
            sort_specs: &sort_specs,
            has_explicit_sort,
            search_after: None,
            collapse: None,
            fast_field_cache,
        })?;

        let hits_json: Vec<Value> = hits.into_iter().map(|h| h.to_es_json()).collect();
        return Ok((
            json!({
                "hits": {
                    "total": { "value": total, "relation": "eq" },
                    "max_score": max_score,
                    "hits": hits_json
                }
            }),
            Some(total),
        ));
    }

    Err(AppError::Invalid("unsupported custom aggregation".into()))
}
