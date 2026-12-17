pub mod fast_range;
pub mod function_score;
pub mod intervals;
pub mod phrase_prefix;
pub mod seek_union;

use std::collections::{BTreeMap, HashSet};
use std::ops::Bound;
use std::sync::{Arc, Mutex};

use serde_json::Value;
use tantivy::query::{
    AllQuery, BooleanQuery, BoostQuery, ConstScoreQuery, DisjunctionMaxQuery, EmptyQuery,
    FuzzyTermQuery, Occur, PhraseQuery, Query, QueryParser, RangeQuery,
    RegexQuery, TermQuery, TermSetQuery,
};
use tantivy::schema::IndexRecordOption;
use tantivy::{DateTime, Index, Score, Term};

use crate::engine::fast_field_cache::FastFieldCache;
use crate::engine::query::fast_range::{CachedFastFieldRangeQuery, CachedRangeBounds};
use crate::engine::query::function_score::compile_function_score;
use crate::engine::query::intervals::{IntervalLeafTerm, IntervalsQuery};
use crate::engine::query::phrase_prefix::ScoredPhrasePrefixQuery;
use crate::engine::query::seek_union::SeekableTermUnionQuery;
use crate::engine::schema::{
    analyze_terms, parse_date_value, value_as_f64, value_as_i64, value_as_string, CompiledSchema,
    FieldKind, FIELD_ID,
};
use crate::error::{AppError, Result};

/// Ordered phrase matcher for highlighting (prevents highlighting stray single words).
#[derive(Debug, Clone)]
pub struct HighlightPhrase {
    pub terms: Vec<String>,
    pub slop: usize,
    pub last_is_prefix: bool,
}

/// Highlight matchers extracted while compiling a query, keyed by field name.
#[derive(Debug, Clone, Default)]
pub struct HighlightSpec {
    /// Exact analyzed terms per field.
    pub terms: BTreeMap<String, HashSet<String>>,
    /// Prefix strings (lowercased) per field.
    pub prefixes: BTreeMap<String, Vec<String>>,
    /// Ordered phrases (with optional slop / trailing prefix) per field.
    pub phrases: BTreeMap<String, Vec<HighlightPhrase>>,
}

impl HighlightSpec {
    pub fn add_term(&mut self, field: &str, term: String) {
        self.terms
            .entry(field.to_string())
            .or_default()
            .insert(term);
    }

    pub fn add_prefix(&mut self, field: &str, prefix: String) {
        let entry = self.prefixes.entry(field.to_string()).or_default();
        if !entry.contains(&prefix) {
            entry.push(prefix);
        }
    }

    pub fn add_phrase(
        &mut self,
        field: &str,
        terms: Vec<String>,
        slop: usize,
        last_is_prefix: bool,
    ) {
        if terms.len() >= 2 {
            self.phrases
                .entry(field.to_string())
                .or_default()
                .push(HighlightPhrase {
                    terms,
                    slop,
                    last_is_prefix,
                });
        } else if let Some(single) = terms.into_iter().next() {
            if last_is_prefix {
                self.add_prefix(field, single);
            } else {
                self.add_term(field, single);
            }
        }
    }
}

pub struct CompiledQuery {
    pub query: Box<dyn Query>,
    pub highlight: HighlightSpec,
    pub runtime_error: Arc<Mutex<Option<String>>>,
}

impl CompiledQuery {
    pub fn check_runtime_error(&self) -> Result<()> {
        if let Ok(mut guard) = self.runtime_error.lock() {
            if let Some(msg) = guard.take() {
                return Err(AppError::Invalid(msg));
            }
        }
        Ok(())
    }
}

pub fn compile_es_query(
    raw: &Value,
    schema: &CompiledSchema,
    index: &Index,
) -> Result<CompiledQuery> {
    compile_es_query_with_cache(raw, schema, index, None)
}

pub fn compile_es_query_with_cache(
    raw: &Value,
    schema: &CompiledSchema,
    index: &Index,
    fast_field_cache: Option<Arc<FastFieldCache>>,
) -> Result<CompiledQuery> {
    let mut highlight = HighlightSpec::default();
    let runtime_error = Arc::new(Mutex::new(None));
    let query = compile_clause(
        raw,
        schema,
        index,
        false,
        &mut highlight,
        &runtime_error,
        fast_field_cache.as_ref(),
    )?;
    Ok(CompiledQuery {
        query,
        highlight,
        runtime_error,
    })
}

pub(crate) fn compile_clause(
    raw: &Value,
    schema: &CompiledSchema,
    index: &Index,
    filter_context: bool,
    hl: &mut HighlightSpec,
    runtime_error: &Arc<Mutex<Option<String>>>,
    fast_field_cache: Option<&Arc<FastFieldCache>>,
) -> Result<Box<dyn Query>> {
    compile_clause_inner(
        raw,
        schema,
        index,
        filter_context,
        false,
        hl,
        runtime_error,
        fast_field_cache,
    )
}

#[allow(clippy::too_many_arguments)]
fn compile_clause_inner(
    raw: &Value,
    schema: &CompiledSchema,
    index: &Index,
    filter_context: bool,
    in_conjunction: bool,
    hl: &mut HighlightSpec,
    runtime_error: &Arc<Mutex<Option<String>>>,
    fast_field_cache: Option<&Arc<FastFieldCache>>,
) -> Result<Box<dyn Query>> {
    let obj = raw
        .as_object()
        .ok_or_else(|| AppError::Invalid("query clause must be a JSON object".into()))?;
    if obj.is_empty() {
        return Ok(Box::new(AllQuery));
    }
    if obj.len() != 1 {
        return Err(AppError::Invalid(format!(
            "query clause must have exactly one top-level key, got {}",
            obj.len()
        )));
    }
    let (key, val) = obj.iter().next().unwrap();
    let q = match key.as_str() {
        "match_all" => compile_match_all(val)?,
        "match_none" => Box::new(EmptyQuery),
        "bool" => compile_bool(
            val,
            schema,
            index,
            filter_context,
            hl,
            runtime_error,
            fast_field_cache,
        )?,
        "term" => compile_term(val, schema, filter_context, hl)?,
        "terms" => compile_terms(val, schema, filter_context)?,
        "ids" => compile_ids(val, schema)?,
        "range" => compile_range(val, schema, fast_field_cache)?,
        "exists" => compile_exists(val, schema)?,
        "prefix" => compile_prefix(val, schema, filter_context, hl)?,
        "wildcard" => compile_wildcard(val, schema, filter_context)?,
        "match" => compile_match(val, schema, index, filter_context, in_conjunction, hl)?,
        "match_phrase" => compile_match_phrase(val, schema, index, filter_context, hl)?,
        "match_phrase_prefix" => {
            compile_match_phrase_prefix(val, schema, index, filter_context, hl)?
        }
        "multi_match" => compile_multi_match(val, schema, index, filter_context, hl)?,
        "intervals" => compile_intervals(val, schema, index, filter_context, hl)?,
        "function_score" => compile_function_score(
            val,
            schema,
            index,
            filter_context,
            hl,
            runtime_error,
            fast_field_cache,
        )?,
        "nested" => compile_nested(
            val,
            schema,
            index,
            filter_context,
            in_conjunction,
            hl,
            runtime_error,
            fast_field_cache,
        )?,
        "query_string" => compile_query_string(val, schema, index, filter_context, hl)?,
        other => {
            return Err(AppError::Invalid(format!(
                "unsupported query clause '{other}'"
            )))
        }
    };
    Ok(q)
}

fn compile_match_all(val: &Value) -> Result<Box<dyn Query>> {
    let boost = val
        .as_object()
        .and_then(|o| o.get("boost"))
        .and_then(|v| v.as_f64())
        .map(|b| b as Score);
    let q: Box<dyn Query> = Box::new(AllQuery);
    Ok(apply_boost(q, boost))
}

fn must_clause_priority(raw: &Value) -> u8 {
    let Some(obj) = raw.as_object() else {
        return 2;
    };
    let Some((key, val)) = obj.iter().next() else {
        return 2;
    };
    match key.as_str() {
        // Selective inverted-index exact filters go first so Tantivy's
        // `create_aligned_scorers_for_intersection` short-circuits empty segments and
        // anchors `candidate` before phrase, union, or range scorers are initialized.
        "term" | "ids" | "exists" | "terms" => 0,
        "match_phrase" | "intervals" => 1,
        "match" => {
            let is_and = val
                .as_object()
                .and_then(|o| o.values().next())
                .and_then(|inner| inner.as_object())
                .and_then(|inner| inner.get("operator"))
                .and_then(|op| op.as_str())
                .map(|s| s.eq_ignore_ascii_case("and"))
                .unwrap_or(false);
            if is_and { 1 } else { 2 }
        }
        // Range filters run last so their lazy `scorer_danger` performs O(1) point checks
        // against candidates supplied by the inverted-index clauses above.
        "range" => 3,
        _ => 2,
    }
}

fn compile_bool(
    val: &Value,
    schema: &CompiledSchema,
    index: &Index,
    filter_context: bool,
    hl: &mut HighlightSpec,
    runtime_error: &Arc<Mutex<Option<String>>>,
    fast_field_cache: Option<&Arc<FastFieldCache>>,
) -> Result<Box<dyn Query>> {
    let obj = val
        .as_object()
        .ok_or_else(|| AppError::Invalid("bool query must be an object".into()))?;

    let must_filter_count = obj
        .get("must")
        .map(|v| clause_list(v).len())
        .unwrap_or(0)
        + obj
            .get("filter")
            .map(|v| clause_list(v).len())
            .unwrap_or(0);
    let has_conjunction = must_filter_count >= 2;

    let mut must_clauses: Vec<(u8, Box<dyn Query>)> = Vec::new();
    let mut must_not_clauses: Vec<(Occur, Box<dyn Query>)> = Vec::new();
    let mut should_clauses: Vec<(Occur, Box<dyn Query>)> = Vec::new();
    let mut has_must_or_filter = false;

    for (k, v) in obj {
        match k.as_str() {
            "must" => {
                for item in clause_list(v) {
                    has_must_or_filter = true;
                    let prio = must_clause_priority(item);
                    must_clauses.push((
                        prio,
                        compile_clause_inner(
                            item,
                            schema,
                            index,
                            filter_context,
                            has_conjunction,
                            hl,
                            runtime_error,
                            fast_field_cache,
                        )?,
                    ));
                }
            }
            "filter" => {
                for item in clause_list(v) {
                    has_must_or_filter = true;
                    let prio = must_clause_priority(item);
                    let sub = compile_clause_inner(
                        item,
                        schema,
                        index,
                        true,
                        has_conjunction,
                        hl,
                        runtime_error,
                        fast_field_cache,
                    )?;
                    must_clauses.push((prio, Box::new(ConstScoreQuery::new(sub, 0.0))));
                }
            }
            "must_not" => {
                for item in clause_list(v) {
                    let mut dummy_hl = HighlightSpec::default();
                    let sub = compile_clause_inner(
                        item,
                        schema,
                        index,
                        true,
                        false,
                        &mut dummy_hl,
                        runtime_error,
                        fast_field_cache,
                    )?;
                    must_not_clauses.push((Occur::MustNot, sub));
                }
            }
            "should" => {
                for item in clause_list(v) {
                    should_clauses.push((
                        Occur::Should,
                        compile_clause_inner(
                            item,
                            schema,
                            index,
                            filter_context,
                            false,
                            hl,
                            runtime_error,
                            fast_field_cache,
                        )?,
                    ));
                }
            }
            "minimum_should_match" | "boost" => {}
            other => {
                return Err(AppError::Invalid(format!(
                    "unsupported bool option '{other}'"
                )))
            }
        }
    }

    must_clauses.sort_by_key(|(prio, _)| *prio);
    let mut clauses = Vec::with_capacity(
        must_clauses.len() + must_not_clauses.len() + should_clauses.len() + 1,
    );
    for (_, q) in must_clauses {
        clauses.push((Occur::Must, q));
    }
    clauses.extend(must_not_clauses);

    let min_should = parse_min_should_match(
        obj.get("minimum_should_match"),
        should_clauses.len(),
        has_must_or_filter,
    )?;

    if !should_clauses.is_empty() {
        if min_should > should_clauses.len() {
            return Ok(Box::new(EmptyQuery));
        }
        if min_should > 0 {
            let mut should_bq = BooleanQuery::new(should_clauses);
            should_bq.set_minimum_number_should_match(min_should);
            if has_must_or_filter {
                clauses.push((Occur::Must, Box::new(should_bq)));
            } else if clauses.is_empty() {
                let boost = obj
                    .get("boost")
                    .and_then(|v| v.as_f64())
                    .map(|b| b as Score);
                return Ok(apply_boost(Box::new(should_bq), boost));
            } else {
                // Only must_not + should: require the should group to match.
                clauses.push((Occur::Must, Box::new(should_bq)));
            }
        } else {
            // Optional scoring boost clauses
            clauses.extend(should_clauses);
        }
    }

    if clauses.is_empty() {
        return Ok(Box::new(AllQuery));
    }

    // If only MustNot clauses exist, pair with AllQuery so Tantivy evaluates exclusions.
    if clauses.iter().all(|(o, _)| *o == Occur::MustNot) {
        clauses.push((Occur::Must, Box::new(AllQuery)));
    }

    let boost = obj
        .get("boost")
        .and_then(|v| v.as_f64())
        .map(|b| b as Score);
    let bq: Box<dyn Query> = Box::new(BooleanQuery::new(clauses));
    Ok(apply_boost(bq, boost))
}

fn compile_term(
    val: &Value,
    schema: &CompiledSchema,
    filter_context: bool,
    hl: &mut HighlightSpec,
) -> Result<Box<dyn Query>> {
    let (field_name, raw_v) = single_entry(val, "term")?;
    let (term_val, boost) = if let Some(obj) = raw_v.as_object() {
        let v = obj
            .get("value")
            .ok_or_else(|| AppError::Invalid("term object requires 'value'".into()))?;
        let b = obj.get("boost").and_then(|x| x.as_f64()).map(|x| x as Score);
        (v, b)
    } else {
        (raw_v, None)
    };

    let Some(term) = build_exact_term(schema, field_name, term_val)? else {
        return Ok(Box::new(EmptyQuery));
    };

    if !filter_context {
        if let Some(s) = value_as_string(term_val) {
            hl.add_term(field_name, s.to_lowercase());
        }
    }

    let opt = if filter_context {
        IndexRecordOption::Basic
    } else {
        IndexRecordOption::WithFreqs
    };
    let q: Box<dyn Query> = Box::new(TermQuery::new(term, opt));
    Ok(apply_boost(q, boost))
}

fn compile_terms(
    val: &Value,
    schema: &CompiledSchema,
    _filter_context: bool,
) -> Result<Box<dyn Query>> {
    let obj = val
        .as_object()
        .ok_or_else(|| AppError::Invalid("terms query must be an object".into()))?;
    let mut boost = None;
    let mut field_entry: Option<(&str, &Value)> = None;
    for (k, v) in obj {
        if k == "boost" {
            boost = v.as_f64().map(|x| x as Score);
        } else if field_entry.is_none() {
            field_entry = Some((k.as_str(), v));
        } else {
            return Err(AppError::Invalid("terms query accepts only one field".into()));
        }
    }
    let (field_name, arr_val) =
        field_entry.ok_or_else(|| AppError::Invalid("terms query requires a field".into()))?;
    let arr = arr_val
        .as_array()
        .ok_or_else(|| AppError::Invalid("terms values must be an array".into()))?;
    if arr.is_empty() {
        return Ok(Box::new(EmptyQuery));
    }

    let mut terms = Vec::with_capacity(arr.len());
    for v in arr {
        if let Some(t) = build_exact_term(schema, field_name, v)? {
            terms.push(t);
        }
    }
    if terms.is_empty() {
        return Ok(Box::new(EmptyQuery));
    }
    let q: Box<dyn Query> = Box::new(TermSetQuery::new(terms));
    Ok(apply_boost(q, boost))
}

fn compile_ids(val: &Value, schema: &CompiledSchema) -> Result<Box<dyn Query>> {
    let obj = val
        .as_object()
        .ok_or_else(|| AppError::Invalid("ids query must be an object".into()))?;
    let arr = obj
        .get("values")
        .and_then(|v| v.as_array())
        .ok_or_else(|| AppError::Invalid("ids query requires 'values' array".into()))?;
    if arr.is_empty() {
        return Ok(Box::new(EmptyQuery));
    }
    let terms: Vec<Term> = arr
        .iter()
        .filter_map(value_as_string)
        .map(|s| Term::from_field_text(schema.id_field, &s))
        .collect();
    if terms.is_empty() {
        return Ok(Box::new(EmptyQuery));
    }
    Ok(Box::new(TermSetQuery::new(terms)))
}

fn compile_range(
    val: &Value,
    schema: &CompiledSchema,
    fast_field_cache: Option<&Arc<FastFieldCache>>,
) -> Result<Box<dyn Query>> {
    let (field_name, raw_v) = single_entry(val, "range")?;
    let obj = raw_v
        .as_object()
        .ok_or_else(|| AppError::Invalid("range clause must be an object".into()))?;
    let boost = obj
        .get("boost")
        .and_then(|v| v.as_f64())
        .map(|b| b as Score);

    let Some(spec) = schema.field_spec(field_name) else {
        return Ok(Box::new(EmptyQuery));
    };
    let Some(handle) = schema.field_handle(field_name) else {
        return Ok(Box::new(EmptyQuery));
    };

    // Fast path: for fast-field Date / I64 / F64 fields, use CachedFastFieldRangeQuery with
    // O(1) segment min/max pruning, cached columnar handles, and lazy `scorer_danger` point
    // lookups (avoiding both eager doc_id=0 scans and full-segment bitset materialization).
    if spec.fast {
        if let Some(cache) = fast_field_cache {
            match spec.kind {
                FieldKind::Date => {
                    let lower = if let Some(v) = obj.get("gte") {
                        Bound::Included(
                            parse_date_value(v, false).ok_or_else(|| {
                                AppError::Invalid(format!("invalid date range bound: {v}"))
                            })?,
                        )
                    } else if let Some(v) = obj.get("gt") {
                        Bound::Excluded(
                            parse_date_value(v, true).ok_or_else(|| {
                                AppError::Invalid(format!("invalid date range bound: {v}"))
                            })?,
                        )
                    } else {
                        Bound::Unbounded
                    };
                    let upper = if let Some(v) = obj.get("lte") {
                        Bound::Included(
                            parse_date_value(v, true).ok_or_else(|| {
                                AppError::Invalid(format!("invalid date range bound: {v}"))
                            })?,
                        )
                    } else if let Some(v) = obj.get("lt") {
                        Bound::Excluded(
                            parse_date_value(v, false).ok_or_else(|| {
                                AppError::Invalid(format!("invalid date range bound: {v}"))
                            })?,
                        )
                    } else {
                        Bound::Unbounded
                    };
                    let q: Box<dyn Query> = Box::new(CachedFastFieldRangeQuery::new(
                        field_name,
                        CachedRangeBounds::Date { lower, upper },
                        Arc::clone(cache),
                    ));
                    return Ok(apply_boost(q, boost));
                }
                FieldKind::I64 => {
                    let lower = if let Some(v) = obj.get("gte") {
                        Bound::Included(
                            value_as_i64(v).ok_or_else(|| {
                                AppError::Invalid(format!("invalid i64 range bound: {v}"))
                            })?,
                        )
                    } else if let Some(v) = obj.get("gt") {
                        Bound::Excluded(
                            value_as_i64(v).ok_or_else(|| {
                                AppError::Invalid(format!("invalid i64 range bound: {v}"))
                            })?,
                        )
                    } else {
                        Bound::Unbounded
                    };
                    let upper = if let Some(v) = obj.get("lte") {
                        Bound::Included(
                            value_as_i64(v).ok_or_else(|| {
                                AppError::Invalid(format!("invalid i64 range bound: {v}"))
                            })?,
                        )
                    } else if let Some(v) = obj.get("lt") {
                        Bound::Excluded(
                            value_as_i64(v).ok_or_else(|| {
                                AppError::Invalid(format!("invalid i64 range bound: {v}"))
                            })?,
                        )
                    } else {
                        Bound::Unbounded
                    };
                    let q: Box<dyn Query> = Box::new(CachedFastFieldRangeQuery::new(
                        field_name,
                        CachedRangeBounds::I64 { lower, upper },
                        Arc::clone(cache),
                    ));
                    return Ok(apply_boost(q, boost));
                }
                FieldKind::F64 => {
                    let lower = if let Some(v) = obj.get("gte") {
                        Bound::Included(
                            value_as_f64(v).ok_or_else(|| {
                                AppError::Invalid(format!("invalid f64 range bound: {v}"))
                            })?,
                        )
                    } else if let Some(v) = obj.get("gt") {
                        Bound::Excluded(
                            value_as_f64(v).ok_or_else(|| {
                                AppError::Invalid(format!("invalid f64 range bound: {v}"))
                            })?,
                        )
                    } else {
                        Bound::Unbounded
                    };
                    let upper = if let Some(v) = obj.get("lte") {
                        Bound::Included(
                            value_as_f64(v).ok_or_else(|| {
                                AppError::Invalid(format!("invalid f64 range bound: {v}"))
                            })?,
                        )
                    } else if let Some(v) = obj.get("lt") {
                        Bound::Excluded(
                            value_as_f64(v).ok_or_else(|| {
                                AppError::Invalid(format!("invalid f64 range bound: {v}"))
                            })?,
                        )
                    } else {
                        Bound::Unbounded
                    };
                    let q: Box<dyn Query> = Box::new(CachedFastFieldRangeQuery::new(
                        field_name,
                        CachedRangeBounds::F64 { lower, upper },
                        Arc::clone(cache),
                    ));
                    return Ok(apply_boost(q, boost));
                }
                FieldKind::Bool => {
                    return Err(AppError::Invalid("range not supported on boolean field".into()));
                }
                FieldKind::Keyword | FieldKind::Text => {}
            }
        }
    }

    let lower = if let Some(v) = obj.get("gte") {
        Bound::Included(build_range_bound_term(handle, spec.kind, v, false)?)
    } else if let Some(v) = obj.get("gt") {
        // For bare YYYY-MM-DD dates, `gt: "2026-11-04"` starts after end of Nov 4.
        Bound::Excluded(build_range_bound_term(handle, spec.kind, v, true)?)
    } else {
        Bound::Unbounded
    };

    let upper = if let Some(v) = obj.get("lte") {
        // For bare YYYY-MM-DD dates, `lte: "2026-11-04"` includes the full UTC day.
        Bound::Included(build_range_bound_term(handle, spec.kind, v, true)?)
    } else if let Some(v) = obj.get("lt") {
        Bound::Excluded(build_range_bound_term(handle, spec.kind, v, false)?)
    } else {
        Bound::Unbounded
    };

    let q: Box<dyn Query> = Box::new(RangeQuery::new(lower, upper));
    Ok(apply_boost(q, boost))
}

fn build_range_bound_term(
    field: tantivy::schema::Field,
    kind: FieldKind,
    val: &Value,
    end_of_day: bool,
) -> Result<Term> {
    match kind {
        FieldKind::I64 => {
            let n = value_as_i64(val)
                .ok_or_else(|| AppError::Invalid(format!("invalid i64 range bound: {val}")))?;
            Ok(Term::from_field_i64(field, n))
        }
        FieldKind::F64 => {
            let n = value_as_f64(val)
                .ok_or_else(|| AppError::Invalid(format!("invalid f64 range bound: {val}")))?;
            Ok(Term::from_field_f64(field, n))
        }
        FieldKind::Date => {
            let dt = parse_date_value(val, end_of_day)
                .ok_or_else(|| AppError::Invalid(format!("invalid date range bound: {val}")))?;
            Ok(Term::from_field_date(field, dt))
        }
        FieldKind::Keyword | FieldKind::Text => {
            let s = value_as_string(val)
                .ok_or_else(|| AppError::Invalid(format!("invalid string range bound: {val}")))?;
            Ok(Term::from_field_text(field, &s))
        }
        FieldKind::Bool => Err(AppError::Invalid("range not supported on boolean field".into())),
    }
}

fn compile_exists(val: &Value, schema: &CompiledSchema) -> Result<Box<dyn Query>> {
    let field_name = val
        .as_object()
        .and_then(|o| o.get("field"))
        .and_then(|v| v.as_str())
        .ok_or_else(|| AppError::Invalid("exists query requires 'field'".into()))?;
    let term = Term::from_field_text(schema.exists_field, field_name);
    Ok(Box::new(TermQuery::new(term, IndexRecordOption::Basic)))
}

fn compile_prefix(
    val: &Value,
    schema: &CompiledSchema,
    filter_context: bool,
    hl: &mut HighlightSpec,
) -> Result<Box<dyn Query>> {
    let (field_name, raw_v) = single_entry(val, "prefix")?;
    let (mut prefix, case_insensitive, boost) = if let Some(obj) = raw_v.as_object() {
        let p = obj
            .get("value")
            .and_then(|v| v.as_str())
            .ok_or_else(|| AppError::Invalid("prefix object requires 'value'".into()))?;
        let ci = obj
            .get("case_insensitive")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let b = obj.get("boost").and_then(|v| v.as_f64()).map(|x| x as Score);
        (p.to_string(), ci, b)
    } else if let Some(p) = raw_v.as_str() {
        (p.to_string(), false, None)
    } else {
        return Err(AppError::Invalid("prefix value must be string or object".into()));
    };

    let Some(handle) = schema.field_handle(field_name) else {
        return Ok(Box::new(EmptyQuery));
    };
    let spec = schema.field_spec(field_name);
    let lower_field = spec
        .map(|s| s.kind == FieldKind::Text || s.lowercase_normalizer)
        .unwrap_or(false);
    if lower_field || case_insensitive {
        prefix = prefix.to_lowercase();
    }

    if !filter_context {
        hl.add_prefix(field_name, prefix.to_lowercase());
    }

    let pattern = if case_insensitive && !lower_field {
        format!("(?i){}.*", escape_regex(&prefix))
    } else {
        format!("{}.*", escape_regex(&prefix))
    };
    let q: Box<dyn Query> = Box::new(
        RegexQuery::from_pattern(&pattern, handle)
            .map_err(|e| AppError::Invalid(format!("invalid prefix pattern: {e}")))?,
    );
    Ok(apply_boost(q, boost))
}

fn compile_wildcard(
    val: &Value,
    schema: &CompiledSchema,
    _filter_context: bool,
) -> Result<Box<dyn Query>> {
    let (field_name, raw_v) = single_entry(val, "wildcard")?;
    let (mut raw_pat, case_insensitive, boost) = if let Some(obj) = raw_v.as_object() {
        let p = obj
            .get("value")
            .or_else(|| obj.get("wildcard"))
            .and_then(|v| v.as_str())
            .ok_or_else(|| AppError::Invalid("wildcard requires 'value'".into()))?;
        let ci = obj
            .get("case_insensitive")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let b = obj.get("boost").and_then(|v| v.as_f64()).map(|x| x as Score);
        (p.to_string(), ci, b)
    } else if let Some(p) = raw_v.as_str() {
        (p.to_string(), false, None)
    } else {
        return Err(AppError::Invalid("wildcard must be string or object".into()));
    };

    let Some(handle) = schema.field_handle(field_name) else {
        return Ok(Box::new(EmptyQuery));
    };
    let spec = schema.field_spec(field_name);
    if spec.map(|s| s.kind == FieldKind::Text || s.lowercase_normalizer).unwrap_or(false) {
        raw_pat = raw_pat.to_lowercase();
    }
    let regex_str = wildcard_to_regex(&raw_pat, case_insensitive);
    let q: Box<dyn Query> = Box::new(
        RegexQuery::from_pattern(&regex_str, handle)
            .map_err(|e| AppError::Invalid(format!("invalid wildcard: {e}")))?,
    );
    Ok(apply_boost(q, boost))
}

fn compile_match(
    val: &Value,
    schema: &CompiledSchema,
    index: &Index,
    filter_context: bool,
    in_conjunction: bool,
    hl: &mut HighlightSpec,
) -> Result<Box<dyn Query>> {
    let (field_name, raw_v) = single_entry(val, "match")?;
    let (query_val, operator_and, boost, fuzziness, min_should_raw, analyzer_override) =
        if let Some(obj) = raw_v.as_object() {
            let qv = obj
                .get("query")
                .ok_or_else(|| AppError::Invalid("match object requires 'query'".into()))?;
            let op = obj
                .get("operator")
                .and_then(|v| v.as_str())
                .map(|s| s.eq_ignore_ascii_case("and"))
                .unwrap_or(false);
            let b = obj.get("boost").and_then(|v| v.as_f64()).map(|x| x as Score);
            let fuzz = obj.get("fuzziness");
            let msm = obj.get("minimum_should_match");
            let an = obj.get("analyzer").and_then(|v| v.as_str());
            (qv, op, b, fuzz, msm, an)
        } else {
            (raw_v, false, None, None, None, None)
        };

    let Some(spec) = schema.field_spec(field_name) else {
        return Ok(Box::new(EmptyQuery));
    };
    let Some(handle) = schema.field_handle(field_name) else {
        return Ok(Box::new(EmptyQuery));
    };

    if spec.kind != FieldKind::Text {
        let Some(term) = build_exact_term(schema, field_name, query_val)? else {
            return Ok(Box::new(EmptyQuery));
        };
        let q: Box<dyn Query> = Box::new(TermQuery::new(term, IndexRecordOption::WithFreqs));
        return Ok(apply_boost(q, boost));
    }

    let text = value_as_string(query_val).unwrap_or_default();
    let analyzer = analyzer_override
        .or(spec.analyzer.as_deref())
        .unwrap_or("standard");
    let tokens = analyze_terms(index, analyzer, &text);
    if tokens.is_empty() {
        return Ok(Box::new(EmptyQuery));
    }

    let mut subqueries: Vec<(Occur, Box<dyn Query>)> = Vec::with_capacity(tokens.len());
    let mut exact_terms: Vec<(Term, IndexRecordOption)> = Vec::with_capacity(tokens.len());
    let mut any_fuzzy = false;
    let occur = if operator_and {
        Occur::Must
    } else {
        Occur::Should
    };
    let rec_opt = if filter_context {
        IndexRecordOption::Basic
    } else {
        IndexRecordOption::WithFreqs
    };

    for (_, tok) in tokens {
        if !filter_context {
            hl.add_term(field_name, tok.clone());
        }
        let term = Term::from_field_text(handle, &tok);
        let dist = resolve_fuzziness(fuzziness, tok.len())?;
        let sub: Box<dyn Query> = if dist > 0 {
            any_fuzzy = true;
            Box::new(FuzzyTermQuery::new(term, dist, true))
        } else {
            exact_terms.push((term.clone(), rec_opt));
            Box::new(TermQuery::new(term, rec_opt))
        };
        subqueries.push((occur, sub));
    }

    if subqueries.len() == 1 {
        return Ok(apply_boost(subqueries.pop().unwrap().1, boost));
    }

    if !operator_and {
        let min_m = parse_min_should_match(min_should_raw, subqueries.len(), false)?;
        if min_m > subqueries.len() {
            return Ok(Box::new(EmptyQuery));
        }
        if in_conjunction && !any_fuzzy && min_m <= 1 && exact_terms.len() <= 32 {
            return Ok(apply_boost(
                Box::new(SeekableTermUnionQuery::new(exact_terms)),
                boost,
            ));
        }
        let mut bq = BooleanQuery::new(subqueries);
        if min_m > 0 {
            bq.set_minimum_number_should_match(min_m);
        }
        return Ok(apply_boost(Box::new(bq), boost));
    }

    let bq = BooleanQuery::new(subqueries);
    Ok(apply_boost(Box::new(bq), boost))
}

fn compile_match_phrase(
    val: &Value,
    schema: &CompiledSchema,
    index: &Index,
    filter_context: bool,
    hl: &mut HighlightSpec,
) -> Result<Box<dyn Query>> {
    let (field_name, raw_v) = single_entry(val, "match_phrase")?;
    let (text, slop, boost, analyzer_override) = if let Some(obj) = raw_v.as_object() {
        let q = obj
            .get("query")
            .and_then(|v| v.as_str())
            .ok_or_else(|| AppError::Invalid("match_phrase requires 'query' string".into()))?;
        let s = obj.get("slop").and_then(|v| v.as_u64()).unwrap_or(0) as u32;
        let b = obj.get("boost").and_then(|v| v.as_f64()).map(|x| x as Score);
        let an = obj.get("analyzer").and_then(|v| v.as_str());
        (q, s, b, an)
    } else if let Some(q) = raw_v.as_str() {
        (q, 0, None, None)
    } else {
        return Err(AppError::Invalid(
            "match_phrase must be a string or object".into(),
        ));
    };

    let Some(spec) = schema.field_spec(field_name) else {
        return Ok(Box::new(EmptyQuery));
    };
    let Some(handle) = schema.field_handle(field_name) else {
        return Ok(Box::new(EmptyQuery));
    };
    let analyzer = analyzer_override
        .or(spec.analyzer.as_deref())
        .unwrap_or("standard");
    let tokens = analyze_terms(index, analyzer, text);
    if tokens.is_empty() {
        return Ok(Box::new(EmptyQuery));
    }

    if !filter_context {
        let phrase_words: Vec<String> = tokens.iter().map(|(_, t)| t.clone()).collect();
        hl.add_phrase(field_name, phrase_words, slop as usize, false);
    }

    if tokens.len() == 1 {
        let term = Term::from_field_text(handle, &tokens[0].1);
        return Ok(apply_boost(
            Box::new(TermQuery::new(term, IndexRecordOption::WithFreqs)),
            boost,
        ));
    }

    let terms_with_offset: Vec<(usize, Term)> = tokens
        .into_iter()
        .map(|(pos, tok)| (pos, Term::from_field_text(handle, &tok)))
        .collect();
    let mut pq = PhraseQuery::new_with_offset(terms_with_offset);
    pq.set_slop(slop);
    Ok(apply_boost(Box::new(pq), boost))
}

fn compile_match_phrase_prefix(
    val: &Value,
    schema: &CompiledSchema,
    index: &Index,
    filter_context: bool,
    hl: &mut HighlightSpec,
) -> Result<Box<dyn Query>> {
    let (field_name, raw_v) = single_entry(val, "match_phrase_prefix")?;
    let (text, max_expansions, slop, analyzer_override, boost) = if let Some(obj) = raw_v.as_object() {
        let q = obj
            .get("query")
            .and_then(|v| v.as_str())
            .ok_or_else(|| AppError::Invalid("match_phrase_prefix requires 'query'".into()))?;
        let me = obj
            .get("max_expansions")
            .and_then(|v| v.as_u64())
            .unwrap_or(50) as u32;
        let sl = obj.get("slop").and_then(|v| v.as_u64()).unwrap_or(0) as u32;
        let an = obj.get("analyzer").and_then(|v| v.as_str());
        let b = obj.get("boost").and_then(|v| v.as_f64()).map(|x| x as Score);
        (q, me, sl, an, b)
    } else if let Some(q) = raw_v.as_str() {
        (q, 50, 0, None, None)
    } else {
        return Err(AppError::Invalid(
            "match_phrase_prefix must be string or object".into(),
        ));
    };

    let Some(spec) = schema.field_spec(field_name) else {
        return Ok(Box::new(EmptyQuery));
    };
    let Some(handle) = schema.field_handle(field_name) else {
        return Ok(Box::new(EmptyQuery));
    };
    let analyzer = analyzer_override
        .or(spec.analyzer.as_deref())
        .unwrap_or("standard");
    let tokens = analyze_terms(index, analyzer, text);
    if tokens.is_empty() {
        return Ok(Box::new(EmptyQuery));
    }

    if !filter_context {
        let phrase_words: Vec<String> = tokens.iter().map(|(_, t)| t.clone()).collect();
        hl.add_phrase(field_name, phrase_words, slop as usize, true);
    }

    let terms_with_offset: Vec<(usize, Term)> = tokens
        .into_iter()
        .map(|(pos, tok)| (pos, Term::from_field_text(handle, &tok)))
        .collect();
    let mut ppq = ScoredPhrasePrefixQuery::new_with_offset(terms_with_offset);
    ppq.set_max_expansions(max_expansions);
    ppq.set_slop(slop);
    Ok(apply_boost(Box::new(ppq), boost))
}

fn compile_multi_match(
    val: &Value,
    schema: &CompiledSchema,
    index: &Index,
    filter_context: bool,
    hl: &mut HighlightSpec,
) -> Result<Box<dyn Query>> {
    let obj = val
        .as_object()
        .ok_or_else(|| AppError::Invalid("multi_match must be an object".into()))?;
    let query_text = obj
        .get("query")
        .and_then(|v| v.as_str())
        .ok_or_else(|| AppError::Invalid("multi_match requires 'query'".into()))?;
    let fields = obj
        .get("fields")
        .and_then(|v| v.as_array())
        .ok_or_else(|| AppError::Invalid("multi_match requires 'fields' array".into()))?;
    let mode = obj
        .get("type")
        .and_then(|v| v.as_str())
        .unwrap_or("best_fields");
    if !matches!(
        mode,
        "best_fields" | "most_fields" | "phrase" | "phrase_prefix"
    ) {
        return Err(AppError::Invalid(format!(
            "unsupported multi_match type '{mode}'"
        )));
    }
    let tie_breaker = match obj.get("tie_breaker") {
        Some(v) if !v.is_null() => {
            let tb = v
                .as_f64()
                .ok_or_else(|| AppError::Invalid("multi_match tie_breaker must be numeric".into()))?;
            if !(0.0..=1.0).contains(&tb) {
                return Err(AppError::Invalid(
                    "multi_match tie_breaker must be in [0.0, 1.0]".into(),
                ));
            }
            tb as Score
        }
        _ => 0.0,
    };
    let boost = obj
        .get("boost")
        .and_then(|v| v.as_f64())
        .map(|b| b as Score);

    let mut sub_queries: Vec<Box<dyn Query>> = Vec::new();
    for f_val in fields {
        let Some(f_str) = f_val.as_str() else {
            continue;
        };
        let (fname, fboost) = parse_field_boost(f_str);
        let mut inner = serde_json::Map::new();
        inner.insert("query".into(), Value::String(query_text.to_string()));
        if let Some(op) = obj.get("operator") {
            inner.insert("operator".into(), op.clone());
        }
        if let Some(msm) = obj.get("minimum_should_match") {
            inner.insert("minimum_should_match".into(), msm.clone());
        }
        if let Some(fuzz) = obj.get("fuzziness") {
            inner.insert("fuzziness".into(), fuzz.clone());
        }
        if let Some(slop) = obj.get("slop") {
            inner.insert("slop".into(), slop.clone());
        }
        if let Some(me) = obj.get("max_expansions") {
            inner.insert("max_expansions".into(), me.clone());
        }
        if let Some(fb) = fboost {
            inner.insert("boost".into(), Value::from(fb));
        }
        let mut wrapper = serde_json::Map::new();
        wrapper.insert(fname.to_string(), Value::Object(inner));
        let sub = match mode {
            "phrase" => {
                compile_match_phrase(&Value::Object(wrapper), schema, index, filter_context, hl)?
            }
            "phrase_prefix" => compile_match_phrase_prefix(
                &Value::Object(wrapper),
                schema,
                index,
                filter_context,
                hl,
            )?,
            _ => compile_match(&Value::Object(wrapper), schema, index, filter_context, false, hl)?,
        };
        sub_queries.push(sub);
    }

    if sub_queries.is_empty() {
        return Ok(Box::new(EmptyQuery));
    }
    if sub_queries.len() == 1 {
        return Ok(apply_boost(sub_queries.pop().unwrap(), boost));
    }

    let combined: Box<dyn Query> = if mode == "most_fields" {
        let clauses = sub_queries
            .into_iter()
            .map(|q| (Occur::Should, q))
            .collect();
        let mut bq = BooleanQuery::new(clauses);
        bq.set_minimum_number_should_match(1);
        Box::new(bq)
    } else {
        // ES `best_fields`, `phrase`, and `phrase_prefix` score via DisMax (max + tie_breaker * others).
        Box::new(DisjunctionMaxQuery::with_tie_breaker(
            sub_queries,
            tie_breaker,
        ))
    };
    Ok(apply_boost(combined, boost))
}

fn compile_intervals(
    val: &Value,
    schema: &CompiledSchema,
    index: &Index,
    filter_context: bool,
    hl: &mut HighlightSpec,
) -> Result<Box<dyn Query>> {
    let obj = val
        .as_object()
        .ok_or_else(|| AppError::Invalid("intervals query must be an object".into()))?;
    let mut top_boost: Option<Score> = None;
    let mut field_entry: Option<(&str, &Value)> = None;
    for (k, v) in obj {
        if k == "boost" {
            let b = v
                .as_f64()
                .ok_or_else(|| AppError::Invalid("intervals boost must be numeric".into()))?;
            if !b.is_finite() || b < 0.0 {
                return Err(AppError::Invalid(
                    "intervals boost must be finite nonnegative".into(),
                ));
            }
            top_boost = Some(b as Score);
        } else if field_entry.is_none() {
            field_entry = Some((k.as_str(), v));
        } else {
            return Err(AppError::Invalid(
                "intervals query must specify exactly one field".into(),
            ));
        }
    }
    let (field_name, rule_val) = field_entry
        .ok_or_else(|| AppError::Invalid("intervals query requires a field".into()))?;
    let rule = rule_val
        .as_object()
        .ok_or_else(|| AppError::Invalid("intervals rule must be an object".into()))?;

    let Some(spec) = schema.field_spec(field_name) else {
        return Ok(Box::new(EmptyQuery));
    };
    let Some(handle) = schema.field_handle(field_name) else {
        return Ok(Box::new(EmptyQuery));
    };
    let analyzer = spec.analyzer.as_deref().unwrap_or("standard");
    let rule_boost = rule
        .get("boost")
        .and_then(|v| v.as_f64())
        .map(|b| b as Score)
        .unwrap_or(1.0);
    let boost = top_boost.unwrap_or(1.0) * rule_boost;

    if let Some(match_rule) = rule.get("match").and_then(|v| v.as_object()) {
        let query_str = match_rule
            .get("query")
            .and_then(|v| v.as_str())
            .ok_or_else(|| AppError::Invalid("intervals.match requires 'query'".into()))?;
        let ordered = match_rule
            .get("ordered")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let max_gaps = match_rule
            .get("max_gaps")
            .and_then(|v| v.as_i64())
            .unwrap_or(-1);
        if max_gaps > 50 {
            return Err(AppError::Invalid(
                "intervals max_gaps must not exceed 50".into(),
            ));
        }
        let tokens = analyze_terms(index, analyzer, query_str);
        if tokens.is_empty() {
            return Ok(Box::new(EmptyQuery));
        }

        if !filter_context {
            let words: Vec<String> = tokens.iter().map(|(_, t)| t.clone()).collect();
            if ordered && max_gaps == 0 {
                hl.add_phrase(field_name, words, 0, false);
            } else {
                for w in words {
                    hl.add_term(field_name, w);
                }
            }
        }

        if tokens.len() == 1 {
            let term = Term::from_field_text(handle, &tokens[0].1);
            return Ok(apply_boost(
                Box::new(TermQuery::new(term, IndexRecordOption::WithFreqs)),
                Some(boost),
            ));
        }

        // Fast path: exact ordered phrase (max_gaps == 0) uses Tantivy's native PhraseQuery!
        if ordered && max_gaps == 0 {
            let terms_with_offset: Vec<(usize, Term)> = tokens
                .into_iter()
                .map(|(pos, tok)| (pos, Term::from_field_text(handle, &tok)))
                .collect();
            let pq = PhraseQuery::new_with_offset(terms_with_offset);
            return Ok(apply_boost(Box::new(pq), Some(boost)));
        }

        let leaves: Vec<IntervalLeafTerm> = tokens
            .into_iter()
            .map(|(_, tok)| IntervalLeafTerm::Exact(Term::from_field_text(handle, &tok)))
            .collect();
        let gaps = if max_gaps < 0 { 10_000 } else { max_gaps as u32 };
        return Ok(Box::new(IntervalsQuery::new(
            handle, leaves, ordered, gaps, boost,
        )));
    }

    if let Some(prefix_rule) = rule.get("prefix").and_then(|v| v.as_object()) {
        let p = prefix_rule
            .get("prefix")
            .and_then(|v| v.as_str())
            .ok_or_else(|| AppError::Invalid("intervals.prefix requires 'prefix'".into()))?
            .to_lowercase();
        if !filter_context {
            hl.add_prefix(field_name, p.clone());
        }
        let pattern = format!("{}.*", escape_regex(&p));
        let q: Box<dyn Query> = Box::new(
            RegexQuery::from_pattern(&pattern, handle)
                .map_err(|e| AppError::Invalid(format!("invalid interval prefix: {e}")))?,
        );
        return Ok(apply_boost(q, Some(boost)));
    }

    if let Some(all_of) = rule.get("all_of").and_then(|v| v.as_object()) {
        let ordered = all_of
            .get("ordered")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let max_gaps = all_of
            .get("max_gaps")
            .and_then(|v| v.as_i64())
            .unwrap_or(-1);
        if max_gaps > 50 {
            return Err(AppError::Invalid(
                "intervals max_gaps must not exceed 50".into(),
            ));
        }
        let items = all_of
            .get("intervals")
            .and_then(|v| v.as_array())
            .ok_or_else(|| AppError::Invalid("intervals.all_of requires 'intervals' array".into()))?;
        if items.is_empty() {
            return Ok(Box::new(EmptyQuery));
        }

        let mut leaves = Vec::new();
        for item in items {
            let item_obj = item
                .as_object()
                .ok_or_else(|| AppError::Invalid("interval leaf must be an object".into()))?;
            if let Some(m) = item_obj.get("match").and_then(|v| v.as_object()) {
                if m.keys().any(|k| k != "query") {
                    return Err(AppError::Invalid(
                        "all_of match leaves accept only query text".into(),
                    ));
                }
                let qs = m
                    .get("query")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| AppError::Invalid("intervals leaf match requires 'query'".into()))?;
                let toks = analyze_terms(index, analyzer, qs);
                if toks.is_empty() {
                    return Ok(Box::new(EmptyQuery));
                }
                for (_, tok) in toks {
                    if !filter_context {
                        hl.add_term(field_name, tok.clone());
                    }
                    leaves.push(IntervalLeafTerm::Exact(Term::from_field_text(handle, &tok)));
                }
            } else if let Some(p) = item_obj.get("prefix").and_then(|v| v.as_object()) {
                let pref = p
                    .get("prefix")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| AppError::Invalid("intervals leaf prefix requires 'prefix'".into()))?
                    .to_lowercase();
                let max_exp = p
                    .get("max_expansions")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(128) as usize;
                if !filter_context {
                    hl.add_prefix(field_name, pref.clone());
                }
                leaves.push(IntervalLeafTerm::Prefix {
                    field: handle,
                    prefix: pref,
                    max_expansions: max_exp,
                });
            } else {
                return Err(AppError::Invalid(
                    "unsupported leaf inside intervals.all_of (expected match or prefix)".into(),
                ));
            }
        }

        if leaves.is_empty() {
            return Ok(Box::new(EmptyQuery));
        }
        let gaps = if max_gaps < 0 { 10_000 } else { max_gaps as u32 };
        return Ok(Box::new(IntervalsQuery::new(
            handle, leaves, ordered, gaps, boost,
        )));
    }

    Err(AppError::Invalid(
        "intervals rule requires match, prefix, or all_of".into(),
    ))
}

#[allow(clippy::too_many_arguments)]
fn compile_nested(
    val: &Value,
    schema: &CompiledSchema,
    index: &Index,
    filter_context: bool,
    in_conjunction: bool,
    hl: &mut HighlightSpec,
    runtime_error: &Arc<Mutex<Option<String>>>,
    fast_field_cache: Option<&Arc<FastFieldCache>>,
) -> Result<Box<dyn Query>> {
    // Nested objects are flattened into parent dotted fields (matching blevecloud & modeledge-go).
    let obj = val
        .as_object()
        .ok_or_else(|| AppError::Invalid("nested query must be an object".into()))?;
    let inner = obj
        .get("query")
        .ok_or_else(|| AppError::Invalid("nested query requires 'query'".into()))?;
    compile_clause_inner(
        inner,
        schema,
        index,
        filter_context,
        in_conjunction,
        hl,
        runtime_error,
        fast_field_cache,
    )
}

fn compile_query_string(
    val: &Value,
    schema: &CompiledSchema,
    index: &Index,
    filter_context: bool,
    hl: &mut HighlightSpec,
) -> Result<Box<dyn Query>> {
    let obj = val
        .as_object()
        .ok_or_else(|| AppError::Invalid("query_string must be an object".into()))?;
    let raw_query = obj
        .get("query")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim();
    let boost = obj
        .get("boost")
        .and_then(|v| v.as_f64())
        .map(|b| b as Score);

    if raw_query.is_empty() {
        return Ok(Box::new(EmptyQuery));
    }
    if raw_query == "*" || raw_query == "*:*" {
        return Ok(apply_boost(Box::new(AllQuery), boost));
    }

    let default_field_name = obj.get("default_field").and_then(|v| v.as_str());
    let default_fields: Vec<tantivy::schema::Field> = if let Some(df) = default_field_name {
        match schema.field_handle(df) {
            Some(f) => vec![f],
            None => return Ok(Box::new(EmptyQuery)),
        }
    } else {
        schema
            .spec
            .fields
            .iter()
            .filter(|(_, s)| s.kind == FieldKind::Text && s.indexed)
            .filter_map(|(name, _)| schema.field_handle(name))
            .collect()
    };

    if default_fields.is_empty() {
        return Ok(Box::new(EmptyQuery));
    }

    if !filter_context {
        extract_query_string_highlights(raw_query, default_field_name, schema, index, hl);
    }

    let mut parser = QueryParser::for_index(index, default_fields);
    if obj
        .get("default_operator")
        .and_then(|v| v.as_str())
        .map(|s| s.eq_ignore_ascii_case("and"))
        .unwrap_or(false)
    {
        parser.set_conjunction_by_default();
    }

    let (parsed, _errs) = parser.parse_query_lenient(raw_query);
    Ok(apply_boost(parsed, boost))
}

fn extract_query_string_highlights(
    raw_query: &str,
    default_field: Option<&str>,
    schema: &CompiledSchema,
    index: &Index,
    hl: &mut HighlightSpec,
) {
    let bytes = raw_query.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut next_negated = false;

    while i < len {
        // Skip whitespace and grouping parens
        while i < len && (bytes[i].is_ascii_whitespace() || bytes[i] == b'(' || bytes[i] == b')') {
            i += 1;
        }
        if i >= len {
            break;
        }

        // Check leading +/- sign
        let mut negated = next_negated;
        next_negated = false;
        if bytes[i] == b'-' {
            negated = true;
            i += 1;
        } else if bytes[i] == b'+' {
            i += 1;
        }
        if i >= len {
            break;
        }

        // Check for optional `field:` prefix before either a quoted phrase or bare token.
        let mut field_override: Option<&str> = None;
        if bytes[i] != b'"' {
            let start = i;
            while i < len
                && !bytes[i].is_ascii_whitespace()
                && bytes[i] != b'('
                && bytes[i] != b')'
                && bytes[i] != b'"'
                && bytes[i] != b':'
            {
                i += 1;
            }
            if i < len && bytes[i] == b':' {
                let cand = &raw_query[start..i];
                if schema.field_spec(cand).is_some() {
                    field_override = Some(cand);
                }
                i += 1; // consume ':'
            } else {
                // Plain unquoted token `raw_query[start..i]`
                let tok_str = &raw_query[start..i];
                if tok_str == "NOT" {
                    next_negated = true;
                    continue;
                }
                if matches!(tok_str, "AND" | "OR") || tok_str.is_empty() {
                    continue;
                }
                if !negated {
                    if let Some(target_field) = default_field {
                        add_qs_token_highlight(tok_str, target_field, schema, index, hl);
                    }
                }
                continue;
            }
        }

        if i >= len {
            break;
        }

        let target_field = field_override.or(default_field);

        if bytes[i] == b'"' {
            i += 1; // opening quote
            let qstart = i;
            while i < len && bytes[i] != b'"' {
                i += 1;
            }
            let phrase_text = &raw_query[qstart..i];
            if i < len && bytes[i] == b'"' {
                i += 1; // closing quote
            }
            // Optional ~slop suffix after closing quote
            let mut slop = 0usize;
            if i < len && bytes[i] == b'~' {
                i += 1;
                let sstart = i;
                while i < len && bytes[i].is_ascii_digit() {
                    i += 1;
                }
                if let Ok(s) = raw_query[sstart..i].parse::<usize>() {
                    slop = s;
                }
            }
            if !negated {
                if let Some(tf) = target_field {
                    let analyzer = schema
                        .field_spec(tf)
                        .and_then(|s| s.analyzer.as_deref())
                        .unwrap_or("standard");
                    let words: Vec<String> = analyze_terms(index, analyzer, phrase_text)
                        .into_iter()
                        .map(|(_, t)| t)
                        .collect();
                    hl.add_phrase(tf, words, slop, false);
                }
            }
        } else {
            let tstart = i;
            while i < len
                && !bytes[i].is_ascii_whitespace()
                && bytes[i] != b'('
                && bytes[i] != b')'
                && bytes[i] != b'"'
            {
                i += 1;
            }
            let tok_str = &raw_query[tstart..i];
            if !negated && !tok_str.is_empty() {
                if let Some(tf) = target_field {
                    add_qs_token_highlight(tok_str, tf, schema, index, hl);
                }
            }
        }
    }
}

fn add_qs_token_highlight(
    raw_tok: &str,
    field: &str,
    schema: &CompiledSchema,
    index: &Index,
    hl: &mut HighlightSpec,
) {
    // Strip optional boost suffix `^2.0`
    let base = raw_tok.split('^').next().unwrap_or(raw_tok);
    if let Some(prefix) = base.strip_suffix('*') {
        let p = prefix.trim().to_lowercase();
        if !p.is_empty() && !p.contains('*') && !p.contains('?') {
            hl.add_prefix(field, p);
        }
        return;
    }
    let analyzer = schema
        .field_spec(field)
        .and_then(|s| s.analyzer.as_deref())
        .unwrap_or("standard");
    for (_, tok) in analyze_terms(index, analyzer, base) {
        hl.add_term(field, tok);
    }
}

fn build_exact_term(
    schema: &CompiledSchema,
    field_name: &str,
    val: &Value,
) -> Result<Option<Term>> {
    if field_name == FIELD_ID {
        let Some(s) = value_as_string(val) else {
            return Ok(None);
        };
        return Ok(Some(Term::from_field_text(schema.id_field, &s)));
    }
    let Some(spec) = schema.field_spec(field_name) else {
        return Ok(None);
    };
    let Some(handle) = schema.field_handle(field_name) else {
        return Ok(None);
    };

    match spec.kind {
        FieldKind::Text => {
            let Some(s) = value_as_string(val) else {
                return Ok(None);
            };
            Ok(Some(Term::from_field_text(handle, &s)))
        }
        FieldKind::Keyword => {
            let Some(mut s) = value_as_string(val) else {
                return Ok(None);
            };
            if spec.lowercase_normalizer {
                s = s.to_lowercase();
            }
            Ok(Some(Term::from_field_text(handle, &s)))
        }
        FieldKind::I64 => {
            let n = value_as_i64(val)
                .ok_or_else(|| AppError::Invalid(format!("invalid integer term for '{field_name}': {val}")))?;
            Ok(Some(Term::from_field_i64(handle, n)))
        }
        FieldKind::F64 => {
            let n = value_as_f64(val)
                .ok_or_else(|| AppError::Invalid(format!("invalid float term for '{field_name}': {val}")))?;
            Ok(Some(Term::from_field_f64(handle, n)))
        }
        FieldKind::Bool => {
            let b = match val {
                Value::Bool(b) => *b,
                Value::String(s) if s.eq_ignore_ascii_case("true") => true,
                Value::String(s) if s.eq_ignore_ascii_case("false") => false,
                _ => {
                    return Err(AppError::Invalid(format!(
                        "invalid boolean term for '{field_name}': {val}"
                    )))
                }
            };
            Ok(Some(Term::from_field_bool(handle, b)))
        }
        FieldKind::Date => {
            let dt: DateTime = parse_date_value(val, false)
                .ok_or_else(|| AppError::Invalid(format!("invalid date term for '{field_name}': {val}")))?;
            Ok(Some(Term::from_field_date(handle, dt)))
        }
    }
}

fn single_entry<'a>(val: &'a Value, name: &str) -> Result<(&'a str, &'a Value)> {
    let obj = val
        .as_object()
        .ok_or_else(|| AppError::Invalid(format!("{name} query must be an object")))?;
    if obj.len() != 1 {
        return Err(AppError::Invalid(format!(
            "{name} query must specify exactly one field"
        )));
    }
    let (k, v) = obj.iter().next().unwrap();
    Ok((k.as_str(), v))
}

fn clause_list(v: &Value) -> Vec<&Value> {
    match v {
        Value::Array(arr) => arr.iter().collect(),
        Value::Null => Vec::new(),
        other => vec![other],
    }
}

fn apply_boost(q: Box<dyn Query>, boost: Option<Score>) -> Box<dyn Query> {
    match boost {
        Some(b) if (b - 1.0).abs() > f32::EPSILON => Box::new(BoostQuery::new(q, b)),
        _ => q,
    }
}

fn parse_min_should_match(
    raw: Option<&Value>,
    clause_count: usize,
    has_must_or_filter: bool,
) -> Result<usize> {
    let Some(v) = raw else {
        return Ok(if has_must_or_filter || clause_count == 0 {
            0
        } else {
            1
        });
    };
    match v {
        Value::Number(n) => {
            let i = n
                .as_i64()
                .ok_or_else(|| AppError::Invalid("minimum_should_match must be integer".into()))?;
            if i < 0 {
                return Err(AppError::Invalid(
                    "negative minimum_should_match not supported".into(),
                ));
            }
            Ok(i as usize)
        }
        Value::String(s) => {
            let trimmed = s.trim();
            if let Some(pct) = trimmed.strip_suffix('%') {
                let p: f64 = pct
                    .parse()
                    .map_err(|_| AppError::Invalid(format!("invalid percentage '{s}'")))?;
                if !(0.0..=100.0).contains(&p) {
                    return Err(AppError::Invalid(format!(
                        "minimum_should_match percentage out of range: '{s}'"
                    )));
                }
                Ok(((clause_count as f64) * (p / 100.0)).floor() as usize)
            } else {
                let n: i64 = trimmed
                    .parse()
                    .map_err(|_| AppError::Invalid(format!("invalid minimum_should_match '{s}'")))?;
                if n < 0 {
                    return Err(AppError::Invalid(
                        "negative minimum_should_match not supported".into(),
                    ));
                }
                Ok(n as usize)
            }
        }
        _ => Err(AppError::Invalid(
            "minimum_should_match must be integer or string".into(),
        )),
    }
}

fn resolve_fuzziness(raw: Option<&Value>, token_len: usize) -> Result<u8> {
    let Some(v) = raw else {
        return Ok(0);
    };
    match v {
        Value::Number(n) => match n.as_u64() {
            Some(0) => Ok(0),
            Some(1) => Ok(1),
            Some(2) => Ok(2),
            _ => Err(AppError::Invalid("fuzziness must be 0, 1, 2, or AUTO".into())),
        },
        Value::String(s) => match s.trim().to_ascii_uppercase().as_str() {
            "0" => Ok(0),
            "1" => Ok(1),
            "2" => Ok(2),
            "AUTO" => Ok(if token_len <= 2 {
                0
            } else if token_len <= 5 {
                1
            } else {
                2
            }),
            _ => Err(AppError::Invalid(format!("unsupported fuzziness '{s}'"))),
        },
        _ => Err(AppError::Invalid("invalid fuzziness value".into())),
    }
}

fn parse_field_boost(s: &str) -> (&str, Option<f64>) {
    if let Some((field, boost_str)) = s.rsplit_once('^') {
        if let Ok(b) = boost_str.parse::<f64>() {
            return (field, Some(b));
        }
    }
    (s, None)
}

fn escape_regex(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 8);
    for ch in s.chars() {
        if matches!(
            ch,
            '\\' | '.' | '+' | '*' | '?' | '(' | ')' | '|' | '[' | ']' | '{' | '}' | '^' | '$'
        ) {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

fn wildcard_to_regex(pat: &str, case_insensitive: bool) -> String {
    let mut out = String::with_capacity(pat.len() * 2 + 4);
    if case_insensitive {
        out.push_str("(?i)");
    }
    for ch in pat.chars() {
        match ch {
            '*' => out.push_str(".*"),
            '?' => out.push('.'),
            '\\' | '.' | '+' | '(' | ')' | '|' | '[' | ']' | '{' | '}' | '^' | '$' => {
                out.push('\\');
                out.push(ch);
            }
            c => out.push(c),
        }
    }
    out
}
