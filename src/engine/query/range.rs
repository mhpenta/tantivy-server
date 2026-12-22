use std::ops::Bound;
use std::sync::Arc;

use serde_json::{Map, Value};
use tantivy::query::{EmptyQuery, Query, RangeQuery};
use tantivy::schema::Field;
use tantivy::{DateTime, Score, Term};

use super::fast_range::{CachedFastFieldRangeQuery, CachedRangeBounds};
use super::inverted_range::{InvertedRangeBounds, LazyInvertedRangeQuery};
use super::{apply_boost, single_entry, CompileContext, RuntimeQueryError};
use crate::engine::fast_field_cache::FastFieldCache;
use crate::engine::schema::{
    parse_date_at, value_as_f64, value_as_i64, value_as_string, CompiledSchema, DayBoundary,
    FieldKind, FieldSpec,
};
use crate::error::{AppError, Result};
use std::sync::OnceLock;

// Resolve both endpoints before looking up the field. A misspelled bound
// must never turn into an open end, including under a bool or a deletion.
struct RangeOptions<'a> {
    lower: Bound<&'a Value>,
    upper: Bound<&'a Value>,
    boost: Option<Score>,
}

impl<'a> RangeOptions<'a> {
    fn parse(raw: &'a Value) -> Result<Self> {
        let obj = raw
            .as_object()
            .ok_or_else(|| AppError::Invalid("range clause must be an object".into()))?;
        let mut boost = None;
        for (key, value) in obj {
            match key.as_str() {
                "gt" | "gte" | "lt" | "lte" | "from" | "to" => {
                    if !value.is_string() && !value.is_number() {
                        return Err(AppError::Invalid(format!(
                            "range.{key} must be a number or string, omit the bound for an open end"
                        )));
                    }
                }
                "include_lower" | "include_upper" => {}
                "boost" => boost = Some(super::options::boost_value(value, "range")?),
                "_name" if value.is_string() => {}
                "_name" => return Err(AppError::Invalid("range._name must be a string".into())),
                "format" => return Err(AppError::Invalid(
                    "unsupported range.format, supply ISO dates or epoch milliseconds".into(),
                )),
                "time_zone" => return Err(AppError::Invalid(
                    "unsupported range.time_zone, supply UTC dates or timestamps with an explicit offset".into(),
                )),
                "relation" => return Err(AppError::Invalid(
                    "unsupported range.relation, omit it for scalar fields".into(),
                )),
                _ => {
                    return Err(AppError::Invalid(format!(
                        "unsupported range option '{key}', use gt, gte, lt or lte for bounds"
                    )))
                }
            }
        }
        Ok(Self {
            lower: endpoint(obj, "gt", "gte", "from", "include_lower")?,
            upper: endpoint(obj, "lt", "lte", "to", "include_upper")?,
            boost,
        })
    }

    // Date-only gt and lte refer to the end of a UTC day, gte and lt to its start.
    fn convert<T>(
        &self,
        parse: impl Fn(&Value, DayBoundary) -> Result<T>,
    ) -> Result<(Bound<T>, Bound<T>)> {
        let lower = match self.lower {
            Bound::Included(v) => Bound::Included(parse(v, DayBoundary::Start)?),
            Bound::Excluded(v) => Bound::Excluded(parse(v, DayBoundary::End)?),
            Bound::Unbounded => Bound::Unbounded,
        };
        let upper = match self.upper {
            Bound::Included(v) => Bound::Included(parse(v, DayBoundary::End)?),
            Bound::Excluded(v) => Bound::Excluded(parse(v, DayBoundary::Start)?),
            Bound::Unbounded => Bound::Unbounded,
        };
        Ok((lower, upper))
    }
}

fn endpoint<'a>(
    obj: &'a Map<String, Value>,
    exclusive: &str,
    inclusive: &str,
    legacy: &str,
    flag: &str,
) -> Result<Bound<&'a Value>> {
    let include = match obj.get(flag) {
        None => true,
        Some(_) if !obj.contains_key(legacy) => {
            return Err(AppError::Invalid(format!(
                "range.{flag} requires '{legacy}'"
            )));
        }
        Some(v) => v
            .as_bool()
            .ok_or_else(|| AppError::Invalid(format!("range.{flag} must be a boolean")))?,
    };
    match (obj.get(exclusive), obj.get(inclusive), obj.get(legacy)) {
        (None, None, None) => Ok(Bound::Unbounded),
        (Some(v), None, None) => Ok(Bound::Excluded(v)),
        (None, Some(v), None) => Ok(Bound::Included(v)),
        (None, None, Some(v)) if include => Ok(Bound::Included(v)),
        (None, None, Some(v)) => Ok(Bound::Excluded(v)),
        _ => Err(AppError::Invalid(format!(
            "conflicting range bounds, specify only one of '{exclusive}', '{inclusive}' or '{legacy}'"
        ))),
    }
}

pub(super) fn compile(val: &Value, ctx: CompileContext<'_>) -> Result<Box<dyn Query>> {
    let (name, raw) = single_entry(val, "range")?;
    if name.trim().is_empty() {
        return Err(AppError::Invalid("range requires a field name".into()));
    }
    let options = RangeOptions::parse(raw)?;
    let Some(spec) = ctx.schema.field_spec(name) else {
        return Ok(Box::new(EmptyQuery));
    };
    if matches!(
        (options.lower, options.upper),
        (Bound::Unbounded, Bound::Unbounded)
    ) {
        return Ok(apply_boost(
            super::compile_exists(name, ctx.schema)?,
            options.boost,
        ));
    }

    // Parse typed values once, even for a mapped field with no index or
    // column. A malformed value must fail before it can be negated.
    let field = ctx.schema.field_handle(name);
    let cache = ctx.fast_field_cache.filter(|_| spec.fast);
    let query = match spec.kind {
        FieldKind::Date => typed_range(
            name,
            spec,
            field,
            ctx.schema,
            cache,
            ctx.runtime_error,
            options.convert(date_bound)?,
            |lower, upper| CachedRangeBounds::Date { lower, upper },
            |lower, upper| InvertedRangeBounds::Date { lower, upper },
            Term::from_field_date,
        )?,
        FieldKind::I64 => typed_range(
            name,
            spec,
            field,
            ctx.schema,
            cache,
            ctx.runtime_error,
            options.convert(|v, _| i64_bound(v))?,
            |lower, upper| CachedRangeBounds::I64 { lower, upper },
            |lower, upper| InvertedRangeBounds::I64 { lower, upper },
            Term::from_field_i64,
        )?,
        FieldKind::F64 => typed_range(
            name,
            spec,
            field,
            ctx.schema,
            cache,
            ctx.runtime_error,
            options.convert(|v, _| f64_bound(v))?,
            |lower, upper| CachedRangeBounds::F64 { lower, upper },
            |lower, upper| InvertedRangeBounds::F64 { lower, upper },
            Term::from_field_f64,
        )?,
        FieldKind::Bool => return Err(boolean_range_error()),
        FieldKind::Keyword | FieldKind::Text => {
            let field = field.ok_or_else(|| super::unindexed_field(name))?;
            let (lower, upper) = options
                .convert(|v, boundary| build_range_bound_term(field, spec.kind, v, boundary))?;
            Box::new(RangeQuery::new(lower, upper))
        }
    };
    Ok(apply_boost(query, options.boost))
}

#[allow(clippy::too_many_arguments)]
fn typed_range<T: Copy>(
    name: &str,
    spec: &FieldSpec,
    field: Option<Field>,
    schema: &CompiledSchema,
    cache: Option<&Arc<FastFieldCache>>,
    runtime_error: &Arc<OnceLock<RuntimeQueryError>>,
    (lower, upper): (Bound<T>, Bound<T>),
    cached: impl FnOnce(Bound<T>, Bound<T>) -> CachedRangeBounds,
    inverted: impl FnOnce(Bound<T>, Bound<T>) -> InvertedRangeBounds,
    term: impl Fn(Field, T) -> Term,
) -> Result<Box<dyn Query>> {
    let field = field.ok_or_else(|| super::unindexed_field(name))?;
    if let Some(cache) = cache {
        return Ok(Box::new(CachedFastFieldRangeQuery::new(
            name,
            cached(lower, upper),
            Arc::clone(cache),
        )));
    }
    if !spec.fast && spec.indexed {
        // `_exists` is always a superset of documents with indexed values on both
        // legacy and current segments, so it is sound as a negative fast-reject.
        let exists_term = (!schema.spec.dynamic_json)
            .then(|| Term::from_field_text(schema.exists_field, &spec.source_path));
        return Ok(Box::new(LazyInvertedRangeQuery::new(
            field,
            schema.source_field,
            &spec.source_path,
            exists_term,
            inverted(lower, upper),
            Arc::clone(runtime_error),
        )));
    }
    Ok(Box::new(RangeQuery::new(
        lower.map(|v| term(field, v)),
        upper.map(|v| term(field, v)),
    )))
}

/// Compile a `query_string` range `[lower TO upper]` / `{lower TO upper}` on a
/// resolved field, reusing the cached fast-field and lazy inverted-index paths
/// while preserving `query_string`'s existing date-boundary semantics.
pub(super) fn compile_qs_range(
    spec: &FieldSpec,
    handle: Field,
    lower: Bound<&Value>,
    upper: Bound<&Value>,
    ctx: CompileContext<'_>,
) -> Result<Box<dyn Query>> {
    if matches!((lower, upper), (Bound::Unbounded, Bound::Unbounded)) {
        return super::compile_exists(&spec.index_path, ctx.schema);
    }
    let map_pair = |parse: fn(&Value, DayBoundary) -> Result<DateTime>| -> Result<(Bound<DateTime>, Bound<DateTime>)> {
        let lo = match lower {
            Bound::Included(v) => Bound::Included(parse(v, DayBoundary::Start)?),
            Bound::Excluded(v) => Bound::Excluded(parse(v, DayBoundary::Start)?),
            Bound::Unbounded => Bound::Unbounded,
        };
        let hi = match upper {
            Bound::Included(v) => Bound::Included(parse(v, DayBoundary::End)?),
            Bound::Excluded(v) => Bound::Excluded(parse(v, DayBoundary::End)?),
            Bound::Unbounded => Bound::Unbounded,
        };
        Ok((lo, hi))
    };
    let name = spec.index_path.as_str();
    let cache = ctx.fast_field_cache.filter(|_| spec.fast);
    match spec.kind {
        FieldKind::Date => typed_range(
            name,
            spec,
            Some(handle),
            ctx.schema,
            cache,
            ctx.runtime_error,
            map_pair(date_bound)?,
            |lower, upper| CachedRangeBounds::Date { lower, upper },
            |lower, upper| InvertedRangeBounds::Date { lower, upper },
            Term::from_field_date,
        ),
        FieldKind::I64 => typed_range(
            name,
            spec,
            Some(handle),
            ctx.schema,
            cache,
            ctx.runtime_error,
            (
                match lower {
                    Bound::Included(v) => Bound::Included(i64_bound(v)?),
                    Bound::Excluded(v) => Bound::Excluded(i64_bound(v)?),
                    Bound::Unbounded => Bound::Unbounded,
                },
                match upper {
                    Bound::Included(v) => Bound::Included(i64_bound(v)?),
                    Bound::Excluded(v) => Bound::Excluded(i64_bound(v)?),
                    Bound::Unbounded => Bound::Unbounded,
                },
            ),
            |lower, upper| CachedRangeBounds::I64 { lower, upper },
            |lower, upper| InvertedRangeBounds::I64 { lower, upper },
            Term::from_field_i64,
        ),
        FieldKind::F64 => typed_range(
            name,
            spec,
            Some(handle),
            ctx.schema,
            cache,
            ctx.runtime_error,
            (
                match lower {
                    Bound::Included(v) => Bound::Included(f64_bound(v)?),
                    Bound::Excluded(v) => Bound::Excluded(f64_bound(v)?),
                    Bound::Unbounded => Bound::Unbounded,
                },
                match upper {
                    Bound::Included(v) => Bound::Included(f64_bound(v)?),
                    Bound::Excluded(v) => Bound::Excluded(f64_bound(v)?),
                    Bound::Unbounded => Bound::Unbounded,
                },
            ),
            |lower, upper| CachedRangeBounds::F64 { lower, upper },
            |lower, upper| InvertedRangeBounds::F64 { lower, upper },
            Term::from_field_f64,
        ),
        FieldKind::Bool => Err(boolean_range_error()),
        FieldKind::Keyword | FieldKind::Text => {
            let lo = match lower {
                Bound::Included(v) => Bound::Included(build_range_bound_term(
                    handle,
                    spec.kind,
                    v,
                    DayBoundary::Start,
                )?),
                Bound::Excluded(v) => Bound::Excluded(build_range_bound_term(
                    handle,
                    spec.kind,
                    v,
                    DayBoundary::Start,
                )?),
                Bound::Unbounded => Bound::Unbounded,
            };
            let hi = match upper {
                Bound::Included(v) => Bound::Included(build_range_bound_term(
                    handle,
                    spec.kind,
                    v,
                    DayBoundary::End,
                )?),
                Bound::Excluded(v) => Bound::Excluded(build_range_bound_term(
                    handle,
                    spec.kind,
                    v,
                    DayBoundary::End,
                )?),
                Bound::Unbounded => Bound::Unbounded,
            };
            Ok(Box::new(RangeQuery::new(lo, hi)))
        }
    }
}

// Integer-valued JSON floats are accepted by existing clients. Avoid
// silently truncating fractional milliseconds or saturating a cast to i64.
fn fits_integer(v: &Value) -> bool {
    match v {
        Value::Number(n) if !n.is_i64() => {
            n.is_f64()
                && n.as_f64().is_some_and(|f| {
                    f.fract() == 0.0 && (i64::MIN as f64..-(i64::MIN as f64)).contains(&f)
                })
        }
        _ => true,
    }
}

fn date_bound(v: &Value, boundary: DayBoundary) -> Result<DateTime> {
    parse_date_at(v, boundary)
        .filter(|_| fits_integer(v))
        .ok_or_else(|| AppError::Invalid(format!("invalid date range bound: {v}")))
}

fn i64_bound(v: &Value) -> Result<i64> {
    value_as_i64(v)
        .filter(|_| fits_integer(v))
        .ok_or_else(|| AppError::Invalid(format!("invalid i64 range bound: {v}")))
}

fn f64_bound(v: &Value) -> Result<f64> {
    value_as_f64(v).ok_or_else(|| AppError::Invalid(format!("invalid f64 range bound: {v}")))
}

fn boolean_range_error() -> AppError {
    AppError::Invalid("range not supported on boolean field".into())
}

pub(super) fn build_range_bound_term(
    field: Field,
    kind: FieldKind,
    val: &Value,
    boundary: DayBoundary,
) -> Result<Term> {
    match kind {
        FieldKind::I64 => Ok(Term::from_field_i64(field, i64_bound(val)?)),
        FieldKind::F64 => Ok(Term::from_field_f64(field, f64_bound(val)?)),
        FieldKind::Date => Ok(Term::from_field_date(field, date_bound(val, boundary)?)),
        FieldKind::Keyword | FieldKind::Text => {
            let s = value_as_string(val)
                .ok_or_else(|| AppError::Invalid(format!("invalid string range bound: {val}")))?;
            Ok(Term::from_field_text(field, &s))
        }
        FieldKind::Bool => Err(boolean_range_error()),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::json;
    use tantivy::{collector::Count, Index};

    use crate::engine::fast_field_cache::FastFieldCache;
    use crate::engine::query::{compile_es_query, compile_es_query_with_cache};
    use crate::engine::schema::CompiledSchema;

    #[test]
    fn cached_and_native_ranges_agree_on_boundaries() {
        let mapping = json!({"properties": {
            "day": {"type": "date"},
            "rank": {"type": "long"},
            "price": {"type": "double"},
            "tag": {"type": "keyword"},
        }});
        let schema = CompiledSchema::from_es_definition(None, Some(&mapping)).unwrap();
        let index = Index::create_in_ram(schema.tantivy_schema.clone());
        let mut writer = index.writer_with_num_threads(1, 15_000_000).unwrap();
        for (i, day) in [
            "2024-02-28T23:59:59Z",
            "2024-02-29T00:00:00Z",
            "2024-02-29T23:59:59Z",
            "2024-03-01T00:00:00Z",
        ]
        .into_iter()
        .enumerate()
        {
            let id = i.to_string();
            let source = json!({"day":day,"rank":i,"price":i as f64 + 0.5,"tag":id});
            writer
                .add_document(schema.build_document(&id, &source).unwrap())
                .unwrap();
        }
        writer.commit().unwrap();
        let searcher = index.reader().unwrap().searcher();
        let cache = Arc::new(FastFieldCache::new());
        for (field, bounds, expected) in [
            ("day", json!({"gte":"2024-02-29","lte":"2024-02-29"}), 2),
            ("day", json!({"gt":"2024-02-29"}), 1),
            ("day", json!({"lt":"2024-02-29"}), 1),
            ("day", json!({"lte":"2024-02-29T00:00:00Z"}), 2),
            ("day", json!({"from":"2024-02-29","to":"2024-02-29"}), 2),
            ("day", json!({"include_upper":false,"to":"2024-02-29"}), 1),
            ("day", json!({"from":"2024-02-29","include_lower":false}), 1),
            ("rank", json!({"gt":0,"lte":"2"}), 2),
            ("rank", json!({"gte":1}), 3),
            ("rank", json!({"lt":3}), 3),
            ("rank", json!({"from":1,"to":2}), 2),
            ("rank", json!({"include_lower":false,"from":1,"lte":2}), 1),
            ("rank", json!({"gt":0,"to":3,"include_upper":false}), 2),
            ("price", json!({"gte":"1.5","lt":2.5}), 1),
            (
                "price",
                json!({"include_lower":true,"from":"1.5","to":2.5}),
                2,
            ),
            ("tag", json!({"gte":"1","lt":"3"}), 2),
            ("tag", json!({"from":"1","to":"3","include_upper":false}), 2),
            ("unmapped", json!({"gt":0}), 0),
        ] {
            let raw = json!({"range":{field:bounds}});
            for use_cache in [false, true] {
                let compiled = compile_es_query_with_cache(
                    &raw,
                    &schema,
                    &index,
                    use_cache.then(|| Arc::clone(&cache)),
                )
                .unwrap();
                let count = searcher.search(&*compiled.query, &Count).unwrap();
                assert_eq!(count, expected, "{raw}, cache enabled = {use_cache}");
            }
        }
        assert_eq!(cache.len(), 3);

        // The query string parser also uses the native term conversion path.
        let raw = json!({"query_string": {"query": "rank:[1 TO 2]"}});
        let compiled = compile_es_query(&raw, &schema, &index).unwrap();
        assert_eq!(searcher.search(&*compiled.query, &Count).unwrap(), 2);
    }

    #[test]
    fn range_validation_precedes_field_resolution_and_execution() {
        let mapping = json!({"properties":{
            "day":{"type":"date"},"fast":{"type":"long"},
            "rank":{"type":"long","doc_values":false},"price":{"type":"double"},
            "disabled":{"type":"long","index":false,"doc_values":false},
            "column":{"type":"long","index":false},"tag":{"type":"keyword"},
            "body":{"type":"text"}
        }});
        let schema = CompiledSchema::from_es_definition(None, Some(&mapping)).unwrap();
        let index = Index::create_in_ram(schema.tantivy_schema.clone());
        let cache = Arc::new(FastFieldCache::new());
        let reject = |field: &str, bounds: serde_json::Value, reason: &str| {
            let raw = json!({"range":{field:bounds}});
            let error = |cache| {
                compile_es_query_with_cache(&raw, &schema, &index, cache)
                    .err()
                    .unwrap_or_else(|| panic!("accepted {raw}"))
                    .to_string()
            };
            let msg = error(None);
            assert!(msg.contains(reason), "{raw} {msg}");
            assert_eq!(msg, error(Some(Arc::clone(&cache))), "{raw}");
        };
        for field in [
            "day", "fast", "rank", "price", "disabled", "column", "tag", "body", "missing",
        ] {
            for (bounds, reason) in [
                (json!({"gtee":0}), "gtee"),
                (json!({"gte":1,"ltee":2}), "ltee"),
                (json!({"gte":1,"gt":2}), "gt"),
                (json!({"lt":1,"lte":2}), "lt"),
                (json!({"gte":1,"from":2}), "from"),
                (json!({"to":1,"lt":2}), "to"),
                (json!({"gt":1,"include_lower":true}), "include_lower"),
                (json!({"lte":1,"include_upper":false}), "include_upper"),
                (json!({"from":1,"include_lower":0}), "include_lower"),
                (json!({"to":null}), "to"),
                (json!({"gte":false}), "gte"),
                (json!({"gte":{}}), "gte"),
                (json!({"lte":[2]}), "lte"),
                (json!({"gte":1,"format":"epoch_millis"}), "format"),
                (json!({"time_zone":"UTC"}), "time_zone"),
                (json!({"relation":"CONTAINS"}), "relation"),
                (json!({"boost":1e100}), "boost"),
                (json!({"boost":"no"}), "boost"),
                (json!({"boost":null}), "boost"),
                (json!({"_name":1}), "_name"),
            ] {
                reject(field, bounds, reason);
            }
        }
        for field in ["fast", "rank", "column", "disabled"] {
            reject(field, json!({"gte":"wrong"}), "i64");
            reject(field, json!({"gt":9223372036854775808u64}), "i64");
        }
        reject("day", json!({"from":1.25}), "date");
        reject("price", json!({"to":"NaN"}), "f64");
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn invalid_bounds_report_the_same_error_with_or_without_a_cache() {
        let mapping = json!({"properties": {
            "day": {"type":"date"}, "rank":{"type":"long"},
            "price":{"type":"double"}, "active":{"type":"boolean"}
        }});
        let schema = CompiledSchema::from_es_definition(None, Some(&mapping)).unwrap();
        let index = Index::create_in_ram(schema.tantivy_schema.clone());
        for (raw, expected) in [
            (
                json!({"day":{"lte":"no"}}),
                r#"invalid date range bound: "no""#,
            ),
            (json!({"rank":{"gt":1.5}}), "invalid i64 range bound: 1.5"),
            (
                json!({"price":{"lt":null}}),
                "range.lt must be a number or string, omit the bound for an open end",
            ),
            (
                json!({"active":{"gte":false}}),
                "range.gte must be a number or string, omit the bound for an open end",
            ),
            (
                json!({"active":{"gte":1}}),
                "range not supported on boolean field",
            ),
        ] {
            let query = json!({"range":raw});
            for cache in [None, Some(Arc::new(FastFieldCache::new()))] {
                let err = compile_es_query_with_cache(&query, &schema, &index, cache)
                    .err()
                    .expect("invalid bound should fail at compilation");
                assert_eq!(err.to_string(), expected);
            }
        }
    }
}
