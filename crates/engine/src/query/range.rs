use std::ops::Bound;
use std::sync::Arc;

use serde_json::{Map, Value};
use tantivy::query::{EmptyQuery, Query, RangeQuery};
use tantivy::schema::Field;
use tantivy::{DateTime, Score, Term};

use super::fast_range::{CachedFastFieldRangeQuery, CachedRangeBounds};
use super::inverted_range::{InvertedRangeBounds, LazyInvertedRangeQuery};
use super::{apply_boost, single_entry, CompileContext};
use crate::error::{AppError, Result};
use crate::schema::{value_as_f64, value_as_i64, value_as_text, DayBoundary, FieldKind, FieldSpec};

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
                "_name" => {}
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
}

fn convert<T>(bound: Bound<&Value>, parse: impl FnOnce(&Value) -> Result<T>) -> Result<Bound<T>> {
    Ok(match bound {
        Bound::Included(v) => Bound::Included(parse(v)?),
        Bound::Excluded(v) => Bound::Excluded(parse(v)?),
        Bound::Unbounded => Bound::Unbounded,
    })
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
    compile_options(name, options, ctx)
}

pub(super) fn compile_native(
    name: &str,
    lower: &Bound<super::input::Scalar>,
    upper: &Bound<super::input::Scalar>,
    ctx: CompileContext<'_>,
) -> Result<Box<dyn Query>> {
    fn endpoint(bound: &Bound<super::input::Scalar>) -> Result<Bound<&Value>> {
        Ok(match bound {
            Bound::Included(v) => Bound::Included(v.range_value()?),
            Bound::Excluded(v) => Bound::Excluded(v.range_value()?),
            Bound::Unbounded => Bound::Unbounded,
        })
    }
    if name.trim().is_empty() {
        return Err(AppError::Invalid("range requires a field name".into()));
    }
    compile_options(
        name,
        RangeOptions {
            lower: endpoint(lower)?,
            upper: endpoint(upper)?,
            boost: None,
        },
        ctx,
    )
}

fn compile_options(
    name: &str,
    options: RangeOptions<'_>,
    ctx: CompileContext<'_>,
) -> Result<Box<dyn Query>> {
    let Some(spec) = ctx.schema.field_spec(name) else {
        return Ok(Box::new(EmptyQuery));
    };
    let query = compile_resolved(
        spec,
        ctx.schema.field_handle(name),
        options.lower,
        options.upper,
        DateBounds::Structured,
        ctx,
    )?;
    Ok(apply_boost(query, options.boost))
}

#[derive(Clone, Copy)]
pub(super) enum DateBounds {
    /// A date-only gt or lt excludes the entire day.
    Structured,
    /// Query strings keep start-of-day lower and end-of-day upper bounds
    /// even when the endpoint itself is excluded.
    QueryString,
}

pub(super) fn compile_resolved(
    spec: &FieldSpec,
    field: Option<Field>,
    lower: Bound<&Value>,
    upper: Bound<&Value>,
    date_bounds: DateBounds,
    ctx: CompileContext<'_>,
) -> Result<Box<dyn Query>> {
    let name = &spec.index_path;
    if matches!((lower, upper), (Bound::Unbounded, Bound::Unbounded)) {
        return Ok(super::compile_exists(name, ctx.schema));
    }

    // Parse typed values before rejecting an unindexed field. A malformed
    // value must fail before it can be negated.
    match spec.kind {
        FieldKind::Date => {
            let (start, end) = match date_bounds {
                DateBounds::Structured => (
                    if matches!(lower, Bound::Excluded(_)) {
                        DayBoundary::End
                    } else {
                        DayBoundary::Start
                    },
                    if matches!(upper, Bound::Excluded(_)) {
                        DayBoundary::Start
                    } else {
                        DayBoundary::End
                    },
                ),
                DateBounds::QueryString => (DayBoundary::Start, DayBoundary::End),
            };
            typed_range(
                spec,
                field,
                ctx,
                (
                    date_endpoint(lower, start, DayBoundary::End, ctx.now_ms)?,
                    date_endpoint(upper, end, DayBoundary::Start, ctx.now_ms)?,
                ),
                |lower, upper| CachedRangeBounds::Date { lower, upper },
                |lower, upper| InvertedRangeBounds::Date { lower, upper },
                Term::from_field_date,
            )
        }
        FieldKind::I64 => typed_range(
            spec,
            field,
            ctx,
            (convert(lower, i64_bound)?, convert(upper, i64_bound)?),
            |lower, upper| CachedRangeBounds::I64 { lower, upper },
            |lower, upper| InvertedRangeBounds::I64 { lower, upper },
            Term::from_field_i64,
        ),
        FieldKind::F64 => typed_range(
            spec,
            field,
            ctx,
            (convert(lower, f64_bound)?, convert(upper, f64_bound)?),
            |lower, upper| CachedRangeBounds::F64 { lower, upper },
            |lower, upper| InvertedRangeBounds::F64 { lower, upper },
            Term::from_field_f64,
        ),
        FieldKind::Bool => Err(boolean_range_error()),
        FieldKind::Keyword | FieldKind::Text => {
            let field = field.ok_or_else(|| super::unindexed_field(name))?;
            let term = |v: &Value| {
                let text = value_as_text(v).ok_or_else(|| {
                    AppError::QueryShard(format!("invalid string range bound: {v}"))
                })?;
                Ok(Term::from_field_text(field, &text))
            };
            Ok(Box::new(RangeQuery::new(
                convert(lower, term)?,
                convert(upper, term)?,
            )))
        }
    }
}

fn typed_range<T: Copy>(
    spec: &FieldSpec,
    field: Option<Field>,
    ctx: CompileContext<'_>,
    (lower, upper): (Bound<T>, Bound<T>),
    cached: impl FnOnce(Bound<T>, Bound<T>) -> CachedRangeBounds,
    inverted: impl FnOnce(Bound<T>, Bound<T>) -> InvertedRangeBounds,
    term: impl Fn(Field, T) -> Term,
) -> Result<Box<dyn Query>> {
    let name = &spec.index_path;
    let field = field.ok_or_else(|| super::unindexed_field(name))?;
    let schema = ctx.schema;
    let cache = ctx.fast_field_cache.filter(|_| spec.fast);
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
            Arc::clone(ctx.runtime_error),
        )));
    }
    Ok(Box::new(RangeQuery::new(
        lower.map(|v| term(field, v)),
        upper.map(|v| term(field, v)),
    )))
}

// Explicit rounding in date math uses the open/closed side of the
// interval even in query_string, whose plain-date defaults differ.
fn date_endpoint(
    bound: Bound<&Value>,
    plain: DayBoundary,
    exclusive: DayBoundary,
    now_ms: i64,
) -> Result<Bound<DateTime>> {
    let excluded = matches!(bound, Bound::Excluded(_));
    convert(bound, |v| {
        let edge = if excluded && crate::date_math::is_math(v) {
            exclusive
        } else {
            plain
        };
        crate::date_math::query_date(v, edge, now_ms)
            .filter(|_| !v.is_number() || value_as_i64(v).is_some())
            .ok_or_else(|| AppError::QueryShard(format!("invalid date range bound: {v}")))
    })
}

fn i64_bound(v: &Value) -> Result<i64> {
    value_as_i64(v).ok_or_else(|| AppError::QueryShard(format!("invalid i64 range bound: {v}")))
}

fn f64_bound(v: &Value) -> Result<f64> {
    value_as_f64(v).ok_or_else(|| AppError::QueryShard(format!("invalid f64 range bound: {v}")))
}

fn boolean_range_error() -> AppError {
    AppError::QueryShard("range not supported on boolean field".into())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::json;
    use tantivy::{collector::Count, Index};

    use crate::fast_field_cache::FastFieldCache;
    use crate::query::{compile_es_query, compile_es_query_with_cache};
    use crate::schema::CompiledSchema;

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
                let compiled =
                    compile_es_query_with_cache(&raw, &schema, &index, use_cache.then_some(&cache))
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
    fn exclusive_date_only_bounds_keep_their_query_specific_rounding() {
        let mapping = json!({"properties":{"day":{"type":"date"},"inverted":{"type":"date","doc_values":false}}});
        let schema = CompiledSchema::from_es_definition(None, Some(&mapping)).unwrap();
        let index = Index::create_in_ram(schema.tantivy_schema.clone());
        let mut writer = index.writer_with_num_threads(1, 15_000_000).unwrap();
        let noon = "2024-01-01T12:00:00Z";
        writer
            .add_document(
                schema
                    .build_document("noon", &json!({"day":noon,"inverted":noon}))
                    .unwrap(),
            )
            .unwrap();
        writer.commit().unwrap();
        let searcher = index.reader().unwrap().searcher();
        let cache = Arc::new(FastFieldCache::new());
        for field in ["day", "inverted"] {
            for (query, expected) in [
                (json!({"range":{(field):{"gt":"2024-01-01"}}}), 0),
                (json!({"range":{(field):{"lt":"2024-01-01"}}}), 0),
                (
                    json!({"query_string":{"query":format!("{field}:{{2024-01-01 TO *}}")}}),
                    1,
                ),
                (
                    json!({"query_string":{"query":format!("{field}:{{* TO 2024-01-01}}")}}),
                    1,
                ),
            ] {
                for cache in [None, Some(&cache)] {
                    let compiled =
                        compile_es_query_with_cache(&query, &schema, &index, cache).unwrap();
                    assert_eq!(
                        searcher.search(&*compiled.query, &Count).unwrap(),
                        expected,
                        "{query}"
                    );
                }
            }
        }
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
            assert_eq!(msg, error(Some(&cache)), "{raw}");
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
            let cache = Arc::new(FastFieldCache::new());
            for cache in [None, Some(&cache)] {
                let err = compile_es_query_with_cache(&query, &schema, &index, cache)
                    .err()
                    .expect("invalid bound should fail at compilation");
                assert_eq!(err.to_string(), expected);
            }
        }
    }
}
