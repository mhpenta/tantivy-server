use std::ops::Bound;
use std::sync::Arc;

use serde_json::{Map, Value};
use tantivy::query::{EmptyQuery, Query, RangeQuery};
use tantivy::schema::Field;
use tantivy::{DateTime, Score, Term};

use super::fast_range::{CachedFastFieldRangeQuery, CachedRangeBounds};
use super::{apply_boost, single_entry, CompileContext};
use crate::engine::schema::{
    parse_date_at, value_as_f64, value_as_i64, value_as_string, DayBoundary, FieldKind,
};
use crate::error::{AppError, Result};

pub(super) fn compile(val: &Value, ctx: CompileContext<'_>) -> Result<Box<dyn Query>> {
    let (name, raw) = single_entry(val, "range")?;
    let obj = raw
        .as_object()
        .ok_or_else(|| AppError::Invalid("range clause must be an object".into()))?;
    let boost = obj.get("boost").and_then(Value::as_f64).map(|b| b as Score);
    let (Some(spec), Some(field)) = (ctx.schema.field_spec(name), ctx.schema.field_handle(name))
    else {
        return Ok(Box::new(EmptyQuery));
    };

    // Only numeric and date fast fields support cached segment pruning.
    if let Some(cache) = ctx.fast_field_cache.filter(|_| spec.fast) {
        let bounds = match spec.kind {
            FieldKind::Date => {
                let (lower, upper) = parse_bounds(obj, date_bound)?;
                Some(CachedRangeBounds::Date { lower, upper })
            }
            FieldKind::I64 => {
                let (lower, upper) = parse_bounds(obj, |v, _| i64_bound(v))?;
                Some(CachedRangeBounds::I64 { lower, upper })
            }
            FieldKind::F64 => {
                let (lower, upper) = parse_bounds(obj, |v, _| f64_bound(v))?;
                Some(CachedRangeBounds::F64 { lower, upper })
            }
            FieldKind::Bool => return Err(boolean_range_error()),
            FieldKind::Keyword | FieldKind::Text => None,
        };
        if let Some(bounds) = bounds {
            let query = CachedFastFieldRangeQuery::new(name, bounds, Arc::clone(cache));
            return Ok(apply_boost(Box::new(query), boost));
        }
    }

    let (lower, upper) = parse_bounds(obj, |v, boundary| {
        build_range_bound_term(field, spec.kind, v, boundary)
    })?;
    Ok(apply_boost(Box::new(RangeQuery::new(lower, upper)), boost))
}

// Inclusive bounds take precedence. For dates without a time, gt and lte
// refer to the end of the UTC day, while gte and lt refer to its start.
fn parse_bounds<T>(
    obj: &Map<String, Value>,
    parse: impl Fn(&Value, DayBoundary) -> Result<T>,
) -> Result<(Bound<T>, Bound<T>)> {
    let lower = if let Some(v) = obj.get("gte") {
        Bound::Included(parse(v, DayBoundary::Start)?)
    } else if let Some(v) = obj.get("gt") {
        Bound::Excluded(parse(v, DayBoundary::End)?)
    } else {
        Bound::Unbounded
    };
    let upper = if let Some(v) = obj.get("lte") {
        Bound::Included(parse(v, DayBoundary::End)?)
    } else if let Some(v) = obj.get("lt") {
        Bound::Excluded(parse(v, DayBoundary::Start)?)
    } else {
        Bound::Unbounded
    };
    Ok((lower, upper))
}

fn date_bound(v: &Value, boundary: DayBoundary) -> Result<DateTime> {
    parse_date_at(v, boundary)
        .ok_or_else(|| AppError::Invalid(format!("invalid date range bound: {v}")))
}

fn i64_bound(v: &Value) -> Result<i64> {
    value_as_i64(v).ok_or_else(|| AppError::Invalid(format!("invalid i64 range bound: {v}")))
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
            ("rank", json!({"gt":0,"lte":"2"}), 2),
            ("rank", json!({"gte":1}), 3),
            ("rank", json!({"lt":3}), 3),
            ("rank", json!({"gte":1,"gt":3,"lte":2,"lt":0}), 2),
            ("price", json!({"gte":"1.5","lt":2.5}), 1),
            ("tag", json!({"gte":"1","lt":"3"}), 2),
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
                "invalid f64 range bound: null",
            ),
            (
                json!({"active":{"gte":false}}),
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
