//! Aggregations over stored source fields without doc values.
use std::cell::OnceCell;
use std::cmp::Ordering;
use std::collections::HashMap;

use serde_json::{json, Map, Value};
use tantivy::collector::{Collector, SegmentCollector};
use tantivy::query::{EmptyQuery, Query, TermQuery};
use tantivy::schema::IndexRecordOption;
use tantivy::{DocAddress, DocId, Score, SegmentOrdinal, SegmentReader, TantivyDocument};

use super::{fast_field, terms::TermsOptions, AggContext, CountedAggregations};
use crate::engine::query::build_exact_term;
use crate::engine::schema::{value_as_f64, CompiledSchema};
use crate::error::{AppError, Result};

const MAX_STORED_AGG_DOCS: usize = 500_000;

#[derive(Clone, Copy)]
enum NumericMetric {
    Min,
    Max,
    Avg,
    Sum,
    Stats,
}

#[derive(Clone, Copy)]
enum StoredKind {
    Terms,
    Cardinality,
    ValueCount,
    Numeric(NumericMetric),
}

pub(super) struct StoredTarget<'a> {
    kind: StoredKind,
    field: &'a str,
    options: &'a Map<String, Value>,
    outer: &'a Map<String, Value>,
}

pub(super) fn target<'a>(
    obj: &'a Map<String, Value>,
    schema: &CompiledSchema,
) -> Option<StoredTarget<'a>> {
    for (name, kind) in [
        ("terms", StoredKind::Terms),
        ("cardinality", StoredKind::Cardinality),
        ("value_count", StoredKind::ValueCount),
        ("min", StoredKind::Numeric(NumericMetric::Min)),
        ("max", StoredKind::Numeric(NumericMetric::Max)),
        ("avg", StoredKind::Numeric(NumericMetric::Avg)),
        ("sum", StoredKind::Numeric(NumericMetric::Sum)),
        ("stats", StoredKind::Numeric(NumericMetric::Stats)),
    ] {
        let Some(options) = obj.get(name).and_then(Value::as_object) else {
            continue;
        };
        let Some(field) = options.get("field").and_then(Value::as_str) else {
            continue;
        };
        if fast_field(schema, field).is_some() {
            return None;
        }
        return Some(StoredTarget {
            kind,
            field,
            options,
            outer: obj,
        });
    }
    None
}

struct DocAddressCollector {
    force_scoring: bool,
    max_docs: usize,
}

struct DocAddressSegmentCollector {
    seg_ord: SegmentOrdinal,
    addrs: Vec<DocAddress>,
    total: u64,
    max_docs: usize,
}

impl Collector for DocAddressCollector {
    type Fruit = (Vec<DocAddress>, u64);
    type Child = DocAddressSegmentCollector;

    fn for_segment(
        &self,
        segment_local_id: SegmentOrdinal,
        _segment_reader: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        Ok(DocAddressSegmentCollector {
            seg_ord: segment_local_id,
            addrs: Vec::new(),
            total: 0,
            max_docs: self.max_docs,
        })
    }

    fn requires_scoring(&self) -> bool {
        self.force_scoring
    }

    fn merge_fruits(&self, segment_fruits: Vec<Self::Fruit>) -> tantivy::Result<Self::Fruit> {
        let mut all = Vec::new();
        let mut total = 0u64;
        for (seg_addrs, seg_total) in segment_fruits {
            total += seg_total;
            if all.len() + seg_addrs.len() <= self.max_docs {
                all.extend(seg_addrs);
            }
        }
        Ok((all, total))
    }
}

impl SegmentCollector for DocAddressSegmentCollector {
    type Fruit = (Vec<DocAddress>, u64);

    fn collect(&mut self, doc: DocId, _score: Score) {
        self.total += 1;
        if self.addrs.len() < self.max_docs {
            self.addrs.push(DocAddress::new(self.seg_ord, doc));
        }
    }

    fn collect_block(&mut self, docs: &[DocId]) {
        self.total += docs.len() as u64;
        let rem = self.max_docs.saturating_sub(self.addrs.len());
        if rem > 0 {
            for &doc in docs.iter().take(rem) {
                self.addrs.push(DocAddress::new(self.seg_ord, doc));
            }
        }
    }

    fn harvest(self) -> Self::Fruit {
        (self.addrs, self.total)
    }
}

// Borrow strings and integers on a hit. Float bits preserve the distinction
// between -0.0 and 0.0 made by the previous formatted keys, unlike Value::eq.
#[derive(Default)]
struct StoredBuckets<T> {
    values: HashMap<Value, T>,
    floats: HashMap<u64, T>,
}

impl<T: Default> StoredBuckets<T> {
    fn visit(&mut self, value: &Value, update: impl FnOnce(&mut T)) {
        if value.is_f64() {
            let bits = value.as_f64().expect("float").to_bits();
            update(self.floats.entry(bits).or_default());
        } else if value.is_string() || value.is_boolean() || value.is_number() {
            if let Some(slot) = self.values.get_mut(value) {
                update(slot);
            } else {
                let mut slot = T::default();
                update(&mut slot);
                self.values.insert(value.clone(), slot);
            }
        }
    }

    fn len(&self) -> usize {
        self.values.len() + self.floats.len()
    }

    fn into_entries(self) -> impl Iterator<Item = (Value, T)> {
        self.values.into_iter().chain(
            self.floats
                .into_iter()
                .map(|(bits, slot)| (Value::from(f64::from_bits(bits)), slot)),
        )
    }
}

enum StoredAggAcc<'a> {
    Cardinality {
        source_path: Vec<&'a str>,
        seen: StoredBuckets<()>,
    },
    ValueCount {
        source_path: Vec<&'a str>,
        count: u64,
    },
    Terms {
        field: &'a str,
        source_path: Vec<&'a str>,
        options: TermsOptions<'a>,
        // Count and last document ordinal avoid a fresh set of keys per document.
        counts: StoredBuckets<(u64, usize)>,
    },
    NumericMetric {
        kind: NumericMetric,
        source_path: Vec<&'a str>,
        count: u64,
        sum: f64,
        min: Option<f64>,
        max: Option<f64>,
    },
}

pub(super) fn execute(
    aggs: &[(&str, StoredTarget<'_>)],
    shards: &[AggContext<'_>],
) -> Result<CountedAggregations> {
    let mut total_matches = 0u64;
    let mut accs: Vec<(&str, StoredAggAcc<'_>)> = Vec::with_capacity(aggs.len());
    for (name, target) in aggs {
        let field = target.field;
        let source_path = shards
            .iter()
            .find_map(|ctx| ctx.schema.field_spec(field))
            .map(|s| s.source_path.as_str())
            .unwrap_or_else(|| field.strip_suffix(".keyword").unwrap_or(field))
            .split('.')
            .collect();
        let acc = match target.kind {
            StoredKind::Cardinality => StoredAggAcc::Cardinality {
                source_path,
                seen: StoredBuckets::default(),
            },
            StoredKind::ValueCount => StoredAggAcc::ValueCount {
                source_path,
                count: 0,
            },
            StoredKind::Terms => StoredAggAcc::Terms {
                field,
                source_path,
                options: TermsOptions::parse(target.options, target.outer),
                counts: StoredBuckets::default(),
            },
            StoredKind::Numeric(kind) => StoredAggAcc::NumericMetric {
                kind,
                source_path,
                count: 0,
                sum: 0.0,
                min: None,
                max: None,
            },
        };
        accs.push((name, acc));
    }

    for ctx in shards {
        let collector = DocAddressCollector {
            force_scoring: ctx.force_scoring,
            max_docs: MAX_STORED_AGG_DOCS,
        };
        let (addrs, n) = ctx.searcher.search(ctx.query, &collector)?;
        let start = total_matches as usize;
        total_matches += n;
        if total_matches as usize > MAX_STORED_AGG_DOCS {
            return Err(AppError::Invalid(format!(
                "stored-field aggregation exceeded {MAX_STORED_AGG_DOCS} matching documents; enable doc_values on the target field"
            )));
        }

        for (offset, addr) in addrs.into_iter().enumerate() {
            let ordinal = start + offset;
            let doc: TantivyDocument = ctx.searcher.doc(addr)?;
            let raw = doc
                .get_first(ctx.schema.source_field)
                .and_then(|v| tantivy::schema::Value::as_str(&v))
                .ok_or_else(|| AppError::Internal("missing stored source".into()))?;
            let source: Value = serde_json::from_str(raw).map_err(AppError::StoredJson)?;
            for (_, acc) in &mut accs {
                match acc {
                    StoredAggAcc::Cardinality { source_path, seen } => {
                        visit_json_leaves(&source, source_path, &mut |v| seen.visit(v, |_| {}));
                    }
                    StoredAggAcc::ValueCount { source_path, count } => {
                        visit_json_leaves(&source, source_path, &mut |_| *count += 1);
                    }
                    StoredAggAcc::Terms {
                        source_path,
                        counts,
                        ..
                    } => {
                        visit_json_leaves(&source, source_path, &mut |v| {
                            counts.visit(v, |(count, last)| {
                                if *count == 0 || *last != ordinal {
                                    *count += 1;
                                    *last = ordinal;
                                }
                            });
                        });
                    }
                    StoredAggAcc::NumericMetric {
                        source_path,
                        count,
                        sum,
                        min,
                        max,
                        ..
                    } => {
                        visit_json_leaves(&source, source_path, &mut |v| {
                            if let Some(f) = value_as_f64(v) {
                                *count += 1;
                                *sum += f;
                                *min = Some(min.map_or(f, |m| m.min(f)));
                                *max = Some(max.map_or(f, |m| m.max(f)));
                            }
                        });
                    }
                }
            }
        }
    }
    let mut out = Map::new();
    for (name, acc) in accs {
        let val = match acc {
            StoredAggAcc::Cardinality { seen, .. } => json!({ "value": seen.len() as u64 }),
            StoredAggAcc::ValueCount { count, .. } => json!({ "value": count }),
            StoredAggAcc::Terms {
                field,
                options,
                counts,
                ..
            } => {
                let counts = counts
                    .into_entries()
                    .map(|(value, (n, _))| (StoredKey::new(value), n));
                options.finish(counts, shards, StoredKey::compare, |key, ctx| {
                    let query: Box<dyn Query> =
                        match build_exact_term(ctx.schema, field, &key.value)? {
                            Some(term) => {
                                Box::new(TermQuery::new(term, IndexRecordOption::WithFreqs))
                            }
                            None => Box::new(EmptyQuery),
                        };
                    Ok(query)
                })?
            }
            StoredAggAcc::NumericMetric {
                kind,
                count,
                sum,
                min,
                max,
                ..
            } => {
                let avg = if count > 0 {
                    Some(sum / (count as f64))
                } else {
                    None
                };
                match kind {
                    NumericMetric::Min => json!({ "value": min }),
                    NumericMetric::Max => json!({ "value": max }),
                    NumericMetric::Avg => json!({ "value": avg }),
                    NumericMetric::Sum => json!({ "value": sum }),
                    NumericMetric::Stats => json!({
                        "count": count,
                        "min": min,
                        "max": max,
                        "avg": avg,
                        "sum": sum
                    }),
                }
            }
        };
        out.insert(name.to_owned(), val);
    }

    Ok(CountedAggregations {
        values: out,
        total: total_matches,
    })
}

fn visit_json_leaves(val: &Value, parts: &[&str], visit: &mut impl FnMut(&Value)) {
    match val {
        Value::Null => {}
        Value::Array(arr) => {
            for item in arr {
                visit_json_leaves(item, parts, visit);
            }
        }
        _ if parts.is_empty() => visit(val),
        Value::Object(map) => {
            if let Some(child) = map.get(parts[0]) {
                visit_json_leaves(child, &parts[1..], visit);
            }
        }
        _ => {}
    }
}

// Strings sort by their JSON-escaped spelling, followed by numbers and booleans.
// Cache the spelling only for keys that survive min_doc_count and need a comparison.
struct StoredKey {
    value: Value,
    escaped: OnceCell<String>,
}

impl StoredKey {
    fn new(value: Value) -> Self {
        Self {
            value,
            escaped: OnceCell::new(),
        }
    }

    fn escaped(&self) -> &str {
        self.escaped.get_or_init(|| self.value.to_string())
    }

    fn compare(&self, other: &Self) -> Ordering {
        match (&self.value, &other.value) {
            (Value::String(_), Value::String(_)) => self.escaped().cmp(other.escaped()),
            (Value::String(_), _) => Ordering::Less,
            (_, Value::String(_)) => Ordering::Greater,
            (Value::Bool(a), Value::Bool(b)) => a.cmp(b),
            (Value::Bool(_), _) => Ordering::Greater,
            (_, Value::Bool(_)) => Ordering::Less,
            _ => match (self.value.as_f64(), other.value.as_f64()) {
                (Some(a), Some(b)) => a.total_cmp(&b),
                _ => Ordering::Equal,
            },
        }
    }
}

impl From<StoredKey> for Value {
    fn from(key: StoredKey) -> Value {
        key.value
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn stored_keys_keep_json_string_and_numeric_ordering() {
        let mut keys = [
            json!(true),
            json!(10),
            json!("\n"),
            json!(false),
            json!(2),
            json!("Z"),
        ]
        .map(StoredKey::new);
        keys.sort_by(StoredKey::compare);
        assert_eq!(
            json!(keys.map(Value::from)),
            json!(["Z", "\n", 2, 10, false, true])
        );
    }

    #[test]
    fn stored_keys_preserve_types_and_signed_zero_in_nested_arrays() {
        let source = json!({"a":[{"b":[0, -0.0, 0.0, null, false, "0"]},{"b":[["0"], 0]}]});
        let mut buckets = StoredBuckets::<usize>::default();
        visit_json_leaves(&source, &["a", "b"], &mut |v| buckets.visit(v, |n| *n += 1));
        assert_eq!(buckets.len(), 5);
        let counts: BTreeMap<_, _> = buckets
            .into_entries()
            .map(|(k, n)| (k.to_string(), n))
            .collect();
        assert_eq!(counts["0"], 2);
        assert_eq!(counts["\"0\""], 2);
        for key in ["-0.0", "0.0", "false"] {
            assert_eq!(counts[key], 1);
        }
    }
}
