//! Aggregations over stored source fields without doc values.
//!
//! Uses zero-allocation streaming JSON path extraction (`source_extract`) so
//! unrelated stored fields such as multi-kilobyte `text_content` are skipped
//! without allocating a `serde_json::Value` DOM.
use std::cell::OnceCell;
use std::cmp::Ordering;
use std::collections::HashMap;

use serde_json::{json, Map, Value};
use tantivy::collector::{Collector, SegmentCollector};
use tantivy::query::{EmptyQuery, Query, TermQuery};
use tantivy::schema::IndexRecordOption;
use tantivy::{DocAddress, DocId, Score, SegmentOrdinal, SegmentReader, TantivyDocument};

use super::options::{FieldAggregation, TermsOptions};
use super::{AggContext, CountedAggregations};
use crate::aggregation::{MetricKind, NumericMetric};
use crate::error::{AppError, Result};
use crate::query::build_exact_term;
use crate::search::run_search_with_executor;
use crate::source_extract::{visit_source_paths, JsonLeaf};

pub(super) const MAX_STORED_AGG_DOCS: usize = 500_000;

fn check_doc_limit(total: u64) -> Result<()> {
    if total > MAX_STORED_AGG_DOCS as u64 {
        return Err(AppError::Invalid(format!(
            "stored-field aggregation exceeded {MAX_STORED_AGG_DOCS} matching documents; enable doc_values on the target field"
        )));
    }
    Ok(())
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

// Separate typed maps avoid allocating `serde_json::Value` or `String` on cache hits
// while preserving the exact type distinctions (including `-0.0` vs `0.0` vs `0` vs `"0"`).
#[derive(Default)]
struct StoredBuckets<T> {
    strings: HashMap<String, T>,
    ints: HashMap<i64, T>,
    uints: HashMap<u64, T>,
    floats: HashMap<u64, T>,
    bools: [Option<T>; 2],
}

impl<T: Default> StoredBuckets<T> {
    #[inline]
    fn visit_leaf(&mut self, leaf: JsonLeaf<'_>, update: impl FnOnce(&mut T)) {
        match leaf {
            JsonLeaf::Str(s) => {
                if let Some(slot) = self.strings.get_mut(s) {
                    update(slot);
                } else {
                    let mut slot = T::default();
                    update(&mut slot);
                    self.strings.insert(s.to_owned(), slot);
                }
            }
            JsonLeaf::I64(n) => update(self.ints.entry(n).or_default()),
            JsonLeaf::U64(n) => {
                if let Ok(i) = i64::try_from(n) {
                    update(self.ints.entry(i).or_default());
                } else {
                    update(self.uints.entry(n).or_default());
                }
            }
            JsonLeaf::F64(f) => update(self.floats.entry(f.to_bits()).or_default()),
            JsonLeaf::Bool(b) => {
                let slot = self.bools[usize::from(b)].get_or_insert_with(T::default);
                update(slot);
            }
        }
    }

    fn len(&self) -> usize {
        self.strings.len()
            + self.ints.len()
            + self.uints.len()
            + self.floats.len()
            + usize::from(self.bools[0].is_some())
            + usize::from(self.bools[1].is_some())
    }

    fn into_entries(self) -> impl Iterator<Item = (Value, T)> {
        let strings = self
            .strings
            .into_iter()
            .map(|(s, slot)| (Value::String(s), slot));
        let ints = self
            .ints
            .into_iter()
            .map(|(n, slot)| (Value::from(n), slot));
        let uints = self
            .uints
            .into_iter()
            .map(|(n, slot)| (Value::from(n), slot));
        let floats = self
            .floats
            .into_iter()
            .map(|(bits, slot)| (Value::from(f64::from_bits(bits)), slot));
        let [b_false, b_true] = self.bools;
        let bools = b_false
            .into_iter()
            .map(|slot| (Value::Bool(false), slot))
            .chain(b_true.into_iter().map(|slot| (Value::Bool(true), slot)));
        strings.chain(ints).chain(uints).chain(floats).chain(bools)
    }
}

enum StoredAggAcc<'a> {
    Cardinality {
        seen: StoredBuckets<()>,
    },
    ValueCount {
        count: u64,
    },
    Terms {
        options: TermsOptions<'a>,
        // Count and last document ordinal avoid a fresh set of keys per document.
        counts: StoredBuckets<(u64, usize)>,
    },
    NumericMetric {
        kind: NumericMetric,
        count: u64,
        sum: f64,
        min: Option<f64>,
        max: Option<f64>,
    },
}

impl<'a> From<FieldAggregation<'a>> for StoredAggAcc<'a> {
    fn from(target: FieldAggregation<'a>) -> Self {
        match target {
            FieldAggregation::Metric {
                kind: MetricKind::Cardinality,
                ..
            } => Self::Cardinality {
                seen: StoredBuckets::default(),
            },
            FieldAggregation::Metric {
                kind: MetricKind::ValueCount,
                ..
            } => Self::ValueCount { count: 0 },
            FieldAggregation::Terms(options) => Self::Terms {
                options,
                counts: StoredBuckets::default(),
            },
            FieldAggregation::Metric {
                kind: MetricKind::Numeric(kind),
                ..
            } => Self::NumericMetric {
                kind,
                count: 0,
                sum: 0.0,
                min: None,
                max: None,
            },
        }
    }
}

impl StoredAggAcc<'_> {
    fn visit(&mut self, leaf: JsonLeaf<'_>, doc_ord: usize) {
        match self {
            Self::Cardinality { seen } => seen.visit_leaf(leaf, |_| {}),
            Self::ValueCount { count } => *count += 1,
            Self::Terms { counts, .. } => {
                counts.visit_leaf(leaf, |(count, last)| {
                    if *count == 0 || *last != doc_ord {
                        *count += 1;
                        *last = doc_ord;
                    }
                });
            }
            Self::NumericMetric {
                count,
                sum,
                min,
                max,
                ..
            } => {
                if let Some(f) = leaf.as_f64() {
                    *count += 1;
                    *sum += f;
                    *min = Some(min.map_or(f, |m| m.min(f)));
                    *max = Some(max.map_or(f, |m| m.max(f)));
                }
            }
        }
    }

    fn finish(self, shards: &[AggContext<'_>]) -> Result<Value> {
        Ok(match self {
            Self::Cardinality { seen } => json!({ "value": seen.len() as u64 }),
            Self::ValueCount { count } => json!({ "value": count }),
            Self::Terms { options, counts } => {
                let counts = counts
                    .into_entries()
                    .map(|(value, (n, _))| (StoredKey::new(value), n));
                options.finish(counts, shards, StoredKey::compare, |key, ctx| {
                    let query: Box<dyn Query> = match build_exact_term(
                        ctx.schema,
                        options.field,
                        &key.value,
                        ctx.now_ms(),
                    )? {
                        Some(term) => Box::new(TermQuery::new(term, IndexRecordOption::WithFreqs)),
                        None => Box::new(EmptyQuery),
                    };
                    Ok(query)
                })?
            }
            Self::NumericMetric {
                kind,
                count,
                sum,
                min,
                max,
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
        })
    }
}

pub(super) fn execute(
    aggs: &[(&str, FieldAggregation<'_>)],
    shards: &[AggContext<'_>],
) -> Result<CountedAggregations> {
    let mut shard_addrs = Vec::with_capacity(shards.len());
    let mut total_matches = 0u64;
    for ctx in shards {
        let collector = DocAddressCollector {
            force_scoring: ctx.force_scoring,
            max_docs: MAX_STORED_AGG_DOCS,
        };
        let (addrs, n) =
            run_search_with_executor(ctx.searcher, ctx.query, &collector, ctx.executor)?;
        total_matches += n;
        check_doc_limit(total_matches)?;
        shard_addrs.push(addrs);
    }
    execute_with_addrs(aggs, shards, shard_addrs, total_matches)
}

pub(super) fn execute_with_addrs(
    aggs: &[(&str, FieldAggregation<'_>)],
    shards: &[AggContext<'_>],
    shard_addrs: Vec<Vec<DocAddress>>,
    total_matches: u64,
) -> Result<CountedAggregations> {
    check_doc_limit(total_matches)?;

    let mut paths: Vec<&str> = Vec::with_capacity(aggs.len());
    let mut accs: Vec<(&str, StoredAggAcc<'_>)> = Vec::with_capacity(aggs.len());
    for (name, target) in aggs {
        let field = target.field();
        let source_path = shards
            .iter()
            .find_map(|ctx| ctx.schema.field_spec(field))
            .map(|s| s.source_path.as_str())
            .unwrap_or_else(|| field.strip_suffix(".keyword").unwrap_or(field));
        paths.push(source_path);
        accs.push((*name, StoredAggAcc::from(*target)));
    }

    let mut ordinal = 0usize;
    for (ctx, addrs) in shards.iter().zip(shard_addrs) {
        for addr in addrs {
            ctx.deadline.check()?;
            let doc_ord = ordinal;
            ordinal += 1;
            let doc: TantivyDocument = ctx.searcher.doc(addr)?;
            let raw = doc
                .get_first(ctx.schema.source_field)
                .and_then(|v| tantivy::schema::Value::as_str(&v))
                .ok_or_else(|| AppError::Internal("missing stored source".into()))?;
            visit_source_paths(raw, &paths, &mut |idx, leaf| {
                accs[idx].1.visit(leaf, doc_ord)
            })
            .map_err(AppError::StoredJson)?;
        }
    }

    let mut out = Map::new();
    for (name, acc) in accs {
        out.insert(name.to_owned(), acc.finish(shards)?);
    }

    Ok(CountedAggregations {
        values: out,
        total: total_matches,
    })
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
    fn document_limit_uses_the_full_match_count() {
        let limit = MAX_STORED_AGG_DOCS as u64;
        assert!(check_doc_limit(limit).is_ok());
        assert!(check_doc_limit(limit + 1).is_err());
        assert!(check_doc_limit(1_u64 << 32).is_err());
    }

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
        let raw = r#"{"a":[{"b":[0, -0.0, 0.0, null, false, "0"]},{"b":[["0"], 0]}]}"#;
        let mut buckets = StoredBuckets::<usize>::default();
        let paths = ["a.b"];
        visit_source_paths(raw, &paths, &mut |_, leaf| {
            buckets.visit_leaf(leaf, |n| *n += 1);
        })
        .unwrap();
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

    #[test]
    fn stored_paths_match_literal_dotted_keys_and_nested_objects() {
        let raw_literal = r#"{"attr.fid": 61}"#;
        let raw_nested = r#"{"attr": {"fid": 62}}"#;
        let raw_both = r#"{"attr.fid": 61, "attr": {"fid": 62}}"#;
        let paths = ["attr.fid"];
        let mut buckets = StoredBuckets::<usize>::default();
        for raw in [raw_literal, raw_nested, raw_both] {
            visit_source_paths(raw, &paths, &mut |_, leaf| {
                buckets.visit_leaf(leaf, |n| *n += 1);
            })
            .unwrap();
        }
        let counts: BTreeMap<_, _> = buckets
            .into_entries()
            .map(|(k, n)| (k.to_string(), n))
            .collect();
        assert_eq!(counts["61"], 2);
        assert_eq!(counts["62"], 2);
    }
}
