use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt::Debug;
use std::hash::Hash;
use std::sync::Arc;

use serde_json::{Map, Value};
use tantivy::collector::{Collector, SegmentCollector};
use tantivy::columnar::{Cardinality, Column, StrColumn};
use tantivy::query::{EmptyQuery, Query, TermQuery};
use tantivy::schema::IndexRecordOption;
use tantivy::{DocId, Score, SegmentOrdinal, SegmentReader, Term};

use super::{fast_field, needs_custom_execution, sub_aggs, AggContext, PartialAggregation};
use crate::engine::fast_field_cache::{decode_ordinal, FastFieldCache, LazyColumn};
use crate::engine::schema::{CompiledSchema, FieldKind};
use crate::error::Result;

#[derive(Clone, Copy)]
pub(super) struct TermsOptions<'a> {
    size: usize,
    min_doc_count: u64,
    order: TermsOrder,
    children: Option<&'a Map<String, Value>>,
}

impl<'a> TermsOptions<'a> {
    pub(super) fn parse(terms: &Map<String, Value>, outer: &'a Map<String, Value>) -> Self {
        Self {
            size: terms.get("size").and_then(Value::as_u64).unwrap_or(10) as usize,
            min_doc_count: terms
                .get("min_doc_count")
                .and_then(Value::as_u64)
                .unwrap_or(1),
            order: TermsOrder::parse(terms.get("order")),
            children: sub_aggs(outer),
        }
    }

    // Only materialize JSON keys and child queries for the buckets that survive truncation.
    pub(super) fn finish<K: Into<Value>>(
        self,
        counts: impl Iterator<Item = (K, u64)>,
        shards: &[AggContext<'_>],
        compare: impl Fn(&K, &K) -> Ordering,
        filter: impl Fn(&K, AggContext<'_>) -> Result<Box<dyn Query>>,
    ) -> Result<Value> {
        let mut entries: Vec<_> = counts.filter(|(_, n)| *n >= self.min_doc_count).collect();
        entries.sort_by(|(a, ac), (b, bc)| self.order.compare(ac.cmp(bc), || compare(a, b)));
        let other = truncate(&mut entries, self.size, |(_, count)| *count);
        let mut buckets = Vec::with_capacity(entries.len());
        for (key, count) in entries {
            let children = match self.children {
                Some(subs) => Some(super::children(shards, subs, |ctx| filter(&key, ctx))?),
                None => None,
            };
            let mut bucket = Map::new();
            bucket.insert("key".into(), key.into());
            bucket.insert("doc_count".into(), count.into());
            if let Some(children) = children {
                bucket.extend(children);
            }
            buckets.push(Value::Object(bucket));
        }
        Ok(response(buckets, other, 0))
    }
}

pub(super) fn truncate<T>(entries: &mut Vec<T>, size: usize, count: impl Fn(&T) -> u64) -> u64 {
    let other = entries.iter().skip(size).map(count).sum();
    entries.truncate(size);
    other
}

pub(super) fn response(buckets: Vec<Value>, other: u64, error: u64) -> Value {
    let mut out = Map::with_capacity(3);
    out.insert("doc_count_error_upper_bound".into(), error.into());
    out.insert("sum_other_doc_count".into(), other.into());
    out.insert("buckets".into(), Value::Array(buckets));
    Value::Object(out)
}

enum FastField {
    Integer,
    Keyword,
}

pub(super) struct FastTerms<'a> {
    name: &'a str,
    field: FastField,
    options: TermsOptions<'a>,
}

pub(super) fn fast_terms<'a>(
    obj: &'a Map<String, Value>,
    schema: &CompiledSchema,
    distributed: bool,
) -> Option<FastTerms<'a>> {
    let terms = obj.get("terms")?.as_object()?;
    let name = terms.get("field")?.as_str()?;
    fast_field(schema, name)?;
    let field = match schema.field_spec(name)?.kind {
        FieldKind::I64 => FastField::Integer,
        FieldKind::Keyword => FastField::Keyword,
        _ => return None,
    };
    // Leave unsupported options and entirely native subtrees to Tantivy.
    if terms
        .keys()
        .any(|k| !matches!(k.as_str(), "field" | "size" | "min_doc_count" | "order"))
    {
        return None;
    }
    if let Some(order) = terms.get("order").and_then(Value::as_object) {
        if order.len() != 1 || !(order.contains_key("_count") || order.contains_key("_key")) {
            return None;
        }
    }
    let options = TermsOptions::parse(terms, obj);
    if !distributed
        && options
            .children
            .is_some_and(|subs| !needs_custom_execution(subs, schema))
    {
        return None;
    }
    Some(FastTerms {
        name,
        field,
        options,
    })
}

impl FastTerms<'_> {
    pub(super) fn execute(self, shards: &[AggContext<'_>]) -> Result<PartialAggregation<Value>> {
        let name = self.name;
        let query =
            |term| Ok(Box::new(TermQuery::new(term, IndexRecordOption::Basic)) as Box<dyn Query>);
        match self.field {
            FastField::Integer => {
                let (counts, total) = collect_counts(shards, |ctx| FastTermsI64Collector {
                    field: name.to_owned(),
                    force_scoring: ctx.force_scoring,
                    fast_field_cache: ctx.fast_field_cache.cloned(),
                })?;
                let result =
                    self.options
                        .finish(counts.into_iter(), shards, Ord::cmp, |key, ctx| {
                            let Some(handle) = ctx.schema.field_handle(name) else {
                                return Ok(Box::new(EmptyQuery));
                            };
                            query(Term::from_field_i64(handle, *key))
                        })?;
                Ok(PartialAggregation {
                    value: result,
                    total: Some(total),
                })
            }
            FastField::Keyword => {
                let (counts, total) = collect_counts(shards, |ctx| FastTermsStrCollector {
                    field: name.to_owned(),
                    force_scoring: ctx.force_scoring,
                    fast_field_cache: ctx.fast_field_cache.cloned(),
                })?;
                let result =
                    self.options
                        .finish(counts.into_iter(), shards, Ord::cmp, |key, ctx| {
                            let Some(handle) = ctx.schema.field_handle(name) else {
                                return Ok(Box::new(EmptyQuery));
                            };
                            query(Term::from_field_text(handle, key))
                        })?;
                Ok(PartialAggregation {
                    value: result,
                    total: Some(total),
                })
            }
        }
    }
}

fn collect_counts<K: Hash + Eq, C: Collector<Fruit = (HashMap<K, u64>, u64)>>(
    shards: &[AggContext<'_>],
    collector: impl Fn(AggContext<'_>) -> C,
) -> Result<(HashMap<K, u64>, u64)> {
    let collect = |ctx: &AggContext<'_>| ctx.searcher.search(ctx.query, &collector(*ctx));
    if let [ctx] = shards {
        return Ok(collect(ctx)?);
    }
    Ok(merge_counts(shards.iter().map(collect))?)
}

fn merge_counts<K: Eq + Hash>(
    segments: impl IntoIterator<Item = tantivy::Result<(HashMap<K, u64>, u64)>>,
) -> tantivy::Result<(HashMap<K, u64>, u64)> {
    let mut segments = segments.into_iter();
    let (mut merged, mut total) = segments.next().transpose()?.unwrap_or_default();
    for segment in segments {
        let (counts, matched) = segment?;
        total += matched;
        for (key, count) in counts {
            *merged.entry(key).or_default() += count;
        }
    }
    Ok((merged, total))
}

#[derive(Clone, Copy)]
enum TermsOrder {
    CountDesc,
    CountAsc,
    KeyAsc,
    KeyDesc,
}

impl TermsOrder {
    fn parse(raw: Option<&Value>) -> Self {
        let Some((key, direction)) = raw.and_then(Value::as_object).and_then(|o| o.iter().next())
        else {
            return Self::CountDesc;
        };
        let desc = direction.as_str().map(|s| s.eq_ignore_ascii_case("desc"));
        match (key.as_str(), desc) {
            ("_key", Some(true)) => Self::KeyDesc,
            ("_key", _) => Self::KeyAsc,
            (_, Some(false)) => Self::CountAsc,
            _ => Self::CountDesc,
        }
    }

    fn compare(self, count: Ordering, key: impl FnOnce() -> Ordering) -> Ordering {
        match self {
            Self::CountDesc => count.reverse().then_with(key),
            Self::CountAsc => count.then_with(key),
            Self::KeyAsc => key(),
            Self::KeyDesc => key().reverse(),
        }
    }
}

// Use at most 4 KiB of direct counters per segment for compact value ranges.
// A single hit or a wide range only needs storage for the keys encountered.
enum TermCounts<T> {
    Dense { first: T, counts: Vec<u64> },
    Sparse(HashMap<T, u64>),
}

impl<T: Copy + Eq + Hash + Into<i128>> TermCounts<T> {
    fn new(first: T, last: T, batch_size: usize) -> Self {
        // Widen before subtracting so even the entire i64 range is safe.
        let width = last.into() - first.into() + 1;
        if batch_size > 1 && (1..=512).contains(&width) {
            Self::Dense {
                first,
                counts: vec![0; width as usize],
            }
        } else {
            Self::Sparse(HashMap::new())
        }
    }

    fn into_map(self) -> HashMap<T, u64>
    where
        T: From<u32> + std::ops::Add<Output = T>,
    {
        match self {
            Self::Sparse(counts) => counts,
            Self::Dense { first, counts } => counts
                .into_iter()
                .enumerate()
                .filter(|(_, n)| *n != 0)
                .map(|(i, count)| (first + T::from(i as u32), count))
                .collect(),
        }
    }
}

// Integer values and segment-local keyword ordinals are both numeric columns.
// Full columns have one value per document and can be read in batches. Other
// columns can repeat a value, which should count only once per document.
#[derive(Default)]
struct TermValues<T> {
    val_buf: Vec<T>,
    doc_seen: Vec<T>,
}

impl<T: Copy + Eq + Hash + Into<i128> + PartialOrd + Debug + Send + Sync + 'static> TermValues<T> {
    #[inline]
    fn count(&mut self, col: &Column<T>, docs: &[DocId], counts: &mut Option<TermCounts<T>>) {
        if counts.is_none() && col.values.num_vals() == 0 {
            return;
        }
        let counts = counts
            .get_or_insert_with(|| TermCounts::new(col.min_value(), col.max_value(), docs.len()));
        match counts {
            TermCounts::Dense { first, counts } => {
                let offset = (*first).into();
                self.visit(col, docs, |v| counts[(v.into() - offset) as usize] += 1);
            }
            TermCounts::Sparse(counts) => {
                self.visit(col, docs, |v| *counts.entry(v).or_default() += 1)
            }
        }
    }

    #[inline]
    fn visit(&mut self, col: &Column<T>, docs: &[DocId], mut count: impl FnMut(T)) {
        if col.get_cardinality() == Cardinality::Full {
            // Full columns have exactly one row per document, so document
            // IDs are row IDs and no per-value Option is needed.
            if let &[doc] = docs {
                count(col.values.get_val(doc));
            } else {
                self.val_buf.resize(docs.len(), col.min_value());
                col.values.get_vals(docs, &mut self.val_buf);
                for &value in &self.val_buf {
                    count(value);
                }
            }
            return;
        }
        for &doc in docs {
            self.doc_seen.clear();
            for v in col.values_for_doc(doc) {
                if !self.doc_seen.contains(&v) {
                    self.doc_seen.push(v);
                    count(v);
                }
            }
        }
    }
}

struct FastTermsI64Collector {
    field: String,
    force_scoring: bool,
    fast_field_cache: Option<Arc<FastFieldCache>>,
}

struct FastTermsI64SegmentCollector {
    col: LazyColumn<Column<i64>>,
    terms: TermValues<i64>,
    counts: Option<TermCounts<i64>>,
    total_matches: u64,
}

impl Collector for FastTermsI64Collector {
    type Fruit = (HashMap<i64, u64>, u64);
    type Child = FastTermsI64SegmentCollector;

    fn for_segment(
        &self,
        _segment_local_id: SegmentOrdinal,
        segment_reader: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        Ok(FastTermsI64SegmentCollector {
            col: LazyColumn::new(segment_reader, &self.field, self.fast_field_cache.clone()),
            terms: TermValues::default(),
            counts: None,
            total_matches: 0,
        })
    }

    fn requires_scoring(&self) -> bool {
        self.force_scoring
    }

    fn merge_fruits(
        &self,
        segment_fruits: Vec<tantivy::Result<Self::Fruit>>,
    ) -> tantivy::Result<Self::Fruit> {
        merge_counts(segment_fruits)
    }
}

impl SegmentCollector for FastTermsI64SegmentCollector {
    type Fruit = tantivy::Result<(HashMap<i64, u64>, u64)>;

    #[inline]
    fn collect(&mut self, doc: DocId, _score: Score) {
        self.collect_block(std::slice::from_ref(&doc));
    }

    #[inline]
    fn collect_block(&mut self, docs: &[DocId]) {
        if docs.is_empty() {
            return;
        }
        self.total_matches += docs.len() as u64;
        if let Some(col) = self.col.get(|reader, field, cache| match cache {
            Some(c) => c.get_i64(reader, field),
            None => reader.fast_fields().column_opt(field),
        }) {
            self.terms.count(col, docs, &mut self.counts);
        }
    }

    fn harvest(self) -> Self::Fruit {
        self.col.finish()?;
        Ok((
            self.counts.map(TermCounts::into_map).unwrap_or_default(),
            self.total_matches,
        ))
    }
}

struct FastTermsStrCollector {
    field: String,
    force_scoring: bool,
    fast_field_cache: Option<Arc<FastFieldCache>>,
}

struct FastTermsStrSegmentCollector {
    col: LazyColumn<StrColumn>,
    ordinals: TermValues<u64>,
    counts: Option<TermCounts<u64>>,
    total_matches: u64,
}

impl Collector for FastTermsStrCollector {
    type Fruit = (HashMap<String, u64>, u64);
    type Child = FastTermsStrSegmentCollector;

    fn for_segment(
        &self,
        _segment_local_id: SegmentOrdinal,
        segment_reader: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        Ok(FastTermsStrSegmentCollector {
            col: LazyColumn::new(segment_reader, &self.field, self.fast_field_cache.clone()),
            ordinals: TermValues::default(),
            counts: None,
            total_matches: 0,
        })
    }

    fn requires_scoring(&self) -> bool {
        self.force_scoring
    }

    fn merge_fruits(
        &self,
        segment_fruits: Vec<tantivy::Result<Self::Fruit>>,
    ) -> tantivy::Result<Self::Fruit> {
        merge_counts(segment_fruits)
    }
}

impl SegmentCollector for FastTermsStrSegmentCollector {
    type Fruit = tantivy::Result<(HashMap<String, u64>, u64)>;

    #[inline]
    fn collect(&mut self, doc: DocId, _score: Score) {
        self.collect_block(std::slice::from_ref(&doc));
    }

    #[inline]
    fn collect_block(&mut self, docs: &[DocId]) {
        if docs.is_empty() {
            return;
        }
        self.total_matches += docs.len() as u64;
        if let Some(col) = self.col.get(|reader, field, cache| match cache {
            Some(c) => c.get_str(reader, field),
            None => reader.fast_fields().str(field),
        }) {
            self.ordinals.count(col.ords(), docs, &mut self.counts);
        }
    }

    fn harvest(self) -> Self::Fruit {
        let (Some(col), Some(counts)) = (self.col.finish()?, self.counts) else {
            return Ok((HashMap::new(), self.total_matches));
        };
        let counts = counts.into_map();
        let mut out = HashMap::with_capacity(counts.len());
        for (ord, count) in counts {
            out.insert(decode_ordinal(&col, ord)?, count);
        }
        Ok((out, self.total_matches))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn counter_ranges_handle_extreme_values_and_omit_unseen_keys() {
        assert!(matches!(
            TermCounts::new(i64::MIN, i64::MAX, 64),
            TermCounts::Sparse(_)
        ));
        assert!(matches!(
            TermCounts::new(0u64, u64::MAX, 64),
            TermCounts::Sparse(_)
        ));
        for first in [i64::MIN, -1, i64::MAX - 2] {
            let mut terms = TermCounts::new(first, first + 2, 64);
            let TermCounts::Dense { counts, .. } = &mut terms else {
                panic!("expected direct counters for a three-value range");
            };
            counts.copy_from_slice(&[1, 0, 2]);
            assert_eq!(
                terms.into_map(),
                HashMap::from([(first, 1), (first + 2, 2)])
            );
        }
    }

    #[test]
    fn terms_order_uses_ascending_keys_for_count_ties() {
        for (raw, expected) in [
            (None, ["a", "c", "b"]),
            (Some(json!({"_count":"asc"})), ["b", "a", "c"]),
            (Some(json!({"_key":"asc"})), ["a", "b", "c"]),
            (Some(json!({"_key":"DESC"})), ["c", "b", "a"]),
        ] {
            let order = TermsOrder::parse(raw.as_ref());
            let mut buckets = [("c", 2), ("a", 2), ("b", 1)];
            buckets.sort_by(|a, b| order.compare(a.1.cmp(&b.1), || a.0.cmp(b.0)));
            assert_eq!(buckets.map(|(key, _)| key), expected);
        }
    }
}
