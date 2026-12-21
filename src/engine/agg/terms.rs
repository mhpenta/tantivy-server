use std::cell::OnceCell;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt::Debug;
use std::hash::Hash;
use std::sync::Arc;

use serde_json::{Map, Value};
use tantivy::collector::{Collector, SegmentCollector};
use tantivy::columnar::{Cardinality, Column, StrColumn};
use tantivy::query::{Query, TermQuery};
use tantivy::schema::{Field, IndexRecordOption};
use tantivy::{DocId, Score, SegmentOrdinal, SegmentReader, Term};

use super::{fast_field, needs_custom_execution, sub_aggs, AggContext};
use crate::engine::fast_field_cache::FastFieldCache;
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
        base_query: &dyn Query,
        ctx: AggContext<'_>,
        compare: impl Fn(&K, &K) -> Ordering,
        filter: impl Fn(&K) -> Result<Box<dyn Query>>,
    ) -> Result<Value> {
        let mut entries: Vec<_> = counts.filter(|(_, n)| *n >= self.min_doc_count).collect();
        entries.sort_by(|(a, ac), (b, bc)| self.order.compare(ac.cmp(bc), || compare(a, b)));
        let other = truncate(&mut entries, self.size, |(_, count)| *count);
        let mut buckets = Vec::with_capacity(entries.len());
        for (key, count) in entries {
            let child_filter = match self.children {
                Some(subs) => Some((subs, filter(&key)?)),
                None => None,
            };
            let mut bucket = Map::new();
            bucket.insert("key".into(), key.into());
            bucket.insert("doc_count".into(), count.into());
            if let Some((subs, query)) = child_filter {
                ctx.add_sub_aggs(&mut bucket, subs, base_query, query)?;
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
    Integer(Field),
    Keyword(Field),
}

pub(super) struct FastTerms<'a> {
    name: &'a str,
    field: FastField,
    options: TermsOptions<'a>,
}

pub(super) fn fast_terms<'a>(
    obj: &'a Map<String, Value>,
    schema: &CompiledSchema,
) -> Option<FastTerms<'a>> {
    let terms = obj.get("terms")?.as_object()?;
    let name = terms.get("field")?.as_str()?;
    let handle = fast_field(schema, name)?;
    let field = match schema.field_spec(name)?.kind {
        FieldKind::I64 => FastField::Integer(handle),
        FieldKind::Keyword => FastField::Keyword(handle),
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
    if options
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
    pub(super) fn execute(
        self,
        base_query: &dyn Query,
        ctx: AggContext<'_>,
    ) -> Result<(Value, u64)> {
        let field = self.name.to_owned();
        let force_scoring = ctx.force_scoring;
        let fast_field_cache = ctx.fast_field_cache.cloned();
        let term_query =
            |term| Ok(Box::new(TermQuery::new(term, IndexRecordOption::Basic)) as Box<dyn Query>);
        let (result, total) = match self.field {
            FastField::Integer(handle) => {
                let collector = FastTermsI64Collector {
                    field,
                    force_scoring,
                    fast_field_cache,
                };
                let (counts, total) = ctx.searcher.search(base_query, &collector)?;
                let result =
                    self.options
                        .finish(counts.into_iter(), base_query, ctx, Ord::cmp, |key| {
                            term_query(Term::from_field_i64(handle, *key))
                        })?;
                (result, total)
            }
            FastField::Keyword(handle) => {
                let collector = FastTermsStrCollector {
                    field,
                    force_scoring,
                    fast_field_cache,
                };
                let (counts, total) = ctx.searcher.search(base_query, &collector)?;
                let result =
                    self.options
                        .finish(counts.into_iter(), base_query, ctx, Ord::cmp, |key| {
                            term_query(Term::from_field_text(handle, key))
                        })?;
                (result, total)
            }
        };
        Ok((result, total))
    }
}

fn merge_counts<K: Eq + Hash>(segments: Vec<(HashMap<K, u64>, u64)>) -> (HashMap<K, u64>, u64) {
    let mut segments = segments.into_iter();
    let (mut merged, mut total) = segments.next().unwrap_or_default();
    for (counts, matched) in segments {
        total += matched;
        for (key, count) in counts {
            *merged.entry(key).or_default() += count;
        }
    }
    (merged, total)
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
    val_buf: Vec<Option<T>>,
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
            if let &[doc] = docs {
                if let Some(v) = col.first(doc) {
                    count(v);
                }
            } else {
                self.val_buf.resize(docs.len(), None);
                col.first_vals(docs, &mut self.val_buf);
                for &v in self.val_buf.iter().flatten() {
                    count(v);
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
    seg_reader: SegmentReader,
    field: String,
    fast_field_cache: Option<Arc<FastFieldCache>>,
    col: OnceCell<Option<Column<i64>>>,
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
            seg_reader: segment_reader.clone(),
            field: self.field.clone(),
            fast_field_cache: self.fast_field_cache.clone(),
            col: OnceCell::new(),
            terms: TermValues::default(),
            counts: None,
            total_matches: 0,
        })
    }

    fn requires_scoring(&self) -> bool {
        self.force_scoring
    }

    fn merge_fruits(&self, segment_fruits: Vec<Self::Fruit>) -> tantivy::Result<Self::Fruit> {
        Ok(merge_counts(segment_fruits))
    }
}

impl SegmentCollector for FastTermsI64SegmentCollector {
    type Fruit = (HashMap<i64, u64>, u64);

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
        let col = self.col.get_or_init(|| match &self.fast_field_cache {
            Some(c) => c.get_i64(&self.seg_reader, &self.field),
            None => self.seg_reader.fast_fields().i64(&self.field).ok(),
        });
        if let Some(col) = col {
            self.terms.count(col, docs, &mut self.counts);
        }
    }

    fn harvest(self) -> Self::Fruit {
        (
            self.counts.map(TermCounts::into_map).unwrap_or_default(),
            self.total_matches,
        )
    }
}

struct FastTermsStrCollector {
    field: String,
    force_scoring: bool,
    fast_field_cache: Option<Arc<FastFieldCache>>,
}

struct FastTermsStrSegmentCollector {
    seg_reader: SegmentReader,
    field: String,
    fast_field_cache: Option<Arc<FastFieldCache>>,
    col: OnceCell<Option<StrColumn>>,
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
            seg_reader: segment_reader.clone(),
            field: self.field.clone(),
            fast_field_cache: self.fast_field_cache.clone(),
            col: OnceCell::new(),
            ordinals: TermValues::default(),
            counts: None,
            total_matches: 0,
        })
    }

    fn requires_scoring(&self) -> bool {
        self.force_scoring
    }

    fn merge_fruits(&self, segment_fruits: Vec<Self::Fruit>) -> tantivy::Result<Self::Fruit> {
        Ok(merge_counts(segment_fruits))
    }
}

impl SegmentCollector for FastTermsStrSegmentCollector {
    type Fruit = (HashMap<String, u64>, u64);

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
        let col = self.col.get_or_init(|| match &self.fast_field_cache {
            Some(c) => c.get_str(&self.seg_reader, &self.field).ok().flatten(),
            None => self
                .seg_reader
                .fast_fields()
                .str(&self.field)
                .ok()
                .flatten(),
        });
        if let Some(col) = col {
            self.ordinals.count(col.ords(), docs, &mut self.counts);
        }
    }

    fn harvest(self) -> Self::Fruit {
        let (Some(col), Some(counts)) = (self.col.into_inner().flatten(), self.counts) else {
            return (HashMap::new(), self.total_matches);
        };
        let counts = counts.into_map();
        let mut out = HashMap::with_capacity(counts.len());
        for (ord, count) in counts {
            let mut key = String::new();
            if matches!(col.ord_to_str(ord, &mut key), Ok(true)) {
                out.insert(key, count);
            }
        }
        (out, self.total_matches)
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
