use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt::Debug;
use std::hash::Hash;

use serde_json::{Map, Value};
use tantivy::columnar::{Cardinality, Column};
use tantivy::query::Query;
use tantivy::DocId;

use super::options::TermsOptions;
use super::AggContext;
use crate::error::Result;

impl TermsOptions<'_> {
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

// Use at most 4 KiB of direct counters per segment for compact value ranges.
// A single hit or a wide range only needs storage for the keys encountered.
pub(super) enum TermCounts<T> {
    Dense { first: T, counts: Vec<u64> },
    Sparse(HashMap<T, u64>),
}

impl<T: Copy + Eq + Hash + Into<i128>> TermCounts<T> {
    pub(super) fn new(first: T, last: T, batch_size: usize) -> Self {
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

    pub(super) fn into_map(self) -> HashMap<T, u64>
    where
        T: From<u32> + std::ops::Add<Output = T>,
    {
        match self {
            Self::Sparse(counts) => counts,
            Self::Dense { first, counts } => (0u32..)
                .zip(counts)
                .filter(|(_, n)| *n != 0)
                .map(|(i, count)| (first + T::from(i), count))
                .collect(),
        }
    }
}

// Integer values and segment-local keyword ordinals are both numeric columns.
// Full columns have one value per document and can be read in batches. Other
// columns can repeat a value, which should count only once per document.
#[derive(Default)]
pub(super) struct TermValues<T> {
    val_buf: Vec<T>,
    doc_seen: Vec<T>,
}

impl<T: Copy + Eq + Hash + Into<i128> + PartialOrd + Debug + Send + Sync + 'static> TermValues<T> {
    #[inline]
    pub(super) fn count(
        &mut self,
        col: &Column<T>,
        docs: &[DocId],
        counts: &mut Option<TermCounts<T>>,
    ) {
        if counts.is_none() && col.values.num_vals() == 0 {
            return;
        }
        let counts = counts
            .get_or_insert_with(|| TermCounts::new(col.min_value(), col.max_value(), docs.len()));
        match counts {
            TermCounts::Dense { first, counts } => {
                let offset = (*first).into();
                self.visit(col, docs, |values| {
                    for &value in values {
                        counts[(value.into() - offset) as usize] += 1;
                    }
                });
            }
            TermCounts::Sparse(counts) => {
                self.visit(col, docs, |values| {
                    // Adjacent documents often belong to the same report.
                    // Hash each run once, even when the key range is large.
                    for run in values.chunk_by(|a, b| a == b) {
                        *counts.entry(run[0]).or_default() += run.len() as u64;
                    }
                });
            }
        }
    }

    #[inline]
    fn visit(&mut self, col: &Column<T>, docs: &[DocId], mut count: impl FnMut(&[T])) {
        if col.get_cardinality() == Cardinality::Full {
            // Full columns have exactly one row per document, so document
            // IDs are row IDs and no per-value Option is needed.
            if let &[doc] = docs {
                count(&[col.values.get_val(doc)]);
            } else {
                self.val_buf.resize(docs.len(), col.min_value());
                col.values.get_vals(docs, &mut self.val_buf);
                count(&self.val_buf);
            }
            return;
        }
        for &doc in docs {
            self.doc_seen.clear();
            for v in col.values_for_doc(doc) {
                if !self.doc_seen.contains(&v) {
                    self.doc_seen.push(v);
                }
            }
            count(&self.doc_seen);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::options::BucketOrder;
    use super::*;
    use serde_json::json;

    #[test]
    fn sparse_runs_count_documents_and_deduplicate_multivalued_rows() -> tantivy::Result<()> {
        use tantivy::schema::{Schema, FAST};
        use tantivy::{doc, Index};

        let mut schema = Schema::builder();
        let id = schema.add_i64_field("id", FAST);
        let tags = schema.add_i64_field("tags", FAST);
        let index = Index::create_in_ram(schema.build());
        let mut writer = index.writer_with_num_threads(1, 15_000_000)?;
        for value in [10i64, 10, 10, 9000, 10, 9000] {
            writer
                .add_document(doc!(id => value, tags => value, tags => value, tags => 10000i64))?;
        }
        writer.commit()?;
        let searcher = index.reader()?.searcher();
        let fields = searcher.segment_reader(0).fast_fields();
        for name in ["id", "tags"] {
            let col = fields.i64(name)?;
            let mut values = TermValues::default();
            let mut counts = None;
            values.count(&col, &[0, 1], &mut counts);
            values.count(&col, &[2, 3, 4, 5], &mut counts);
            let mut expected = HashMap::from([(10, 4), (9000, 2)]);
            if name == "tags" {
                expected.insert(10000, 6);
            }
            assert_eq!(counts.unwrap().into_map(), expected);
        }
        Ok(())
    }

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
            let order = BucketOrder::for_terms(raw.as_ref());
            let mut buckets = [("c", 2), ("a", 2), ("b", 1)];
            buckets.sort_by(|a, b| order.compare(a.1.cmp(&b.1), || a.0.cmp(b.0)));
            assert_eq!(buckets.map(|(key, _)| key), expected);
        }
    }
}
