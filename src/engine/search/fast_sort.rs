//! Fast primitive top-K collector for single-field `i64` / `date` sorts without scoring.
//!
//! Avoids per-document `SortValue` / `SortKeys` wrapping, millisecond division, and
//! virtual column dispatch by batch-fetching 64 values at a time via `ColumnValues::get_vals`,
//! comparing raw monotonic `u64` values against a register threshold, and sharing a monotonic
//! `AtomicU64` global cutoff across segments to skip fast-field reads (or whole segments when
//! `track_total_hits == false`).

use std::cmp::Ordering;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::sync::Arc;

use tantivy::collector::{Collector, SegmentCollector};
use tantivy::columnar::{Cardinality, Column, MonotonicallyMappableToU64};
use tantivy::index::IndexSortByField;
use tantivy::query::Weight;
use tantivy::{
    DateTime, DocAddress, DocId, DocSet, Score, SegmentOrdinal, SegmentReader, TantivyError,
    TERMINATED,
};

use super::{cmp_sort_candidate, SortCandidate, SortKeys, SortMissing, SortSpec, SortValue};
use crate::engine::fast_field_cache::FastFieldCache;
use crate::engine::schema::FieldKind;

const BATCH_LEN: usize = 64;

#[derive(Clone, Copy)]
pub(super) enum NumericSortKind {
    I64,
    Date,
}

pub(super) struct FastNumericSortCollector {
    pub field: String,
    pub kind: NumericSortKind,
    pub desc: bool,
    pub missing: SortMissing,
    pub limit: usize,
    pub track_total_hits: bool,
    /// True when the index's `IndexSortByField` matches `(field, desc)`.
    pub index_sorted: bool,
    pub fast_field_cache: Option<Arc<FastFieldCache>>,
    pub sort_specs: Arc<[SortSpec]>,
    global_ready: AtomicBool,
    global_cutoff: AtomicU64,
}

impl FastNumericSortCollector {
    pub(super) fn try_new(
        sort_specs: &[SortSpec],
        limit: usize,
        track_total_hits: bool,
        fast_field_cache: Option<Arc<FastFieldCache>>,
        index_sort: Option<&IndexSortByField>,
    ) -> Option<Self> {
        if limit == 0 || sort_specs.len() != 1 {
            return None;
        }
        let SortSpec::Field {
            name,
            kind,
            desc,
            missing,
        } = &sort_specs[0]
        else {
            return None;
        };
        let num_kind = match kind {
            FieldKind::I64 => NumericSortKind::I64,
            FieldKind::Date => NumericSortKind::Date,
            _ => return None,
        };
        let index_sorted =
            index_sort.is_some_and(|s| s.field == *name && s.order.is_desc() == *desc);
        let init_cutoff = if *desc { 0 } else { u64::MAX };
        Some(Self {
            field: name.clone(),
            kind: num_kind,
            desc: *desc,
            missing: *missing,
            limit,
            track_total_hits,
            index_sorted,
            fast_field_cache,
            sort_specs: Arc::from(sort_specs),
            global_ready: AtomicBool::new(false),
            global_cutoff: AtomicU64::new(init_cutoff),
        })
    }

    #[inline]
    fn cardinality_matches_index_sort(&self, cardinality: Cardinality) -> bool {
        if !self.index_sorted {
            return false;
        }
        match cardinality {
            Cardinality::Full => true,
            // Tantivy orders missing values LAST for Desc and FIRST for Asc.
            Cardinality::Optional => {
                (self.desc && self.missing == SortMissing::Last)
                    || (!self.desc && self.missing == SortMissing::First)
            }
            Cardinality::Multivalued => false,
        }
    }

    #[inline]
    fn can_prune_with_global(&self) -> bool {
        self.missing == SortMissing::Last
    }

    #[inline]
    fn load_global_cutoff(&self) -> Option<u64> {
        if self.can_prune_with_global() && self.global_ready.load(AtomicOrdering::Acquire) {
            Some(self.global_cutoff.load(AtomicOrdering::Relaxed))
        } else {
            None
        }
    }

    #[inline]
    fn publish_global_cutoff(&self, val: u64) {
        if !self.can_prune_with_global() {
            return;
        }
        if self.desc {
            self.global_cutoff.fetch_max(val, AtomicOrdering::Release);
        } else {
            self.global_cutoff.fetch_min(val, AtomicOrdering::Release);
        }
        self.global_ready.store(true, AtomicOrdering::Release);
    }

    #[inline]
    fn seg_pruned_by_cutoff(&self, seg_best: u64, cutoff: u64) -> bool {
        if self.desc {
            seg_best < cutoff
        } else {
            seg_best > cutoff
        }
    }

    fn collect_typed_segment<T>(
        &self,
        weight: &dyn Weight,
        segment_ord: SegmentOrdinal,
        reader: &SegmentReader,
        open: impl Fn(&SegmentReader) -> tantivy::Result<Option<Column<T>>>,
        to_sort_value: impl Fn(u64) -> SortValue,
    ) -> tantivy::Result<FastSortFruit>
    where
        T: MonotonicallyMappableToU64
            + PartialOrd
            + Copy
            + Default
            + fmt::Debug
            + Send
            + Sync
            + 'static,
    {
        // Fast segment-level prune before scanning postings when total hits are not
        // tracked and a global cutoff is already established. When `track_total_hits`
        // is true we defer column opening until the first matching batch so segments
        // with zero matches never open fast-field columns unnecessarily.
        let mut opened_col: Option<Option<Column<T>>> = None;
        if !self.track_total_hits {
            if let Some(cutoff) = self.load_global_cutoff() {
                let col_opt = open(reader)?;
                let pruned = match &col_opt {
                    None => true,
                    Some(col) if col.num_docs() == 0 => true,
                    Some(col) => {
                        let seg_best = if self.desc {
                            col.max_value().to_u64()
                        } else {
                            col.min_value().to_u64()
                        };
                        self.seg_pruned_by_cutoff(seg_best, cutoff)
                    }
                };
                if pruned {
                    return Ok(FastSortFruit {
                        candidates: Vec::new(),
                        total_matches: 0,
                    });
                }
                opened_col = Some(col_opt);
            }
        }

        // Pre-sorted early termination when segment doc_ids are already ordered
        // identically to this query's `(sort_value, doc_id)` order.
        if self.index_sorted {
            let col_opt = match opened_col {
                Some(col_opt) => col_opt,
                None => open(reader)?,
            };
            if let Some(col) = col_opt
                .as_ref()
                .filter(|c| self.cardinality_matches_index_sort(c.get_cardinality()))
            {
                return self.collect_presorted_segment(
                    weight,
                    segment_ord,
                    reader,
                    col,
                    &to_sort_value,
                );
            }
            opened_col = Some(col_opt);
        }

        let alive = reader.alive_bitset();
        let mut total_matches = 0u64;
        let mut heap = RawTopK::new(self.limit, self.desc, self.missing);
        let mut skip_values = false;
        let mut col_err: Option<TantivyError> = None;
        let mut seg_best: Option<u64> = None;
        let mut is_full = false;
        let mut local_cutoff: Option<u64> = self.load_global_cutoff();
        let mut vals = [T::default(); BATCH_LEN];
        let mut opt_vals: [Option<T>; BATCH_LEN] = [None; BATCH_LEN];
        let mut alive_buf = [0u32; BATCH_LEN];

        let mut process_batch = |docs: &[DocId]| {
            if docs.is_empty() || col_err.is_some() {
                return;
            }
            total_matches += docs.len() as u64;
            if skip_values {
                return;
            }

            if opened_col.is_none() {
                match open(reader) {
                    Ok(col_opt) => {
                        if let Some(col) = &col_opt {
                            is_full = col.get_cardinality() == Cardinality::Full;
                            if col.num_docs() > 0 {
                                seg_best = Some(if self.desc {
                                    col.max_value().to_u64()
                                } else {
                                    col.min_value().to_u64()
                                });
                            }
                        }
                        opened_col = Some(col_opt);
                    }
                    Err(e) => {
                        col_err = Some(e);
                        return;
                    }
                }
            } else if seg_best.is_none() {
                if let Some(Some(col)) = &opened_col {
                    is_full = col.get_cardinality() == Cardinality::Full;
                    if col.num_docs() > 0 {
                        seg_best = Some(if self.desc {
                            col.max_value().to_u64()
                        } else {
                            col.min_value().to_u64()
                        });
                    }
                }
            }

            if let Some(gc) = self.load_global_cutoff() {
                local_cutoff = Some(match local_cutoff {
                    Some(lc) if self.desc => lc.max(gc),
                    Some(lc) => lc.min(gc),
                    None => gc,
                });
            }

            let Some(Some(col)) = &opened_col else {
                // Entire segment is missing this field.
                if self.can_prune_with_global() && local_cutoff.is_some() {
                    skip_values = true;
                    return;
                }
                for &doc in docs {
                    heap.push(RawEntry::missing(doc));
                }
                if heap.is_full() {
                    skip_values = true;
                }
                return;
            };

            if let (Some(sb), Some(lc)) = (seg_best, local_cutoff) {
                if (is_full || self.can_prune_with_global()) && self.seg_pruned_by_cutoff(sb, lc) {
                    skip_values = true;
                    return;
                }
            }

            if is_full {
                for chunk in docs.chunks(BATCH_LEN) {
                    let n = chunk.len();
                    col.values.get_vals(chunk, &mut vals[..n]);
                    if let Some(lc) = local_cutoff {
                        if self.desc {
                            for i in 0..n {
                                let u = vals[i].to_u64();
                                if u < lc {
                                    continue;
                                }
                                if heap.push(RawEntry::present(u, chunk[i])) {
                                    if let Some(worst) = heap.full_present_worst() {
                                        if worst > lc {
                                            local_cutoff = Some(worst);
                                            self.publish_global_cutoff(worst);
                                        }
                                    }
                                }
                            }
                        } else {
                            for i in 0..n {
                                let u = vals[i].to_u64();
                                if u > lc {
                                    continue;
                                }
                                if heap.push(RawEntry::present(u, chunk[i])) {
                                    if let Some(worst) = heap.full_present_worst() {
                                        if worst < lc {
                                            local_cutoff = Some(worst);
                                            self.publish_global_cutoff(worst);
                                        }
                                    }
                                }
                            }
                        }
                    } else {
                        for i in 0..n {
                            let u = vals[i].to_u64();
                            if heap.push(RawEntry::present(u, chunk[i])) {
                                if let Some(worst) = heap.full_present_worst() {
                                    local_cutoff = Some(worst);
                                    self.publish_global_cutoff(worst);
                                }
                            }
                        }
                    }
                }
            } else {
                for chunk in docs.chunks(BATCH_LEN) {
                    let n = chunk.len();
                    opt_vals[..n].fill(None);
                    col.first_vals(chunk, &mut opt_vals[..n]);
                    for i in 0..n {
                        let entry = match opt_vals[i] {
                            Some(v) => {
                                let u = v.to_u64();
                                if let Some(lc) = local_cutoff {
                                    if self.can_prune_with_global()
                                        && ((self.desc && u < lc) || (!self.desc && u > lc))
                                    {
                                        continue;
                                    }
                                }
                                RawEntry::present(u, chunk[i])
                            }
                            None => {
                                if self.can_prune_with_global() && local_cutoff.is_some() {
                                    continue;
                                }
                                RawEntry::missing(chunk[i])
                            }
                        };
                        if heap.push(entry) {
                            if let Some(worst) = heap.full_present_worst() {
                                let improved = match local_cutoff {
                                    None => true,
                                    Some(lc) if self.desc => worst > lc,
                                    Some(lc) => worst < lc,
                                };
                                if improved {
                                    local_cutoff = Some(worst);
                                    self.publish_global_cutoff(worst);
                                }
                            }
                        }
                    }
                }
            }
        };

        weight.for_each_no_score(reader, &mut |docs| {
            if let Some(alive_bs) = alive {
                for chunk in docs.chunks(BATCH_LEN) {
                    let mut len = 0usize;
                    for &d in chunk {
                        if alive_bs.is_alive(d) {
                            alive_buf[len] = d;
                            len += 1;
                        }
                    }
                    if len > 0 {
                        process_batch(&alive_buf[..len]);
                    }
                }
            } else {
                process_batch(docs);
            }
        })?;

        if let Some(err) = col_err {
            return Err(err);
        }

        let candidates = heap
            .into_vec()
            .into_iter()
            .map(|entry| {
                let key = if entry.missing {
                    SortValue::Missing
                } else {
                    to_sort_value(entry.val)
                };
                SortCandidate {
                    addr: DocAddress::new(segment_ord, entry.doc),
                    score: 0.0,
                    keys: SortKeys::Single(key),
                }
            })
            .collect();

        Ok(FastSortFruit {
            candidates,
            total_matches,
        })
    }

    /// Fast path for segments whose `doc_id` order already matches the requested sort.
    ///
    /// - When `track_total_hits == false`: pulls only the first `limit` live matching
    ///   documents via `weight.scorer(...)` and stops immediately.
    /// - When `track_total_hits == true`: captures only the first `limit` live matches
    ///   and counts remaining matches via `for_each_no_score` with zero fast-field reads
    ///   or heap operations.
    fn collect_presorted_segment<T>(
        &self,
        weight: &dyn Weight,
        segment_ord: SegmentOrdinal,
        reader: &SegmentReader,
        col: &Column<T>,
        to_sort_value: &impl Fn(u64) -> SortValue,
    ) -> tantivy::Result<FastSortFruit>
    where
        T: MonotonicallyMappableToU64
            + PartialOrd
            + Copy
            + Default
            + fmt::Debug
            + Send
            + Sync
            + 'static,
    {
        let alive = reader.alive_bitset();
        let mut top_docs: Vec<DocId> = Vec::with_capacity(self.limit.min(64));
        let mut total_matches = 0u64;

        if !self.track_total_hits {
            let mut scorer = weight.scorer(reader, 1.0)?;
            let mut doc = scorer.doc();
            while doc != TERMINATED {
                if alive.is_none_or(|bs| bs.is_alive(doc)) {
                    top_docs.push(doc);
                    if top_docs.len() >= self.limit {
                        break;
                    }
                }
                doc = scorer.advance();
            }
            total_matches = top_docs.len() as u64;
        } else {
            let limit = self.limit;
            weight.for_each_no_score(reader, &mut |docs| {
                if let Some(alive_bs) = alive {
                    if top_docs.len() >= limit {
                        for &d in docs {
                            total_matches += u64::from(alive_bs.is_alive(d));
                        }
                    } else {
                        for &d in docs {
                            if alive_bs.is_alive(d) {
                                total_matches += 1;
                                if top_docs.len() < limit {
                                    top_docs.push(d);
                                }
                            }
                        }
                    }
                } else {
                    total_matches += docs.len() as u64;
                    if top_docs.len() < limit {
                        let need = (limit - top_docs.len()).min(docs.len());
                        top_docs.extend_from_slice(&docs[..need]);
                    }
                }
            })?;
        }

        if top_docs.is_empty() {
            return Ok(FastSortFruit {
                candidates: Vec::new(),
                total_matches,
            });
        }

        let is_full = col.get_cardinality() == Cardinality::Full;
        let mut candidates = Vec::with_capacity(top_docs.len());
        let mut last_present: Option<u64> = None;

        if is_full {
            let mut vals = [T::default(); BATCH_LEN];
            for chunk in top_docs.chunks(BATCH_LEN) {
                let n = chunk.len();
                col.values.get_vals(chunk, &mut vals[..n]);
                for i in 0..n {
                    let u = vals[i].to_u64();
                    last_present = Some(u);
                    candidates.push(SortCandidate {
                        addr: DocAddress::new(segment_ord, chunk[i]),
                        score: 0.0,
                        keys: SortKeys::Single(to_sort_value(u)),
                    });
                }
            }
        } else {
            let mut opt_vals: [Option<T>; BATCH_LEN] = [None; BATCH_LEN];
            for chunk in top_docs.chunks(BATCH_LEN) {
                let n = chunk.len();
                opt_vals[..n].fill(None);
                col.first_vals(chunk, &mut opt_vals[..n]);
                for i in 0..n {
                    let key = match opt_vals[i] {
                        Some(v) => {
                            let u = v.to_u64();
                            last_present = Some(u);
                            to_sort_value(u)
                        }
                        None => {
                            last_present = None;
                            SortValue::Missing
                        }
                    };
                    candidates.push(SortCandidate {
                        addr: DocAddress::new(segment_ord, chunk[i]),
                        score: 0.0,
                        keys: SortKeys::Single(key),
                    });
                }
            }
        }

        // Only publish a cutoff once the segment contributed `limit` present docs
        // (so every subsequent segment with worse max/min can be safely pruned).
        if top_docs.len() >= self.limit {
            if let Some(cutoff) = last_present {
                self.publish_global_cutoff(cutoff);
            }
        }

        Ok(FastSortFruit {
            candidates,
            total_matches,
        })
    }
}

pub(super) struct FastSortFruit {
    candidates: Vec<SortCandidate>,
    total_matches: u64,
}

pub(super) struct DummySegmentCollector;

impl SegmentCollector for DummySegmentCollector {
    type Fruit = FastSortFruit;

    fn collect(&mut self, _doc: DocId, _score: Score) {}

    fn harvest(self) -> Self::Fruit {
        FastSortFruit {
            candidates: Vec::new(),
            total_matches: 0,
        }
    }
}

impl Collector for FastNumericSortCollector {
    type Fruit = (Vec<SortCandidate>, u64);
    type Child = DummySegmentCollector;

    fn for_segment(
        &self,
        _segment_local_id: SegmentOrdinal,
        _segment: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        Ok(DummySegmentCollector)
    }

    fn requires_scoring(&self) -> bool {
        false
    }

    fn collect_segment(
        &self,
        weight: &dyn Weight,
        segment_ord: SegmentOrdinal,
        reader: &SegmentReader,
    ) -> tantivy::Result<FastSortFruit> {
        let field = &self.field;
        let cache = self.fast_field_cache.as_deref();
        match self.kind {
            NumericSortKind::I64 => self.collect_typed_segment(
                weight,
                segment_ord,
                reader,
                |seg| match cache {
                    Some(c) => c.get_i64(seg, field),
                    None => seg.fast_fields().column_opt(field),
                },
                |u| SortValue::I64(i64::from_u64(u)),
            ),
            NumericSortKind::Date => self.collect_typed_segment(
                weight,
                segment_ord,
                reader,
                |seg| match cache {
                    Some(c) => c.get_date(seg, field),
                    None => seg.fast_fields().column_opt(field),
                },
                |u| SortValue::I64(DateTime::from_u64(u).into_timestamp_millis()),
            ),
        }
    }

    fn merge_fruits(
        &self,
        segment_fruits: Vec<FastSortFruit>,
    ) -> tantivy::Result<(Vec<SortCandidate>, u64)> {
        let mut total_matches = 0u64;
        let mut non_empty: Vec<Vec<SortCandidate>> = Vec::new();
        for fruit in segment_fruits {
            total_matches += fruit.total_matches;
            if !fruit.candidates.is_empty() {
                non_empty.push(fruit.candidates);
            }
        }
        let specs = &self.sort_specs;
        let sorted = match non_empty.len() {
            0 => Vec::new(),
            1 => {
                let mut only = non_empty.pop().unwrap();
                only.sort_by(|a, b| cmp_sort_candidate(a, b, specs));
                only
            }
            _ => {
                let mut merged = super::TopKHeap::new(self.limit);
                for seg_cands in non_empty {
                    for cand in seg_cands {
                        merged.push_with(cand, |a, b| cmp_sort_candidate(a, b, specs));
                    }
                }
                merged.into_sorted_vec(|a, b| cmp_sort_candidate(a, b, specs))
            }
        };
        Ok((sorted, total_matches))
    }
}

#[derive(Clone, Copy)]
struct RawEntry {
    val: u64,
    doc: DocId,
    missing: bool,
}

impl RawEntry {
    #[inline]
    fn present(val: u64, doc: DocId) -> Self {
        Self {
            val,
            doc,
            missing: false,
        }
    }

    #[inline]
    fn missing(doc: DocId) -> Self {
        Self {
            val: 0,
            doc,
            missing: true,
        }
    }
}

/// Compact max-heap where `items[0]` is the worst retained entry.
struct RawTopK {
    items: Vec<RawEntry>,
    limit: usize,
    desc: bool,
    missing: SortMissing,
}

impl RawTopK {
    fn new(limit: usize, desc: bool, missing: SortMissing) -> Self {
        Self {
            items: Vec::with_capacity(limit.min(64)),
            limit,
            desc,
            missing,
        }
    }

    #[inline]
    fn is_full(&self) -> bool {
        self.items.len() >= self.limit
    }

    /// Returns the worst entry's `u64` value when the heap is full and `items[0]` is present.
    #[inline]
    fn full_present_worst(&self) -> Option<u64> {
        if self.items.len() >= self.limit && !self.items[0].missing {
            Some(self.items[0].val)
        } else {
            None
        }
    }

    #[inline]
    fn cmp_entries(&self, a: &RawEntry, b: &RawEntry) -> Ordering {
        let ord = match (a.missing, b.missing) {
            (true, true) => Ordering::Equal,
            (true, false) => match self.missing {
                SortMissing::First => Ordering::Less,
                SortMissing::Last => Ordering::Greater,
            },
            (false, true) => match self.missing {
                SortMissing::First => Ordering::Greater,
                SortMissing::Last => Ordering::Less,
            },
            (false, false) => {
                if self.desc {
                    b.val.cmp(&a.val)
                } else {
                    a.val.cmp(&b.val)
                }
            }
        };
        ord.then_with(|| a.doc.cmp(&b.doc))
    }

    /// Returns true if the heap contents changed.
    #[inline]
    fn push(&mut self, item: RawEntry) -> bool {
        if self.limit == 0 {
            return false;
        }
        if self.items.len() < self.limit {
            let idx = self.items.len();
            self.items.push(item);
            self.sift_up(idx);
            true
        } else if self.cmp_entries(&item, &self.items[0]) == Ordering::Less {
            self.items[0] = item;
            self.sift_down(0);
            true
        } else {
            false
        }
    }

    #[inline]
    fn sift_up(&mut self, mut idx: usize) {
        while idx > 0 {
            let parent = (idx - 1) / 2;
            if self.cmp_entries(&self.items[idx], &self.items[parent]) == Ordering::Greater {
                self.items.swap(idx, parent);
                idx = parent;
            } else {
                break;
            }
        }
    }

    #[inline]
    fn sift_down(&mut self, mut idx: usize) {
        let len = self.items.len();
        loop {
            let left = 2 * idx + 1;
            if left >= len {
                break;
            }
            let right = left + 1;
            let mut largest = idx;
            if self.cmp_entries(&self.items[left], &self.items[largest]) == Ordering::Greater {
                largest = left;
            }
            if right < len
                && self.cmp_entries(&self.items[right], &self.items[largest]) == Ordering::Greater
            {
                largest = right;
            }
            if largest != idx {
                self.items.swap(idx, largest);
                idx = largest;
            } else {
                break;
            }
        }
    }

    fn into_vec(self) -> Vec<RawEntry> {
        self.items
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tantivy::merge_policy::NoMergePolicy;
    use tantivy::query::AllQuery;
    use tantivy::schema::{DateOptions, DateTimePrecision, NumericOptions, Schema};
    use tantivy::{doc, DateTime, Index, ReloadPolicy, Term};

    use super::*;
    use crate::engine::search::{run_search_with_executor, SortedTopDocsCollector};

    #[test]
    fn fast_numeric_sort_matches_general_collector_across_segments_deletes_and_missing() {
        let mut sb = Schema::builder();
        let id = sb.add_i64_field("id", NumericOptions::default().set_indexed().set_fast());
        let dt = sb.add_date_field(
            "filing_date",
            DateOptions::default()
                .set_precision(DateTimePrecision::Milliseconds)
                .set_indexed()
                .set_fast(),
        );
        let schema = sb.build();

        let index = Index::create_in_ram(schema);
        let mut writer = index.writer_with_num_threads(1, 20_000_000).unwrap();
        writer.set_merge_policy(Box::new(NoMergePolicy));

        let base_ms: i64 = 1_577_836_800_000;
        let day_ms: i64 = 86_400_000;

        // 4 segments: newest first, oldest last, one with missing values, one with deletes.
        for seg in 0..4i64 {
            for i in 0..100i64 {
                let doc_id = seg * 1000 + i;
                if seg == 2 && i % 5 == 0 {
                    writer.add_document(doc!(id => doc_id)).unwrap();
                } else {
                    let offset = match seg {
                        0 => 1500 + (i % 40), // newest
                        1 => 100 + (i % 40),  // oldest (prunable!)
                        2 => 700 + (i % 40),  // middle with missing
                        _ => 1520 + (i % 20), // overlapping newest ties
                    };
                    writer
                        .add_document(doc!(
                            id => doc_id,
                            dt => DateTime::from_timestamp_millis(base_ms + offset * day_ms),
                        ))
                        .unwrap();
                }
            }
            writer.commit().unwrap();
        }
        // Delete some newest docs in segment 3.
        for i in 0..10i64 {
            writer.delete_term(Term::from_field_i64(id, 3000 + i));
        }
        writer.commit().unwrap();

        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .unwrap();
        let searcher = reader.searcher();
        let cache = Arc::new(FastFieldCache::new());

        for desc in [true, false] {
            for missing in [SortMissing::Last, SortMissing::First] {
                for tth in [true, false] {
                    let specs = vec![SortSpec::Field {
                        name: "filing_date".to_owned(),
                        kind: FieldKind::Date,
                        desc,
                        missing,
                    }];
                    let general = SortedTopDocsCollector {
                        limit: 15,
                        sort_specs: Arc::from(specs.as_slice()),
                        search_after: None,
                        expose_score: false,
                        compute_score: false,
                        fast_field_cache: Some(Arc::clone(&cache)),
                    };
                    let (exp_cands, exp_total, _) =
                        run_search_with_executor(&searcher, &AllQuery, &general, None).unwrap();

                    let fast = FastNumericSortCollector::try_new(
                        &specs,
                        15,
                        tth,
                        Some(Arc::clone(&cache)),
                        searcher.index().settings().sort_by_field.as_ref(),
                    )
                    .unwrap();
                    let (got_cands, got_total) =
                        run_search_with_executor(&searcher, &AllQuery, &fast, None).unwrap();

                    if tth {
                        assert_eq!(got_total, exp_total, "desc={desc} missing={missing:?}");
                    }
                    assert_eq!(got_cands.len(), exp_cands.len());
                    for (g, e) in got_cands.iter().zip(exp_cands.iter()) {
                        assert_eq!(
                            g.addr, e.addr,
                            "addr mismatch desc={desc} missing={missing:?}"
                        );
                        assert_eq!(
                            g.keys, e.keys,
                            "key mismatch desc={desc} missing={missing:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn presorted_index_early_termination_matches_general_sort() {
        use tantivy::index::{IndexSettings, IndexSortByField, Order};
        use tantivy::merge_policy::NoMergePolicy;
        use tantivy::query::AllQuery;
        use tantivy::schema::{DateOptions, DateTimePrecision, Schema, FAST, INDEXED};
        use tantivy::{doc, DateTime, Index, ReloadPolicy, Term};

        for index_order in [Order::Desc, Order::Asc] {
            let mut sb = Schema::builder();
            let id = sb.add_i64_field("id", FAST | INDEXED);
            let dt = sb.add_date_field(
                "filing_date",
                DateOptions::default()
                    .set_precision(DateTimePrecision::Milliseconds)
                    .set_fast()
                    .set_indexed(),
            );
            let schema = sb.build();

            let index = Index::builder()
                .schema(schema)
                .settings(IndexSettings {
                    sort_by_field: Some(IndexSortByField {
                        field: "filing_date".to_owned(),
                        order: index_order,
                    }),
                    ..Default::default()
                })
                .create_in_ram()
                .unwrap();
            let mut writer = index.writer_with_num_threads(1, 15_000_000).unwrap();
            writer.set_merge_policy(Box::new(NoMergePolicy));

            let base_ms: i64 = 1_577_836_800_000;
            let day_ms: i64 = 86_400_000;

            for seg in 0..4i64 {
                for i in 0..100i64 {
                    let doc_id = seg * 1000 + i;
                    if seg == 2 && i % 5 == 0 {
                        writer.add_document(doc!(id => doc_id)).unwrap();
                    } else {
                        let offset = match seg {
                            0 => 1500 + (i % 40),
                            1 => 100 + (i % 40),
                            2 => 700 + (i % 40),
                            _ => 1520 + (i % 20),
                        };
                        writer
                            .add_document(doc!(
                                id => doc_id,
                                dt => DateTime::from_timestamp_millis(base_ms + offset * day_ms),
                            ))
                            .unwrap();
                    }
                }
                writer.commit().unwrap();
            }
            // Delete top docs in segments 0 and 3.
            for i in 0..15i64 {
                writer.delete_term(Term::from_field_i64(id, i));
                writer.delete_term(Term::from_field_i64(id, 3000 + i));
            }
            writer.commit().unwrap();

            let reader = index
                .reader_builder()
                .reload_policy(ReloadPolicy::Manual)
                .try_into()
                .unwrap();
            let searcher = reader.searcher();
            let cache = Arc::new(FastFieldCache::new());

            for desc in [true, false] {
                for missing in [SortMissing::Last, SortMissing::First] {
                    for tth in [true, false] {
                        let specs = vec![SortSpec::Field {
                            name: "filing_date".to_owned(),
                            kind: FieldKind::Date,
                            desc,
                            missing,
                        }];
                        let general = SortedTopDocsCollector {
                            limit: 15,
                            sort_specs: Arc::from(specs.as_slice()),
                            search_after: None,
                            expose_score: false,
                            compute_score: false,
                            fast_field_cache: Some(Arc::clone(&cache)),
                        };
                        let (exp_cands, exp_total, _) =
                            run_search_with_executor(&searcher, &AllQuery, &general, None).unwrap();

                        let fast = FastNumericSortCollector::try_new(
                            &specs,
                            15,
                            tth,
                            Some(Arc::clone(&cache)),
                            searcher.index().settings().sort_by_field.as_ref(),
                        )
                        .unwrap();
                        assert_eq!(fast.index_sorted, index_order.is_desc() == desc);

                        let (got_cands, got_total) =
                            run_search_with_executor(&searcher, &AllQuery, &fast, None).unwrap();

                        if tth {
                            assert_eq!(
                                got_total, exp_total,
                                "order={index_order:?} desc={desc} missing={missing:?}"
                            );
                        }
                        assert_eq!(got_cands.len(), exp_cands.len());
                        for (g, e) in got_cands.iter().zip(exp_cands.iter()) {
                            assert_eq!(
                                g.addr, e.addr,
                                "addr mismatch order={index_order:?} desc={desc} missing={missing:?}"
                            );
                            assert_eq!(
                                g.keys, e.keys,
                                "key mismatch order={index_order:?} desc={desc} missing={missing:?}"
                            );
                        }
                    }
                }
            }
        }
    }
}
