//! Fast primitive top-K collector for single-field `i64` / `date` sorts without scoring.
//!
//! Avoids per-document `SortValue` / `SortKeys` wrapping, millisecond division, and
//! virtual column dispatch by batch-fetching 64 values at a time via `ColumnValues::get_vals`,
//! comparing raw monotonic `u64` values against a register threshold, and sharing a monotonic
//! `AtomicU64` global cutoff across segments to skip fast-field reads (or whole segments when
//! `track_total_hits == false`).

use std::cmp::Ordering;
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

use super::{
    merge_sorted_segments, SortCandidate, SortKeys, SortMissing, SortSpec, SortValue,
    SortedSegmentFruit,
};
use crate::engine::fast_field_cache::FastFieldCache;
use crate::engine::schema::FieldKind;

const BATCH_LEN: usize = 64;

type ColumnOpener<T> =
    fn(&SegmentReader, &str, Option<&FastFieldCache>) -> tantivy::Result<Option<Column<T>>>;

#[derive(Clone, Copy)]
pub(super) enum NumericSortKind {
    I64,
    Date,
}

struct GlobalCutoff {
    desc: bool,
    can_prune: bool,
    ready: AtomicBool,
    cutoff: AtomicU64,
}

impl GlobalCutoff {
    fn new(desc: bool, missing: SortMissing) -> Self {
        Self {
            desc,
            can_prune: missing == SortMissing::Last,
            ready: AtomicBool::new(false),
            cutoff: AtomicU64::new(if desc { 0 } else { u64::MAX }),
        }
    }

    #[inline]
    fn load(&self) -> Option<u64> {
        if self.can_prune && self.ready.load(AtomicOrdering::Acquire) {
            Some(self.cutoff.load(AtomicOrdering::Relaxed))
        } else {
            None
        }
    }

    #[inline]
    fn publish(&self, val: u64) {
        if !self.can_prune {
            return;
        }
        if self.desc {
            self.cutoff.fetch_max(val, AtomicOrdering::Release);
        } else {
            self.cutoff.fetch_min(val, AtomicOrdering::Release);
        }
        self.ready.store(true, AtomicOrdering::Release);
    }

    #[inline]
    fn seg_pruned(&self, seg_best: u64, cutoff: u64) -> bool {
        if self.desc {
            seg_best < cutoff
        } else {
            seg_best > cutoff
        }
    }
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
    global: Arc<GlobalCutoff>,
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
            global: Arc::new(GlobalCutoff::new(*desc, *missing)),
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

    fn collect_typed_segment<T>(
        &self,
        weight: &dyn Weight,
        segment_ord: SegmentOrdinal,
        reader: &SegmentReader,
        open: ColumnOpener<T>,
        to_sort_value: impl Fn(u64) -> SortValue,
    ) -> tantivy::Result<SortedSegmentFruit>
    where
        T: MonotonicallyMappableToU64 + Default,
    {
        // Only inspect the column before the first match if we can prune
        // the whole segment or use the index's existing sort order.
        let cutoff = if self.track_total_hits {
            None
        } else {
            self.global.load()
        };
        let column = if self.index_sorted || cutoff.is_some() {
            let column = SortColumn::opened(
                open(reader, &self.field, self.fast_field_cache.as_deref())?,
                self.desc,
            );
            if cutoff.is_some_and(|c| column.can_skip(&self.global, c)) {
                return Ok(SortedSegmentFruit::default());
            }
            if let SortColumn::Ready {
                values,
                cardinality,
                ..
            } = &column
            {
                if self.cardinality_matches_index_sort(*cardinality) {
                    return self.collect_presorted_segment(
                        weight,
                        segment_ord,
                        reader,
                        values,
                        &to_sort_value,
                    );
                }
            }
            column
        } else {
            SortColumn::Unopened
        };

        let alive = reader.alive_bitset();
        let mut state = TypedFastSortSegment::new(self, segment_ord, reader, column);
        let mut alive_buf = [0u32; BATCH_LEN];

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
                        state.process_batch(&alive_buf[..len], open);
                    }
                }
            } else {
                state.process_batch(docs, open);
            }
        })?;

        state.finish(&to_sort_value)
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
    ) -> tantivy::Result<SortedSegmentFruit>
    where
        T: MonotonicallyMappableToU64 + Default,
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
            return Ok(SortedSegmentFruit {
                total_matches,
                ..Default::default()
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
                self.global.publish(cutoff);
            }
        }

        Ok(SortedSegmentFruit {
            candidates,
            total_matches,
            max_score: None,
        })
    }
}

enum SortColumn<T> {
    Unopened,
    Missing,
    Ready {
        values: Column<T>,
        cardinality: Cardinality,
        best: u64,
    },
    // Keep counting matches after the segment can no longer improve the heap.
    CountOnly,
    // SegmentCollector cannot return errors until harvest.
    Failed(TantivyError),
}

impl<T: MonotonicallyMappableToU64> SortColumn<T> {
    fn opened(column: Option<Column<T>>, desc: bool) -> Self {
        let Some(values) = column.filter(|col| col.values.num_vals() > 0) else {
            return Self::Missing;
        };
        Self::Ready {
            cardinality: values.get_cardinality(),
            best: if desc {
                values.max_value()
            } else {
                values.min_value()
            }
            .to_u64(),
            values,
        }
    }

    fn can_skip(&self, global: &GlobalCutoff, cutoff: u64) -> bool {
        match self {
            Self::Ready {
                cardinality, best, ..
            } => {
                (*cardinality == Cardinality::Full || global.can_prune)
                    && global.seg_pruned(*best, cutoff)
            }
            Self::Missing => global.can_prune,
            _ => false,
        }
    }
}

struct TypedFastSortSegment<T>
where
    T: MonotonicallyMappableToU64 + Default,
{
    segment_ord: SegmentOrdinal,
    reader: SegmentReader,
    field: String,
    fast_field_cache: Option<Arc<FastFieldCache>>,
    desc: bool,
    global: Arc<GlobalCutoff>,
    column: SortColumn<T>,
    total_matches: u64,
    heap: RawTopK,
    local_cutoff: Option<u64>,
    vals: [T; BATCH_LEN],
    opt_vals: [Option<T>; BATCH_LEN],
    doc_buf: [DocId; BATCH_LEN],
    doc_buf_len: usize,
}

impl<T> TypedFastSortSegment<T>
where
    T: MonotonicallyMappableToU64 + Default,
{
    fn new(
        collector: &FastNumericSortCollector,
        segment_ord: SegmentOrdinal,
        reader: &SegmentReader,
        column: SortColumn<T>,
    ) -> Self {
        Self {
            segment_ord,
            reader: reader.clone(),
            field: collector.field.clone(),
            fast_field_cache: collector.fast_field_cache.clone(),
            desc: collector.desc,
            global: Arc::clone(&collector.global),
            column,
            total_matches: 0,
            heap: RawTopK::new(collector.limit, collector.desc, collector.missing),
            local_cutoff: collector.global.load(),
            vals: [T::default(); BATCH_LEN],
            opt_vals: [None; BATCH_LEN],
            doc_buf: [0; BATCH_LEN],
            doc_buf_len: 0,
        }
    }

    #[inline]
    fn push_doc(&mut self, doc: DocId, open: ColumnOpener<T>) {
        self.doc_buf[self.doc_buf_len] = doc;
        self.doc_buf_len += 1;
        if self.doc_buf_len == BATCH_LEN {
            let buf = self.doc_buf;
            self.doc_buf_len = 0;
            self.process_batch(&buf, open);
        }
    }

    #[inline]
    fn flush_buf(&mut self, open: ColumnOpener<T>) {
        if self.doc_buf_len > 0 {
            let len = self.doc_buf_len;
            let buf = self.doc_buf;
            self.doc_buf_len = 0;
            self.process_batch(&buf[..len], open);
        }
    }

    fn process_batch(&mut self, docs: &[DocId], open: ColumnOpener<T>) {
        if docs.is_empty() {
            return;
        }
        self.total_matches += docs.len() as u64;
        if matches!(self.column, SortColumn::Unopened) {
            self.column = match open(&self.reader, &self.field, self.fast_field_cache.as_deref()) {
                Ok(col) => SortColumn::opened(col, self.desc),
                Err(err) => SortColumn::Failed(err),
            };
        }
        if matches!(self.column, SortColumn::CountOnly | SortColumn::Failed(_)) {
            return;
        }

        if let Some(gc) = self.global.load() {
            self.local_cutoff = Some(match self.local_cutoff {
                Some(lc) if self.desc => lc.max(gc),
                Some(lc) => lc.min(gc),
                None => gc,
            });
        }

        if self
            .local_cutoff
            .is_some_and(|c| self.column.can_skip(&self.global, c))
        {
            self.column = SortColumn::CountOnly;
            return;
        }
        let SortColumn::Ready {
            values: col,
            cardinality,
            ..
        } = &self.column
        else {
            for &doc in docs {
                self.heap.push(RawEntry::missing(doc));
            }
            if self.heap.is_full() {
                self.column = SortColumn::CountOnly;
            }
            return;
        };

        if *cardinality == Cardinality::Full {
            for chunk in docs.chunks(BATCH_LEN) {
                let n = chunk.len();
                col.values.get_vals(chunk, &mut self.vals[..n]);
                if let Some(lc) = self.local_cutoff {
                    if self.desc {
                        for (&doc, &value) in chunk.iter().zip(&self.vals) {
                            let u = value.to_u64();
                            if u < lc {
                                continue;
                            }
                            if self.heap.push(RawEntry::present(u, doc)) {
                                if let Some(worst) = self.heap.full_present_worst() {
                                    if worst > lc {
                                        self.local_cutoff = Some(worst);
                                        self.global.publish(worst);
                                    }
                                }
                            }
                        }
                    } else {
                        for (&doc, &value) in chunk.iter().zip(&self.vals) {
                            let u = value.to_u64();
                            if u > lc {
                                continue;
                            }
                            if self.heap.push(RawEntry::present(u, doc)) {
                                if let Some(worst) = self.heap.full_present_worst() {
                                    if worst < lc {
                                        self.local_cutoff = Some(worst);
                                        self.global.publish(worst);
                                    }
                                }
                            }
                        }
                    }
                } else {
                    for (&doc, &value) in chunk.iter().zip(&self.vals) {
                        let u = value.to_u64();
                        if self.heap.push(RawEntry::present(u, doc)) {
                            if let Some(worst) = self.heap.full_present_worst() {
                                self.local_cutoff = Some(worst);
                                self.global.publish(worst);
                            }
                        }
                    }
                }
            }
        } else {
            for chunk in docs.chunks(BATCH_LEN) {
                let n = chunk.len();
                self.opt_vals[..n].fill(None);
                col.first_vals(chunk, &mut self.opt_vals[..n]);
                for (&doc, &value) in chunk.iter().zip(&self.opt_vals) {
                    let entry = match value {
                        Some(v) => {
                            let u = v.to_u64();
                            if let Some(lc) = self.local_cutoff {
                                if self.global.can_prune
                                    && ((self.desc && u < lc) || (!self.desc && u > lc))
                                {
                                    continue;
                                }
                            }
                            RawEntry::present(u, doc)
                        }
                        None => {
                            if self.global.can_prune && self.local_cutoff.is_some() {
                                continue;
                            }
                            RawEntry::missing(doc)
                        }
                    };
                    if self.heap.push(entry) {
                        if let Some(worst) = self.heap.full_present_worst() {
                            let improved = match self.local_cutoff {
                                None => true,
                                Some(lc) if self.desc => worst > lc,
                                Some(lc) => worst < lc,
                            };
                            if improved {
                                self.local_cutoff = Some(worst);
                                self.global.publish(worst);
                            }
                        }
                    }
                }
            }
        }
    }

    fn finish(
        self,
        to_sort_value: &impl Fn(u64) -> SortValue,
    ) -> tantivy::Result<SortedSegmentFruit> {
        if let SortColumn::Failed(err) = self.column {
            return Err(err);
        }
        let candidates = self
            .heap
            .into_vec()
            .into_iter()
            .map(|entry| {
                let key = if entry.missing {
                    SortValue::Missing
                } else {
                    to_sort_value(entry.val)
                };
                SortCandidate {
                    addr: DocAddress::new(self.segment_ord, entry.doc),
                    score: 0.0,
                    keys: SortKeys::Single(key),
                }
            })
            .collect();
        Ok(SortedSegmentFruit {
            candidates,
            total_matches: self.total_matches,
            max_score: None,
        })
    }
}

fn open_i64(
    seg: &SegmentReader,
    field: &str,
    cache: Option<&FastFieldCache>,
) -> tantivy::Result<Option<Column<i64>>> {
    match cache {
        Some(c) => c.get_i64(seg, field),
        None => seg.fast_fields().column_opt(field),
    }
}

fn open_date(
    seg: &SegmentReader,
    field: &str,
    cache: Option<&FastFieldCache>,
) -> tantivy::Result<Option<Column<DateTime>>> {
    match cache {
        Some(c) => c.get_date(seg, field),
        None => seg.fast_fields().column_opt(field),
    }
}

enum FastNumericSortSegmentInner {
    I64(TypedFastSortSegment<i64>),
    Date(TypedFastSortSegment<DateTime>),
}

pub(super) struct FastNumericSortSegmentCollector(FastNumericSortSegmentInner);

impl SegmentCollector for FastNumericSortSegmentCollector {
    type Fruit = tantivy::Result<SortedSegmentFruit>;

    #[inline]
    fn collect(&mut self, doc: DocId, _score: Score) {
        match &mut self.0 {
            FastNumericSortSegmentInner::I64(s) => s.push_doc(doc, open_i64),
            FastNumericSortSegmentInner::Date(s) => s.push_doc(doc, open_date),
        }
    }

    #[inline]
    fn collect_block(&mut self, docs: &[DocId]) {
        match &mut self.0 {
            FastNumericSortSegmentInner::I64(s) => {
                if s.doc_buf_len > 0 {
                    s.flush_buf(open_i64);
                }
                s.process_batch(docs, open_i64);
            }
            FastNumericSortSegmentInner::Date(s) => {
                if s.doc_buf_len > 0 {
                    s.flush_buf(open_date);
                }
                s.process_batch(docs, open_date);
            }
        }
    }

    fn harvest(mut self) -> Self::Fruit {
        match &mut self.0 {
            FastNumericSortSegmentInner::I64(s) => s.flush_buf(open_i64),
            FastNumericSortSegmentInner::Date(s) => s.flush_buf(open_date),
        }
        match self.0 {
            FastNumericSortSegmentInner::I64(s) => s.finish(&|u| SortValue::I64(i64::from_u64(u))),
            FastNumericSortSegmentInner::Date(s) => {
                s.finish(&|u| SortValue::I64(DateTime::from_u64(u).into_timestamp_millis()))
            }
        }
    }
}

impl Collector for FastNumericSortCollector {
    type Fruit = (Vec<SortCandidate>, u64);
    type Child = FastNumericSortSegmentCollector;

    fn for_segment(
        &self,
        segment_local_id: SegmentOrdinal,
        segment: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        Ok(FastNumericSortSegmentCollector(match self.kind {
            NumericSortKind::I64 => FastNumericSortSegmentInner::I64(TypedFastSortSegment::new(
                self,
                segment_local_id,
                segment,
                SortColumn::Unopened,
            )),
            NumericSortKind::Date => FastNumericSortSegmentInner::Date(TypedFastSortSegment::new(
                self,
                segment_local_id,
                segment,
                SortColumn::Unopened,
            )),
        }))
    }

    fn requires_scoring(&self) -> bool {
        false
    }

    fn collect_segment(
        &self,
        weight: &dyn Weight,
        segment_ord: SegmentOrdinal,
        reader: &SegmentReader,
    ) -> tantivy::Result<<Self::Child as SegmentCollector>::Fruit> {
        match self.kind {
            NumericSortKind::I64 => {
                self.collect_typed_segment(weight, segment_ord, reader, open_i64, |u| {
                    SortValue::I64(i64::from_u64(u))
                })
            }
            NumericSortKind::Date => {
                self.collect_typed_segment(weight, segment_ord, reader, open_date, |u| {
                    SortValue::I64(DateTime::from_u64(u).into_timestamp_millis())
                })
            }
        }
        // Surface failures immediately when using the direct collection path.
        .map(Ok)
    }

    fn merge_fruits(
        &self,
        segment_fruits: Vec<<Self::Child as SegmentCollector>::Fruit>,
    ) -> tantivy::Result<Self::Fruit> {
        let (candidates, total_matches, _) =
            merge_sorted_segments(segment_fruits, &self.sort_specs, self.limit)?;
        Ok((candidates, total_matches))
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
    fn missing_and_failed_columns_are_opened_only_once() -> tantivy::Result<()> {
        let mut schema = Schema::builder();
        let id = schema.add_i64_field("id", NumericOptions::default().set_fast());
        let index = Index::create_in_ram(schema.build());
        let mut writer = index.writer_with_num_threads(1, 15_000_000)?;
        for i in 0..4i64 {
            writer.add_document(doc!(id => i))?;
        }
        writer.commit()?;
        let searcher = index.reader()?.searcher();
        let reader = searcher.segment_reader(0);
        let specs = [SortSpec::Field {
            name: "rank".into(),
            kind: FieldKind::I64,
            desc: true,
            missing: SortMissing::Last,
        }];
        let collector = FastNumericSortCollector::try_new(&specs, 2, true, None, None).unwrap();
        let segment =
            || TypedFastSortSegment::<i64>::new(&collector, 0, reader, SortColumn::Unopened);
        let never_open: ColumnOpener<i64> = |_, _, _| panic!("unexpected column open");
        let mut missing = segment();
        missing.process_batch(&[], never_open);
        missing.process_batch(&[0], |_, _, _| Ok(None));
        missing.process_batch(&[1], never_open);
        missing.process_batch(&[2, 3], never_open);
        let fruit = missing.finish(&|_| panic!("unexpected value"))?;
        assert_eq!(fruit.total_matches, 4);
        assert_eq!(fruit.candidates.len(), 2);
        assert!(fruit
            .candidates
            .iter()
            .all(|c| c.keys == SortKeys::Single(SortValue::Missing)));

        let mut failed = segment();
        failed.process_batch(&[0], |_, _, _| {
            Err(TantivyError::InvalidArgument("failed".into()))
        });
        failed.process_batch(&[1, 2, 3], never_open);
        assert!(
            matches!(failed.finish(&|_| unreachable!()), Err(TantivyError::InvalidArgument(msg)) if msg == "failed")
        );
        Ok(())
    }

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

        // Include sparse, fully missing, and multivalued segments alongside dense ones.
        for seg in 0..6i64 {
            for i in 0..100i64 {
                let doc_id = seg * 1000 + i;
                if seg == 4 || (seg == 2 && i % 5 == 0) {
                    writer.add_document(doc!(id => doc_id)).unwrap();
                } else if seg == 5 {
                    writer
                        .add_document(doc!(
                            id => doc_id,
                            dt => DateTime::from_timestamp_millis(base_ms + i * day_ms),
                            dt => DateTime::from_timestamp_millis(base_ms + (2000 + i) * day_ms),
                        ))
                        .unwrap();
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
