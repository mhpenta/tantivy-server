use std::ops::Bound;
use std::sync::Arc;

use tantivy::columnar::{Cardinality, Column};
use tantivy::query::{
    EmptyScorer, EnableScoring, Explanation, Query, RangeQuery, Scorer, Weight,
};
use tantivy::schema::Field;
use tantivy::{DateTime, DocId, DocSet, Score, SegmentReader, Term, TERMINATED};

use crate::engine::fast_field_cache::{
    CachedBitset, FastFieldCache, RangeBitsetKey, RangeBoundKey,
};

const MIN_DOCS_FOR_RANGE_BITSET: u32 = 10_000;

#[derive(Debug, Clone)]
pub enum FastRangeBounds {
    Date {
        lower: Bound<DateTime>,
        upper: Bound<DateTime>,
    },
    I64 {
        lower: Bound<i64>,
        upper: Bound<i64>,
    },
    F64 {
        lower: Bound<f64>,
        upper: Bound<f64>,
    },
}

/// Fast-field backed range query using `FastFieldCache` + O(1) segment min/max pruning.
///
/// Why this exists: Tantivy's default inverted-index `RangeQuery` walks the FST term
/// dictionary and merges thousands of posting lists into a segment-wide bitset on every
/// request. For broad date filters (e.g. `filing_date >= 5y ago` or the cache-busting
/// `filing_date <= 2099-01-XX`), this builds a 100M-doc bitset before intersecting with
/// a selective phrase/term query.
///
/// Instead, per segment:
/// 1. Disjoint `[seg_min, seg_max]` -> `EmptyScorer` (O(1)).
/// 2. Fully covered `[seg_min, seg_max]` on a `Cardinality::Full` column -> `AllDocsScorer` (O(1)).
/// 3. Narrow range (< 2% of segment span) on an indexed field -> delegates to inverted `RangeQuery`.
/// 4. Broad partial overlap -> lazy columnar `seek(doc)` with `size_hint = max_doc` so
///    `BooleanQuery` always drives from selective text/term clauses and only probes matched docs.
#[derive(Debug, Clone)]
pub struct FastFieldRangeQuery {
    field_name: String,
    field_handle: Field,
    indexed: bool,
    bounds: FastRangeBounds,
    boost: Score,
    fast_field_cache: Option<Arc<FastFieldCache>>,
}

impl FastFieldRangeQuery {
    pub fn new(
        field_name: String,
        field_handle: Field,
        indexed: bool,
        bounds: FastRangeBounds,
        boost: Score,
        fast_field_cache: Option<Arc<FastFieldCache>>,
    ) -> Self {
        Self {
            field_name,
            field_handle,
            indexed,
            bounds,
            boost,
            fast_field_cache,
        }
    }

    fn to_inverted_range_query(&self) -> RangeQuery {
        match &self.bounds {
            FastRangeBounds::Date { lower, upper } => RangeQuery::new(
                map_bound(*lower, |d| Term::from_field_date_for_search(self.field_handle, d)),
                map_bound(*upper, |d| Term::from_field_date_for_search(self.field_handle, d)),
            ),
            FastRangeBounds::I64 { lower, upper } => RangeQuery::new(
                map_bound(*lower, |n| Term::from_field_i64(self.field_handle, n)),
                map_bound(*upper, |n| Term::from_field_i64(self.field_handle, n)),
            ),
            FastRangeBounds::F64 { lower, upper } => RangeQuery::new(
                map_bound(*lower, |f| Term::from_field_f64(self.field_handle, f)),
                map_bound(*upper, |f| Term::from_field_f64(self.field_handle, f)),
            ),
        }
    }
}

fn map_bound<T, U>(b: Bound<T>, f: impl FnOnce(T) -> U) -> Bound<U> {
    match b {
        Bound::Included(x) => Bound::Included(f(x)),
        Bound::Excluded(x) => Bound::Excluded(f(x)),
        Bound::Unbounded => Bound::Unbounded,
    }
}

impl Query for FastFieldRangeQuery {
    fn weight(&self, enable_scoring: EnableScoring<'_>) -> tantivy::Result<Box<dyn Weight>> {
        let fallback_weight = if self.indexed {
            Some(self.to_inverted_range_query().weight(enable_scoring)?)
        } else {
            None
        };
        Ok(Box::new(FastFieldRangeWeight {
            field_name: self.field_name.clone(),
            bounds: self.bounds.clone(),
            boost: self.boost,
            fast_field_cache: self.fast_field_cache.clone(),
            fallback_weight,
        }))
    }
}

struct FastFieldRangeWeight {
    field_name: String,
    bounds: FastRangeBounds,
    boost: Score,
    fast_field_cache: Option<Arc<FastFieldCache>>,
    fallback_weight: Option<Box<dyn Weight>>,
}

impl Weight for FastFieldRangeWeight {
    fn scorer(&self, reader: &SegmentReader, boost: Score) -> tantivy::Result<Box<dyn Scorer>> {
        let max_doc = reader.max_doc();
        if max_doc == 0 {
            return Ok(Box::new(EmptyScorer));
        }
        let score = self.boost * boost;
        let cache = self.fast_field_cache.as_deref();

        match &self.bounds {
            FastRangeBounds::Date { lower, upper } => {
                let col = match cache {
                    Some(c) => c.get_date(reader, &self.field_name),
                    None => reader.fast_fields().date(&self.field_name).ok(),
                };
                let Some(col) = col else {
                    return Ok(Box::new(EmptyScorer));
                };
                if col.num_docs() == 0 {
                    return Ok(Box::new(EmptyScorer));
                }
                let lo = bound_date_to_i64(*lower);
                let hi = bound_date_to_i64(*upper);
                let seg_min = col.min_value().into_timestamp_nanos();
                let seg_max = col.max_value().into_timestamp_nanos();

                if is_disjoint_i64(seg_min, seg_max, lo, hi) {
                    return Ok(Box::new(EmptyScorer));
                }
                if is_fully_covered_i64(seg_min, seg_max, lo, hi) {
                    if col.get_cardinality() == Cardinality::Full {
                        return Ok(Box::new(AllDocsScorer::new(max_doc, score)));
                    }
                    return Ok(Box::new(DatePresentScorer::new(col, max_doc, score)));
                }
                if self.fallback_weight.is_some()
                    && is_narrow_span_i64(seg_min, seg_max, lo, hi)
                {
                    return self.fallback_weight.as_ref().unwrap().scorer(reader, score);
                }
                let is_full = col.get_cardinality() == Cardinality::Full;
                if let Some(c) = cache {
                    if max_doc >= MIN_DOCS_FOR_RANGE_BITSET {
                        let key = RangeBitsetKey {
                            segment_id: reader.segment_id(),
                            field: self.field_name.clone(),
                            lower: RangeBoundKey::from_i64_bound(lo),
                            upper: RangeBoundKey::from_i64_bound(hi),
                        };
                        if let Some(bs) = c.get_range_bitset(&key) {
                            return Ok(Box::new(BitsetRangeScorer::new(bs, score)));
                        }
                        if c.should_cache_range_bitset(&key) {
                            let bs = Arc::new(build_date_bitset(&col, is_full, lo, hi, max_doc));
                            c.insert_range_bitset(key, Arc::clone(&bs));
                            return Ok(Box::new(BitsetRangeScorer::new(bs, score)));
                        }
                    }
                }
                Ok(Box::new(DateRangeScorer::new(
                    col, is_full, lo, hi, max_doc, score,
                )))
            }
            FastRangeBounds::I64 { lower, upper } => {
                let col = match cache {
                    Some(c) => c.get_i64(reader, &self.field_name),
                    None => reader.fast_fields().i64(&self.field_name).ok(),
                };
                let Some(col) = col else {
                    return Ok(Box::new(EmptyScorer));
                };
                if col.num_docs() == 0 {
                    return Ok(Box::new(EmptyScorer));
                }
                let seg_min = col.min_value();
                let seg_max = col.max_value();
                if is_disjoint_i64(seg_min, seg_max, *lower, *upper) {
                    return Ok(Box::new(EmptyScorer));
                }
                if is_fully_covered_i64(seg_min, seg_max, *lower, *upper)
                    && col.get_cardinality() == Cardinality::Full
                {
                    return Ok(Box::new(AllDocsScorer::new(max_doc, score)));
                }
                if self.fallback_weight.is_some()
                    && is_narrow_span_i64(seg_min, seg_max, *lower, *upper)
                {
                    return self.fallback_weight.as_ref().unwrap().scorer(reader, score);
                }
                let is_full = col.get_cardinality() == Cardinality::Full;
                if let Some(c) = cache {
                    if max_doc >= MIN_DOCS_FOR_RANGE_BITSET {
                        let key = RangeBitsetKey {
                            segment_id: reader.segment_id(),
                            field: self.field_name.clone(),
                            lower: RangeBoundKey::from_i64_bound(*lower),
                            upper: RangeBoundKey::from_i64_bound(*upper),
                        };
                        if let Some(bs) = c.get_range_bitset(&key) {
                            return Ok(Box::new(BitsetRangeScorer::new(bs, score)));
                        }
                        if c.should_cache_range_bitset(&key) {
                            let bs = Arc::new(build_i64_bitset(&col, is_full, *lower, *upper, max_doc));
                            c.insert_range_bitset(key, Arc::clone(&bs));
                            return Ok(Box::new(BitsetRangeScorer::new(bs, score)));
                        }
                    }
                }
                Ok(Box::new(I64RangeScorer::new(
                    col, is_full, *lower, *upper, max_doc, score,
                )))
            }
            FastRangeBounds::F64 { lower, upper } => {
                let col = match cache {
                    Some(c) => c.get_f64(reader, &self.field_name),
                    None => reader.fast_fields().f64(&self.field_name).ok(),
                };
                let Some(col) = col else {
                    return Ok(Box::new(EmptyScorer));
                };
                if col.num_docs() == 0 {
                    return Ok(Box::new(EmptyScorer));
                }
                let seg_min = col.min_value();
                let seg_max = col.max_value();
                if is_disjoint_f64(seg_min, seg_max, *lower, *upper) {
                    return Ok(Box::new(EmptyScorer));
                }
                if is_fully_covered_f64(seg_min, seg_max, *lower, *upper)
                    && col.get_cardinality() == Cardinality::Full
                {
                    return Ok(Box::new(AllDocsScorer::new(max_doc, score)));
                }
                let is_full = col.get_cardinality() == Cardinality::Full;
                Ok(Box::new(F64RangeScorer::new(
                    col, is_full, *lower, *upper, max_doc, score,
                )))
            }
        }
    }

    fn explain(&self, reader: &SegmentReader, doc: DocId) -> tantivy::Result<Explanation> {
        let mut scorer = self.scorer(reader, 1.0)?;
        if scorer.seek(doc) != doc {
            return Err(tantivy::TantivyError::InvalidArgument(format!(
                "Document #{doc} does not match range query"
            )));
        }
        Ok(Explanation::new("FastFieldRangeQuery", scorer.score()))
    }
}

#[inline]
fn bound_date_to_i64(b: Bound<DateTime>) -> Bound<i64> {
    match b {
        Bound::Included(d) => Bound::Included(d.into_timestamp_nanos()),
        Bound::Excluded(d) => Bound::Excluded(d.into_timestamp_nanos()),
        Bound::Unbounded => Bound::Unbounded,
    }
}

#[inline]
fn matches_i64(v: i64, lower: Bound<i64>, upper: Bound<i64>) -> bool {
    let ok_lo = match lower {
        Bound::Included(lo) => v >= lo,
        Bound::Excluded(lo) => v > lo,
        Bound::Unbounded => true,
    };
    if !ok_lo {
        return false;
    }
    match upper {
        Bound::Included(hi) => v <= hi,
        Bound::Excluded(hi) => v < hi,
        Bound::Unbounded => true,
    }
}

#[inline]
fn is_disjoint_i64(seg_min: i64, seg_max: i64, lower: Bound<i64>, upper: Bound<i64>) -> bool {
    match lower {
        Bound::Included(lo) if seg_max < lo => return true,
        Bound::Excluded(lo) if seg_max <= lo => return true,
        _ => {}
    }
    match upper {
        Bound::Included(hi) if seg_min > hi => return true,
        Bound::Excluded(hi) if seg_min >= hi => return true,
        _ => {}
    }
    false
}

#[inline]
fn is_fully_covered_i64(seg_min: i64, seg_max: i64, lower: Bound<i64>, upper: Bound<i64>) -> bool {
    let lo_ok = match lower {
        Bound::Included(lo) => seg_min >= lo,
        Bound::Excluded(lo) => seg_min > lo,
        Bound::Unbounded => true,
    };
    let hi_ok = match upper {
        Bound::Included(hi) => seg_max <= hi,
        Bound::Excluded(hi) => seg_max < hi,
        Bound::Unbounded => true,
    };
    lo_ok && hi_ok
}

/// Returns true only when BOTH bounds are finite and the clamped overlap is < 2% of the segment span.
/// Narrow ranges (like a 1-day filing window) benefit from inverted-index posting lookup.
#[inline]
fn is_narrow_span_i64(seg_min: i64, seg_max: i64, lower: Bound<i64>, upper: Bound<i64>) -> bool {
    let (lo, hi) = match (lower, upper) {
        (Bound::Included(l) | Bound::Excluded(l), Bound::Included(h) | Bound::Excluded(h)) => {
            (l.max(seg_min), h.min(seg_max))
        }
        _ => return false,
    };
    if hi <= lo {
        return true;
    }
    let total_span = (seg_max as i128) - (seg_min as i128);
    if total_span <= 0 {
        return false;
    }
    let overlap_span = (hi as i128) - (lo as i128);
    overlap_span * 50 < total_span
}

#[inline]
fn matches_f64(v: f64, lower: Bound<f64>, upper: Bound<f64>) -> bool {
    let ok_lo = match lower {
        Bound::Included(lo) => v >= lo,
        Bound::Excluded(lo) => v > lo,
        Bound::Unbounded => true,
    };
    if !ok_lo {
        return false;
    }
    match upper {
        Bound::Included(hi) => v <= hi,
        Bound::Excluded(hi) => v < hi,
        Bound::Unbounded => true,
    }
}

#[inline]
fn is_disjoint_f64(seg_min: f64, seg_max: f64, lower: Bound<f64>, upper: Bound<f64>) -> bool {
    match lower {
        Bound::Included(lo) if seg_max < lo => return true,
        Bound::Excluded(lo) if seg_max <= lo => return true,
        _ => {}
    }
    match upper {
        Bound::Included(hi) if seg_min > hi => return true,
        Bound::Excluded(hi) if seg_min >= hi => return true,
        _ => {}
    }
    false
}

#[inline]
fn is_fully_covered_f64(seg_min: f64, seg_max: f64, lower: Bound<f64>, upper: Bound<f64>) -> bool {
    let lo_ok = match lower {
        Bound::Included(lo) => seg_min >= lo,
        Bound::Excluded(lo) => seg_min > lo,
        Bound::Unbounded => true,
    };
    let hi_ok = match upper {
        Bound::Included(hi) => seg_max <= hi,
        Bound::Excluded(hi) => seg_max < hi,
        Bound::Unbounded => true,
    };
    lo_ok && hi_ok
}

/// Zero-overhead scorer matching all documents `0..max_doc` in a segment whose
/// `[seg_min, seg_max]` is completely contained inside the range bounds.
struct AllDocsScorer {
    doc: DocId,
    max_doc: DocId,
    score: Score,
}

impl AllDocsScorer {
    fn new(max_doc: DocId, score: Score) -> Self {
        Self {
            doc: if max_doc == 0 { TERMINATED } else { 0 },
            max_doc,
            score,
        }
    }
}

impl DocSet for AllDocsScorer {
    #[inline]
    fn advance(&mut self) -> DocId {
        if self.doc == TERMINATED {
            return TERMINATED;
        }
        self.doc += 1;
        if self.doc >= self.max_doc {
            self.doc = TERMINATED;
        }
        self.doc
    }

    #[inline]
    fn seek(&mut self, target: DocId) -> DocId {
        if target <= self.doc || self.doc == TERMINATED {
            return self.doc;
        }
        if target >= self.max_doc {
            self.doc = TERMINATED;
        } else {
            self.doc = target;
        }
        self.doc
    }

    #[inline]
    fn doc(&self) -> DocId {
        self.doc
    }

    #[inline]
    fn size_hint(&self) -> u32 {
        self.max_doc
    }
}

impl Scorer for AllDocsScorer {
    #[inline]
    fn score(&mut self) -> Score {
        self.score
    }
}

struct DatePresentScorer {
    col: Column<DateTime>,
    doc: DocId,
    max_doc: DocId,
    score: Score,
}

impl DatePresentScorer {
    fn new(col: Column<DateTime>, max_doc: DocId, score: Score) -> Self {
        let mut s = Self {
            col,
            doc: 0,
            max_doc,
            score,
        };
        s.skip_to_match(0);
        s
    }

    #[inline]
    fn skip_to_match(&mut self, mut d: DocId) {
        while d < self.max_doc {
            if self.col.first(d).is_some() {
                self.doc = d;
                return;
            }
            d += 1;
        }
        self.doc = TERMINATED;
    }
}

impl DocSet for DatePresentScorer {
    #[inline]
    fn advance(&mut self) -> DocId {
        if self.doc == TERMINATED {
            return TERMINATED;
        }
        self.skip_to_match(self.doc + 1);
        self.doc
    }

    #[inline]
    fn seek(&mut self, target: DocId) -> DocId {
        if target <= self.doc || self.doc == TERMINATED {
            return self.doc;
        }
        self.skip_to_match(target);
        self.doc
    }

    #[inline]
    fn doc(&self) -> DocId {
        self.doc
    }

    #[inline]
    fn size_hint(&self) -> u32 {
        self.max_doc
    }
}

impl Scorer for DatePresentScorer {
    #[inline]
    fn score(&mut self) -> Score {
        self.score
    }
}

struct DateRangeScorer {
    col: Column<DateTime>,
    is_full: bool,
    lower: Bound<i64>,
    upper: Bound<i64>,
    doc: DocId,
    max_doc: DocId,
    score: Score,
}

impl DateRangeScorer {
    fn new(
        col: Column<DateTime>,
        is_full: bool,
        lower: Bound<i64>,
        upper: Bound<i64>,
        max_doc: DocId,
        score: Score,
    ) -> Self {
        let mut s = Self {
            col,
            is_full,
            lower,
            upper,
            doc: 0,
            max_doc,
            score,
        };
        s.skip_to_match(0);
        s
    }

    #[inline]
    fn doc_matches(&self, d: DocId) -> bool {
        if self.is_full {
            if let Some(dt) = self.col.first(d) {
                return matches_i64(dt.into_timestamp_nanos(), self.lower, self.upper);
            }
            return false;
        }
        for dt in self.col.values_for_doc(d) {
            if matches_i64(dt.into_timestamp_nanos(), self.lower, self.upper) {
                return true;
            }
        }
        false
    }

    #[inline]
    fn skip_to_match(&mut self, mut d: DocId) {
        if d >= self.max_doc {
            self.doc = TERMINATED;
            return;
        }
        // Fast single-doc check first (hits immediately when `seek(target)` lands on a match).
        if self.doc_matches(d) {
            self.doc = d;
            return;
        }
        d += 1;
        if self.is_full {
            let mut doc_ids = [0u32; 64];
            let mut vals = [None; 64];
            while d < self.max_doc {
                let n = ((self.max_doc - d) as usize).min(64);
                for (i, slot) in doc_ids[..n].iter_mut().enumerate() {
                    *slot = d + i as u32;
                }
                self.col.first_vals(&doc_ids[..n], &mut vals[..n]);
                for (i, opt) in vals[..n].iter().enumerate() {
                    if let Some(dt) = *opt {
                        if matches_i64(dt.into_timestamp_nanos(), self.lower, self.upper) {
                            self.doc = d + i as u32;
                            return;
                        }
                    }
                }
                d += n as u32;
            }
            self.doc = TERMINATED;
            return;
        }
        while d < self.max_doc {
            if self.doc_matches(d) {
                self.doc = d;
                return;
            }
            d += 1;
        }
        self.doc = TERMINATED;
    }
}

struct BitsetRangeScorer {
    bitset: Arc<CachedBitset>,
    doc: DocId,
    score: Score,
}

impl BitsetRangeScorer {
    fn new(bitset: Arc<CachedBitset>, score: Score) -> Self {
        let doc = bitset.next_set_bit(0).unwrap_or(TERMINATED);
        Self { bitset, doc, score }
    }
}

impl DocSet for BitsetRangeScorer {
    #[inline]
    fn advance(&mut self) -> DocId {
        if self.doc == TERMINATED {
            return TERMINATED;
        }
        self.doc = self
            .bitset
            .next_set_bit(self.doc.saturating_add(1))
            .unwrap_or(TERMINATED);
        self.doc
    }

    #[inline]
    fn seek(&mut self, target: DocId) -> DocId {
        if target <= self.doc || self.doc == TERMINATED {
            return self.doc;
        }
        self.doc = self.bitset.next_set_bit(target).unwrap_or(TERMINATED);
        self.doc
    }

    #[inline]
    fn doc(&self) -> DocId {
        self.doc
    }

    #[inline]
    fn size_hint(&self) -> u32 {
        self.bitset.count
    }
}

impl Scorer for BitsetRangeScorer {
    #[inline]
    fn score(&mut self) -> Score {
        self.score
    }
}

fn build_date_bitset(
    col: &Column<DateTime>,
    is_full: bool,
    lower: Bound<i64>,
    upper: Bound<i64>,
    max_doc: u32,
) -> CachedBitset {
    let num_words = (max_doc as usize + 63) / 64;
    let mut words = vec![0u64; num_words];
    let mut count = 0u32;

    if is_full {
        let mut doc_ids = [0u32; 64];
        let mut vals = [None; 64];
        let mut base = 0u32;
        while base < max_doc {
            let n = ((max_doc - base) as usize).min(64);
            for (i, slot) in doc_ids[..n].iter_mut().enumerate() {
                *slot = base + i as u32;
            }
            col.first_vals(&doc_ids[..n], &mut vals[..n]);
            let mut word = 0u64;
            for (i, opt) in vals[..n].iter().enumerate() {
                if let Some(dt) = *opt {
                    if matches_i64(dt.into_timestamp_nanos(), lower, upper) {
                        word |= 1u64 << i;
                    }
                }
            }
            words[(base >> 6) as usize] = word;
            count += word.count_ones();
            base += 64;
        }
    } else {
        for d in 0..max_doc {
            if col
                .values_for_doc(d)
                .any(|dt| matches_i64(dt.into_timestamp_nanos(), lower, upper))
            {
                words[(d >> 6) as usize] |= 1u64 << (d & 63);
                count += 1;
            }
        }
    }

    CachedBitset {
        words,
        max_doc,
        count,
    }
}

fn build_i64_bitset(
    col: &Column<i64>,
    is_full: bool,
    lower: Bound<i64>,
    upper: Bound<i64>,
    max_doc: u32,
) -> CachedBitset {
    let num_words = (max_doc as usize + 63) / 64;
    let mut words = vec![0u64; num_words];
    let mut count = 0u32;

    if is_full {
        let mut doc_ids = [0u32; 64];
        let mut vals = [None; 64];
        let mut base = 0u32;
        while base < max_doc {
            let n = ((max_doc - base) as usize).min(64);
            for (i, slot) in doc_ids[..n].iter_mut().enumerate() {
                *slot = base + i as u32;
            }
            col.first_vals(&doc_ids[..n], &mut vals[..n]);
            let mut word = 0u64;
            for (i, opt) in vals[..n].iter().enumerate() {
                if let Some(v) = *opt {
                    if matches_i64(v, lower, upper) {
                        word |= 1u64 << i;
                    }
                }
            }
            words[(base >> 6) as usize] = word;
            count += word.count_ones();
            base += 64;
        }
    } else {
        for d in 0..max_doc {
            if col.values_for_doc(d).any(|v| matches_i64(v, lower, upper)) {
                words[(d >> 6) as usize] |= 1u64 << (d & 63);
                count += 1;
            }
        }
    }

    CachedBitset {
        words,
        max_doc,
        count,
    }
}

impl DocSet for DateRangeScorer {
    #[inline]
    fn advance(&mut self) -> DocId {
        if self.doc == TERMINATED {
            return TERMINATED;
        }
        self.skip_to_match(self.doc + 1);
        self.doc
    }

    #[inline]
    fn seek(&mut self, target: DocId) -> DocId {
        if target <= self.doc || self.doc == TERMINATED {
            return self.doc;
        }
        self.skip_to_match(target);
        self.doc
    }

    #[inline]
    fn doc(&self) -> DocId {
        self.doc
    }

    #[inline]
    fn size_hint(&self) -> u32 {
        self.max_doc
    }
}

impl Scorer for DateRangeScorer {
    #[inline]
    fn score(&mut self) -> Score {
        self.score
    }
}

struct I64RangeScorer {
    col: Column<i64>,
    is_full: bool,
    lower: Bound<i64>,
    upper: Bound<i64>,
    doc: DocId,
    max_doc: DocId,
    score: Score,
}

impl I64RangeScorer {
    fn new(
        col: Column<i64>,
        is_full: bool,
        lower: Bound<i64>,
        upper: Bound<i64>,
        max_doc: DocId,
        score: Score,
    ) -> Self {
        let mut s = Self {
            col,
            is_full,
            lower,
            upper,
            doc: 0,
            max_doc,
            score,
        };
        s.skip_to_match(0);
        s
    }

    #[inline]
    fn doc_matches(&self, d: DocId) -> bool {
        if self.is_full {
            if let Some(v) = self.col.first(d) {
                return matches_i64(v, self.lower, self.upper);
            }
            return false;
        }
        for v in self.col.values_for_doc(d) {
            if matches_i64(v, self.lower, self.upper) {
                return true;
            }
        }
        false
    }

    #[inline]
    fn skip_to_match(&mut self, mut d: DocId) {
        while d < self.max_doc {
            if self.doc_matches(d) {
                self.doc = d;
                return;
            }
            d += 1;
        }
        self.doc = TERMINATED;
    }
}

impl DocSet for I64RangeScorer {
    #[inline]
    fn advance(&mut self) -> DocId {
        if self.doc == TERMINATED {
            return TERMINATED;
        }
        self.skip_to_match(self.doc + 1);
        self.doc
    }

    #[inline]
    fn seek(&mut self, target: DocId) -> DocId {
        if target <= self.doc || self.doc == TERMINATED {
            return self.doc;
        }
        self.skip_to_match(target);
        self.doc
    }

    #[inline]
    fn doc(&self) -> DocId {
        self.doc
    }

    #[inline]
    fn size_hint(&self) -> u32 {
        self.max_doc
    }
}

impl Scorer for I64RangeScorer {
    #[inline]
    fn score(&mut self) -> Score {
        self.score
    }
}

struct F64RangeScorer {
    col: Column<f64>,
    is_full: bool,
    lower: Bound<f64>,
    upper: Bound<f64>,
    doc: DocId,
    max_doc: DocId,
    score: Score,
}

impl F64RangeScorer {
    fn new(
        col: Column<f64>,
        is_full: bool,
        lower: Bound<f64>,
        upper: Bound<f64>,
        max_doc: DocId,
        score: Score,
    ) -> Self {
        let mut s = Self {
            col,
            is_full,
            lower,
            upper,
            doc: 0,
            max_doc,
            score,
        };
        s.skip_to_match(0);
        s
    }

    #[inline]
    fn doc_matches(&self, d: DocId) -> bool {
        if self.is_full {
            if let Some(v) = self.col.first(d) {
                return matches_f64(v, self.lower, self.upper);
            }
            return false;
        }
        for v in self.col.values_for_doc(d) {
            if matches_f64(v, self.lower, self.upper) {
                return true;
            }
        }
        false
    }

    #[inline]
    fn skip_to_match(&mut self, mut d: DocId) {
        while d < self.max_doc {
            if self.doc_matches(d) {
                self.doc = d;
                return;
            }
            d += 1;
        }
        self.doc = TERMINATED;
    }
}

impl DocSet for F64RangeScorer {
    #[inline]
    fn advance(&mut self) -> DocId {
        if self.doc == TERMINATED {
            return TERMINATED;
        }
        self.skip_to_match(self.doc + 1);
        self.doc
    }

    #[inline]
    fn seek(&mut self, target: DocId) -> DocId {
        if target <= self.doc || self.doc == TERMINATED {
            return self.doc;
        }
        self.skip_to_match(target);
        self.doc
    }

    #[inline]
    fn doc(&self) -> DocId {
        self.doc
    }

    #[inline]
    fn size_hint(&self) -> u32 {
        self.max_doc
    }
}

impl Scorer for F64RangeScorer {
    #[inline]
    fn score(&mut self) -> Score {
        self.score
    }
}
