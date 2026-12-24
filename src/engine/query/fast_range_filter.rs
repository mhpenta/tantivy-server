//! Zero-score fast-field range filter wrapper that preserves inner Block-Max WAND
//! pruning (`for_each_pruning`) and SIMD block-at-a-time scanning (`for_each_no_score`).
//!
//! Wrapping a `CachedFastFieldRangeQuery` inside an outer `BooleanQuery` via
//! `ConstScoreQuery` defeats Tantivy's `BooleanWeight::for_each_pruning` (Block-Max WAND)
//! and forces doc-at-a-time virtual `Intersection` dispatch even when a filter matches
//! 100% of a segment.
//!
//! `FastRangeFilteredQuery` resolves all fast-field range filters once per segment via
//! `FastFieldCache`, eliminates filters that cover the segment's `[min, max]`, merges
//! same-field bounds on single-valued (`Cardinality::Full`) columns while keeping
//! multi-valued filters independent, and delegates directly to the inner `Weight`'s
//! specialized `for_each_pruning`, `for_each_no_score`, and `for_each` paths.

use std::fmt;
use std::ops::Bound;

use tantivy::columnar::{Cardinality, Column, MonotonicallyMappableToU64};
use tantivy::query::{EmptyScorer, EnableScoring, Explanation, Query, Scorer, Weight};
use tantivy::{
    DateTime, DocId, DocSet, Score, SeekDangerResult, SegmentReader, TantivyError, Term, TERMINATED,
};

use super::fast_range::{bound_to_inclusive_range, CachedFastFieldRangeQuery, CachedRangeBounds};

const BATCH_LEN: usize = 64;

pub(super) struct FastRangeFilteredQuery {
    inner: Box<dyn Query>,
    filters: Vec<CachedFastFieldRangeQuery>,
    boost: Score,
}

impl FastRangeFilteredQuery {
    pub(super) fn new(
        inner: Box<dyn Query>,
        filters: Vec<CachedFastFieldRangeQuery>,
        boost: Option<Score>,
    ) -> Self {
        Self {
            inner,
            filters,
            boost: boost.unwrap_or(1.0),
        }
    }
}

impl Clone for FastRangeFilteredQuery {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.box_clone(),
            filters: self.filters.clone(),
            boost: self.boost,
        }
    }
}

impl fmt::Debug for FastRangeFilteredQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FastRangeFilteredQuery")
            .field("inner", &self.inner)
            .field("filters", &self.filters)
            .field("boost", &self.boost)
            .finish()
    }
}

impl Query for FastRangeFilteredQuery {
    fn weight(&self, enable_scoring: EnableScoring<'_>) -> tantivy::Result<Box<dyn Weight>> {
        let inner = self.inner.weight(enable_scoring)?;
        let boost = if enable_scoring.is_scoring_enabled() {
            self.boost
        } else {
            1.0
        };
        Ok(Box::new(FastRangeFilteredWeight {
            inner,
            filters: self.filters.clone(),
            boost,
        }))
    }

    fn query_terms<'a>(&'a self, visitor: &mut dyn FnMut(&'a Term, bool)) {
        self.inner.query_terms(visitor);
    }
}

struct FastRangeFilteredWeight {
    inner: Box<dyn Weight>,
    filters: Vec<CachedFastFieldRangeQuery>,
    boost: Score,
}

enum SegmentFilter {
    I64 {
        field: String,
        col: Column<i64>,
        start: u64,
        end: u64,
        is_full: bool,
    },
    F64 {
        field: String,
        col: Column<f64>,
        start: u64,
        end: u64,
        is_full: bool,
    },
    Date {
        field: String,
        col: Column<DateTime>,
        start: u64,
        end: u64,
        is_full: bool,
    },
}

impl SegmentFilter {
    #[inline]
    fn matches(&self, doc: DocId) -> bool {
        match self {
            Self::I64 {
                col,
                start,
                end,
                is_full,
                ..
            } => matches_col(col, *start, *end, *is_full, doc),
            Self::F64 {
                col,
                start,
                end,
                is_full,
                ..
            } => matches_col(col, *start, *end, *is_full, doc),
            Self::Date {
                col,
                start,
                end,
                is_full,
                ..
            } => matches_col(col, *start, *end, *is_full, doc),
        }
    }

    #[inline]
    fn filter_batch(&self, docs: &[DocId], out: &mut [DocId; BATCH_LEN]) -> usize {
        match self {
            Self::I64 {
                col,
                start,
                end,
                is_full,
                ..
            } => filter_col_batch(col, *start, *end, *is_full, docs, out),
            Self::F64 {
                col,
                start,
                end,
                is_full,
                ..
            } => filter_col_batch(col, *start, *end, *is_full, docs, out),
            Self::Date {
                col,
                start,
                end,
                is_full,
                ..
            } => filter_col_batch(col, *start, *end, *is_full, docs, out),
        }
    }

    /// Merge two filters targeting the same single-valued (`Full`) column.
    /// Returns `Some(true)` if merged and non-empty, `Some(false)` if merged range is empty,
    /// or `None` if filters cannot be merged (different fields/kinds or non-Full cardinality).
    fn try_merge_full(&mut self, other: &Self) -> Option<bool> {
        match (self, other) {
            (
                Self::I64 {
                    field: f1,
                    start: s1,
                    end: e1,
                    is_full: true,
                    ..
                },
                Self::I64 {
                    field: f2,
                    start: s2,
                    end: e2,
                    is_full: true,
                    ..
                },
            )
            | (
                Self::F64 {
                    field: f1,
                    start: s1,
                    end: e1,
                    is_full: true,
                    ..
                },
                Self::F64 {
                    field: f2,
                    start: s2,
                    end: e2,
                    is_full: true,
                    ..
                },
            )
            | (
                Self::Date {
                    field: f1,
                    start: s1,
                    end: e1,
                    is_full: true,
                    ..
                },
                Self::Date {
                    field: f2,
                    start: s2,
                    end: e2,
                    is_full: true,
                    ..
                },
            ) if f1 == f2 => {
                *s1 = (*s1).max(*s2);
                *e1 = (*e1).min(*e2);
                Some(*s1 <= *e1)
            }
            _ => None,
        }
    }
}

#[inline]
fn matches_col<
    T: MonotonicallyMappableToU64 + PartialOrd + Copy + fmt::Debug + Send + Sync + 'static,
>(
    col: &Column<T>,
    start: u64,
    end: u64,
    is_full: bool,
    doc: DocId,
) -> bool {
    if is_full {
        let u = col.values.get_val(doc).to_u64();
        u >= start && u <= end
    } else {
        col.values_for_doc(doc).any(|v| {
            let u = v.to_u64();
            u >= start && u <= end
        })
    }
}

#[inline]
fn filter_col_batch<
    T: MonotonicallyMappableToU64 + PartialOrd + Copy + Default + fmt::Debug + Send + Sync + 'static,
>(
    col: &Column<T>,
    start: u64,
    end: u64,
    is_full: bool,
    docs: &[DocId],
    out: &mut [DocId; BATCH_LEN],
) -> usize {
    let n = docs.len();
    let mut out_len = 0usize;
    if is_full {
        let mut vals = [T::default(); BATCH_LEN];
        col.values.get_vals(docs, &mut vals[..n]);
        for i in 0..n {
            let u = vals[i].to_u64();
            if u >= start && u <= end {
                out[out_len] = docs[i];
                out_len += 1;
            }
        }
    } else {
        for &doc in docs {
            if col.values_for_doc(doc).any(|v| {
                let u = v.to_u64();
                u >= start && u <= end
            }) {
                out[out_len] = doc;
                out_len += 1;
            }
        }
    }
    out_len
}

enum ResolvedFilters {
    Empty,
    All,
    One(SegmentFilter),
    Many(Vec<SegmentFilter>),
}

impl ResolvedFilters {
    #[inline]
    fn matches(&self, doc: DocId) -> bool {
        match self {
            Self::Empty => false,
            Self::All => true,
            Self::One(f) => f.matches(doc),
            Self::Many(fs) => fs.iter().all(|f| f.matches(doc)),
        }
    }
}

enum SingleResolve {
    Empty,
    All,
    Active(SegmentFilter),
}

fn resolve_typed<T>(
    col: Option<Column<T>>,
    lower: Bound<T>,
    upper: Bound<T>,
    wrap: impl FnOnce(Column<T>, u64, u64, bool) -> SegmentFilter,
) -> SingleResolve
where
    T: MonotonicallyMappableToU64 + PartialOrd + Copy + fmt::Debug + Send + Sync + 'static,
{
    let Some(col) = col else {
        return SingleResolve::Empty;
    };
    if col.num_docs() == 0 {
        return SingleResolve::Empty;
    }
    let col_min = col.min_value();
    let col_max = col.max_value();
    let Some(range) = bound_to_inclusive_range(lower, upper, col_min, col_max) else {
        return SingleResolve::Empty;
    };
    let start = range.start().to_u64();
    let end = range.end().to_u64();
    let is_full = col.get_cardinality() == Cardinality::Full;
    if is_full && col_min.to_u64() >= start && col_max.to_u64() <= end {
        return SingleResolve::All;
    }
    SingleResolve::Active(wrap(col, start, end, is_full))
}

impl FastRangeFilteredWeight {
    fn resolve_filters(&self, reader: &SegmentReader) -> tantivy::Result<ResolvedFilters> {
        let mut active: Vec<SegmentFilter> = Vec::with_capacity(self.filters.len());
        for f in &self.filters {
            let field = f.field_name();
            let cache = f.fast_field_cache();
            let resolved = match f.bounds() {
                CachedRangeBounds::I64 { lower, upper } => {
                    if matches!(lower, Bound::Unbounded) && matches!(upper, Bound::Unbounded) {
                        SingleResolve::All
                    } else {
                        let col = cache.get_i64(reader, field)?;
                        resolve_typed(col, *lower, *upper, |col, start, end, is_full| {
                            SegmentFilter::I64 {
                                field: field.to_owned(),
                                col,
                                start,
                                end,
                                is_full,
                            }
                        })
                    }
                }
                CachedRangeBounds::F64 { lower, upper } => {
                    if matches!(lower, Bound::Unbounded) && matches!(upper, Bound::Unbounded) {
                        SingleResolve::All
                    } else {
                        let col = cache.get_f64(reader, field)?;
                        resolve_typed(col, *lower, *upper, |col, start, end, is_full| {
                            SegmentFilter::F64 {
                                field: field.to_owned(),
                                col,
                                start,
                                end,
                                is_full,
                            }
                        })
                    }
                }
                CachedRangeBounds::Date { lower, upper } => {
                    if matches!(lower, Bound::Unbounded) && matches!(upper, Bound::Unbounded) {
                        SingleResolve::All
                    } else {
                        let col = cache.get_date(reader, field)?;
                        resolve_typed(col, *lower, *upper, |col, start, end, is_full| {
                            SegmentFilter::Date {
                                field: field.to_owned(),
                                col,
                                start,
                                end,
                                is_full,
                            }
                        })
                    }
                }
            };
            match resolved {
                SingleResolve::Empty => return Ok(ResolvedFilters::Empty),
                SingleResolve::All => {}
                SingleResolve::Active(sf) => {
                    let mut merged = false;
                    for existing in &mut active {
                        if let Some(non_empty) = existing.try_merge_full(&sf) {
                            if !non_empty {
                                return Ok(ResolvedFilters::Empty);
                            }
                            merged = true;
                            break;
                        }
                    }
                    if !merged {
                        active.push(sf);
                    }
                }
            }
        }
        Ok(match active.len() {
            0 => ResolvedFilters::All,
            1 => ResolvedFilters::One(active.pop().unwrap()),
            _ => ResolvedFilters::Many(active),
        })
    }
}

impl Weight for FastRangeFilteredWeight {
    fn scorer(&self, reader: &SegmentReader, boost: Score) -> tantivy::Result<Box<dyn Scorer>> {
        let total_boost = boost * self.boost;
        match self.resolve_filters(reader)? {
            ResolvedFilters::Empty => Ok(Box::new(EmptyScorer)),
            ResolvedFilters::All => self.inner.scorer(reader, total_boost),
            filters => {
                let inner = self.inner.scorer(reader, total_boost)?;
                Ok(Box::new(FastRangeFilteredScorer::new_positioned(
                    inner, filters,
                )))
            }
        }
    }

    fn scorer_danger(
        &self,
        reader: &SegmentReader,
        target: DocId,
        boost: Score,
    ) -> tantivy::Result<(SeekDangerResult, Box<dyn Scorer>)> {
        let total_boost = boost * self.boost;
        match self.resolve_filters(reader)? {
            ResolvedFilters::Empty => Ok((
                SeekDangerResult::SeekLowerBound(TERMINATED),
                Box::new(EmptyScorer),
            )),
            ResolvedFilters::All => self.inner.scorer_danger(reader, target, total_boost),
            filters => {
                let (res, inner) = self.inner.scorer_danger(reader, target, total_boost)?;
                let final_res = match res {
                    SeekDangerResult::Found if filters.matches(target) => SeekDangerResult::Found,
                    SeekDangerResult::Found => {
                        SeekDangerResult::SeekLowerBound(target.saturating_add(1))
                    }
                    other => other,
                };
                Ok((
                    final_res,
                    Box::new(FastRangeFilteredScorer::new_unpositioned(inner, filters)),
                ))
            }
        }
    }

    fn explain(&self, reader: &SegmentReader, doc: DocId) -> tantivy::Result<Explanation> {
        let filters = self.resolve_filters(reader)?;
        if !filters.matches(doc) {
            return Err(TantivyError::InvalidArgument(format!(
                "Document #({doc}) does not match"
            )));
        }
        let inner = self.inner.explain(reader, doc)?;
        if self.boost == 1.0 {
            Ok(inner)
        } else {
            let score = inner.value() * self.boost;
            let mut exp =
                Explanation::new_with_string(format!("Boost x{} of ...", self.boost), score);
            exp.add_detail(inner);
            Ok(exp)
        }
    }

    fn count(&self, reader: &SegmentReader) -> tantivy::Result<u32> {
        let alive = reader.alive_bitset();
        match self.resolve_filters(reader)? {
            ResolvedFilters::Empty => Ok(0),
            ResolvedFilters::All => self.inner.count(reader),
            ResolvedFilters::One(filter) => {
                let mut total = 0u32;
                let mut out = [0u32; BATCH_LEN];
                self.inner.for_each_no_score(reader, &mut |docs| {
                    for chunk in docs.chunks(BATCH_LEN) {
                        let n = filter.filter_batch(chunk, &mut out);
                        if let Some(alive_bs) = alive {
                            for &d in &out[..n] {
                                if alive_bs.is_alive(d) {
                                    total += 1;
                                }
                            }
                        } else {
                            total += n as u32;
                        }
                    }
                })?;
                Ok(total)
            }
            ResolvedFilters::Many(filters) => {
                let mut total = 0u32;
                let mut buf_a = [0u32; BATCH_LEN];
                let mut buf_b = [0u32; BATCH_LEN];
                self.inner.for_each_no_score(reader, &mut |docs| {
                    for chunk in docs.chunks(BATCH_LEN) {
                        let mut len = filters[0].filter_batch(chunk, &mut buf_a);
                        let mut src_is_a = true;
                        for f in &filters[1..] {
                            if len == 0 {
                                break;
                            }
                            if src_is_a {
                                len = f.filter_batch(&buf_a[..len], &mut buf_b);
                            } else {
                                len = f.filter_batch(&buf_b[..len], &mut buf_a);
                            }
                            src_is_a = !src_is_a;
                        }
                        if len == 0 {
                            continue;
                        }
                        let matched = if src_is_a {
                            &buf_a[..len]
                        } else {
                            &buf_b[..len]
                        };
                        if let Some(alive_bs) = alive {
                            for &d in matched {
                                if alive_bs.is_alive(d) {
                                    total += 1;
                                }
                            }
                        } else {
                            total += len as u32;
                        }
                    }
                })?;
                Ok(total)
            }
        }
    }

    fn for_each(
        &self,
        reader: &SegmentReader,
        callback: &mut dyn FnMut(DocId, Score),
    ) -> tantivy::Result<()> {
        let boost = self.boost;
        match self.resolve_filters(reader)? {
            ResolvedFilters::Empty => Ok(()),
            ResolvedFilters::All => {
                if boost == 1.0 {
                    self.inner.for_each(reader, callback)
                } else {
                    self.inner
                        .for_each(reader, &mut |doc, score| callback(doc, score * boost))
                }
            }
            ResolvedFilters::One(filter) => {
                if boost == 1.0 {
                    self.inner.for_each(reader, &mut |doc, score| {
                        if filter.matches(doc) {
                            callback(doc, score);
                        }
                    })
                } else {
                    self.inner.for_each(reader, &mut |doc, score| {
                        if filter.matches(doc) {
                            callback(doc, score * boost);
                        }
                    })
                }
            }
            ResolvedFilters::Many(filters) => {
                if boost == 1.0 {
                    self.inner.for_each(reader, &mut |doc, score| {
                        if filters.iter().all(|f| f.matches(doc)) {
                            callback(doc, score);
                        }
                    })
                } else {
                    self.inner.for_each(reader, &mut |doc, score| {
                        if filters.iter().all(|f| f.matches(doc)) {
                            callback(doc, score * boost);
                        }
                    })
                }
            }
        }
    }

    fn for_each_no_score(
        &self,
        reader: &SegmentReader,
        callback: &mut dyn FnMut(&[DocId]),
    ) -> tantivy::Result<()> {
        match self.resolve_filters(reader)? {
            ResolvedFilters::Empty => Ok(()),
            ResolvedFilters::All => self.inner.for_each_no_score(reader, callback),
            ResolvedFilters::One(filter) => {
                let mut out = [0u32; BATCH_LEN];
                self.inner.for_each_no_score(reader, &mut |docs| {
                    for chunk in docs.chunks(BATCH_LEN) {
                        let n = filter.filter_batch(chunk, &mut out);
                        if n > 0 {
                            callback(&out[..n]);
                        }
                    }
                })
            }
            ResolvedFilters::Many(filters) => {
                let mut buf_a = [0u32; BATCH_LEN];
                let mut buf_b = [0u32; BATCH_LEN];
                self.inner.for_each_no_score(reader, &mut |docs| {
                    for chunk in docs.chunks(BATCH_LEN) {
                        let mut len = filters[0].filter_batch(chunk, &mut buf_a);
                        let mut src_is_a = true;
                        for f in &filters[1..] {
                            if len == 0 {
                                break;
                            }
                            if src_is_a {
                                len = f.filter_batch(&buf_a[..len], &mut buf_b);
                            } else {
                                len = f.filter_batch(&buf_b[..len], &mut buf_a);
                            }
                            src_is_a = !src_is_a;
                        }
                        if len > 0 {
                            if src_is_a {
                                callback(&buf_a[..len]);
                            } else {
                                callback(&buf_b[..len]);
                            }
                        }
                    }
                })
            }
        }
    }

    fn for_each_pruning(
        &self,
        threshold: Score,
        reader: &SegmentReader,
        callback: &mut dyn FnMut(DocId, Score) -> Score,
    ) -> tantivy::Result<()> {
        let boost = self.boost;
        match self.resolve_filters(reader)? {
            ResolvedFilters::Empty => Ok(()),
            ResolvedFilters::All => {
                if boost == 1.0 {
                    self.inner.for_each_pruning(threshold, reader, callback)
                } else {
                    let mut cur_outer = threshold;
                    let mut cur_inner = (cur_outer / boost).next_down();
                    self.inner
                        .for_each_pruning(cur_inner, reader, &mut |doc, score| {
                            let boosted = score * boost;
                            if boosted > cur_outer {
                                cur_outer = callback(doc, boosted);
                                cur_inner = (cur_outer / boost).next_down();
                            }
                            cur_inner
                        })
                }
            }
            filters => {
                if boost == 1.0 {
                    let mut cur = threshold;
                    self.inner
                        .for_each_pruning(threshold, reader, &mut |doc, score| {
                            if filters.matches(doc) {
                                cur = callback(doc, score);
                            }
                            cur
                        })
                } else {
                    let mut cur_outer = threshold;
                    let mut cur_inner = (cur_outer / boost).next_down();
                    self.inner
                        .for_each_pruning(cur_inner, reader, &mut |doc, score| {
                            let boosted = score * boost;
                            if boosted > cur_outer && filters.matches(doc) {
                                cur_outer = callback(doc, boosted);
                                cur_inner = (cur_outer / boost).next_down();
                            }
                            cur_inner
                        })
                }
            }
        }
    }
}

struct FastRangeFilteredScorer {
    inner: Box<dyn Scorer>,
    filters: ResolvedFilters,
}

impl FastRangeFilteredScorer {
    fn new_positioned(mut inner: Box<dyn Scorer>, filters: ResolvedFilters) -> Self {
        let mut doc = inner.doc();
        while doc != TERMINATED && !filters.matches(doc) {
            doc = inner.advance();
        }
        Self { inner, filters }
    }

    fn new_unpositioned(inner: Box<dyn Scorer>, filters: ResolvedFilters) -> Self {
        Self { inner, filters }
    }
}

impl DocSet for FastRangeFilteredScorer {
    #[inline]
    fn advance(&mut self) -> DocId {
        loop {
            let doc = self.inner.advance();
            if doc == TERMINATED || self.filters.matches(doc) {
                return doc;
            }
        }
    }

    #[inline]
    fn seek(&mut self, target: DocId) -> DocId {
        let mut doc = self.inner.seek(target);
        while doc != TERMINATED && !self.filters.matches(doc) {
            doc = self.inner.advance();
        }
        doc
    }

    #[inline]
    fn seek_danger(&mut self, target: DocId) -> SeekDangerResult {
        match self.inner.seek_danger(target) {
            SeekDangerResult::Found if self.filters.matches(target) => SeekDangerResult::Found,
            SeekDangerResult::Found => SeekDangerResult::SeekLowerBound(target.saturating_add(1)),
            other => other,
        }
    }

    #[inline]
    fn doc(&self) -> DocId {
        self.inner.doc()
    }

    fn size_hint(&self) -> u32 {
        self.inner.size_hint()
    }

    fn cost(&self) -> u64 {
        self.inner.cost()
    }
}

impl Scorer for FastRangeFilteredScorer {
    #[inline]
    fn score(&mut self) -> Score {
        self.inner.score()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tantivy::collector::{Count, TopDocs};
    use tantivy::merge_policy::NoMergePolicy;
    use tantivy::query::{BooleanQuery, ConstScoreQuery, Occur, Query, RangeQuery, TermQuery};
    use tantivy::schema::{
        DateOptions, DateTimePrecision, IndexRecordOption, NumericOptions, Schema, FAST, INDEXED,
        TEXT,
    };
    use tantivy::{doc, DateTime, Index, ReloadPolicy, Term};

    use super::*;
    use crate::engine::fast_field_cache::FastFieldCache;

    #[test]
    fn filtered_wand_and_batch_match_boolean_query_exactly() {
        let mut sb = Schema::builder();
        let body = sb.add_text_field("body", TEXT);
        let dt = sb.add_date_field(
            "filing_date",
            DateOptions::default()
                .set_precision(DateTimePrecision::Milliseconds)
                .set_indexed()
                .set_fast(),
        );
        let cik = sb.add_i64_field("cik", NumericOptions::default().set_indexed().set_fast());
        let schema = sb.build();

        let index = Index::create_in_ram(schema);
        let mut writer = index.writer_with_num_threads(1, 20_000_000).unwrap();
        writer.set_merge_policy(Box::new(NoMergePolicy));

        let base_ms: i64 = 1_577_836_800_000; // 2020-01-01
        let day_ms: i64 = 86_400_000;
        let words = [
            "revenue", "margin", "debt", "tariff", "supply", "growth", "customer",
        ];

        // 3 segments: seg 0 = 2020 (outside >= 2022), seg 1 = 2021-2023 (partial), seg 2 = 2024 (all inside)
        for seg in 0..3i64 {
            for i in 0..800i64 {
                let d_ms = match seg {
                    0 => base_ms + (i % 300) * day_ms,
                    1 => base_ms + (365 + i) * day_ms,
                    _ => base_ms + (1460 + (i % 300)) * day_ms,
                };
                let w0 = words[(i as usize) % words.len()];
                let w1 = words[((i * 3 + seg) as usize) % words.len()];
                let rep = if i % 17 == 0 {
                    format!("{w0} {w0} {w0} {w1}")
                } else {
                    format!("{w0} {w1} filler text")
                };
                writer
                    .add_document(doc!(
                        body => rep,
                        dt => DateTime::from_timestamp_millis(d_ms),
                        cik => 1000 + (i % 10),
                    ))
                    .unwrap();
            }
            writer.commit().unwrap();
        }

        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .unwrap();
        let searcher = reader.searcher();
        let cache = Arc::new(FastFieldCache::new());

        let or_query = || -> Box<dyn Query> {
            Box::new(BooleanQuery::new(vec![
                (
                    Occur::Should,
                    Box::new(TermQuery::new(
                        Term::from_field_text(body, "revenue"),
                        IndexRecordOption::WithFreqs,
                    )),
                ),
                (
                    Occur::Should,
                    Box::new(TermQuery::new(
                        Term::from_field_text(body, "margin"),
                        IndexRecordOption::WithFreqs,
                    )),
                ),
                (
                    Occur::Should,
                    Box::new(TermQuery::new(
                        Term::from_field_text(body, "debt"),
                        IndexRecordOption::WithFreqs,
                    )),
                ),
            ]))
        };

        let lo = DateTime::from_timestamp_millis(base_ms + 730 * day_ms); // 2022-01-01
        let hi = DateTime::from_timestamp_millis(base_ms + 5000 * day_ms); // no-op upper

        let reference = BooleanQuery::new(vec![
            (Occur::Must, or_query()),
            (
                Occur::Must,
                Box::new(ConstScoreQuery::new(
                    Box::new(RangeQuery::new(
                        Bound::Included(Term::from_field_date(dt, lo)),
                        Bound::Unbounded,
                    )),
                    0.0,
                )),
            ),
            (
                Occur::Must,
                Box::new(ConstScoreQuery::new(
                    Box::new(RangeQuery::new(
                        Bound::Unbounded,
                        Bound::Included(Term::from_field_date(dt, hi)),
                    )),
                    0.0,
                )),
            ),
        ]);

        let filtered = FastRangeFilteredQuery::new(
            or_query(),
            vec![
                CachedFastFieldRangeQuery::new(
                    "filing_date",
                    CachedRangeBounds::Date {
                        lower: Bound::Included(lo),
                        upper: Bound::Unbounded,
                    },
                    Arc::clone(&cache),
                ),
                CachedFastFieldRangeQuery::new(
                    "filing_date",
                    CachedRangeBounds::Date {
                        lower: Bound::Unbounded,
                        upper: Bound::Included(hi),
                    },
                    Arc::clone(&cache),
                ),
            ],
            None,
        );

        // 1. Exact count parity
        assert_eq!(
            searcher.search(&filtered, &Count).unwrap(),
            searcher.search(&reference, &Count).unwrap()
        );

        // 2. Exact scored top-K parity (for_each + Count)
        let (ref_top, ref_cnt) = searcher
            .search(
                &reference,
                &(TopDocs::with_limit(20).order_by_score(), Count),
            )
            .unwrap();
        let (got_top, got_cnt) = searcher
            .search(
                &filtered,
                &(TopDocs::with_limit(20).order_by_score(), Count),
            )
            .unwrap();
        assert_eq!(got_cnt, ref_cnt);
        assert_eq!(got_top, ref_top);

        // 3. Exact Block-Max WAND pruning parity (TopDocs without Count -> for_each_pruning!)
        let wand_top = searcher
            .search(&filtered, &TopDocs::with_limit(20).order_by_score())
            .unwrap();
        assert_eq!(wand_top, ref_top);

        // 4. Boosted WAND parity
        let boosted = FastRangeFilteredQuery::new(
            or_query(),
            vec![CachedFastFieldRangeQuery::new(
                "filing_date",
                CachedRangeBounds::Date {
                    lower: Bound::Included(lo),
                    upper: Bound::Unbounded,
                },
                Arc::clone(&cache),
            )],
            Some(2.5),
        );
        let boosted_wand = searcher
            .search(&boosted, &TopDocs::with_limit(20).order_by_score())
            .unwrap();
        assert_eq!(boosted_wand.len(), ref_top.len());
        for ((bs, ba), (rs, ra)) in boosted_wand.iter().zip(ref_top.iter()) {
            assert_eq!(ba, ra);
            assert!((bs - rs * 2.5).abs() < 1e-4, "{bs} vs {}", rs * 2.5);
        }

        // 5. Multi-valued field preserves independent range filters (does NOT collapse contradictory bounds)
        let mut mv_sb = Schema::builder();
        let mv_body = mv_sb.add_text_field("body", TEXT);
        let mv_num = mv_sb.add_i64_field("n", FAST | INDEXED);
        let mv_idx = Index::create_in_ram(mv_sb.build());
        let mut mv_w = mv_idx.writer_with_num_threads(1, 15_000_000).unwrap();
        mv_w.add_document(doc!(mv_body => "hit", mv_num => 10i64, mv_num => 100i64))
            .unwrap();
        mv_w.add_document(doc!(mv_body => "hit", mv_num => 50i64))
            .unwrap();
        mv_w.commit().unwrap();
        let mv_searcher = mv_idx.reader().unwrap().searcher();
        let mv_cache = Arc::new(FastFieldCache::new());
        let mv_q = FastRangeFilteredQuery::new(
            Box::new(TermQuery::new(
                Term::from_field_text(mv_body, "hit"),
                IndexRecordOption::WithFreqs,
            )),
            vec![
                CachedFastFieldRangeQuery::new(
                    "n",
                    CachedRangeBounds::I64 {
                        lower: Bound::Included(90),
                        upper: Bound::Unbounded,
                    },
                    Arc::clone(&mv_cache),
                ),
                CachedFastFieldRangeQuery::new(
                    "n",
                    CachedRangeBounds::I64 {
                        lower: Bound::Unbounded,
                        upper: Bound::Included(20),
                    },
                    Arc::clone(&mv_cache),
                ),
            ],
            None,
        );
        // Doc 0 has [10, 100] so it satisfies BOTH (>= 90) and (<= 20)!
        assert_eq!(mv_searcher.search(&mv_q, &Count).unwrap(), 1);
    }
}
