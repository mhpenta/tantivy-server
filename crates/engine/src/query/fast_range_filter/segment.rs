//! Resolve per-segment range constraints and apply them to individual or batched documents.
use super::{FastRangeFilteredWeight, BATCH_LEN};
use crate::query::fast_range::{bound_to_inclusive_range, CachedRangeBounds};
use std::fmt;
use std::ops::Bound;
use tantivy::columnar::{Cardinality, Column, MonotonicallyMappableToU64};
use tantivy::query::Weight;
use tantivy::{DateTime, DocId, SegmentReader};

pub(super) enum SegmentFilter {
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

pub(super) enum ResolvedFilters {
    Empty,
    All,
    One(SegmentFilter),
    Many(Vec<SegmentFilter>),
}

impl ResolvedFilters {
    // Counting and unscored collection must apply the same batch filtering rules.
    pub(super) fn visit(
        self,
        inner: &dyn Weight,
        reader: &SegmentReader,
        mut callback: impl FnMut(&[DocId]),
    ) -> tantivy::Result<()> {
        match self {
            ResolvedFilters::Empty => Ok(()),
            ResolvedFilters::All => inner.for_each_no_score(reader, &mut callback),
            ResolvedFilters::One(filter) => {
                let mut out = [0u32; BATCH_LEN];
                inner.for_each_no_score(reader, &mut |docs| {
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
                inner.for_each_no_score(reader, &mut |docs| {
                    for chunk in docs.chunks(BATCH_LEN) {
                        let (mut current, mut next) = (&mut buf_a, &mut buf_b);
                        let mut len = filters[0].filter_batch(chunk, current);
                        for filter in &filters[1..] {
                            if len == 0 {
                                break;
                            }
                            len = filter.filter_batch(&current[..len], next);
                            std::mem::swap(&mut current, &mut next);
                        }
                        if len > 0 {
                            callback(&current[..len]);
                        }
                    }
                })
            }
        }
    }

    #[inline]
    pub(super) fn matches(&self, doc: DocId) -> bool {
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
    pub(super) fn resolve_filters(
        &self,
        reader: &SegmentReader,
    ) -> tantivy::Result<ResolvedFilters> {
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
        Ok(match <[_; 1]>::try_from(active) {
            Ok([filter]) => ResolvedFilters::One(filter),
            Err(filters) if filters.is_empty() => ResolvedFilters::All,
            Err(filters) => ResolvedFilters::Many(filters),
        })
    }
}
