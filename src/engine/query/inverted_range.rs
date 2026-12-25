//! Lazy, candidate-driven range query for indexed fields without doc values.
//!
//! Tantivy's built-in `InvertedIndexRangeWeight` does not implement `scorer_danger`
//! and eagerly scans every term in the range to build a segment-wide `BitSet`,
//! even when intersected with a highly selective companion clause.
//!
//! This query inspects the segment term dictionary in O(log V) and selects the
//! cheapest exact strategy per segment without relying on legacy-unsafe `_exists`
//! assumptions:
//! 1. **Empty** (0 matching terms): `EmptyScorer`.
//! 2. **Single / small term set** (`1..=32` terms): direct `SegmentPostings` or
//!    seekable postings union without allocating a segment `BitSet`.
//! 3. **Broad range** (`> 32` terms):
//!    - Inside a conjunction (`scorer_danger` / `seek_danger`), uses `_exists`
//!      strictly as a sound negative fast-reject (`not in _exists => non-match`)
//!      and verifies surviving candidates lazily via zero-allocation streaming
//!      `_source` extraction (matching `CompiledSchema` dotted-key flattening),
//!      with an adaptive crossover to inverted-index materialization at high
//!      candidate volume.
//!    - Standalone (`scorer()`), materializes the inverted-index `BitSet` directly.
//!
//! Any storage, JSON, or materialization error during candidate evaluation is
//! recorded into the shared `runtime_error` slot and terminates the scorer so
//! execution failures are never silently turned into empty or partial results.

use std::fmt;
use std::ops::Bound;
use std::sync::{Arc, OnceLock};

use tantivy::columnar::MonotonicallyMappableToU64;
use tantivy::postings::{SegmentPostings, TermInfo};
use tantivy::query::{
    ConstScorer, EmptyScorer, EnableScoring, Explanation, InvertedIndexRangeQuery, Query, Scorer,
    Weight,
};
use tantivy::schema::{
    Field, IndexRecordOption, Value as TantivyValue, DATE_TIME_PRECISION_INDEXED,
};
use tantivy::store::StoreReader;
use tantivy::termdict::TermDictionary;
use tantivy::{
    DateTime, DocId, DocSet, Score, SeekDangerResult, SegmentReader, TantivyDocument, TantivyError,
    Term, TERMINATED,
};

use super::RuntimeQueryError;
use crate::engine::schema::{parse_date_leaf, DateValue, DayBoundary};
use crate::engine::source_extract::{visit_source_path, JsonLeaf};

/// Maximum distinct terms in a segment to handle via direct posting lists instead
/// of candidate-driven evaluation or segment-wide `BitSet` materialization.
const MAX_SMALL_TERMS: usize = 32;

/// Number of candidate `_source` checks in a single segment before switching a
/// broad conjunction filter to an inverted-index `BitSet`.
const CANDIDATE_STORE_CROSSOVER: usize = 2_048;

/// Block cache size for segment `StoreReader` during candidate-driven checks.
const CANDIDATE_STORE_CACHE_BLOCKS: usize = 64;

/// Typed range bounds for an inverted-index-only numeric or date field.
#[derive(Debug, Clone)]
pub enum InvertedRangeBounds {
    I64 {
        lower: Bound<i64>,
        upper: Bound<i64>,
    },
    F64 {
        lower: Bound<f64>,
        upper: Bound<f64>,
    },
    Date {
        lower: Bound<DateTime>,
        upper: Bound<DateTime>,
    },
}

impl InvertedRangeBounds {
    fn to_terms(&self, field: Field) -> (Bound<Term>, Bound<Term>) {
        match self {
            Self::I64 { lower, upper } => (
                lower.map(|v| Term::from_field_i64(field, v)),
                upper.map(|v| Term::from_field_i64(field, v)),
            ),
            Self::F64 { lower, upper } => (
                lower.map(|v| Term::from_field_f64(field, v)),
                upper.map(|v| Term::from_field_f64(field, v)),
            ),
            Self::Date { lower, upper } => (
                lower.map(|v| Term::from_field_date(field, v)),
                upper.map(|v| Term::from_field_date(field, v)),
            ),
        }
    }

    fn to_term_bounds(&self, field: Field) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
        let (lo, hi) = self.to_terms(field);
        (
            lo.map(|t| t.serialized_value_bytes().to_owned()),
            hi.map(|t| t.serialized_value_bytes().to_owned()),
        )
    }

    /// None means the indexed value cannot be recovered from this source.
    fn matches_leaf(&self, leaf: JsonLeaf<'_>) -> Option<bool> {
        Some(match self {
            Self::I64 { lower, upper } => leaf.as_i64().is_some_and(|v| {
                in_u64_bounds(v.to_u64(), lower.map(i64::to_u64), upper.map(i64::to_u64))
            }),
            Self::F64 { lower, upper } => leaf.as_f64().is_some_and(|v| {
                in_u64_bounds(v.to_u64(), lower.map(f64::to_u64), upper.map(f64::to_u64))
            }),
            Self::Date { lower, upper } => match parse_date_leaf(leaf, DayBoundary::Start) {
                Some(DateValue::Now) => return None,
                Some(DateValue::Fixed(dt)) => in_u64_bounds(
                    dt.truncate(DATE_TIME_PRECISION_INDEXED).to_u64(),
                    lower.map(DateTime::to_u64),
                    upper.map(DateTime::to_u64),
                ),
                None => false,
            },
        })
    }
}

#[inline]
fn in_u64_bounds(val: u64, lower: Bound<u64>, upper: Bound<u64>) -> bool {
    let low_ok = match lower {
        Bound::Included(b) => val >= b,
        Bound::Excluded(b) => val > b,
        Bound::Unbounded => true,
    };
    let high_ok = match upper {
        Bound::Included(b) => val <= b,
        Bound::Excluded(b) => val < b,
        Bound::Unbounded => true,
    };
    low_ok && high_ok
}

#[derive(Clone)]
pub struct LazyInvertedRangeQuery {
    field: Field,
    source_field: Field,
    source_path: Arc<str>,
    exists_term: Option<Term>,
    bounds: InvertedRangeBounds,
    runtime_error: Arc<OnceLock<RuntimeQueryError>>,
}

impl fmt::Debug for LazyInvertedRangeQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LazyInvertedRangeQuery")
            .field("field", &self.field)
            .field("source_path", &self.source_path)
            .field("bounds", &self.bounds)
            .finish()
    }
}

impl LazyInvertedRangeQuery {
    pub fn new(
        field: Field,
        source_field: Field,
        source_path: &str,
        exists_term: Option<Term>,
        bounds: InvertedRangeBounds,
        runtime_error: Arc<OnceLock<RuntimeQueryError>>,
    ) -> Self {
        Self {
            field,
            source_field,
            source_path: Arc::from(source_path),
            exists_term,
            bounds,
            runtime_error,
        }
    }
}

impl Query for LazyInvertedRangeQuery {
    fn weight(&self, _enable_scoring: EnableScoring<'_>) -> tantivy::Result<Box<dyn Weight>> {
        let (lower_bytes, upper_bytes) = self.bounds.to_term_bounds(self.field);
        Ok(Box::new(LazyInvertedRangeWeight {
            field: self.field,
            source_field: self.source_field,
            source_path: Arc::clone(&self.source_path),
            exists_term: self.exists_term.clone(),
            bounds: self.bounds.clone(),
            lower_bytes,
            upper_bytes,
            runtime_error: Arc::clone(&self.runtime_error),
        }))
    }
}

struct LazyInvertedRangeWeight {
    field: Field,
    source_field: Field,
    source_path: Arc<str>,
    exists_term: Option<Term>,
    bounds: InvertedRangeBounds,
    lower_bytes: Bound<Vec<u8>>,
    upper_bytes: Bound<Vec<u8>>,
    runtime_error: Arc<OnceLock<RuntimeQueryError>>,
}

enum SegmentPlan {
    Empty,
    SmallInside(Vec<TermInfo>),
    Broad { exists: Option<TermInfo> },
}

impl LazyInvertedRangeWeight {
    fn plan_segment(&self, reader: &SegmentReader) -> tantivy::Result<SegmentPlan> {
        let inv = reader.inverted_index(self.field)?;
        let term_dict = inv.terms();
        if term_dict.num_terms() == 0 {
            return Ok(SegmentPlan::Empty);
        }

        // Peek up to MAX_SMALL_TERMS + 1 terms inside the range.
        let (inside, overflowed) =
            collect_small_inside(term_dict, &self.lower_bytes, &self.upper_bytes)?;
        if !overflowed {
            if inside.is_empty() {
                return Ok(SegmentPlan::Empty);
            }
            return Ok(SegmentPlan::SmallInside(inside));
        }

        // Broad inside range (> MAX_SMALL_TERMS). Look up `_exists` as a sound negative
        // fast-reject: every indexed value records `_exists` (both legacy and current).
        let exists_info = match &self.exists_term {
            Some(term) => reader.inverted_index(term.field())?.get_term_info(term)?,
            None => None,
        };
        if self.exists_term.is_some() && exists_info.is_none() {
            return Ok(SegmentPlan::Empty);
        }

        Ok(SegmentPlan::Broad {
            exists: exists_info,
        })
    }

    fn materialize_scorer(
        &self,
        reader: &SegmentReader,
        boost: Score,
    ) -> tantivy::Result<Box<dyn Scorer>> {
        materialize_range_scorer(reader, self.field, &self.bounds, boost)
    }

    fn source_checker(&self) -> SourceRangeChecker {
        SourceRangeChecker {
            source_field: self.source_field,
            source_path: Arc::clone(&self.source_path),
            bounds: self.bounds.clone(),
        }
    }
}

impl Weight for LazyInvertedRangeWeight {
    fn scorer(&self, reader: &SegmentReader, boost: Score) -> tantivy::Result<Box<dyn Scorer>> {
        match self.plan_segment(reader)? {
            SegmentPlan::Empty => Ok(Box::new(EmptyScorer)),
            SegmentPlan::SmallInside(infos) => {
                let inv = reader.inverted_index(self.field)?;
                if infos.len() == 1 {
                    let postings =
                        inv.read_postings_from_terminfo(&infos[0], IndexRecordOption::Basic)?;
                    return Ok(Box::new(ConstScorer::new(postings, boost)));
                }
                let postings = infos
                    .iter()
                    .map(|ti| inv.read_postings_from_terminfo(ti, IndexRecordOption::Basic))
                    .collect::<std::io::Result<Vec<_>>>()?;
                Ok(Box::new(ConstScorer::new(
                    SmallPostingsUnionDocSet::new(postings, reader.num_docs()),
                    boost,
                )))
            }
            SegmentPlan::Broad { .. } => self.materialize_scorer(reader, boost),
        }
    }

    fn scorer_danger(
        &self,
        reader: &SegmentReader,
        target: DocId,
        boost: Score,
    ) -> tantivy::Result<(SeekDangerResult, Box<dyn Scorer>)> {
        if target >= reader.max_doc() {
            return Ok((
                SeekDangerResult::SeekLowerBound(TERMINATED),
                Box::new(EmptyScorer),
            ));
        }
        match self.plan_segment(reader)? {
            SegmentPlan::Empty => Ok((
                SeekDangerResult::SeekLowerBound(TERMINATED),
                Box::new(EmptyScorer),
            )),
            SegmentPlan::SmallInside(infos) => {
                let inv = reader.inverted_index(self.field)?;
                if infos.len() == 1 {
                    let mut postings =
                        inv.read_postings_from_terminfo(&infos[0], IndexRecordOption::Basic)?;
                    let res = postings.seek_danger(target);
                    return Ok((res, Box::new(ConstScorer::new(postings, boost))));
                }
                let postings = infos
                    .iter()
                    .map(|ti| inv.read_postings_from_terminfo(ti, IndexRecordOption::Basic))
                    .collect::<std::io::Result<Vec<_>>>()?;
                let mut union =
                    SmallPostingsUnionDocSet::new_at_target(postings, target, reader.num_docs());
                let res = union.seek_danger(target);
                Ok((res, Box::new(ConstScorer::new(union, boost))))
            }
            SegmentPlan::Broad { exists } => {
                let exists_postings = match (&self.exists_term, exists) {
                    (Some(term), Some(info)) => Some(
                        reader
                            .inverted_index(term.field())?
                            .read_postings_from_terminfo(&info, IndexRecordOption::Basic)?,
                    ),
                    _ => None,
                };
                let store = reader.get_store_reader(CANDIDATE_STORE_CACHE_BLOCKS)?;
                let mut docset = CandidateInvertedRangeDocSet {
                    reader: reader.clone(),
                    field: self.field,
                    exists: exists_postings,
                    store,
                    checker: self.source_checker(),
                    store_checks: 0,
                    materialized: None,
                    current_doc: TERMINATED,
                    runtime_error: Arc::clone(&self.runtime_error),
                    failed: false,
                };
                let res = docset.seek_danger(target);
                Ok((res, Box::new(ConstScorer::new(docset, boost))))
            }
        }
    }

    fn explain(&self, reader: &SegmentReader, doc: DocId) -> tantivy::Result<Explanation> {
        let (res, mut scorer) = self.scorer_danger(reader, doc, 1.0)?;
        if let Some(RuntimeQueryError::Internal(msg) | RuntimeQueryError::Invalid(msg)) =
            self.runtime_error.get()
        {
            return Err(TantivyError::InternalError(msg.clone()));
        }
        if res != SeekDangerResult::Found {
            return Err(TantivyError::InvalidArgument(format!(
                "Document #({doc}) does not match"
            )));
        }
        Ok(Explanation::new("RangeQuery", scorer.score()))
    }
}

/// Collects up to `MAX_SMALL_TERMS` terms inside `[lower, upper]`.
/// Returns `(terms, overflowed)` where `overflowed == true` means `> MAX_SMALL_TERMS` terms exist.
fn collect_small_inside(
    term_dict: &TermDictionary,
    lower: &Bound<Vec<u8>>,
    upper: &Bound<Vec<u8>>,
) -> std::io::Result<(Vec<TermInfo>, bool)> {
    let mut builder = term_dict.range().without_keys();
    builder = match lower {
        Bound::Included(b) => builder.ge(b),
        Bound::Excluded(b) => builder.gt(b),
        Bound::Unbounded => builder,
    };
    builder = match upper {
        Bound::Included(b) => builder.le(b),
        Bound::Excluded(b) => builder.lt(b),
        Bound::Unbounded => builder,
    };
    let mut stream = builder.into_stream()?;
    let mut inside = Vec::new();
    while stream.advance() {
        if inside.len() >= MAX_SMALL_TERMS {
            return Ok((Vec::new(), true));
        }
        inside.push(stream.value().clone());
    }
    Ok((inside, false))
}

fn materialize_range_scorer(
    reader: &SegmentReader,
    field: Field,
    bounds: &InvertedRangeBounds,
    boost: Score,
) -> tantivy::Result<Box<dyn Scorer>> {
    let (lo, hi) = bounds.to_terms(field);
    let query = InvertedIndexRangeQuery::new(lo, hi);
    let weight = query.weight(EnableScoring::disabled_from_schema(reader.schema()))?;
    weight.scorer(reader, boost)
}

#[derive(Clone)]
struct SourceRangeChecker {
    source_field: Field,
    source_path: Arc<str>,
    bounds: InvertedRangeBounds,
}

impl SourceRangeChecker {
    fn doc_matches(
        &self,
        store: &StoreReader,
        doc_id: DocId,
    ) -> std::result::Result<Option<bool>, String> {
        let doc: TantivyDocument = store
            .get(doc_id)
            .map_err(|err| format!("failed to read stored document {doc_id}: {err}"))?;
        let raw = doc
            .get_first(self.source_field)
            .and_then(|v| v.as_str())
            .ok_or_else(|| format!("missing stored source for document {doc_id}"))?;
        let mut matched = Some(false);
        visit_source_path(raw, &self.source_path, &mut |leaf| {
            if matched != Some(true) {
                // Any definite match suffices even if another value was relative.
                match self.bounds.matches_leaf(leaf) {
                    Some(false) => (),
                    other => matched = other,
                }
            }
        })
        .map_err(|err| format!("invalid stored source JSON for document {doc_id}: {err}"))?;
        Ok(matched)
    }
}

/// Lightweight seekable union of `2..=32` `SegmentPostings`.
struct SmallPostingsUnionDocSet {
    postings: Vec<SegmentPostings>,
    doc: DocId,
    num_docs: u32,
}

impl SmallPostingsUnionDocSet {
    fn new(postings: Vec<SegmentPostings>, num_docs: u32) -> Self {
        let doc = postings.iter().map(DocSet::doc).min().unwrap_or(TERMINATED);
        Self {
            postings,
            doc,
            num_docs,
        }
    }

    fn new_at_target(mut postings: Vec<SegmentPostings>, target: DocId, num_docs: u32) -> Self {
        let mut min_doc = TERMINATED;
        for p in &mut postings {
            let d = if p.doc() < target {
                p.seek(target)
            } else {
                p.doc()
            };
            if d < min_doc {
                min_doc = d;
            }
        }
        Self {
            postings,
            doc: min_doc,
            num_docs,
        }
    }
}

impl DocSet for SmallPostingsUnionDocSet {
    #[inline]
    fn advance(&mut self) -> DocId {
        let cur = self.doc;
        if cur == TERMINATED {
            return TERMINATED;
        }
        let mut next = TERMINATED;
        for p in &mut self.postings {
            let d = if p.doc() == cur { p.advance() } else { p.doc() };
            if d < next {
                next = d;
            }
        }
        self.doc = next;
        next
    }

    #[inline]
    fn seek(&mut self, target: DocId) -> DocId {
        if self.doc >= target {
            return self.doc;
        }
        let mut next = TERMINATED;
        for p in &mut self.postings {
            let d = if p.doc() < target {
                p.seek(target)
            } else {
                p.doc()
            };
            if d < next {
                next = d;
            }
        }
        self.doc = next;
        next
    }

    #[inline]
    fn seek_danger(&mut self, target: DocId) -> SeekDangerResult {
        if target >= TERMINATED {
            return SeekDangerResult::SeekLowerBound(TERMINATED);
        }
        let doc = if self.doc < target {
            self.seek(target)
        } else {
            self.doc
        };
        if doc == target {
            SeekDangerResult::Found
        } else {
            SeekDangerResult::SeekLowerBound(doc)
        }
    }

    #[inline]
    fn doc(&self) -> DocId {
        self.doc
    }

    fn size_hint(&self) -> u32 {
        self.postings
            .iter()
            .map(DocSet::size_hint)
            .fold(0u32, |a, b| a.saturating_add(b))
            .min(self.num_docs)
    }

    fn cost(&self) -> u64 {
        self.postings.iter().map(DocSet::cost).sum()
    }
}

/// Candidate-driven range filter for broad ranges (`> 32` terms) on fields
/// without doc values. Evaluates surviving conjunction candidates lazily via
/// stored `_source` up to `CANDIDATE_STORE_CROSSOVER`, then materializes the
/// inverted-index `BitSet` if candidate volume is high.
struct CandidateInvertedRangeDocSet {
    reader: SegmentReader,
    field: Field,
    exists: Option<SegmentPostings>,
    store: StoreReader,
    checker: SourceRangeChecker,
    store_checks: usize,
    materialized: Option<Box<dyn Scorer>>,
    current_doc: DocId,
    runtime_error: Arc<OnceLock<RuntimeQueryError>>,
    failed: bool,
}

impl CandidateInvertedRangeDocSet {
    fn fail(&mut self, msg: String) {
        let _ = self.runtime_error.set(RuntimeQueryError::Internal(msg));
        self.failed = true;
        self.current_doc = TERMINATED;
    }

    fn materialize(&mut self) -> Option<&mut dyn Scorer> {
        if self.failed {
            return None;
        }
        if self.materialized.is_none() {
            match materialize_range_scorer(&self.reader, self.field, &self.checker.bounds, 1.0) {
                Ok(mut ds) => {
                    if self.current_doc != TERMINATED
                        && self.current_doc > 0
                        && ds.doc() < self.current_doc
                    {
                        ds.seek(self.current_doc);
                    }
                    self.materialized = Some(ds);
                }
                Err(err) => {
                    self.fail(format!("failed to materialize inverted range query: {err}"));
                    return None;
                }
            }
        }
        self.materialized.as_deref_mut()
    }
}

impl DocSet for CandidateInvertedRangeDocSet {
    fn advance(&mut self) -> DocId {
        if self.failed {
            return TERMINATED;
        }
        if let Some(ref mut bs) = self.materialized {
            self.current_doc = bs.advance();
            return self.current_doc;
        }
        let next_target = if self.current_doc == TERMINATED {
            0
        } else {
            self.current_doc + 1
        };
        let Some(bs) = self.materialize() else {
            return TERMINATED;
        };
        self.current_doc = if bs.doc() < next_target {
            bs.seek(next_target)
        } else {
            bs.doc()
        };
        self.current_doc
    }

    fn seek(&mut self, target: DocId) -> DocId {
        if self.failed {
            return TERMINATED;
        }
        if self.current_doc >= target && self.current_doc != TERMINATED {
            return self.current_doc;
        }
        let Some(bs) = self.materialize() else {
            return TERMINATED;
        };
        self.current_doc = if bs.doc() < target {
            bs.seek(target)
        } else {
            bs.doc()
        };
        self.current_doc
    }

    #[inline]
    fn seek_danger(&mut self, target: DocId) -> SeekDangerResult {
        if self.failed || target >= self.reader.max_doc() {
            return SeekDangerResult::SeekLowerBound(TERMINATED);
        }
        if let Some(ref mut bs) = self.materialized {
            let res = bs.seek_danger(target);
            if res == SeekDangerResult::Found {
                self.current_doc = target;
            }
            return res;
        }
        // Sound negative fast-reject via `_exists`: every indexed value records `_exists`.
        if let Some(ref mut exists) = self.exists {
            let ed = if exists.doc() < target {
                exists.seek(target)
            } else {
                exists.doc()
            };
            if ed != target {
                return SeekDangerResult::SeekLowerBound(ed);
            }
        }
        if self.store_checks < CANDIDATE_STORE_CROSSOVER {
            self.store_checks += 1;
            match self.checker.doc_matches(&self.store, target) {
                Ok(Some(true)) => {
                    self.current_doc = target;
                    return SeekDangerResult::Found;
                }
                Ok(Some(false)) => return SeekDangerResult::SeekLowerBound(target + 1),
                Ok(None) => {} // Only the postings know the original value of `now`.
                Err(msg) => {
                    self.fail(msg);
                    return SeekDangerResult::SeekLowerBound(TERMINATED);
                }
            }
        }
        let Some(bs) = self.materialize() else {
            return SeekDangerResult::SeekLowerBound(TERMINATED);
        };
        let res = bs.seek_danger(target);
        if res == SeekDangerResult::Found {
            self.current_doc = target;
        }
        res
    }

    #[inline]
    fn doc(&self) -> DocId {
        self.current_doc
    }

    fn size_hint(&self) -> u32 {
        self.reader.num_docs() / 4
    }

    fn cost(&self) -> u64 {
        // High cost ensures selective inverted-index terms drive intersections while this
        // scorer evaluates only surviving candidates via `seek_danger`.
        (self.reader.num_docs() as u64).saturating_mul(8).max(1)
    }
}

#[cfg(test)]
mod tests;
