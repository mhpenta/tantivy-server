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
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    use serde_json::json;
    use tantivy::collector::{Count, TopDocs};
    use tantivy::query::{BooleanQuery, ConstScoreQuery, Occur, RangeQuery, TermQuery};
    use tantivy::Index;

    use crate::engine::query::compile_es_query;
    use crate::engine::schema::CompiledSchema;
    use crate::error::AppError;

    #[test]
    fn broad_float_ranges_preserve_a_value_at_the_inclusive_bound() {
        let mapping = json!({"properties":{
            "price":{"type":"double","doc_values":false}, "tag":{"type":"keyword"}
        }});
        let schema = CompiledSchema::from_es_definition(None, Some(&mapping)).unwrap();
        let index = Index::create_in_ram(schema.tantivy_schema.clone());
        let mut writer = index.writer_with_num_threads(1, 20_000_000).unwrap();
        for i in 1..=64 {
            writer
                .add_document(
                    schema
                        .build_document(&i.to_string(), &json!({"price":i}))
                        .unwrap(),
                )
                .unwrap();
        }
        // Without float_roundtrip, serializing this parsed value and reading
        // it from stored JSON loses one ULP, moving it below its own bound.
        let price: serde_json::Value = serde_json::from_str("1200000000000000412e-19").unwrap();
        writer
            .add_document(
                schema
                    .build_document("exact", &json!({"price":price, "tag":"target"}))
                    .unwrap(),
            )
            .unwrap();
        writer.commit().unwrap();
        let searcher = index.reader().unwrap().searcher();
        let range = json!({"range":{"price":{"gte":price}}});
        let standalone = compile_es_query(&range, &schema, &index).unwrap();
        assert!(collect_ids(&searcher, &schema, &*standalone.query).contains("exact"));
        let filtered = compile_es_query(
            &json!({"bool":{"filter":[{"term":{"tag":"target"}},range]}}),
            &schema,
            &index,
        )
        .unwrap();
        assert_eq!(
            collect_ids(&searcher, &schema, &*filtered.query),
            BTreeSet::from(["exact".into()])
        );
        filtered.check_runtime_error().unwrap();
    }

    #[test]
    fn broad_date_ranges_use_index_time_for_stored_now() {
        let mapping = json!({"properties":{
            "day":{"type":"date","doc_values":false}, "tag":{"type":"keyword"}
        }});
        let schema = CompiledSchema::from_es_definition(None, Some(&mapping)).unwrap();
        let index = Index::create_in_ram(schema.tantivy_schema.clone());
        let mut writer = index.writer_with_num_threads(1, 20_000_000).unwrap();
        for i in 0..64 {
            writer
                .add_document(
                    schema
                        .build_document(&i.to_string(), &json!({"day":i * 1000}))
                        .unwrap(),
                )
                .unwrap();
        }
        // Simulate two past indexing times without sleeping or relying on the wall clock.
        for (id, seconds) in [("early", 70), ("late", 90)] {
            let mut doc = TantivyDocument::new();
            doc.add_text(schema.id_field, id);
            doc.add_text(schema.source_field, r#"{"day":[" NoW "],"tag":"target"}"#);
            doc.add_text(schema.exists_field, "day");
            doc.add_text(schema.field_handle("tag").unwrap(), "target");
            doc.add_date(
                schema.field_handle("day").unwrap(),
                DateTime::from_timestamp_secs(seconds),
            );
            writer.add_document(doc).unwrap();
        }
        writer.commit().unwrap();
        let searcher = index.reader().unwrap().searcher();
        assert_eq!(searcher.segment_readers().len(), 1);
        let range = json!({"range":{"day":{"lte":80_000,"_name":"by_cutoff"}}});
        let standalone =
            crate::engine::query::compile_query(&range, &schema, &index, None, true, 0).unwrap();
        let ids = collect_ids(&searcher, &schema, &*standalone.query);
        assert_eq!(ids.len(), 65);
        assert!(ids.contains("early") && !ids.contains("late"));
        let filtered = compile_es_query(
            &json!({"bool":{"filter":[{"term":{"tag":"target"}},range]}}),
            &schema,
            &index,
        )
        .unwrap();
        assert_eq!(
            collect_ids(&searcher, &schema, &*filtered.query),
            BTreeSet::from(["early".into()])
        );
        filtered.check_runtime_error().unwrap();
        let early = tantivy::DocAddress::new(0, 64);
        let late = tantivy::DocAddress::new(0, 65);
        let names = standalone
            .matched_queries(&searcher, [late, early, early].into_iter())
            .unwrap();
        assert!(names[0].is_empty());
        assert_eq!(names[1], [Arc::<str>::from("by_cutoff")]);
        assert_eq!(names[2], names[1]);
    }

    fn collect_ids(
        searcher: &tantivy::Searcher,
        schema: &CompiledSchema,
        q: &dyn Query,
    ) -> BTreeSet<String> {
        let hits = searcher
            .search(q, &TopDocs::with_limit(10_000).order_by_score())
            .unwrap();
        hits.into_iter()
            .map(|(_, addr)| {
                let doc: TantivyDocument = searcher.doc(addr).unwrap();
                doc.get_first(schema.id_field)
                    .unwrap()
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect()
    }

    #[test]
    fn matches_native_range_complete_id_sets_across_strategies_and_types() {
        let mapping = json!({"properties": {
            "cik": {"type": "long"},
            "fid": {"type": "long", "doc_values": false},
            "score": {"type": "double", "doc_values": false},
            "day": {"type": "date", "doc_values": false},
            "tag": {"type": "keyword"}
        }});
        let schema = CompiledSchema::from_es_definition(None, Some(&mapping)).unwrap();
        let index = Index::create_in_ram(schema.tantivy_schema.clone());
        let mut writer = index.writer_with_num_threads(1, 20_000_000).unwrap();

        for i in 0..300i64 {
            let source = if i == 250 {
                json!({"cik": 7, "fid": [0, 150], "score": [-1.0, 2.5], "day": "2024-06-15T12:00:00.500Z", "tag": "hit"})
            } else if i % 10 == 0 {
                json!({"cik": i % 10, "score": (i as f64) * 0.5 - 50.0, "day": "2024-01-01T00:00:00Z", "tag": "miss"})
            } else if i % 5 == 0 {
                json!({"cik": i % 10, "fid": 0, "score": 0.0, "day": "2024-03-01T00:00:00Z", "tag": "hit"})
            } else {
                json!({"cik": i % 10, "fid": i * 10, "score": (i as f64) * 0.5 - 50.0, "day": format!("2024-06-{:02}T00:00:00Z", 1 + (i % 28)), "tag": "hit"})
            };
            writer
                .add_document(schema.build_document(&format!("d{i}"), &source).unwrap())
                .unwrap();
        }
        writer.commit().unwrap();
        let searcher = index.reader().unwrap().searcher();
        let fid_field = schema.field_handle("fid").unwrap();
        let cik_field = schema.field_handle("cik").unwrap();
        let exists_fid = Term::from_field_text(schema.exists_field, "fid");

        let i64_cases: Vec<(Bound<i64>, Bound<i64>)> = vec![
            (Bound::Excluded(0), Bound::Unbounded),
            (Bound::Included(0), Bound::Unbounded),
            (Bound::Included(500), Bound::Included(2000)),
            (Bound::Excluded(500), Bound::Excluded(2000)),
            (Bound::Included(150), Bound::Included(150)),
            (Bound::Included(10), Bound::Included(120)),
            (Bound::Included(999_999), Bound::Unbounded),
            (Bound::Unbounded, Bound::Included(0)),
        ];

        for (lo, hi) in i64_cases {
            let err_slot = Arc::new(OnceLock::new());
            let native = RangeQuery::new(
                lo.map(|v| Term::from_field_i64(fid_field, v)),
                hi.map(|v| Term::from_field_i64(fid_field, v)),
            );
            let lazy = LazyInvertedRangeQuery::new(
                fid_field,
                schema.source_field,
                "fid",
                Some(exists_fid.clone()),
                InvertedRangeBounds::I64 {
                    lower: lo,
                    upper: hi,
                },
                Arc::clone(&err_slot),
            );
            assert_eq!(
                collect_ids(&searcher, &schema, &lazy),
                collect_ids(&searcher, &schema, &native),
                "standalone ID mismatch for {lo:?}..{hi:?}"
            );
            assert!(err_slot.get().is_none());

            for cik in [0i64, 5, 7] {
                let cik_q: Box<dyn Query> = Box::new(ConstScoreQuery::new(
                    Box::new(TermQuery::new(
                        Term::from_field_i64(cik_field, cik),
                        IndexRecordOption::Basic,
                    )),
                    0.0,
                ));
                let native_bool = BooleanQuery::new(vec![
                    (Occur::Must, cik_q.box_clone()),
                    (Occur::Must, Box::new(native.clone())),
                ]);
                let lazy_bool = BooleanQuery::new(vec![
                    (Occur::Must, cik_q),
                    (Occur::Must, Box::new(lazy.clone())),
                ]);
                assert_eq!(
                    collect_ids(&searcher, &schema, &lazy_bool),
                    collect_ids(&searcher, &schema, &native_bool),
                    "conjunction ID mismatch for cik={cik}, {lo:?}..{hi:?}"
                );
                assert!(err_slot.get().is_none());
            }
        }

        // Verify f64 and DateTime (including sub-second indexed truncation) ID parity.
        let score_field = schema.field_handle("score").unwrap();
        let exists_score = Term::from_field_text(schema.exists_field, "score");
        let native_f64 = RangeQuery::new(
            Bound::Included(Term::from_field_f64(score_field, -10.0)),
            Bound::Excluded(Term::from_field_f64(score_field, 25.0)),
        );
        let err_f64 = Arc::new(OnceLock::new());
        let lazy_f64 = LazyInvertedRangeQuery::new(
            score_field,
            schema.source_field,
            "score",
            Some(exists_score),
            InvertedRangeBounds::F64 {
                lower: Bound::Included(-10.0),
                upper: Bound::Excluded(25.0),
            },
            Arc::clone(&err_f64),
        );
        let cik7: Box<dyn Query> = Box::new(ConstScoreQuery::new(
            Box::new(TermQuery::new(
                Term::from_field_i64(cik_field, 7),
                IndexRecordOption::Basic,
            )),
            0.0,
        ));
        assert_eq!(
            collect_ids(
                &searcher,
                &schema,
                &BooleanQuery::new(vec![
                    (Occur::Must, cik7.box_clone()),
                    (Occur::Must, Box::new(lazy_f64)),
                ])
            ),
            collect_ids(
                &searcher,
                &schema,
                &BooleanQuery::new(vec![
                    (Occur::Must, cik7.box_clone()),
                    (Occur::Must, Box::new(native_f64)),
                ])
            ),
        );
        assert!(err_f64.get().is_none());

        let day_field = schema.field_handle("day").unwrap();
        let exists_day = Term::from_field_text(schema.exists_field, "day");
        let lo_dt = DateTime::from_timestamp_millis(1_718_452_800_000);
        let hi_dt = DateTime::from_timestamp_millis(1_718_452_800_250);
        let native_dt = RangeQuery::new(
            Bound::Included(Term::from_field_date(day_field, lo_dt)),
            Bound::Included(Term::from_field_date(day_field, hi_dt)),
        );
        let err_dt = Arc::new(OnceLock::new());
        let lazy_dt = LazyInvertedRangeQuery::new(
            day_field,
            schema.source_field,
            "day",
            Some(exists_day),
            InvertedRangeBounds::Date {
                lower: Bound::Included(lo_dt),
                upper: Bound::Included(hi_dt),
            },
            Arc::clone(&err_dt),
        );
        assert_eq!(
            collect_ids(
                &searcher,
                &schema,
                &BooleanQuery::new(vec![
                    (Occur::Must, cik7.box_clone()),
                    (Occur::Must, Box::new(lazy_dt)),
                ])
            ),
            collect_ids(
                &searcher,
                &schema,
                &BooleanQuery::new(vec![
                    (Occur::Must, cik7),
                    (Occur::Must, Box::new(native_dt)),
                ])
            ),
        );
        assert!(err_dt.get().is_none());
    }

    /// Regression for Concern 1: legacy `[null]` doc with a stale `_exists:fid` marker
    /// plus a multi-valued `[0, 7]` doc causes `total_tokens == exists_df` even though
    /// the segment is neither single-valued nor clean of stale markers. Complete matching
    /// ID sets (not just counts) must match native `RangeQuery` exactly.
    #[test]
    fn legacy_null_exists_marker_and_multivalued_doc_never_swap_ids() {
        let mapping = json!({"properties": {
            "cik": {"type": "long"},
            "fid": {"type": "long", "doc_values": false},
        }});
        let schema = CompiledSchema::from_es_definition(None, Some(&mapping)).unwrap();
        let index = Index::create_in_ram(schema.tantivy_schema.clone());
        let mut writer = index.writer_with_num_threads(1, 20_000_000).unwrap();

        // 120 positive fid documents (1 token each, 1 _exists each).
        for i in 1..=120i64 {
            let source = json!({"cik": 42, "fid": i});
            writer
                .add_document(schema.build_document(&format!("pos-{i}"), &source).unwrap())
                .unwrap();
        }
        // 1 legacy `[null]` document that has a stale `_exists:fid` marker and 0 fid tokens.
        let mut legacy_doc = schema
            .build_document("legacy-null", &json!({"cik": 42, "fid": [null]}))
            .unwrap();
        legacy_doc.add_text(schema.exists_field, "fid");
        writer.add_document(legacy_doc).unwrap();

        // 1 multi-valued `[0, 7]` document (2 fid tokens, 1 _exists) -> total_tokens == exists_df == 122!
        writer
            .add_document(
                schema
                    .build_document("multi-0-7", &json!({"cik": 42, "fid": [0, 7]}))
                    .unwrap(),
            )
            .unwrap();
        writer.commit().unwrap();

        let searcher = index.reader().unwrap().searcher();
        let fid_field = schema.field_handle("fid").unwrap();
        let seg = searcher.segment_reader(0);
        // Confirm the exact counterexample condition: total_num_tokens == exists_df == 122.
        assert_eq!(
            seg.inverted_index(fid_field).unwrap().total_num_tokens(),
            122
        );
        assert_eq!(
            seg.inverted_index(schema.exists_field)
                .unwrap()
                .doc_freq(&Term::from_field_text(schema.exists_field, "fid"))
                .unwrap(),
            122
        );

        let native = RangeQuery::new(
            Bound::Excluded(Term::from_field_i64(fid_field, 0)),
            Bound::Unbounded,
        );
        let expected = collect_ids(&searcher, &schema, &native);
        assert_eq!(expected.len(), 121);
        assert!(expected.contains("multi-0-7"));
        assert!(!expected.contains("legacy-null"));

        // Standalone range query
        let standalone =
            compile_es_query(&json!({"range": {"fid": {"gt": 0}}}), &schema, &index).unwrap();
        let actual_standalone = collect_ids(&searcher, &schema, &*standalone.query);
        standalone.check_runtime_error().unwrap();
        assert_eq!(actual_standalone, expected);

        // Conjunction with selective filter (exercises scorer_danger + seek_danger)
        let conjunction = compile_es_query(
            &json!({"bool": {"filter": [{"term": {"cik": 42}}, {"range": {"fid": {"gt": 0}}}]}}),
            &schema,
            &index,
        )
        .unwrap();
        let actual_conj = collect_ids(&searcher, &schema, &*conjunction.query);
        conjunction.check_runtime_error().unwrap();
        assert_eq!(actual_conj, expected);
    }

    /// Regression for Concern 2: literal dotted keys like `"attr.fid": 61` must match
    /// identically both standalone and inside a selective conjunction.
    #[test]
    fn literal_dotted_keys_match_identically_standalone_and_in_conjunction() {
        let mapping = json!({"properties": {
            "cik": {"type": "long"},
            "attr": {
                "properties": {
                    "fid": {"type": "long", "doc_values": false}
                }
            }
        }});
        let schema = CompiledSchema::from_es_definition(None, Some(&mapping)).unwrap();
        let index = Index::create_in_ram(schema.tantivy_schema.clone());
        let mut writer = index.writer_with_num_threads(1, 20_000_000).unwrap();

        // Populate > 32 distinct values so the broad candidate-driven path activates.
        for i in 1..=80i64 {
            let source = if i == 61 {
                json!({"cik": 99, "attr.fid": 61})
            } else if i == 62 {
                json!({"cik": 99, "attr": {"fid": 62}})
            } else if i == 63 {
                json!({"cik": 99, "attr.fid": [0, 63]})
            } else {
                json!({"cik": i % 5, "attr": {"fid": i}})
            };
            writer
                .add_document(schema.build_document(&format!("doc-{i}"), &source).unwrap())
                .unwrap();
        }
        writer.commit().unwrap();
        let searcher = index.reader().unwrap().searcher();

        let standalone = compile_es_query(
            &json!({"range": {"attr.fid": {"gte": 10}}}),
            &schema,
            &index,
        )
        .unwrap();
        let standalone_ids = collect_ids(&searcher, &schema, &*standalone.query);
        standalone.check_runtime_error().unwrap();
        assert!(standalone_ids.contains("doc-61"));
        assert!(standalone_ids.contains("doc-62"));
        assert!(standalone_ids.contains("doc-63"));

        let conj = compile_es_query(
            &json!({"bool": {"filter": [
                {"term": {"cik": 99}},
                {"range": {"attr.fid": {"gte": 10}}}
            ]}}),
            &schema,
            &index,
        )
        .unwrap();
        let conj_ids = collect_ids(&searcher, &schema, &*conj.query);
        conj.check_runtime_error().unwrap();
        assert_eq!(
            conj_ids,
            BTreeSet::from(["doc-61".into(), "doc-62".into(), "doc-63".into()])
        );
    }

    /// Regression for Concern 3: missing or malformed stored `_source` during
    /// candidate-driven range evaluation must surface an internal error via
    /// `check_runtime_error` instead of silently returning empty or partial hits.
    #[test]
    fn corrupt_or_missing_stored_source_surfaces_runtime_error() {
        let mapping = json!({"properties": {
            "cik": {"type": "long"},
            "fid": {"type": "long", "doc_values": false},
        }});
        let schema = CompiledSchema::from_es_definition(None, Some(&mapping)).unwrap();
        let index = Index::create_in_ram(schema.tantivy_schema.clone());
        let mut writer = index.writer_with_num_threads(1, 20_000_000).unwrap();

        // Populate > 32 distinct fid terms so the broad candidate-driven path runs.
        for i in 1..=60i64 {
            writer
                .add_document(
                    schema
                        .build_document(&format!("ok-{i}"), &json!({"cik": 1, "fid": i}))
                        .unwrap(),
                )
                .unwrap();
        }
        // Document with malformed stored `_source` JSON.
        let mut bad_json = TantivyDocument::new();
        bad_json.add_text(schema.id_field, "bad-json");
        bad_json.add_text(schema.source_field, "{not valid json");
        bad_json.add_i64(schema.field_handle("cik").unwrap(), 2);
        bad_json.add_i64(schema.field_handle("fid").unwrap(), 500);
        bad_json.add_text(schema.exists_field, "fid");
        writer.add_document(bad_json).unwrap();

        // Document missing stored `_source` entirely.
        let mut missing_src = TantivyDocument::new();
        missing_src.add_text(schema.id_field, "missing-src");
        missing_src.add_i64(schema.field_handle("cik").unwrap(), 3);
        missing_src.add_i64(schema.field_handle("fid").unwrap(), 600);
        missing_src.add_text(schema.exists_field, "fid");
        writer.add_document(missing_src).unwrap();
        writer.commit().unwrap();

        let searcher = index.reader().unwrap().searcher();
        for (cik, expected_substr) in [
            (2i64, "invalid stored source JSON"),
            (3i64, "missing stored source"),
        ] {
            let compiled = compile_es_query(
                &json!({"bool": {"filter": [
                    {"term": {"cik": cik}},
                    {"range": {"fid": {"gt": 0}}}
                ]}}),
                &schema,
                &index,
            )
            .unwrap();
            let err = compiled
                .execute(|q| Ok(searcher.search(q, &Count)?))
                .expect_err("corrupt/missing stored source must fail instead of returning empty");
            match err {
                AppError::Internal(msg) => assert!(
                    msg.contains(expected_substr),
                    "unexpected error message: {msg}"
                ),
                other => panic!("expected AppError::Internal, got {other:?}"),
            }
        }
    }
}
