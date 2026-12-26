use std::fmt;
use std::ops::{Bound, RangeInclusive};
use std::sync::Arc;

use tantivy::columnar::{Cardinality, Column, MonotonicallyMappableToU64};
use tantivy::query::{
    AllScorer, ConstScorer, EmptyScorer, EnableScoring, Explanation, Query, Scorer, Weight,
};
use tantivy::{
    DateTime, DocId, DocSet, Score, SeekDangerResult, SegmentReader, TantivyError, TERMINATED,
};

use crate::fast_field_cache::FastFieldCache;

const DEFAULT_FETCH_HORIZON: u32 = 128;
const MAX_FETCH_HORIZON: u32 = 100_000;

/// Typed range bounds for a cached fast-field range query.
#[derive(Debug, Clone)]
pub(super) enum CachedRangeBounds {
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

/// Fast-field range `Query` that:
/// 1. Reuses opened `Column<T>` handles from [`FastFieldCache`] instead of re-deserializing
///    `BlockwiseLinear` block headers on every segment of every query.
/// 2. Implements [`Weight::scorer_danger`] lazily without scanning from `doc_id = 0` on scorer
///    construction, so intersections with selective `term` / `phrase` / `match` clauses only perform
///    O(1) point checks on candidate documents.
/// 3. Reports a high driver cost so inverted-index scorers drive intersections while the range
///    clause acts as an O(1) `seek_danger` filter.
#[derive(Clone)]
pub(super) struct CachedFastFieldRangeQuery {
    field_name: String,
    bounds: CachedRangeBounds,
    fast_field_cache: Arc<FastFieldCache>,
}

impl fmt::Debug for CachedFastFieldRangeQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CachedFastFieldRangeQuery")
            .field("field", &self.field_name)
            .field("bounds", &self.bounds)
            .finish()
    }
}

impl CachedFastFieldRangeQuery {
    pub(super) fn new(
        field_name: impl Into<String>,
        bounds: CachedRangeBounds,
        fast_field_cache: Arc<FastFieldCache>,
    ) -> Self {
        Self {
            field_name: field_name.into(),
            bounds,
            fast_field_cache,
        }
    }

    pub(super) fn field_name(&self) -> &str {
        &self.field_name
    }

    pub(super) fn bounds(&self) -> &CachedRangeBounds {
        &self.bounds
    }

    pub(super) fn fast_field_cache(&self) -> &Arc<FastFieldCache> {
        &self.fast_field_cache
    }
}

impl Query for CachedFastFieldRangeQuery {
    fn weight(&self, _enable_scoring: EnableScoring<'_>) -> tantivy::Result<Box<dyn Weight>> {
        Ok(Box::new(CachedFastFieldRangeWeight {
            field_name: self.field_name.clone(),
            bounds: self.bounds.clone(),
            fast_field_cache: Arc::clone(&self.fast_field_cache),
        }))
    }
}

struct CachedFastFieldRangeWeight {
    field_name: String,
    bounds: CachedRangeBounds,
    fast_field_cache: Arc<FastFieldCache>,
}

impl CachedFastFieldRangeWeight {
    fn is_unbounded(&self) -> bool {
        match &self.bounds {
            CachedRangeBounds::I64 { lower, upper } => {
                matches!(lower, Bound::Unbounded) && matches!(upper, Bound::Unbounded)
            }
            CachedRangeBounds::F64 { lower, upper } => {
                matches!(lower, Bound::Unbounded) && matches!(upper, Bound::Unbounded)
            }
            CachedRangeBounds::Date { lower, upper } => {
                matches!(lower, Bound::Unbounded) && matches!(upper, Bound::Unbounded)
            }
        }
    }
}

impl Weight for CachedFastFieldRangeWeight {
    fn scorer(&self, reader: &SegmentReader, boost: Score) -> tantivy::Result<Box<dyn Scorer>> {
        if self.is_unbounded() {
            return Ok(make_all_scorer(reader.max_doc(), boost));
        }
        match &self.bounds {
            CachedRangeBounds::I64 { lower, upper } => {
                let Some(col) = self.fast_field_cache.get_i64(reader, &self.field_name)? else {
                    return Ok(Box::new(EmptyScorer));
                };
                Ok(build_positioned_scorer(col, *lower, *upper, boost))
            }
            CachedRangeBounds::F64 { lower, upper } => {
                let Some(col) = self.fast_field_cache.get_f64(reader, &self.field_name)? else {
                    return Ok(Box::new(EmptyScorer));
                };
                Ok(build_positioned_scorer(col, *lower, *upper, boost))
            }
            CachedRangeBounds::Date { lower, upper } => {
                let Some(col) = self.fast_field_cache.get_date(reader, &self.field_name)? else {
                    return Ok(Box::new(EmptyScorer));
                };
                Ok(build_positioned_scorer(col, *lower, *upper, boost))
            }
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
        if self.is_unbounded() {
            return Ok(make_all_scorer_danger(reader.max_doc(), target, boost));
        }
        match &self.bounds {
            CachedRangeBounds::I64 { lower, upper } => {
                let Some(col) = self.fast_field_cache.get_i64(reader, &self.field_name)? else {
                    return Ok((
                        SeekDangerResult::SeekLowerBound(TERMINATED),
                        Box::new(EmptyScorer),
                    ));
                };
                Ok(build_danger_scorer(col, *lower, *upper, target, boost))
            }
            CachedRangeBounds::F64 { lower, upper } => {
                let Some(col) = self.fast_field_cache.get_f64(reader, &self.field_name)? else {
                    return Ok((
                        SeekDangerResult::SeekLowerBound(TERMINATED),
                        Box::new(EmptyScorer),
                    ));
                };
                Ok(build_danger_scorer(col, *lower, *upper, target, boost))
            }
            CachedRangeBounds::Date { lower, upper } => {
                let Some(col) = self.fast_field_cache.get_date(reader, &self.field_name)? else {
                    return Ok((
                        SeekDangerResult::SeekLowerBound(TERMINATED),
                        Box::new(EmptyScorer),
                    ));
                };
                Ok(build_danger_scorer(col, *lower, *upper, target, boost))
            }
        }
    }

    fn explain(&self, reader: &SegmentReader, doc: DocId) -> tantivy::Result<Explanation> {
        let (res, mut scorer) = self.scorer_danger(reader, doc, 1.0)?;
        if res != SeekDangerResult::Found {
            return Err(TantivyError::InvalidArgument(format!(
                "Document #({doc}) does not match"
            )));
        }
        Ok(Explanation::new("Const", scorer.score()))
    }
}

fn make_all_scorer(max_doc: u32, boost: Score) -> Box<dyn Scorer> {
    if boost != 1.0f32 {
        Box::new(ConstScorer::new(AllScorer::new(max_doc), boost))
    } else {
        Box::new(AllScorer::new(max_doc))
    }
}

fn make_all_scorer_danger(
    max_doc: u32,
    target: DocId,
    boost: Score,
) -> (SeekDangerResult, Box<dyn Scorer>) {
    if target >= max_doc {
        return (
            SeekDangerResult::SeekLowerBound(TERMINATED),
            Box::new(EmptyScorer),
        );
    }
    let mut all = AllScorer::new(max_doc);
    let res = all.seek_danger(target);
    let scorer: Box<dyn Scorer> = if boost != 1.0f32 {
        Box::new(ConstScorer::new(all, boost))
    } else {
        Box::new(all)
    };
    (res, scorer)
}

pub(super) fn bound_to_inclusive_range<T: MonotonicallyMappableToU64 + PartialOrd + Copy>(
    lower: Bound<T>,
    upper: Bound<T>,
    col_min: T,
    col_max: T,
) -> Option<RangeInclusive<T>> {
    let mut start = match lower {
        Bound::Included(v) => v,
        Bound::Excluded(v) => T::from_u64(v.to_u64().checked_add(1)?),
        Bound::Unbounded => col_min,
    };
    if start.to_u64() < col_min.to_u64() {
        start = col_min;
    }
    let mut end = match upper {
        Bound::Included(v) => v,
        Bound::Excluded(v) => T::from_u64(v.to_u64().checked_sub(1)?),
        Bound::Unbounded => col_max,
    };
    if end.to_u64() > col_max.to_u64() {
        end = col_max;
    }
    if start.to_u64() > end.to_u64() {
        return None;
    }
    Some(start..=end)
}

fn build_positioned_scorer<T>(
    column: Column<T>,
    lower: Bound<T>,
    upper: Bound<T>,
    boost: Score,
) -> Box<dyn Scorer>
where
    T: MonotonicallyMappableToU64 + PartialOrd + Copy + fmt::Debug + Send + Sync + 'static,
{
    if column.num_docs() == 0 {
        return Box::new(EmptyScorer);
    }
    let col_min = column.min_value();
    let col_max = column.max_value();
    let Some(value_range) = bound_to_inclusive_range(lower, upper, col_min, col_max) else {
        return Box::new(EmptyScorer);
    };
    if col_min.to_u64() >= value_range.start().to_u64()
        && col_max.to_u64() <= value_range.end().to_u64()
        && column.get_cardinality() == Cardinality::Full
    {
        return make_all_scorer(column.num_docs(), boost);
    }
    let docset = LazyRangeDocSet::new_positioned(value_range, column);
    Box::new(ConstScorer::new(docset, boost))
}

fn build_danger_scorer<T>(
    column: Column<T>,
    lower: Bound<T>,
    upper: Bound<T>,
    target: DocId,
    boost: Score,
) -> (SeekDangerResult, Box<dyn Scorer>)
where
    T: MonotonicallyMappableToU64 + PartialOrd + Copy + fmt::Debug + Send + Sync + 'static,
{
    let num_docs = column.num_docs();
    if num_docs == 0 || target >= num_docs {
        return (
            SeekDangerResult::SeekLowerBound(TERMINATED),
            Box::new(EmptyScorer),
        );
    }
    let col_min = column.min_value();
    let col_max = column.max_value();
    let Some(value_range) = bound_to_inclusive_range(lower, upper, col_min, col_max) else {
        return (
            SeekDangerResult::SeekLowerBound(TERMINATED),
            Box::new(EmptyScorer),
        );
    };
    if col_min.to_u64() >= value_range.start().to_u64()
        && col_max.to_u64() <= value_range.end().to_u64()
        && column.get_cardinality() == Cardinality::Full
    {
        return make_all_scorer_danger(num_docs, target, boost);
    }
    let mut docset = LazyRangeDocSet::new_unpositioned(value_range, column);
    let res = docset.seek_danger(target);
    (res, Box::new(ConstScorer::new(docset, boost)))
}

struct VecCursor {
    docs: Vec<u32>,
    current_pos: usize,
}

impl VecCursor {
    fn new() -> Self {
        Self {
            docs: Vec::new(),
            current_pos: 0,
        }
    }

    #[inline]
    fn current(&self) -> Option<u32> {
        self.docs.get(self.current_pos).copied()
    }

    #[inline]
    fn next(&mut self) -> Option<u32> {
        if self.current_pos < self.docs.len() {
            self.current_pos += 1;
        }
        self.current()
    }

    #[inline]
    fn get_cleared_data(&mut self) -> &mut Vec<u32> {
        self.docs.clear();
        self.current_pos = 0;
        &mut self.docs
    }

    #[inline]
    fn last_doc(&self) -> Option<u32> {
        self.docs.last().copied()
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.current().is_none()
    }
}

struct LazyRangeDocSet<T> {
    value_range: RangeInclusive<T>,
    start_u64: u64,
    end_u64: u64,
    is_full: bool,
    column: Column<T>,
    next_fetch_start: u32,
    fetch_horizon: u32,
    loaded_docs: VecCursor,
    danger_doc: Option<DocId>,
    last_seek_pos_opt: Option<u32>,
}

impl<T: MonotonicallyMappableToU64 + PartialOrd + Copy + fmt::Debug + Send + Sync + 'static>
    LazyRangeDocSet<T>
{
    fn new_unpositioned(value_range: RangeInclusive<T>, column: Column<T>) -> Self {
        let start_u64 = value_range.start().to_u64();
        let end_u64 = value_range.end().to_u64();
        let is_full = column.get_cardinality() == Cardinality::Full;
        Self {
            value_range,
            start_u64,
            end_u64,
            is_full,
            column,
            next_fetch_start: 0,
            fetch_horizon: DEFAULT_FETCH_HORIZON,
            loaded_docs: VecCursor::new(),
            danger_doc: None,
            last_seek_pos_opt: None,
        }
    }

    fn new_positioned(value_range: RangeInclusive<T>, column: Column<T>) -> Self {
        let mut ds = Self::new_unpositioned(value_range, column);
        ds.fetch_block();
        ds
    }

    #[inline]
    fn matches_doc(&self, doc: DocId) -> bool {
        if self.is_full {
            let u = self.column.values.get_val(doc).to_u64();
            u >= self.start_u64 && u <= self.end_u64
        } else {
            self.column.values_for_doc(doc).any(|v| {
                let u = v.to_u64();
                u >= self.start_u64 && u <= self.end_u64
            })
        }
    }

    #[inline]
    fn reset_fetch_range(&mut self) {
        self.fetch_horizon = DEFAULT_FETCH_HORIZON;
    }

    #[inline]
    fn is_last_seek_distance_large(&self, new_seek: DocId) -> bool {
        match self.last_seek_pos_opt {
            Some(last) => new_seek.saturating_sub(last) >= 128,
            None => true,
        }
    }

    fn fetch_block(&mut self) {
        let num_docs = self.column.num_docs();
        if self.next_fetch_start >= num_docs {
            return;
        }
        while self.loaded_docs.is_empty() {
            let finished = self.fetch_horizon(self.fetch_horizon);
            if finished {
                break;
            }
            self.fetch_horizon = (self.fetch_horizon.saturating_mul(2)).min(MAX_FETCH_HORIZON);
        }
    }

    fn fetch_horizon(&mut self, horizon: u32) -> bool {
        let num_docs = self.column.num_docs();
        let mut fetch_end = self.next_fetch_start.saturating_add(horizon);
        let finished = if fetch_end >= num_docs {
            fetch_end = num_docs;
            true
        } else {
            false
        };

        let last_doc = self.loaded_docs.last_doc();
        let doc_buffer = self.loaded_docs.get_cleared_data();
        self.column.get_docids_for_value_range(
            self.value_range.clone(),
            self.next_fetch_start..fetch_end,
            doc_buffer,
        );
        if let Some(last) = last_doc {
            while self.loaded_docs.current() == Some(last) {
                self.loaded_docs.next();
            }
        }
        self.next_fetch_start = fetch_end;
        finished
    }
}

impl<T: MonotonicallyMappableToU64 + PartialOrd + Copy + fmt::Debug + Send + Sync + 'static> DocSet
    for LazyRangeDocSet<T>
{
    #[inline]
    fn advance(&mut self) -> DocId {
        if self.danger_doc.take().is_some() {
            self.loaded_docs.get_cleared_data();
            self.fetch_block();
            return self.loaded_docs.current().unwrap_or(TERMINATED);
        }
        if let Some(doc_id) = self.loaded_docs.next() {
            return doc_id;
        }
        self.fetch_block();
        self.loaded_docs.current().unwrap_or(TERMINATED)
    }

    #[inline]
    fn doc(&self) -> DocId {
        if let Some(doc) = self.danger_doc {
            return doc;
        }
        self.loaded_docs.current().unwrap_or(TERMINATED)
    }

    fn seek(&mut self, target: DocId) -> DocId {
        let cur = self.doc();
        if cur >= target {
            return cur;
        }
        self.danger_doc = None;
        if target >= self.column.num_docs() {
            self.loaded_docs.get_cleared_data();
            self.next_fetch_start = TERMINATED;
            self.last_seek_pos_opt = Some(target);
            return TERMINATED;
        }
        if self.is_last_seek_distance_large(target) {
            self.reset_fetch_range();
        }
        if target >= self.next_fetch_start {
            self.loaded_docs.get_cleared_data();
            self.next_fetch_start = target;
            self.fetch_block();
        } else {
            let mut doc = cur;
            while doc < target {
                doc = self.advance();
            }
        }
        self.last_seek_pos_opt = Some(target);
        self.doc()
    }

    #[inline]
    fn seek_danger(&mut self, target: DocId) -> SeekDangerResult {
        if target >= self.column.num_docs() {
            self.danger_doc = None;
            return SeekDangerResult::SeekLowerBound(TERMINATED);
        }
        if self.is_last_seek_distance_large(target) {
            self.reset_fetch_range();
        }
        self.last_seek_pos_opt = Some(target);

        if self.matches_doc(target) {
            self.danger_doc = Some(target);
            self.next_fetch_start = target + 1;
            SeekDangerResult::Found
        } else {
            self.danger_doc = None;
            SeekDangerResult::SeekLowerBound(target + 1)
        }
    }

    fn size_hint(&self) -> u32 {
        self.column.num_docs() / 10
    }

    fn cost(&self) -> u64 {
        // Keep cost higher than typical inverted-index posting lists (including 2-3 term OR
        // unions) so postings drive intersections and this docset executes O(1) `seek_danger`
        // point lookups rather than scanning the fast-field column.
        (self.column.num_docs() as u64).saturating_mul(4).max(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tantivy::collector::Count;
    use tantivy::merge_policy::NoMergePolicy;
    use tantivy::query::{BooleanQuery, ConstScoreQuery, Occur, RangeQuery, TermQuery};
    use tantivy::schema::{
        DateOptions, DateTimePrecision, IndexRecordOption, NumericOptions, Schema, FAST, INDEXED,
    };
    use tantivy::{doc, Index, ReloadPolicy, Term};

    #[test]
    fn cached_range_matches_tantivy_range_and_reuses_cache() {
        let mut sb = Schema::builder();
        let company_id = sb.add_i64_field(
            "company_id",
            NumericOptions::default().set_indexed().set_fast(),
        );
        let dt = sb.add_date_field(
            "report_date",
            DateOptions::default()
                .set_precision(DateTimePrecision::Milliseconds)
                .set_indexed()
                .set_fast(),
        );
        let score = sb.add_f64_field("score", FAST | INDEXED);
        let schema = sb.build();

        let index = Index::create_in_ram(schema);
        let mut writer = index.writer_with_num_threads(1, 15_000_000).unwrap();
        writer.set_merge_policy(Box::new(NoMergePolicy));

        // 3 segments with piecewise-constant dates and company IDs (triggers BlockwiseLinear).
        let base_ms: i64 = 1_577_836_800_000; // 2020-01-01T00:00:00Z
        let day_ms: i64 = 86_400_000;
        for seg in 0..3i64 {
            for i in 0..1_200i64 {
                let d_company_id = 1000 + (i / 100) + seg * 5;
                let d_ms = base_ms + (seg * 400 + (i / 30) * 10) * day_ms;
                let d_score = (i % 50) as f64 * 0.5 - 10.0;
                writer
                    .add_document(doc!(
                        company_id => d_company_id,
                        dt => DateTime::from_timestamp_millis(d_ms),
                        score => d_score,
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
        assert_eq!(searcher.segment_readers().len(), 3);

        let cache = Arc::new(FastFieldCache::new());

        // Compare standalone date range (inclusive, exclusive, half-bounded, empty, all-match)
        let cases: Vec<(Bound<i64>, Bound<i64>)> = vec![
            (
                Bound::Included(base_ms + 200 * day_ms),
                Bound::Included(base_ms + 900 * day_ms),
            ),
            (
                Bound::Excluded(base_ms + 400 * day_ms),
                Bound::Excluded(base_ms + 800 * day_ms),
            ),
            (Bound::Included(base_ms + 500 * day_ms), Bound::Unbounded),
            (Bound::Unbounded, Bound::Included(base_ms + 100 * day_ms)),
            (
                Bound::Included(base_ms + 5000 * day_ms),
                Bound::Included(base_ms + 6000 * day_ms),
            ),
            (
                Bound::Included(base_ms - day_ms),
                Bound::Included(base_ms + 5000 * day_ms),
            ),
        ];

        for (lo, hi) in cases {
            let lo_dt = lo.map(DateTime::from_timestamp_millis);
            let hi_dt = hi.map(DateTime::from_timestamp_millis);
            let native = RangeQuery::new(
                lo_dt.map(|d| Term::from_field_date(dt, d)),
                hi_dt.map(|d| Term::from_field_date(dt, d)),
            );
            let cached = CachedFastFieldRangeQuery::new(
                "report_date",
                CachedRangeBounds::Date {
                    lower: lo_dt,
                    upper: hi_dt,
                },
                Arc::clone(&cache),
            );
            let expected = searcher.search(&native, &Count).unwrap();
            let actual = searcher.search(&cached, &Count).unwrap();
            assert_eq!(actual, expected, "mismatch for date bounds {lo:?}..{hi:?}");

            // Also verify intersection with a selective company term (exercises scorer_danger!).
            let company_query: Box<dyn Query> = Box::new(ConstScoreQuery::new(
                Box::new(TermQuery::new(
                    Term::from_field_i64(company_id, 1006),
                    IndexRecordOption::Basic,
                )),
                0.0,
            ));
            let native_bool = BooleanQuery::new(vec![
                (Occur::Must, company_query.box_clone()),
                (
                    Occur::Must,
                    Box::new(ConstScoreQuery::new(Box::new(native), 0.0)),
                ),
            ]);
            let cached_bool = BooleanQuery::new(vec![
                (Occur::Must, company_query),
                (
                    Occur::Must,
                    Box::new(ConstScoreQuery::new(Box::new(cached), 0.0)),
                ),
            ]);
            assert_eq!(
                searcher.search(&cached_bool, &Count).unwrap(),
                searcher.search(&native_bool, &Count).unwrap(),
                "intersection mismatch for date bounds {lo:?}..{hi:?}"
            );
        }

        // Only 3 segments exist for `report_date` -> at most 3 cache misses across all 12 queries!
        assert_eq!(cache.miss_count(), 3);
        assert!(cache.hit_count() >= 20);

        // Verify f64 range parity too.
        let native_f64 = RangeQuery::new(
            Bound::Excluded(Term::from_field_f64(score, -2.5)),
            Bound::Included(Term::from_field_f64(score, 5.0)),
        );
        let cached_f64 = CachedFastFieldRangeQuery::new(
            "score",
            CachedRangeBounds::F64 {
                lower: Bound::Excluded(-2.5),
                upper: Bound::Included(5.0),
            },
            Arc::clone(&cache),
        );
        assert_eq!(
            searcher.search(&cached_f64, &Count).unwrap(),
            searcher.search(&native_f64, &Count).unwrap()
        );
    }

    #[test]
    fn danger_path_skips_range_on_non_matching_segments() {
        let mut sb = Schema::builder();
        let company_id = sb.add_i64_field(
            "company_id",
            NumericOptions::default().set_indexed().set_fast(),
        );
        let dt = sb.add_date_field(
            "report_date",
            DateOptions::default()
                .set_precision(DateTimePrecision::Milliseconds)
                .set_indexed()
                .set_fast(),
        );
        let schema = sb.build();
        let index = Index::create_in_ram(schema);
        let mut writer = index.writer_with_num_threads(1, 15_000_000).unwrap();
        writer.set_merge_policy(Box::new(NoMergePolicy));

        for seg in 0..3i64 {
            for i in 0..200i64 {
                writer
                    .add_document(doc!(
                        company_id => seg + 1,
                        dt => DateTime::from_timestamp_millis(1_700_000_000_000 + i * 86_400_000),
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

        // company = 2 only exists in segment 1; putting TermQuery before CachedFastFieldRangeQuery
        // should short-circuit segments 0 and 2 without even opening `report_date` on them!
        let bq = BooleanQuery::new(vec![
            (
                Occur::Must,
                Box::new(ConstScoreQuery::new(
                    Box::new(TermQuery::new(
                        Term::from_field_i64(company_id, 2),
                        IndexRecordOption::Basic,
                    )),
                    0.0,
                )),
            ),
            (
                Occur::Must,
                Box::new(ConstScoreQuery::new(
                    Box::new(CachedFastFieldRangeQuery::new(
                        "report_date",
                        CachedRangeBounds::Date {
                            lower: Bound::Included(DateTime::from_timestamp_millis(
                                1_700_000_000_000 + 50 * 86_400_000,
                            )),
                            upper: Bound::Unbounded,
                        },
                        Arc::clone(&cache),
                    )),
                    0.0,
                )),
            ),
        ]);

        let count = searcher.search(&bq, &Count).unwrap();
        assert_eq!(count, 150);
        // Only the 1 segment containing company 2 opened `report_date`!
        assert_eq!(cache.miss_count(), 1);
    }
}
