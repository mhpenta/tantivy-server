//! Collect and merge sorted candidates using per-segment fast field readers.

use std::cmp::Ordering;
use std::sync::Arc;

use tantivy::collector::{Collector, SegmentCollector};
use tantivy::columnar::{Cardinality, StrColumn, TermOrdHit};
use tantivy::{DocAddress, DocId, Score, SegmentOrdinal, SegmentReader, TantivyError};

use super::{ScoreMode, SearchAfter, SortKeys, SortSpec, SortValue, TopKHeap};
use crate::fast_field_cache::{decode_ordinal, FastFieldCache};
use crate::schema::{FieldKind, FIELD_ID};

pub(super) struct SortCandidate {
    pub(super) addr: DocAddress,
    pub(super) score: Score,
    pub(super) keys: SortKeys,
}

#[inline]
fn cmp_sort_candidate(a: &SortCandidate, b: &SortCandidate, specs: &[SortSpec]) -> Ordering {
    a.keys
        .cmp_with(&b.keys, specs)
        .then_with(|| a.addr.cmp(&b.addr))
}

pub(super) struct SortedTopDocsCollector {
    pub(super) limit: usize,
    pub(super) sort_specs: Arc<[SortSpec]>,
    pub(super) search_after: Option<SearchAfter>,
    pub(super) scores: ScoreMode,
    pub(super) fast_field_cache: Option<Arc<FastFieldCache>>,
}

#[derive(Default)]
pub(super) struct SortedCandidates {
    pub(super) candidates: Vec<SortCandidate>,
    pub(super) total_matches: u64,
    pub(super) max_score: Option<f64>,
}

// Both collectors return at most `limit` candidates per segment. Reuse a lone
// segment's allocation and only build a global heap when segments compete.
pub(super) fn merge_sorted_segments(
    segments: Vec<tantivy::Result<SortedCandidates>>,
    specs: &[SortSpec],
    limit: usize,
) -> tantivy::Result<SortedCandidates> {
    let mut total_matches = 0;
    let mut max_score: Option<f64> = None;
    let mut non_empty = Vec::new();
    for segment in segments {
        let segment = segment?;
        total_matches += segment.total_matches;
        if let Some(score) = segment.max_score {
            max_score = Some(max_score.map_or(score, |best| best.max(score)));
        }
        if !segment.candidates.is_empty() {
            non_empty.push(segment.candidates);
        }
    }

    let cmp = |a: &SortCandidate, b: &SortCandidate| cmp_sort_candidate(a, b, specs);
    let sorted = if non_empty.len() <= 1 {
        let mut candidates = non_empty.pop().unwrap_or_default();
        candidates.sort_by(cmp);
        candidates
    } else {
        let mut heap = TopKHeap::new(limit);
        for candidate in non_empty.into_iter().flatten() {
            heap.push_with(candidate, cmp);
        }
        heap.into_sorted_vec(cmp)
    };
    Ok(SortedCandidates {
        candidates: sorted,
        total_matches,
        max_score,
    })
}

// A trailing ascending _id breaks ties. Within one segment the dictionary
// ordinals have the same ordering as the IDs. Decode only the winners before
// merging segments, where ordinals from different dictionaries cannot mix.
struct SegmentOrder {
    keys: SegmentSortReaders,
    ids: Option<StrColumn>,
    after_id: Option<TermOrdHit>,
}

impl SegmentOrder {
    fn open(
        segment: &SegmentReader,
        specs: &[SortSpec],
        cache: Option<&FastFieldCache>,
        after: Option<&SearchAfter>,
    ) -> tantivy::Result<Self> {
        let mut keys = SegmentSortReaders::open_cached(segment, specs, cache)?;
        let ids = match (specs, keys.cols.last()) {
            ([_, .., SortSpec::Id { desc: false }], Some(SegmentSortCol::Str(Some(ids))))
                if ids.ords().get_cardinality() == Cardinality::Full =>
            {
                Some(ids.clone())
            }
            _ => None,
        };
        if ids.is_some() {
            keys.cols.pop();
        }
        let after_id = match (&ids, after.and_then(|bound| bound.keys.last())) {
            (Some(ids), Some(SortValue::Str(id))) => Some(ids.dictionary().term_ord_or_next(id)?),
            _ => None,
        };
        Ok(Self {
            keys,
            ids,
            after_id,
        })
    }

    #[inline]
    fn cmp_id(&self, a: DocId, b: DocId) -> Ordering {
        let Some(ids) = &self.ids else {
            return Ordering::Equal;
        };
        let ords = &ids.ords().values;
        ords.get_val(a).cmp(&ords.get_val(b))
    }

    #[inline]
    fn cmp_after_id(&self, doc: DocId) -> Ordering {
        let Some(ids) = &self.ids else {
            return Ordering::Equal;
        };
        let ord = ids.ords().values.get_val(doc);
        match &self.after_id {
            Some(TermOrdHit::Exact(id)) => ord.cmp(id),
            // An absent cursor ID sorts just before its insertion point.
            Some(TermOrdHit::Next(id)) if ord >= *id => Ordering::Greater,
            _ => Ordering::Less,
        }
    }

    #[inline]
    fn collect(
        &self,
        heap: &mut TopKHeap<SortCandidate>,
        specs: &[SortSpec],
        after: Option<&SearchAfter>,
        addr: DocAddress,
        score: Score,
    ) -> std::io::Result<()> {
        let keys = self.keys.extract_sort_keys(addr.doc_id, score)?;
        if let Some(after) = after {
            let order = keys
                .cmp_slice(&after.keys, specs)
                .then_with(|| self.cmp_after_id(addr.doc_id));
            if !after.accepts(order) {
                return Ok(());
            }
        }
        heap.push_with(SortCandidate { addr, score, keys }, |a, b| {
            a.keys
                .cmp_with(&b.keys, specs)
                .then_with(|| self.cmp_id(a.addr.doc_id, b.addr.doc_id))
                .then_with(|| a.addr.cmp(&b.addr))
        });
        Ok(())
    }
}

struct LazySortReaders {
    reader: SegmentReader,
    cache: Option<Arc<FastFieldCache>>,
    readers: std::cell::OnceCell<tantivy::Result<SegmentOrder>>,
}

impl LazySortReaders {
    fn get(&self, specs: &[SortSpec], after: Option<&SearchAfter>) -> Option<&SegmentOrder> {
        // Surface the original error in harvest even when no keys were collected.
        self.readers
            .get_or_init(|| SegmentOrder::open(&self.reader, specs, self.cache.as_deref(), after))
            .as_ref()
            .ok()
    }
}

pub(super) struct SortedTopDocsSegmentCollector {
    segment_ord: SegmentOrdinal,
    sort_specs: Arc<[SortSpec]>,
    search_after: Option<SearchAfter>,
    expose_score: bool,
    readers: LazySortReaders,
    error: Option<TantivyError>,
    heap: TopKHeap<SortCandidate>,
    total_matches: u64,
    max_score: Option<f64>,
}

impl Collector for SortedTopDocsCollector {
    type Fruit = SortedCandidates;
    type Child = SortedTopDocsSegmentCollector;

    fn for_segment(
        &self,
        segment_local_id: SegmentOrdinal,
        segment: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        Ok(SortedTopDocsSegmentCollector {
            segment_ord: segment_local_id,

            sort_specs: Arc::clone(&self.sort_specs),
            search_after: self.search_after.clone(),
            expose_score: self.scores.returns_scores(),
            readers: LazySortReaders {
                reader: segment.clone(),
                cache: self.fast_field_cache.clone(),
                readers: std::cell::OnceCell::new(),
            },
            error: None,
            heap: TopKHeap::new(self.limit),
            total_matches: 0,
            max_score: None,
        })
    }

    fn requires_scoring(&self) -> bool {
        self.scores.requires_scoring()
    }

    fn merge_fruits(
        &self,
        segment_fruits: Vec<<Self::Child as SegmentCollector>::Fruit>,
    ) -> tantivy::Result<Self::Fruit> {
        merge_sorted_segments(segment_fruits, &self.sort_specs, self.limit)
    }
}

impl SegmentCollector for SortedTopDocsSegmentCollector {
    type Fruit = tantivy::Result<SortedCandidates>;

    #[inline]
    fn collect(&mut self, doc: DocId, score: Score) {
        if self.error.is_some() {
            return;
        }
        self.total_matches += 1;
        if self.expose_score {
            let s64 = score as f64;
            self.max_score = Some(self.max_score.map_or(s64, |m| m.max(s64)));
        }
        let after = self.search_after.as_ref();
        if let Some(order) = self.readers.get(&self.sort_specs, after) {
            let addr = DocAddress::new(self.segment_ord, doc);
            if let Err(err) = order.collect(&mut self.heap, &self.sort_specs, after, addr, score) {
                self.error = Some(err.into());
            }
        }
    }

    fn collect_block(&mut self, docs: &[DocId]) {
        if docs.is_empty() || self.error.is_some() {
            return;
        }
        self.total_matches += docs.len() as u64;
        if self.expose_score {
            self.max_score = Some(self.max_score.map_or(0.0, |m| m.max(0.0)));
        }
        let after = self.search_after.as_ref();
        let Some(order) = self.readers.get(&self.sort_specs, after) else {
            return;
        };
        for &doc in docs {
            let addr = DocAddress::new(self.segment_ord, doc);
            if let Err(err) = order.collect(&mut self.heap, &self.sort_specs, after, addr, 0.0) {
                self.error = Some(err.into());
                return;
            }
        }
    }

    fn harvest(self) -> Self::Fruit {
        if let Some(error) = self.error {
            return Err(error);
        }
        let mut candidates = self.heap.into_vec();
        if let Some(SegmentOrder { ids: Some(ids), .. }) =
            self.readers.readers.into_inner().transpose()?
        {
            let ords = &ids.ords().values;
            let mut positions: Vec<_> = candidates
                .iter()
                .enumerate()
                .map(|(slot, hit)| (ords.get_val(hit.addr.doc_id), slot))
                .collect();
            super::ids::decode_ids(&ids, &mut positions, |slot, id| {
                candidates[slot].keys.push(SortValue::Str(id));
            })?;
        }
        Ok(SortedCandidates {
            candidates,
            total_matches: self.total_matches,
            max_score: self.max_score,
        })
    }
}

enum SegmentSortCol {
    Score,
    Doc,
    I64(Option<tantivy::columnar::Column<i64>>),
    F64(Option<tantivy::columnar::Column<f64>>),
    Bool(Option<tantivy::columnar::Column<bool>>),
    Date(Option<tantivy::columnar::Column<tantivy::DateTime>>),
    Str(Option<tantivy::columnar::StrColumn>),
}

pub(crate) struct SegmentSortReaders {
    cols: Vec<SegmentSortCol>,
}

impl SegmentSortReaders {
    pub(crate) fn open_cached(
        seg: &SegmentReader,
        specs: &[SortSpec],
        cache: Option<&FastFieldCache>,
    ) -> tantivy::Result<Self> {
        let ff = seg.fast_fields();
        let mut cols = Vec::with_capacity(specs.len());
        for spec in specs {
            let col = match spec {
                SortSpec::Score { .. } => SegmentSortCol::Score,
                SortSpec::Doc { .. } => SegmentSortCol::Doc,
                SortSpec::Id { .. } => SegmentSortCol::Str(match cache {
                    Some(c) => c.get_str(seg, FIELD_ID)?,
                    None => ff.str(FIELD_ID)?,
                }),
                SortSpec::Field { name, kind, .. } => match kind {
                    FieldKind::I64 => SegmentSortCol::I64(match cache {
                        Some(c) => c.get_i64(seg, name)?,
                        None => ff.column_opt(name)?,
                    }),
                    FieldKind::F64 => SegmentSortCol::F64(match cache {
                        Some(c) => c.get_f64(seg, name)?,
                        None => ff.column_opt(name)?,
                    }),
                    FieldKind::Bool => SegmentSortCol::Bool(match cache {
                        Some(c) => c.get_bool(seg, name)?,
                        None => ff.column_opt(name)?,
                    }),
                    FieldKind::Date => SegmentSortCol::Date(match cache {
                        Some(c) => c.get_date(seg, name)?,
                        None => ff.column_opt(name)?,
                    }),
                    FieldKind::Keyword | FieldKind::Text => SegmentSortCol::Str(match cache {
                        Some(c) => c.get_str(seg, name)?,
                        None => ff.str(name)?,
                    }),
                },
            };
            cols.push(col);
        }
        Ok(Self { cols })
    }

    /// A dense column has one value per document, so a block of document
    /// IDs can be used directly as row IDs without checking for missing values.
    pub(crate) fn dense_i64(&self) -> Option<&tantivy::columnar::Column<i64>> {
        match self.cols.as_slice() {
            [SegmentSortCol::I64(Some(col))] if col.get_cardinality() == Cardinality::Full => {
                Some(col)
            }
            _ => None,
        }
    }

    #[inline]
    fn extract_col_value(
        col: &SegmentSortCol,
        doc: DocId,
        score: Score,
    ) -> std::io::Result<SortValue> {
        Ok(match col {
            SegmentSortCol::Score => SortValue::F64(score as f64),
            SegmentSortCol::Doc => SortValue::I64(doc as i64),
            // Full columns have exactly one row per document.
            SegmentSortCol::I64(Some(c)) if c.get_cardinality() == Cardinality::Full => {
                SortValue::I64(c.values.get_val(doc))
            }
            SegmentSortCol::I64(Some(c)) => c
                .first(doc)
                .map(SortValue::I64)
                .unwrap_or(SortValue::Missing),
            SegmentSortCol::F64(Some(c)) => c
                .first(doc)
                .map(SortValue::F64)
                .unwrap_or(SortValue::Missing),
            SegmentSortCol::Bool(Some(c)) => c
                .first(doc)
                .map(|b| SortValue::I64(if b { 1 } else { 0 }))
                .unwrap_or(SortValue::Missing),
            SegmentSortCol::Date(Some(c)) => c
                .first(doc)
                .map(|dt| SortValue::I64(dt.into_timestamp_millis()))
                .unwrap_or(SortValue::Missing),
            SegmentSortCol::Str(Some(c)) => c
                .term_ords(doc)
                .next()
                .map(|ord| decode_ordinal(c, ord))
                .transpose()?
                .map_or(SortValue::Missing, SortValue::Str),
            _ => SortValue::Missing,
        })
    }

    #[inline]
    pub(crate) fn extract_sort_keys(&self, doc: DocId, score: Score) -> std::io::Result<SortKeys> {
        match self.cols.as_slice() {
            [col] => Ok(SortKeys::Single(Self::extract_col_value(col, doc, score)?)),
            _ => Ok(SortKeys::Multi(self.extract_keys(doc, score)?)),
        }
    }

    fn extract_keys(&self, doc: DocId, score: Score) -> std::io::Result<Vec<SortValue>> {
        self.cols
            .iter()
            .map(|col| Self::extract_col_value(col, doc, score))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sorted_merge_preserves_ties_totals_scores_and_errors() {
        let specs = [SortSpec::Score { desc: true }];
        let hit = |segment, doc, score: Score| SortCandidate {
            addr: DocAddress::new(segment, doc),
            score,
            keys: SortKeys::Single(SortValue::F64(score.into())),
        };
        let segments = vec![
            Ok(SortedCandidates {
                candidates: vec![hit(1, 0, 7.0), hit(1, 1, 9.0)],
                total_matches: 3,
                max_score: Some(9.0),
            }),
            // A segment can contribute to the total and maximum even when all
            // of its hits precede the search_after cursor.
            Ok(SortedCandidates {
                candidates: Vec::new(),
                total_matches: 4,
                max_score: Some(10.0),
            }),
            Ok(SortedCandidates {
                candidates: vec![hit(0, 2, 7.0)],
                total_matches: 1,
                max_score: Some(7.0),
            }),
        ];
        let sorted = merge_sorted_segments(segments, &specs, 2).unwrap();
        assert_eq!(sorted.total_matches, 8);
        assert_eq!(sorted.max_score, Some(10.0));
        assert_eq!(
            sorted
                .candidates
                .iter()
                .map(|hit| hit.addr)
                .collect::<Vec<_>>(),
            [DocAddress::new(1, 1), DocAddress::new(0, 2)]
        );

        let error = TantivyError::InvalidArgument("failed segment".into());
        assert!(matches!(
            merge_sorted_segments(vec![Ok(SortedCandidates::default()), Err(error)], &specs, 2),
            Err(TantivyError::InvalidArgument(message)) if message == "failed segment"
        ));
    }
}
