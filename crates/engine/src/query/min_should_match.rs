//! Seekable, WAND-style `minimum_should_match` quorum query (`2 <= k < n`).
//!
//! Tantivy's built-in `Disjunction` scorer (used when `minimum_number_should_match >= 2`)
//! does not implement `Weight::scorer_danger`, `DocSet::seek`, or `DocSet::seek_danger`,
//! causing linear heap iteration from doc 0 even when intersected with a highly selective
//! filter (e.g. a single `document_id.keyword` or `cik`).
//!
//! `MinShouldMatchQuery` preserves exact matching and BM25 sum-of-clauses scoring without
//! combinatorial query rewrites:
//! - Inside conjunctions (`scorer_danger` / `seek_danger`), checks sub-scorers in ascending
//!   cost order via O(log N) posting skips, exits early when `matched + remaining < k`, and
//!   returns a tight lower bound so the outer intersection can skip non-matching gaps.
//! - Standalone (`advance` / `seek`), uses a k-th-smallest pivot scan that seeks lagging
//!   dense posting lists directly to the pivot doc instead of visiting every document.

use tantivy::query::{
    AllScorer, ConstScorer, EmptyScorer, EnableScoring, Explanation, Query, Scorer, Weight,
};
use tantivy::{
    DocId, DocSet, Score, SeekDangerResult, SegmentReader, TantivyError, Term, TERMINATED,
};

/// Quorum disjunction matching documents that satisfy at least `min_should` of `queries`.
#[derive(Debug)]
pub(super) struct MinShouldMatchQuery {
    queries: Vec<Box<dyn Query>>,
    min_should: usize,
}

impl Clone for MinShouldMatchQuery {
    fn clone(&self) -> Self {
        Self {
            queries: self.queries.iter().map(|q| q.box_clone()).collect(),
            min_should: self.min_should,
        }
    }
}

impl MinShouldMatchQuery {
    pub(super) fn new(queries: Vec<Box<dyn Query>>, min_should: usize) -> Self {
        debug_assert!(min_should >= 2 && min_should < queries.len());
        Self {
            queries,
            min_should,
        }
    }
}

impl Query for MinShouldMatchQuery {
    fn weight(&self, enable_scoring: EnableScoring<'_>) -> tantivy::Result<Box<dyn Weight>> {
        let scoring_enabled = enable_scoring.is_scoring_enabled();
        let mut weights = Vec::with_capacity(self.queries.len());
        for query in &self.queries {
            weights.push(query.weight(enable_scoring)?);
        }
        Ok(Box::new(MinShouldMatchWeight {
            weights,
            min_should: self.min_should,
            scoring_enabled,
        }))
    }

    fn query_terms<'a>(&'a self, visitor: &mut dyn FnMut(&'a Term, bool)) {
        for query in &self.queries {
            query.query_terms(visitor);
        }
    }
}

struct MinShouldMatchWeight {
    weights: Vec<Box<dyn Weight>>,
    min_should: usize,
    scoring_enabled: bool,
}

enum BuiltScorers {
    Empty,
    All(u32),
    Active {
        scorers: Vec<Box<dyn Scorer>>,
        min_should: usize,
    },
}

impl MinShouldMatchWeight {
    fn build_scorers(&self, reader: &SegmentReader, boost: Score) -> tantivy::Result<BuiltScorers> {
        let mut scorers = Vec::with_capacity(self.weights.len());
        let mut removed_all = 0usize;
        for w in &self.weights {
            let s = w.scorer(reader, boost)?;
            if s.doc() == TERMINATED || s.is::<EmptyScorer>() {
                continue;
            }
            // Match Tantivy's `BooleanWeight`: when scoring is disabled, `AllScorer`s simply
            // reduce the remaining quorum; when scoring is enabled, keep them so their score
            // contribution is included when the quorum is reached.
            if !self.scoring_enabled && s.is::<AllScorer>() {
                removed_all += 1;
                continue;
            }
            scorers.push(s);
        }
        let eff_min = self.min_should.saturating_sub(removed_all);
        if eff_min == 0 {
            return Ok(BuiltScorers::All(reader.max_doc()));
        }
        if scorers.len() < eff_min {
            return Ok(BuiltScorers::Empty);
        }
        // Order rarest / lowest-cost scorers first so `seek_danger` rejects non-matches
        // after checking the fewest posting lists.
        scorers.sort_by_key(|s| s.cost());
        Ok(BuiltScorers::Active {
            scorers,
            min_should: eff_min,
        })
    }
}

impl Weight for MinShouldMatchWeight {
    fn scorer(&self, reader: &SegmentReader, boost: Score) -> tantivy::Result<Box<dyn Scorer>> {
        match self.build_scorers(reader, boost)? {
            BuiltScorers::Empty => Ok(Box::new(EmptyScorer)),
            BuiltScorers::All(max_doc) => Ok(make_all_scorer(max_doc, boost)),
            BuiltScorers::Active {
                scorers,
                min_should,
            } => Ok(Box::new(MinShouldMatchScorer::new_positioned(
                scorers,
                min_should,
                reader.num_docs(),
                self.scoring_enabled,
            ))),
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
        match self.build_scorers(reader, boost)? {
            BuiltScorers::Empty => Ok((
                SeekDangerResult::SeekLowerBound(TERMINATED),
                Box::new(EmptyScorer),
            )),
            BuiltScorers::All(max_doc) => {
                let mut all = AllScorer::new(max_doc);
                let res = all.seek_danger(target);
                let scorer: Box<dyn Scorer> = if boost != 1.0f32 {
                    Box::new(ConstScorer::new(all, boost))
                } else {
                    Box::new(all)
                };
                Ok((res, scorer))
            }
            BuiltScorers::Active {
                scorers,
                min_should,
            } => {
                let mut quorum = MinShouldMatchScorer::new_unpositioned(
                    scorers,
                    min_should,
                    reader.num_docs(),
                    self.scoring_enabled,
                );
                let res = quorum.seek_danger(target);
                Ok((res, Box::new(quorum)))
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
        if !self.scoring_enabled {
            return Ok(Explanation::new("BooleanQuery with no scoring", 1.0));
        }
        let mut explanation = Explanation::new("BooleanClause. sum of ...", scorer.score());
        for w in &self.weights {
            if let Ok(detail) = w.explain(reader, doc) {
                explanation.add_detail(detail);
            }
        }
        Ok(explanation)
    }
}

fn make_all_scorer(max_doc: u32, boost: Score) -> Box<dyn Scorer> {
    if boost != 1.0f32 {
        Box::new(ConstScorer::new(AllScorer::new(max_doc), boost))
    } else {
        Box::new(AllScorer::new(max_doc))
    }
}

struct MinShouldMatchScorer {
    scorers: Vec<Box<dyn Scorer>>,
    /// Scratch buffer for k-th smallest pivot selection without per-call heap allocations.
    doc_scratch: Vec<DocId>,
    min_should: usize,
    doc: DocId,
    num_docs: u32,
    scoring_enabled: bool,
}

impl MinShouldMatchScorer {
    fn new_unpositioned(
        scorers: Vec<Box<dyn Scorer>>,
        min_should: usize,
        num_docs: u32,
        scoring_enabled: bool,
    ) -> Self {
        let cap = scorers.len();
        Self {
            scorers,
            doc_scratch: Vec::with_capacity(cap),
            min_should,
            doc: TERMINATED,
            num_docs,
            scoring_enabled,
        }
    }

    fn new_positioned(
        scorers: Vec<Box<dyn Scorer>>,
        min_should: usize,
        num_docs: u32,
        scoring_enabled: bool,
    ) -> Self {
        let mut s = Self::new_unpositioned(scorers, min_should, num_docs, scoring_enabled);
        s.doc = s.find_match_from(0);
        s
    }

    /// Pivot-skipping quorum search: finds the lowest document `>= target` matched
    /// by at least `min_should` sub-scorers, leaving every sub-scorer positioned at
    /// `>= returned_doc` (and every matching sub-scorer aligned on `returned_doc`).
    fn find_match_from(&mut self, target: DocId) -> DocId {
        let k = self.min_should;
        if target >= TERMINATED || self.scorers.len() < k {
            return TERMINATED;
        }
        // Bring any sub-scorer lagging behind `target` up to `target` using O(log N) skips.
        for s in &mut self.scorers {
            if s.doc() < target {
                s.seek(target);
            }
        }
        loop {
            self.doc_scratch.clear();
            for s in &self.scorers {
                self.doc_scratch.push(s.doc());
            }
            // Pivot is the k-th smallest current doc (0-indexed: k - 1).
            // No document strictly less than `pivot` can match `k` scorers!
            let (_, &mut pivot, _) = self.doc_scratch.select_nth_unstable(k - 1);
            if pivot == TERMINATED {
                return TERMINATED;
            }

            let mut matched = 0usize;
            for s in &mut self.scorers {
                let d = s.doc();
                let aligned = if d < pivot { s.seek(pivot) } else { d };
                if aligned == pivot {
                    matched += 1;
                }
            }
            if matched >= k {
                return pivot;
            }
            // Fewer than `k` matched `pivot`; every scorer that was `< pivot` is now `> pivot`,
            // so the next iteration's k-th smallest pivot strictly increases.
        }
    }
}

impl DocSet for MinShouldMatchScorer {
    #[inline]
    fn advance(&mut self) -> DocId {
        let cur = self.doc;
        if cur == TERMINATED {
            return TERMINATED;
        }
        let next_target = cur + 1;
        for s in &mut self.scorers {
            if s.doc() == cur {
                s.advance();
            }
        }
        self.doc = self.find_match_from(next_target);
        self.doc
    }

    #[inline]
    fn seek(&mut self, target: DocId) -> DocId {
        if self.doc >= target && self.doc != TERMINATED {
            return self.doc;
        }
        self.doc = self.find_match_from(target);
        self.doc
    }

    #[inline]
    fn seek_danger(&mut self, target: DocId) -> SeekDangerResult {
        if target >= TERMINATED {
            return SeekDangerResult::SeekLowerBound(TERMINATED);
        }
        let k = self.min_should;
        let n = self.scorers.len();
        let mut matched = 0usize;
        self.doc_scratch.clear();
        let next_min = target + 1;

        for (i, s) in self.scorers.iter_mut().enumerate() {
            let remaining = n - i;
            if matched + remaining < k {
                // Even if every remaining scorer matched `target`, we cannot reach `k`.
                // Compute a tight lower bound from the `i` checked scorers: at least
                // `need = k - remaining` of the checked scorers must match any future doc.
                let need = k.saturating_sub(remaining);
                let lb = if need > 0 && need <= self.doc_scratch.len() {
                    let (_, &mut bound, _) = self.doc_scratch.select_nth_unstable(need - 1);
                    bound
                } else {
                    next_min
                };
                return SeekDangerResult::SeekLowerBound(lb);
            }
            let d = if s.doc() < target {
                s.seek(target)
            } else {
                s.doc()
            };
            if d == target {
                matched += 1;
                self.doc_scratch.push(next_min);
                // When scoring is disabled, we can stop as soon as the quorum is met.
                if !self.scoring_enabled && matched >= k {
                    self.doc = target;
                    return SeekDangerResult::Found;
                }
            } else {
                self.doc_scratch.push(d);
            }
        }

        if matched >= k {
            self.doc = target;
            SeekDangerResult::Found
        } else {
            let (_, &mut lb, _) = self.doc_scratch.select_nth_unstable(k - 1);
            SeekDangerResult::SeekLowerBound(lb)
        }
    }

    #[inline]
    fn doc(&self) -> DocId {
        self.doc
    }

    fn size_hint(&self) -> u32 {
        if self.scorers.len() < self.min_should {
            return 0;
        }
        let mut hints: Vec<u32> = self.scorers.iter().map(|s| s.size_hint()).collect();
        hints.sort_unstable_by(|a, b| b.cmp(a));
        // At most the k-th largest posting list can contribute to a k-of-n quorum.
        hints[self.min_should - 1].min(self.num_docs)
    }

    fn cost(&self) -> u64 {
        if self.scorers.len() < self.min_should {
            return 0;
        }
        // Cost reflects the (n - k + 1) lowest-cost lead lists that drive quorum skipping.
        let lead_count = self.scorers.len() - self.min_should + 1;
        self.scorers
            .iter()
            .take(lead_count)
            .map(|s| s.cost())
            .sum::<u64>()
            .max(1)
    }
}

impl Scorer for MinShouldMatchScorer {
    #[inline]
    fn score(&mut self) -> Score {
        if !self.scoring_enabled {
            return 1.0;
        }
        let cur = self.doc;
        let mut total: Score = 0.0;
        for s in &mut self.scorers {
            if s.doc() == cur {
                total += s.score();
            }
        }
        total
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tantivy::collector::{Count, TopDocs};
    use tantivy::query::{BooleanQuery, ConstScoreQuery, Occur, TermQuery};
    use tantivy::schema::{IndexRecordOption, Schema, STRING, TEXT};
    use tantivy::{doc, Index, ReloadPolicy};

    #[test]
    fn matches_boolean_quorum_ids_counts_and_exact_bm25_scores() {
        let mut sb = Schema::builder();
        let doc_id = sb.add_text_field("doc_id", STRING);
        let text = sb.add_text_field("text", TEXT);
        let schema = sb.build();

        let index = Index::create_in_ram(schema);
        let mut writer = index.writer_with_num_threads(1, 20_000_000).unwrap();
        let patterns = [
            "openai",
            "warrant",
            "capacity",
            "openai warrant",
            "openai capacity",
            "warrant capacity",
            "openai warrant capacity",
            "openai openai warrant capacity capacity",
            "unrelated noise financial filing",
            "financing cluster openai",
            "financing warrant capacity",
            "cluster openai warrant financing",
        ];
        for i in 0..5_000usize {
            let did = if i >= 4_500 {
                "target_doc"
            } else {
                "other_doc"
            };
            writer
                .add_document(doc!(
                    doc_id => did,
                    text => patterns[i % patterns.len()],
                ))
                .unwrap();
        }
        writer.commit().unwrap();
        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .unwrap();
        let searcher = reader.searcher();

        let make_terms = |words: &[&str]| -> Vec<Box<dyn Query>> {
            words
                .iter()
                .map(|w| {
                    Box::new(TermQuery::new(
                        Term::from_field_text(text, w),
                        IndexRecordOption::WithFreqs,
                    )) as Box<dyn Query>
                })
                .collect()
        };

        for (words, min_should) in [
            (&["openai", "warrant", "capacity"][..], 2usize),
            (
                &["openai", "warrant", "capacity", "financing", "cluster"][..],
                2,
            ),
            (
                &["openai", "warrant", "capacity", "financing", "cluster"][..],
                3,
            ),
        ] {
            let mut native = BooleanQuery::new(
                make_terms(words)
                    .into_iter()
                    .map(|q| (Occur::Should, q))
                    .collect(),
            );
            native.set_minimum_number_should_match(min_should);
            let fast = MinShouldMatchQuery::new(make_terms(words), min_should);

            // Standalone parity: count + top-50 exact doc addresses and BM25 scores.
            let (n_top, n_cnt) = searcher
                .search(&native, &(TopDocs::with_limit(50).order_by_score(), Count))
                .unwrap();
            let (f_top, f_cnt) = searcher
                .search(&fast, &(TopDocs::with_limit(50).order_by_score(), Count))
                .unwrap();
            assert_eq!(f_cnt, n_cnt);
            assert_eq!(searcher.search(&fast, &Count).unwrap(), n_cnt);
            assert_eq!(f_top.len(), n_top.len());
            for ((ns, na), (fs, fa)) in n_top.iter().zip(f_top.iter()) {
                assert_eq!(fa, na);
                assert!((fs - ns).abs() < 1e-5, "score mismatch: {fs} vs {ns}");
            }

            // Conjunction parity with selective doc_id filter near end of segment.
            let filter: Box<dyn Query> = Box::new(ConstScoreQuery::new(
                Box::new(TermQuery::new(
                    Term::from_field_text(doc_id, "target_doc"),
                    IndexRecordOption::Basic,
                )),
                0.0,
            ));
            let native_bool = BooleanQuery::new(vec![
                (Occur::Must, filter.box_clone()),
                (Occur::Must, Box::new(native)),
            ]);
            let fast_bool =
                BooleanQuery::new(vec![(Occur::Must, filter), (Occur::Must, Box::new(fast))]);
            let (nb_top, nb_cnt) = searcher
                .search(
                    &native_bool,
                    &(TopDocs::with_limit(50).order_by_score(), Count),
                )
                .unwrap();
            let (fb_top, fb_cnt) = searcher
                .search(
                    &fast_bool,
                    &(TopDocs::with_limit(50).order_by_score(), Count),
                )
                .unwrap();
            assert_eq!(fb_cnt, nb_cnt);
            assert_eq!(searcher.search(&fast_bool, &Count).unwrap(), nb_cnt);
            assert_eq!(fb_top.len(), nb_top.len());
            for ((ns, na), (fs, fa)) in nb_top.iter().zip(fb_top.iter()) {
                assert_eq!(fa, na);
                assert!((fs - ns).abs() < 1e-5, "score mismatch: {fs} vs {ns}");
            }
        }
    }
}
