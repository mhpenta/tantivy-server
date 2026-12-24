use tantivy::query::{
    AllScorer, BooleanQuery, ConstScorer, EmptyScorer, EnableScoring, Explanation, Query, Scorer,
    TermQuery, Weight,
};
use tantivy::schema::IndexRecordOption;
use tantivy::{
    DocId, DocSet, Score, SeekDangerResult, SegmentReader, TantivyError, Term, TERMINATED,
};

/// Lightweight seek-friendly union of exact [`TermQuery`] clauses for use inside conjunctions
/// (e.g. `bool.filter(company_id, report_date)` + `bool.must(match("a b c"))`).
///
/// Unlike Tantivy's `BufferedUnionScorer` (which eagerly decodes and BM25-scores a 4,096-doc
/// `HORIZON` window on construction and on every `seek` jump >= 4,096 docs), this scorer:
/// - implements [`Weight::scorer_danger`] to seek sub-scorers directly to the intersection's
///   initial candidate without decoding documents near doc 0;
/// - implements [`DocSet::seek_danger`] by advancing only sub-scorers behind `target` and
///   computing BM25 scores strictly on aligned hits (avoiding unnecessary `.idx` / `.fieldnorm`
///   page faults on non-matching documents).
#[derive(Debug, Clone)]
pub struct SeekableTermUnionQuery {
    queries: Vec<TermQuery>,
}

impl SeekableTermUnionQuery {
    pub fn new(terms: Vec<(Term, IndexRecordOption)>) -> Self {
        let queries = terms
            .into_iter()
            .map(|(term, option)| TermQuery::new(term, option))
            .collect();
        Self { queries }
    }

    /// Converts back into a native Tantivy `BooleanQuery` union when this query is no
    /// longer inside an inverted-index conjunction, restoring Block-Max WAND pruning
    /// (`for_each_pruning`) and SIMD `BufferedUnionScorer` (`for_each` / `for_each_no_score`).
    pub(crate) fn into_boolean_query(self) -> BooleanQuery {
        BooleanQuery::union(
            self.queries
                .into_iter()
                .map(|q| Box::new(q) as Box<dyn Query>)
                .collect(),
        )
    }
}

impl Query for SeekableTermUnionQuery {
    fn weight(&self, enable_scoring: EnableScoring<'_>) -> tantivy::Result<Box<dyn Weight>> {
        let scoring_enabled = enable_scoring.is_scoring_enabled();
        let mut weights = Vec::with_capacity(self.queries.len());
        for query in &self.queries {
            weights.push(query.weight(enable_scoring)?);
        }
        Ok(Box::new(SeekableTermUnionWeight {
            weights,
            scoring_enabled,
        }))
    }

    fn query_terms<'a>(&'a self, visitor: &mut dyn FnMut(&'a Term, bool)) {
        for query in &self.queries {
            query.query_terms(visitor);
        }
    }
}

struct SeekableTermUnionWeight {
    weights: Vec<Box<dyn Weight>>,
    scoring_enabled: bool,
}

impl SeekableTermUnionWeight {
    fn build_scorers(&self, reader: &SegmentReader, boost: Score) -> tantivy::Result<BuildResult> {
        let mut scorers = Vec::with_capacity(self.weights.len());
        for w in &self.weights {
            let s = w.scorer(reader, boost)?;
            if s.doc() == TERMINATED || s.is::<EmptyScorer>() {
                continue;
            }
            if !self.scoring_enabled && s.is::<AllScorer>() {
                return Ok(BuildResult::All(reader.max_doc()));
            }
            scorers.push(s);
        }
        if scorers.is_empty() {
            Ok(BuildResult::Empty)
        } else {
            Ok(BuildResult::Scorers(scorers))
        }
    }
}

enum BuildResult {
    Empty,
    All(u32),
    Scorers(Vec<Box<dyn Scorer>>),
}

impl Weight for SeekableTermUnionWeight {
    fn scorer(&self, reader: &SegmentReader, boost: Score) -> tantivy::Result<Box<dyn Scorer>> {
        match self.build_scorers(reader, boost)? {
            BuildResult::Empty => Ok(Box::new(EmptyScorer)),
            BuildResult::All(max_doc) => {
                if boost != 1.0f32 {
                    Ok(Box::new(ConstScorer::new(AllScorer::new(max_doc), boost)))
                } else {
                    Ok(Box::new(AllScorer::new(max_doc)))
                }
            }
            BuildResult::Scorers(mut scorers) => {
                if scorers.len() == 1 {
                    return Ok(scorers.pop().unwrap());
                }
                Ok(Box::new(SeekableTermUnionScorer::new(
                    scorers,
                    reader.num_docs(),
                    self.scoring_enabled,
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
        if target >= reader.max_doc() {
            return Ok((
                SeekDangerResult::SeekLowerBound(TERMINATED),
                Box::new(EmptyScorer),
            ));
        }
        match self.build_scorers(reader, boost)? {
            BuildResult::Empty => Ok((
                SeekDangerResult::SeekLowerBound(TERMINATED),
                Box::new(EmptyScorer),
            )),
            BuildResult::All(max_doc) => {
                let mut all = AllScorer::new(max_doc);
                let res = all.seek_danger(target);
                let scorer: Box<dyn Scorer> = if boost != 1.0f32 {
                    Box::new(ConstScorer::new(all, boost))
                } else {
                    Box::new(all)
                };
                Ok((res, scorer))
            }
            BuildResult::Scorers(mut scorers) => {
                if scorers.len() == 1 {
                    let mut single = scorers.pop().unwrap();
                    let res = single.seek_danger(target);
                    return Ok((res, single));
                }
                let union = SeekableTermUnionScorer::new_at_target(
                    scorers,
                    target,
                    reader.num_docs(),
                    self.scoring_enabled,
                );
                let res = if union.doc == target {
                    SeekDangerResult::Found
                } else {
                    SeekDangerResult::SeekLowerBound(union.doc)
                };
                Ok((res, Box::new(union)))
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
        Ok(Explanation::new("SeekableTermUnion", scorer.score()))
    }
}

struct SeekableTermUnionScorer {
    scorers: Vec<Box<dyn Scorer>>,
    doc: DocId,
    num_docs: u32,
    scoring_enabled: bool,
}

impl SeekableTermUnionScorer {
    fn new(scorers: Vec<Box<dyn Scorer>>, num_docs: u32, scoring_enabled: bool) -> Self {
        let min_doc = scorers.iter().map(|s| s.doc()).min().unwrap_or(TERMINATED);
        Self {
            scorers,
            doc: min_doc,
            num_docs,
            scoring_enabled,
        }
    }

    fn new_at_target(
        mut scorers: Vec<Box<dyn Scorer>>,
        target: DocId,
        num_docs: u32,
        scoring_enabled: bool,
    ) -> Self {
        let mut min_doc = TERMINATED;
        for s in &mut scorers {
            let d = if s.doc() < target {
                s.seek(target)
            } else {
                s.doc()
            };
            if d < min_doc {
                min_doc = d;
            }
        }
        Self {
            scorers,
            doc: min_doc,
            num_docs,
            scoring_enabled,
        }
    }
}

impl DocSet for SeekableTermUnionScorer {
    #[inline]
    fn advance(&mut self) -> DocId {
        let cur = self.doc;
        if cur == TERMINATED {
            return TERMINATED;
        }
        let mut next = TERMINATED;
        for s in &mut self.scorers {
            let d = if s.doc() == cur { s.advance() } else { s.doc() };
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
        for s in &mut self.scorers {
            let d = if s.doc() < target {
                s.seek(target)
            } else {
                s.doc()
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
        self.scorers
            .iter()
            .map(|s| s.size_hint())
            .fold(0u32, |a, b| a.saturating_add(b))
            .min(self.num_docs)
    }

    fn cost(&self) -> u64 {
        self.scorers.iter().map(|s| s.cost()).sum()
    }
}

impl Scorer for SeekableTermUnionScorer {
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
    use tantivy::query::{BooleanQuery, ConstScoreQuery, Occur};
    use tantivy::schema::{NumericOptions, Schema, TEXT};
    use tantivy::{doc, Index, ReloadPolicy};

    #[test]
    fn seekable_union_matches_boolean_query_scores_and_counts() {
        let mut sb = Schema::builder();
        let company_id = sb.add_i64_field(
            "company_id",
            NumericOptions::default().set_indexed().set_fast(),
        );
        let text = sb.add_text_field("text", TEXT);
        let schema = sb.build();

        let index = Index::create_in_ram(schema);
        let mut writer = index.writer_with_num_threads(1, 15_000_000).unwrap();
        let vocab = [
            "clinical trial revenue",
            "severance restructuring",
            "fuel freight energy",
            "clinical severance margin",
            "unrelated corporate report",
            "fuel clinical severance guidance",
        ];
        for i in 0..2_000i64 {
            writer
                .add_document(doc!(
                    company_id => 100 + (i % 17),
                    text => vocab[(i as usize) % vocab.len()],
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

        let words = ["clinical", "severance", "fuel"];
        let native_union = BooleanQuery::new(
            words
                .iter()
                .map(|w| {
                    (
                        Occur::Should,
                        Box::new(TermQuery::new(
                            Term::from_field_text(text, w),
                            IndexRecordOption::WithFreqs,
                        )) as Box<dyn Query>,
                    )
                })
                .collect(),
        );
        let seek_union = SeekableTermUnionQuery::new(
            words
                .iter()
                .map(|w| (Term::from_field_text(text, w), IndexRecordOption::WithFreqs))
                .collect(),
        );

        let mut expected_terms = Vec::new();
        let mut actual_terms = Vec::new();
        native_union.query_terms(&mut |term, positions| expected_terms.push((term, positions)));
        seek_union.query_terms(&mut |term, positions| actual_terms.push((term, positions)));
        assert_eq!(actual_terms, expected_terms);

        // Standalone parity (count + top-20 doc addresses and BM25 scores).
        let (n_top, n_cnt) = searcher
            .search(
                &native_union,
                &(TopDocs::with_limit(20).order_by_score(), Count),
            )
            .unwrap();
        let (s_top, s_cnt) = searcher
            .search(
                &seek_union,
                &(TopDocs::with_limit(20).order_by_score(), Count),
            )
            .unwrap();
        assert_eq!(s_cnt, n_cnt);
        assert_eq!(searcher.search(&seek_union, &Count).unwrap(), n_cnt);
        assert_eq!(s_top.len(), n_top.len());
        for ((ns, na), (ss, sa)) in n_top.iter().zip(s_top.iter()) {
            assert_eq!(sa, na);
            assert!((ss - ns).abs() < 1e-5, "score mismatch: {ss} vs {ns}");
        }

        // Intersected with selective company filter (exercises scorer_danger + seek_danger).
        let company_query: Box<dyn Query> = Box::new(ConstScoreQuery::new(
            Box::new(TermQuery::new(
                Term::from_field_i64(company_id, 105),
                IndexRecordOption::Basic,
            )),
            0.0,
        ));
        let native_bool = BooleanQuery::new(vec![
            (Occur::Must, company_query.box_clone()),
            (Occur::Must, Box::new(native_union)),
        ]);
        let seek_bool = BooleanQuery::new(vec![
            (Occur::Must, company_query),
            (Occur::Must, Box::new(seek_union)),
        ]);
        let (nb_top, nb_cnt) = searcher
            .search(
                &native_bool,
                &(TopDocs::with_limit(20).order_by_score(), Count),
            )
            .unwrap();
        let (sb_top, sb_cnt) = searcher
            .search(
                &seek_bool,
                &(TopDocs::with_limit(20).order_by_score(), Count),
            )
            .unwrap();
        assert_eq!(sb_cnt, nb_cnt);
        assert_eq!(searcher.search(&seek_bool, &Count).unwrap(), nb_cnt);
        assert_eq!(sb_top.len(), nb_top.len());
        for ((ns, na), (ss, sa)) in nb_top.iter().zip(sb_top.iter()) {
            assert_eq!(sa, na);
            assert!((ss - ns).abs() < 1e-5, "score mismatch: {ss} vs {ns}");
        }
    }
}
