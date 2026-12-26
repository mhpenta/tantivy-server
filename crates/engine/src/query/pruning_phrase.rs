//! Slop-0 `PhraseQuery` wrapper that implements exact BM25 score pruning in
//! `Weight::for_each_pruning` to avoid decoding positions for documents whose
//! upper-bound score (`BM25(fieldnorm, min_i tf_i)`) cannot beat the current top-K
//! threshold.
//!
//! All non-pruning paths (`scorer`, `scorer_danger`, `explain`, `count`, `for_each`,
//! `for_each_no_score`) delegate directly to Tantivy's `PhraseWeight`.

use std::cmp::Ordering;
use std::fmt;

use tantivy::fieldnorm::FieldNormReader;
use tantivy::postings::{Postings, SegmentPostings};
use tantivy::query::{Bm25Weight, EnableScoring, Explanation, PhraseQuery, Query, Scorer, Weight};
use tantivy::schema::IndexRecordOption;
use tantivy::{DocId, DocSet, Score, SeekDangerResult, SegmentReader, Term, TERMINATED};

#[derive(Clone)]
pub(super) struct PruningPhraseQuery {
    inner: PhraseQuery,
    phrase_terms: Vec<(usize, Term)>,
}

impl PruningPhraseQuery {
    pub(super) fn new_with_offset(phrase_terms: Vec<(usize, Term)>) -> Self {
        let inner = PhraseQuery::new_with_offset_and_slop(phrase_terms.clone(), 0);
        Self {
            inner,
            phrase_terms,
        }
    }
}

impl fmt::Debug for PruningPhraseQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PruningPhraseQuery")
            .field("phrase_terms", &self.phrase_terms)
            .finish()
    }
}

impl Query for PruningPhraseQuery {
    fn weight(&self, enable_scoring: EnableScoring<'_>) -> tantivy::Result<Box<dyn Weight>> {
        let inner = self.inner.weight(enable_scoring)?;
        let bm25 = match enable_scoring {
            EnableScoring::Enabled {
                statistics_provider,
                ..
            } if self.phrase_terms.len() >= 2 => {
                let terms: Vec<Term> = self.phrase_terms.iter().map(|(_, t)| t.clone()).collect();
                Some(Bm25Weight::for_terms(statistics_provider, &terms)?)
            }
            _ => None,
        };
        Ok(Box::new(PruningPhraseWeight {
            inner,
            phrase_terms: self.phrase_terms.clone(),
            bm25,
        }))
    }

    fn query_terms<'a>(&'a self, visitor: &mut dyn FnMut(&'a Term, bool)) {
        self.inner.query_terms(visitor);
    }
}

struct PruningPhraseWeight {
    inner: Box<dyn Weight>,
    phrase_terms: Vec<(usize, Term)>,
    bm25: Option<Bm25Weight>,
}

impl Weight for PruningPhraseWeight {
    fn scorer(&self, reader: &SegmentReader, boost: Score) -> tantivy::Result<Box<dyn Scorer>> {
        self.inner.scorer(reader, boost)
    }

    fn scorer_danger(
        &self,
        reader: &SegmentReader,
        target: DocId,
        boost: Score,
    ) -> tantivy::Result<(SeekDangerResult, Box<dyn Scorer>)> {
        self.inner.scorer_danger(reader, target, boost)
    }

    fn explain(&self, reader: &SegmentReader, doc: DocId) -> tantivy::Result<Explanation> {
        self.inner.explain(reader, doc)
    }

    fn count(&self, reader: &SegmentReader) -> tantivy::Result<u32> {
        self.inner.count(reader)
    }

    fn for_each(
        &self,
        reader: &SegmentReader,
        callback: &mut dyn FnMut(DocId, Score),
    ) -> tantivy::Result<()> {
        self.inner.for_each(reader, callback)
    }

    fn for_each_no_score(
        &self,
        reader: &SegmentReader,
        callback: &mut dyn FnMut(&[DocId]),
    ) -> tantivy::Result<()> {
        self.inner.for_each_no_score(reader, callback)
    }

    fn for_each_pruning(
        &self,
        threshold: Score,
        reader: &SegmentReader,
        callback: &mut dyn FnMut(DocId, Score) -> Score,
    ) -> tantivy::Result<()> {
        let Some(bm25) = &self.bm25 else {
            return self.inner.for_each_pruning(threshold, reader, callback);
        };
        let field = self.phrase_terms[0].1.field();
        let max_offset = self
            .phrase_terms
            .iter()
            .map(|&(off, _)| off)
            .max()
            .unwrap_or(0);

        let inv = reader.inverted_index(field)?;
        let mut terms_postings: Vec<(u32, SegmentPostings)> =
            Vec::with_capacity(self.phrase_terms.len());
        for &(offset, ref term) in &self.phrase_terms {
            let Some(postings) =
                inv.read_postings(term, IndexRecordOption::WithFreqsAndPositions)?
            else {
                return Ok(());
            };
            let shift = u32::try_from(max_offset - offset).map_err(|_| {
                tantivy::TantivyError::InvalidArgument("phrase token position out of range".into())
            })?;
            terms_postings.push((shift, postings));
        }

        // Order rarest posting list first so it drives the intersection.
        terms_postings.sort_by_key(|(_, p)| p.doc_freq());

        let fieldnorm_reader = match reader.fieldnorms_readers().get_field(field)? {
            Some(fnr) => fnr,
            None => FieldNormReader::constant(reader.max_doc(), 1),
        };

        let mut cur_threshold = threshold;
        let max_possible = bm25.max_score();
        if max_possible <= cur_threshold {
            return Ok(());
        }

        let mut left_pos: Vec<u32> = Vec::with_capacity(64);
        let mut right_pos: Vec<u32> = Vec::with_capacity(64);

        // Align all posting lists on their first common doc.
        let mut candidate = terms_postings[0].1.doc();
        if candidate == TERMINATED {
            return Ok(());
        }
        'outer: loop {
            // Intersect all posting lists at >= candidate.
            let mut idx = 1usize;
            while idx < terms_postings.len() {
                let d = terms_postings[idx].1.seek(candidate);
                if d == TERMINATED {
                    break 'outer;
                }
                if d > candidate {
                    candidate = terms_postings[0].1.seek(d);
                    if candidate == TERMINATED {
                        break 'outer;
                    }
                    idx = 1;
                    continue;
                }
                idx += 1;
            }

            // All posting lists are now aligned at `candidate`.
            // Upper-bound phrase_count <= min_i(term_freq_i) BEFORE decoding any positions!
            let mut min_tf = terms_postings[0].1.term_freq();
            for (_, p) in &terms_postings[1..] {
                min_tf = min_tf.min(p.term_freq());
            }
            let fn_id = fieldnorm_reader.fieldnorm_id(candidate);
            if bm25.score(fn_id, min_tf) > cur_threshold {
                let count = exact_phrase_count(&mut terms_postings, &mut left_pos, &mut right_pos);
                if count > 0 {
                    let score = bm25.score(fn_id, count);
                    if score > cur_threshold {
                        cur_threshold = callback(candidate, score);
                        if max_possible <= cur_threshold {
                            break 'outer;
                        }
                    }
                }
            }

            candidate = terms_postings[0].1.advance();
            if candidate == TERMINATED {
                break 'outer;
            }
        }
        Ok(())
    }
}

#[inline]
fn exact_phrase_count(
    postings: &mut [(u32, SegmentPostings)],
    left: &mut Vec<u32>,
    right: &mut Vec<u32>,
) -> u32 {
    // Fast path for 2-term phrases (most common): count directly without writing back to `left`.
    let (s0, ref mut p0) = postings[0];
    p0.positions_with_offset(s0, left);
    if postings.len() == 2 {
        let (s1, ref mut p1) = postings[1];
        p1.positions_with_offset(s1, right);
        return intersect_count(left, right);
    }

    for (shift, p) in &mut postings[1..] {
        p.positions_with_offset(*shift, right);
        intersect_in_place(left, right);
        if left.is_empty() {
            return 0;
        }
    }
    u32::try_from(left.len()).unwrap_or(u32::MAX)
}

#[inline]
fn intersect_count(left: &[u32], right: &[u32]) -> u32 {
    let mut i = 0usize;
    let mut j = 0usize;
    let mut count = 0u32;
    while i < left.len() && j < right.len() {
        match left[i].cmp(&right[j]) {
            Ordering::Less => i += 1,
            Ordering::Greater => j += 1,
            Ordering::Equal => {
                count += 1;
                i += 1;
                j += 1;
            }
        }
    }
    count
}

#[inline]
fn intersect_in_place(left: &mut Vec<u32>, right: &[u32]) {
    let mut i = 0usize;
    let mut j = 0usize;
    let mut out = 0usize;
    while i < left.len() && j < right.len() {
        match left[i].cmp(&right[j]) {
            Ordering::Less => i += 1,
            Ordering::Greater => j += 1,
            Ordering::Equal => {
                left[out] = left[i];
                out += 1;
                i += 1;
                j += 1;
            }
        }
    }
    left.truncate(out);
}

#[cfg(test)]
mod tests {
    use tantivy::collector::{Count, TopDocs};
    use tantivy::query::PhraseQuery;
    use tantivy::schema::{Schema, TEXT};
    use tantivy::{doc, Index, Term};

    use super::*;

    #[test]
    fn pruning_phrase_matches_tantivy_phrase_query_scores_and_order() {
        let mut sb = Schema::builder();
        let body = sb.add_text_field("body", TEXT);
        let schema = sb.build();
        let index = Index::create_in_ram(schema);
        let mut writer = index.writer_with_num_threads(1, 20_000_000).unwrap();

        for i in 0..500usize {
            let text = match i % 20 {
                0 => "interest rate interest rate interest rate short".to_owned(),
                3 => "interest rate risk in the market today with filler words".to_owned(),
                7 => "interest on debt and rate of return not adjacent".to_owned(),
                11 => "deferred tax assets and deferred tax assets".to_owned(),
                15 => "interest rate exposure and interest rate swap".to_owned(),
                _ => format!("generic filing passage number {i} with interest and some rate"),
            };
            writer.add_document(doc!(body => text)).unwrap();
        }
        writer.commit().unwrap();
        let searcher = index.reader().unwrap().searcher();

        for phrase in [vec!["interest", "rate"], vec!["deferred", "tax", "assets"]] {
            let terms: Vec<(usize, Term)> = phrase
                .iter()
                .enumerate()
                .map(|(i, w)| (i, Term::from_field_text(body, w)))
                .collect();
            let native = PhraseQuery::new_with_offset_and_slop(terms.clone(), 0);
            let pruning = PruningPhraseQuery::new_with_offset(terms);

            assert_eq!(
                searcher.search(&pruning, &Count).unwrap(),
                searcher.search(&native, &Count).unwrap()
            );

            let exp = searcher
                .search(&native, &TopDocs::with_limit(20).order_by_score())
                .unwrap();
            let got = searcher
                .search(&pruning, &TopDocs::with_limit(20).order_by_score())
                .unwrap();
            assert_eq!(got, exp, "mismatch for phrase {phrase:?}");
        }
    }
}
