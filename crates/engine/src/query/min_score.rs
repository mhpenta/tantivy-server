//! Apply the score threshold while matching, before counting or pagination.
use tantivy::query::{EnableScoring, Explanation, Query, Scorer, Weight};
use tantivy::{DocId, DocSet, Score, SegmentReader, TERMINATED};

// A filter can discard the score it exposes, but min_score still needs real
// scores to decide which documents match. A schema alone cannot supply BM25.
pub(super) fn threshold_scoring(scoring: EnableScoring<'_>) -> tantivy::Result<EnableScoring<'_>> {
    match scoring {
        EnableScoring::Enabled { .. } => Ok(scoring),
        EnableScoring::Disabled {
            searcher_opt: Some(searcher),
            ..
        } => Ok(EnableScoring::enabled_from_searcher(searcher)),
        EnableScoring::Disabled {
            searcher_opt: None, ..
        } => Err(tantivy::TantivyError::InvalidArgument(
            "min_score requires a searcher".into(),
        )),
    }
}

/// Wraps any query and drops documents whose score is strictly less than `min_score`.
/// Because filtering happens inside the `Scorer`, `hits.total`, `max_score`,
/// pagination, `search_after`, `scroll`, `collapse`, and `aggs` all stay consistent.
#[derive(Debug)]
pub(crate) struct MinScoreQuery {
    inner: Box<dyn Query>,
    min_score: f64,
}

impl Clone for MinScoreQuery {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.box_clone(),
            min_score: self.min_score,
        }
    }
}

impl MinScoreQuery {
    pub(crate) fn new(inner: Box<dyn Query>, min_score: f64) -> Self {
        Self { inner, min_score }
    }
}

impl Query for MinScoreQuery {
    fn weight(&self, enable_scoring: EnableScoring<'_>) -> tantivy::Result<Box<dyn Weight>> {
        let inner_weight = self.inner.weight(threshold_scoring(enable_scoring)?)?;
        Ok(Box::new(MinScoreWeight {
            inner: inner_weight,
            min_score: self.min_score,
        }))
    }
}

struct MinScoreWeight {
    inner: Box<dyn Weight>,
    min_score: f64,
}

impl Weight for MinScoreWeight {
    fn scorer(&self, reader: &SegmentReader, boost: Score) -> tantivy::Result<Box<dyn Scorer>> {
        let inner = self.inner.scorer(reader, boost)?;
        let mut s = MinScoreScorer {
            inner,
            min_score: self.min_score,
            current_doc: TERMINATED,
            current_score: 0.0,
        };
        s.skip_below_threshold();
        Ok(Box::new(s))
    }

    fn explain(&self, reader: &SegmentReader, doc: DocId) -> tantivy::Result<Explanation> {
        let mut s = self.scorer(reader, 1.0)?;
        if s.seek(doc) != doc {
            return Err(tantivy::TantivyError::InvalidArgument(format!(
                "Document #{doc} does not meet min_score"
            )));
        }
        Ok(Explanation::new("MinScoreQuery", s.score()))
    }
}

struct MinScoreScorer {
    inner: Box<dyn Scorer>,
    min_score: f64,
    current_doc: DocId,
    current_score: Score,
}

impl MinScoreScorer {
    fn skip_below_threshold(&mut self) {
        let mut doc = self.inner.doc();
        while doc != TERMINATED {
            let sc = self.inner.score();
            if (sc as f64) >= self.min_score {
                self.current_doc = doc;
                self.current_score = sc;
                return;
            }
            doc = self.inner.advance();
        }
        self.current_doc = TERMINATED;
        self.current_score = 0.0;
    }
}

impl DocSet for MinScoreScorer {
    fn advance(&mut self) -> DocId {
        if self.current_doc == TERMINATED {
            return TERMINATED;
        }
        self.inner.advance();
        self.skip_below_threshold();
        self.current_doc
    }

    fn seek(&mut self, target: DocId) -> DocId {
        if target <= self.current_doc || self.current_doc == TERMINATED {
            return self.current_doc;
        }
        self.inner.seek(target);
        self.skip_below_threshold();
        self.current_doc
    }

    fn doc(&self) -> DocId {
        self.current_doc
    }

    fn size_hint(&self) -> u32 {
        self.inner.size_hint()
    }
}

impl Scorer for MinScoreScorer {
    fn score(&mut self) -> Score {
        self.current_score
    }
}
