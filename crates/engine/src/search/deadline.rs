//! Bound CPU work after the async caller stops waiting. Only timed searches
//! wrap the Tantivy query, so untimed searches retain native weight shortcuts.

use std::time::{Duration, Instant};
use tantivy::query::{EnableScoring, Explanation, Query, Scorer, Weight};
use tantivy::{DocId, DocSet, Score, SegmentReader, Term, COLLECT_BLOCK_BUFFER_LEN, TERMINATED};

use crate::error::{AppError, Result};

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Deadline(Option<Instant>);

impl Deadline {
    pub(crate) fn new(timeout: Option<Duration>) -> Self {
        Self(timeout.and_then(|ttl| Instant::now().checked_add(ttl)))
    }

    pub(crate) fn check(self) -> Result<()> {
        if self.0.is_some_and(|until| Instant::now() >= until) {
            return Err(AppError::Timeout);
        }
        Ok(())
    }

    pub(super) fn query(self, inner: Box<dyn Query>) -> Box<dyn Query> {
        match self.0 {
            Some(until) => Box::new(TimedQuery { inner, until }),
            None => inner,
        }
    }

    pub(crate) fn weight(self, inner: Box<dyn Weight>) -> Box<dyn Weight> {
        match self.0 {
            Some(until) => Box::new(TimedWeight { inner, until }),
            None => inner,
        }
    }
}

#[derive(Debug)]
struct TimedQuery {
    inner: Box<dyn Query>,
    until: Instant,
}

impl Clone for TimedQuery {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.box_clone(),
            until: self.until,
        }
    }
}

impl Query for TimedQuery {
    fn weight(&self, scoring: EnableScoring<'_>) -> tantivy::Result<Box<dyn Weight>> {
        Ok(Box::new(TimedWeight {
            inner: self.inner.weight(scoring)?,
            until: self.until,
        }))
    }

    fn query_terms<'a>(&'a self, visitor: &mut dyn FnMut(&'a Term, bool)) {
        self.inner.query_terms(visitor);
    }
}

struct TimedWeight {
    inner: Box<dyn Weight>,
    until: Instant,
}

impl Weight for TimedWeight {
    fn scorer(&self, reader: &SegmentReader, boost: Score) -> tantivy::Result<Box<dyn Scorer>> {
        if Instant::now() >= self.until {
            return Ok(Box::new(tantivy::query::EmptyScorer));
        }
        Ok(Box::new(TimedScorer {
            inner: self.inner.scorer(reader, boost)?,
            until: self.until,
            remaining: COLLECT_BLOCK_BUFFER_LEN,
        }))
    }

    fn explain(&self, reader: &SegmentReader, doc: DocId) -> tantivy::Result<Explanation> {
        self.inner.explain(reader, doc)
    }
}

// DocSet cannot return a timeout error. End iteration at a block boundary
// and have the caller check the same monotonic deadline before using results.
struct TimedScorer {
    inner: Box<dyn Scorer>,
    until: Instant,
    remaining: usize,
}

impl TimedScorer {
    fn can_continue(&mut self) -> bool {
        if self.remaining == 0 || Instant::now() >= self.until {
            self.remaining = 0;
            return false;
        }
        self.remaining = COLLECT_BLOCK_BUFFER_LEN;
        true
    }
}

impl DocSet for TimedScorer {
    fn advance(&mut self) -> DocId {
        if self.remaining <= 1 && !self.can_continue() {
            return TERMINATED;
        }
        self.remaining -= 1;
        self.inner.advance()
    }

    fn seek(&mut self, target: DocId) -> DocId {
        if self.can_continue() {
            self.inner.seek(target)
        } else {
            TERMINATED
        }
    }

    fn fill_buffer(&mut self, buf: &mut [DocId; COLLECT_BLOCK_BUFFER_LEN]) -> usize {
        if self.can_continue() {
            self.inner.fill_buffer(buf)
        } else {
            0
        }
    }

    fn doc(&self) -> DocId {
        if self.remaining == 0 {
            TERMINATED
        } else {
            self.inner.doc()
        }
    }

    fn size_hint(&self) -> u32 {
        self.inner.size_hint()
    }
}

impl Scorer for TimedScorer {
    fn score(&mut self) -> Score {
        self.inner.score()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tantivy::query::{AllQuery, AllScorer};

    fn expired() -> TimedScorer {
        TimedScorer {
            inner: Box::new(AllScorer::new(1024)),
            until: Instant::now() - Duration::from_secs(1),
            remaining: COLLECT_BLOCK_BUFFER_LEN,
        }
    }

    #[test]
    fn expired_scorers_stop_scalar_buffered_and_seek_traversals() {
        let mut scalar = expired();
        for _ in 0..COLLECT_BLOCK_BUFFER_LEN {
            scalar.advance();
        }
        assert_eq!(scalar.doc(), TERMINATED);
        assert!(scalar.inner.doc() < COLLECT_BLOCK_BUFFER_LEN as u32);
        assert_eq!(scalar.advance(), TERMINATED);
        let mut buffered = expired();
        assert_eq!(buffered.fill_buffer(&mut [0; COLLECT_BLOCK_BUFFER_LEN]), 0);
        assert_eq!(buffered.doc(), TERMINATED);
        assert_eq!(buffered.inner.doc(), 0);
        let mut seek = expired();
        assert_eq!(seek.seek(250), TERMINATED);
        assert_eq!(seek.inner.doc(), 0);
        assert!(matches!(
            Deadline(Some(seek.until)).check(),
            Err(AppError::Timeout)
        ));
    }

    #[test]
    fn untimed_searches_keep_the_native_query() {
        let query = Deadline::default().query(Box::new(AllQuery));
        assert!(query.is::<AllQuery>());
    }
}
