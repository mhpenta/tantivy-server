//! Count on one pinned index using the same executor policy as a hit search.

use std::borrow::Borrow;
use std::sync::Arc;

use super::{run_search_with_executor, segment_executor, InFlightGuard, ScoringCollector};
use crate::error::Result;
use crate::{
    index::{ManagedIndex, PinnedReader},
    query::compile_query,
    Query,
};
use chrono::Utc;
use tantivy::{collector::Count, query::AllQuery};

/// Number of live matches needed to prove the public total. For a
/// threshold of N, match N + 1 distinguishes equality from a lower bound.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CountMode {
    Off,
    Exact,
    UpTo(u64),
}

impl From<super::TrackTotalHits> for CountMode {
    fn from(request: super::TrackTotalHits) -> Self {
        use super::TrackTotalHits::{Enabled, Threshold};
        match request {
            Enabled(false) | Threshold(0) => Self::Off,
            Enabled(true) | Threshold(u64::MAX) => Self::Exact,
            Threshold(n) => Self::UpTo(n + 1),
        }
    }
}

impl CountMode {
    pub(crate) fn enabled(self) -> bool {
        self != Self::Off
    }

    pub(super) fn remaining(self, observed: u64) -> Self {
        match self {
            Self::UpTo(stop) if observed >= stop => Self::Off,
            Self::UpTo(stop) => Self::UpTo(stop - observed),
            mode => mode,
        }
    }
}

impl ManagedIndex {
    /// Count matches for an owned query, or all documents for `None`.
    ///
    /// # Errors
    /// Returns an error if the reader is unavailable or the query cannot
    /// be compiled or evaluated against this index.
    pub async fn count(&self, query: Option<Query>) -> Result<u64> {
        self.count_at(query, Utc::now().timestamp_millis()).await
    }

    pub(crate) async fn count_at(
        &self,
        query: Option<impl Borrow<Query> + Send + 'static>,
        now_ms: i64,
    ) -> Result<u64> {
        let PinnedReader {
            searcher,
            index,
            cache,
        } = self.pinned_reader().await?;
        let schema = Arc::clone(&self.schema);
        let in_flight = Arc::clone(&self.in_flight_searches);
        crate::blocking(move || {
            let (_guard, active) = InFlightGuard::enter(&in_flight);
            let exec_opt = segment_executor(active, searcher.segment_readers().len());
            let count = match query.as_ref().map(Borrow::borrow) {
                Some(q) => {
                    let compiled = compile_query(q, &schema, &index, Some(&cache), false, now_ms)?;
                    compiled.execute(|query| {
                        Ok(if q.needs_scoring_for_filter() {
                            run_search_with_executor(
                                &searcher,
                                query,
                                &ScoringCollector(Count),
                                exec_opt.as_ref(),
                            )? as u64
                        } else {
                            run_search_with_executor(&searcher, query, &Count, exec_opt.as_ref())?
                                as u64
                        })
                    })?
                }
                None => run_search_with_executor(&searcher, &AllQuery, &Count, exec_opt.as_ref())?
                    as u64,
            };
            Ok(count)
        })
        .await
    }
}

/// One live match beyond the threshold distinguishes an exact total from
/// a lower bound. Do not finish the segment or open later ones once proven.
pub(super) fn count_up_to(ctx: super::SearchContext<'_>, stop: u64) -> Result<u64> {
    use tantivy::query::EnableScoring;
    use tantivy::COLLECT_BLOCK_BUFFER_LEN;

    let searcher = ctx.hit.searcher;
    let weight = ctx.query.weight(if ctx.scores.requires_scoring() {
        EnableScoring::enabled_from_searcher(searcher)
    } else {
        EnableScoring::disabled_from_searcher(searcher)
    })?;
    let mut docs = [0; COLLECT_BLOCK_BUFFER_LEN];
    let mut total = 0u64;
    for segment in searcher.segment_readers() {
        ctx.hit.deadline.check()?;
        let mut scorer = weight.scorer(segment, 1.0)?;
        let alive = segment.alive_bitset();
        loop {
            let n = scorer.fill_buffer(&mut docs);
            if n == 0 {
                break;
            }
            total += match alive {
                Some(bits) => docs[..n].iter().filter(|&&d| bits.is_alive(d)).count() as u64,
                None => n as u64,
            };
            if total >= stop {
                return Ok(stop);
            }
        }
    }
    Ok(total)
}
