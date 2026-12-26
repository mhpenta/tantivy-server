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
