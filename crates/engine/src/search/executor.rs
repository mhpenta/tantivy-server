//! Share a segment executor while limiting nested parallelism across requests.

use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, OnceLock,
};

use tantivy::collector::{Collector, SegmentCollector};
use tantivy::query::{EnableScoring, Query};
use tantivy::{Executor, Searcher, SegmentOrdinal, SegmentReader};

fn search_parallelism() -> usize {
    static CPUS: OnceLock<usize> = OnceLock::new();
    *CPUS.get_or_init(|| {
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(2)
    })
}

fn shared_search_executor() -> Option<Executor> {
    static EXEC: OnceLock<Option<Executor>> = OnceLock::new();
    EXEC.get_or_init(|| {
        let cpus = search_parallelism();
        if cpus <= 1 {
            return None;
        }
        Executor::multi_thread(cpus.clamp(2, 8), "tantivy-search-").ok()
    })
    .clone()
}

fn adaptive_multithread_limit() -> usize {
    (search_parallelism() / 2).max(1)
}

// Avoid queueing behind other requests when there is already enough concurrency.
pub(crate) fn segment_executor(active: usize, segments: usize) -> Option<Executor> {
    if segments > 1 && active <= adaptive_multithread_limit() {
        shared_search_executor()
    } else {
        None
    }
}

pub(crate) struct InFlightGuard(Arc<AtomicUsize>);

impl InFlightGuard {
    pub(crate) fn enter(counter: &Arc<AtomicUsize>) -> (Self, usize) {
        let active = counter.fetch_add(1, Ordering::AcqRel) + 1;
        (Self(Arc::clone(counter)), active)
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Wrapper around any Tantivy `Collector` that forces `requires_scoring() == true`
/// so queries that filter by score (`min_score`, `function_score`) always receive
/// real BM25 scores even during `Count` or `AggregationCollector` execution.
pub(crate) struct ScoringCollector<C>(pub(crate) C);

impl<C: Collector> Collector for ScoringCollector<C> {
    type Fruit = C::Fruit;
    type Child = C::Child;

    fn for_segment(
        &self,
        segment_local_id: SegmentOrdinal,
        segment: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        self.0.for_segment(segment_local_id, segment)
    }

    fn requires_scoring(&self) -> bool {
        true
    }

    fn merge_fruits(
        &self,
        segment_fruits: Vec<<Self::Child as SegmentCollector>::Fruit>,
    ) -> tantivy::Result<Self::Fruit> {
        self.0.merge_fruits(segment_fruits)
    }
}

/// Runs a Tantivy collector using `executor` when provided (multi-threaded segment fan-out)
/// or falls back to the index's default single-threaded executor.
pub(crate) fn run_search_with_executor<C: Collector>(
    searcher: &Searcher,
    query: &dyn Query,
    collector: &C,
    executor: Option<&Executor>,
) -> tantivy::Result<C::Fruit> {
    match executor {
        Some(exec) => {
            let enabled_scoring = if collector.requires_scoring() {
                EnableScoring::enabled_from_searcher(searcher)
            } else {
                EnableScoring::disabled_from_searcher(searcher)
            };
            searcher.search_with_executor(query, collector, exec, enabled_scoring)
        }
        None => searcher.search(query, collector),
    }
}
