//! Rank shard-local addresses before reading stored documents. The caller
//! retains each pinned reader until every winner has been hydrated.

use super::{
    collect_candidates, hydrate_hit, Candidates, HitContext, HitResult, SearchContext, SortKeys,
    SortOrder, SortValue, TopKHeap,
};
use crate::error::Result;
use std::cmp::Ordering;
use tantivy::{DocAddress, Executor};

#[derive(Clone, Copy)]
pub(crate) enum MergeOrder {
    Search,
    TopHits,
}

struct HitCandidate {
    shard: usize,
    addr: DocAddress,
    keys: SortKeys,
    score: Option<f64>,
    // Explicit distributed sorts already include their ID tie-breaker.
    relevance_id: Option<String>,
}

impl HitCandidate {
    fn compare(&self, other: &Self, sort: &SortOrder, order: MergeOrder) -> Ordering {
        self.keys
            .cmp_with(&other.keys, sort.specs())
            .then_with(|| {
                let shard = self.shard.cmp(&other.shard);
                let id = self.relevance_id.cmp(&other.relevance_id);
                // Ordinary searches use index then ID, top_hits uses ID then
                // input order. Explicit sort ties retain their local order.
                match order {
                    MergeOrder::Search => shard.then(id),
                    MergeOrder::TopHits => id.then(shard),
                }
            })
            .then_with(|| self.addr.cmp(&other.addr))
    }
}

pub(crate) struct CandidatePage<'a> {
    sort: &'a SortOrder,
    order: MergeOrder,
    heap: TopKHeap<HitCandidate>,
    total: u64,
    max_score: Option<f64>,
    expose_sort: bool,
}

impl<'a> CandidatePage<'a> {
    pub(crate) fn new(sort: &'a SortOrder, order: MergeOrder, limit: usize) -> Self {
        Self {
            sort,
            order,
            heap: TopKHeap::new(limit),
            total: 0,
            max_score: None,
            expose_sort: sort.is_explicit(),
        }
    }

    pub(crate) fn collect(
        &mut self,
        shard: usize,
        mut ctx: SearchContext<'_>,
        executor: Option<&Executor>,
    ) -> Result<()> {
        ctx.hit.deadline.check()?;
        self.expose_sort |= ctx.search_after.is_some();
        ctx.track_total_hits = ctx.track_total_hits.remaining(self.total);
        let cmp = |a: &HitCandidate, b: &HitCandidate| a.compare(b, self.sort, self.order);
        let (total, max_score) = match collect_candidates(ctx, executor)? {
            Candidates::Count(n) => (n, None),
            Candidates::Scored { docs, total } => {
                let max = docs.first().map(|(score, _)| f64::from(*score));
                let mut ids = if self.sort.is_explicit() {
                    Vec::new()
                } else {
                    ctx.hit.document_ids(docs.iter().map(|&(_, addr)| addr))?
                }
                .into_iter();
                for (score, addr) in docs {
                    let score = f64::from(score);
                    let relevance_id = ids.next();
                    self.heap.push_with(
                        HitCandidate {
                            shard,
                            addr,
                            score: Some(score),
                            keys: SortKeys::Single(SortValue::F64(score)),
                            relevance_id,
                        },
                        cmp,
                    );
                }
                (total, max)
            }
            Candidates::Sorted(sorted) => {
                for hit in sorted.candidates {
                    self.heap.push_with(
                        HitCandidate {
                            shard,
                            addr: hit.addr,
                            score: ctx.scores.returns_scores().then_some(f64::from(hit.score)),
                            keys: hit.keys,
                            relevance_id: None,
                        },
                        cmp,
                    );
                }
                (sorted.total_matches, sorted.max_score)
            }
        };
        self.total += total;
        if let Some(score) = max_score {
            self.max_score = Some(self.max_score.map_or(score, |m| m.max(score)));
        }
        Ok(())
    }

    pub(crate) fn finish(self, from: usize, contexts: &[HitContext<'_>]) -> Result<HitResult> {
        let candidates = self
            .heap
            .into_sorted_vec(|a, b| a.compare(b, self.sort, self.order));
        let mut hits = Vec::with_capacity(candidates.len().saturating_sub(from));
        let id_key = self
            .sort
            .specs()
            .iter()
            .position(|key| matches!(key, super::SortSpec::Id { .. }));
        for candidate in candidates.into_iter().skip(from) {
            let ctx = contexts[candidate.shard];
            let sort = self.expose_sort.then(|| candidate.keys.into_vec());
            let id = candidate.relevance_id.or_else(|| {
                if !ctx.id_only() {
                    return None;
                }
                match sort.as_ref()?.get(id_key?)? {
                    SortValue::Str(value) => Some(value.clone()),
                    _ => None,
                }
            });
            hits.push(hydrate_hit(ctx, candidate.addr, candidate.score, sort, id)?);
        }
        Ok(HitResult {
            hits,
            total: self.total,
            max_score: self.max_score,
            ..Default::default()
        })
    }
}
