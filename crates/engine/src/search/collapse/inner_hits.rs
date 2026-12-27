use std::cmp::Ordering;
use std::collections::HashMap;

use super::options::InnerHitsSpec;
use super::{visit_collapsed, CollapseKey, CollapseSpec, GroupMember, GroupState, InnerHits};
use crate::error::Result;
use crate::search::{
    hydrate_hit, page_ids, HighlightContext, HitContext, HitSource, SearchContext,
    SegmentSortReaders, SortKeys, SortSpec, TopKHeap,
};

// Revisit only the requested groups for inner ranking, including members
// that preceded the winning head. Never retain every matching passage.
pub(super) fn collect(
    contexts: &[SearchContext<'_>],
    collapse: &CollapseSpec,
    compute_score: bool,
    page: &[(CollapseKey, GroupState)],
) -> Result<Vec<Vec<InnerPage>>> {
    if page.is_empty() || collapse.inner_hits.is_empty() {
        return Ok(Vec::new());
    }

    // Keep the heaps in page order. The lookup borrows the keys only for
    // this pass, so hydration can move each winning key into its hit.
    let mut inner: Vec<Vec<InnerPage>> = page
        .iter()
        .map(|_| collapse.inner_hits.iter().map(InnerPage::new).collect())
        .collect();
    let mut by_key: HashMap<_, _> = page.iter().map(|(key, _)| key).zip(&mut inner).collect();
    visit_collapsed(
        contexts,
        collapse,
        compute_score,
        true,
        |key, member, readers| {
            if let Some(pages) = by_key.get_mut(&key) {
                for ((page, ih), reader) in pages.iter_mut().zip(&collapse.inner_hits).zip(readers)
                {
                    page.push(member, ih, reader)?;
                }
            }
            Ok(())
        },
    )?;
    Ok(inner)
}

type RankedMember = (GroupMember, SortKeys);

pub(super) struct InnerPage {
    total: u64,
    max_score: Option<f64>,
    best: TopKHeap<RankedMember>,
}
impl InnerPage {
    fn new(ih: &InnerHitsSpec) -> Self {
        Self {
            total: 0,
            max_score: None,
            best: TopKHeap::new(if ih.size == 0 { 0 } else { ih.from + ih.size }),
        }
    }
    fn compare(a: &RankedMember, b: &RankedMember, ih: &InnerHitsSpec) -> Ordering {
        a.1.cmp_with(&b.1, ih.sort.specs())
            .then_with(|| a.0.key().cmp(&b.0.key()))
    }
    fn push(
        &mut self,
        member: GroupMember,
        ih: &InnerHitsSpec,
        reader: &SegmentSortReaders,
    ) -> Result<()> {
        self.total += 1;
        if SortSpec::includes_score(ih.sort.specs()) {
            let score = member.score as f64;
            self.max_score = Some(self.max_score.map_or(score, |m| m.max(score)));
        }
        if ih.size != 0 {
            let keys = reader.extract_sort_keys(member.addr.doc_id, member.score)?;
            self.best
                .push_with((member, keys), |a, b| Self::compare(a, b, ih));
        }
        Ok(())
    }
    pub(super) fn finish(
        self,
        contexts: &[SearchContext<'_>],
        ih: &InnerHitsSpec,
    ) -> Result<InnerHits<HitSource>> {
        let Self {
            total,
            max_score,
            best,
        } = self;
        let expose_score = SortSpec::includes_score(ih.sort.specs());
        let ranked = best.into_sorted_vec(|a, b| Self::compare(a, b, ih));
        let reader = |shard: usize| HitContext {
            source_filter: &ih.source_filter,
            highlight: ih
                .highlight
                .as_ref()
                .zip(contexts[shard].collapse)
                .map(|(request, (_, spec))| HighlightContext { request, spec }),
            ..contexts[shard].hit
        };
        let mut ids = page_ids(
            reader,
            ranked
                .iter()
                .skip(ih.from)
                .take(ih.size)
                .map(|(member, _)| (member.shard, member.addr)),
        )?;
        let page = ranked.into_iter().skip(ih.from).take(ih.size);
        let mut hits = Vec::with_capacity(page.len());
        for (member, keys) in page {
            let GroupMember { shard, addr, score } = member;
            let hit_score = if expose_score {
                Some(score as f64)
            } else {
                None
            };
            let sort_out = if ih.sort.is_explicit() {
                Some(keys.into_vec())
            } else {
                None
            };
            hits.push(hydrate_hit(
                reader(shard),
                addr,
                hit_score,
                sort_out,
                ids.next(),
            )?);
        }
        Ok(InnerHits {
            total,
            max_score,
            hits,
        })
    }
}
