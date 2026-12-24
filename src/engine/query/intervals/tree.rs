//! Compose positional sources without flattening a child into its parent's terms.
use super::{options::Proximity, posting_size_hint, LeafPostings};
use std::sync::Arc;
use tantivy::query::Scorer;
use tantivy::{DocId, DocSet, Score, TERMINATED};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Rule {
    Empty,
    Term(usize),
    Phrase(Vec<(usize, u32)>),
    Any(Vec<Rule>),
    All(Vec<Rule>, Proximity),
    Filter(Box<Rule>, Relation, Box<Rule>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Relation {
    Before,
    After,
    Containing,
    ContainedBy,
    NotContaining,
    NotContainedBy,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Span {
    start: u32,
    end: u32,
}

impl Span {
    fn width(self) -> u64 {
        u64::from(self.end - self.start) + 1
    }
}

// Sort by right edge, drop duplicates and windows containing a smaller match.
// Both endpoints of the resulting sequence are strictly increasing.
fn minimal(mut spans: Vec<Span>) -> Vec<Span> {
    spans.sort_unstable_by_key(|s| (s.end, std::cmp::Reverse(s.start)));
    let mut last = None;
    spans.retain(|span| {
        if last.is_some_and(|prev| prev >= span.start) {
            return false;
        }
        last = Some(span.start);
        true
    });
    spans
}

impl Rule {
    // A lower bound on the next possible document. Filter references can be
    // absent, especially in negative relations.
    fn candidate(&self, leaves: &[LeafPostings]) -> DocId {
        match self {
            Self::Empty => TERMINATED,
            Self::Term(i) => leaves[*i].doc(),
            Self::Phrase(items) => items
                .iter()
                .map(|(i, _)| leaves[*i].doc())
                .max()
                .unwrap_or(TERMINATED),
            Self::All(items, _) => items
                .iter()
                .map(|r| r.candidate(leaves))
                .max()
                .unwrap_or(TERMINATED),
            Self::Any(items) => items
                .iter()
                .map(|r| r.candidate(leaves))
                .min()
                .unwrap_or(TERMINATED),
            Self::Filter(main, ..) => main.candidate(leaves),
        }
    }

    pub(super) fn cost(&self) -> usize {
        1 + match self {
            Self::Empty | Self::Term(_) => 0,
            Self::Phrase(items) => items.len(),
            Self::All(items, _) | Self::Any(items) => items.iter().map(Self::cost).sum(),
            Self::Filter(a, _, b) => a.cost() + b.cost(),
        }
    }
    fn extent(&self) -> u64 {
        match self {
            Self::Term(_) | Self::Empty => 1,
            Self::Phrase(items) => items.len() as u64,
            Self::All(items, _) => items.iter().map(Self::extent).sum(),
            Self::Any(items) => items.iter().map(Self::extent).min().unwrap_or(1),
            Self::Filter(main, ..) => main.extent(),
        }
    }

    fn spans(&self, positions: &[Vec<u32>]) -> Vec<Span> {
        match self {
            Self::Empty => Vec::new(),
            Self::Term(i) => positions[*i]
                .iter()
                .map(|&p| Span { start: p, end: p })
                .collect(),
            Self::Phrase(items) => {
                let (first, _) = items[0];
                positions[first]
                    .iter()
                    .filter_map(|&start| {
                        let mut end = start;
                        for &(i, delta) in &items[1..] {
                            end = start.checked_add(delta)?;
                            positions[i].binary_search(&end).ok()?;
                        }
                        Some(Span { start, end })
                    })
                    .collect()
            }
            Self::Any(children) => {
                minimal(children.iter().flat_map(|c| c.spans(positions)).collect())
            }
            Self::All(children, proximity) => {
                let mut lists = Vec::new();
                for c in children {
                    let spans = c.spans(positions);
                    if spans.is_empty() {
                        return Vec::new();
                    }
                    lists.push(spans);
                }
                if proximity.ordered {
                    ordered(&lists, proximity.max_gaps)
                } else {
                    unordered(children, &lists, proximity.max_gaps)
                }
            }
            Self::Filter(main, relation, reference) => {
                let mut spans = main.spans(positions);
                if !spans.is_empty() {
                    let refs = reference.spans(positions);
                    spans.retain(|&s| relation.accepts(s, &refs));
                }
                spans
            }
        }
    }
}

impl Relation {
    fn accepts(self, s: Span, refs: &[Span]) -> bool {
        match self {
            // Elasticsearch 8.13 clamps the position before the first token to zero.
            Self::Before => refs
                .last()
                .is_some_and(|r| s.end <= r.start.saturating_sub(1)),
            Self::After => refs.first().is_some_and(|r| s.start > r.end),
            Self::NotContaining => {
                // ES 8.13 skips references strictly earlier at both edges.
                // A reference covering the candidate also excludes it here.
                let i = refs.partition_point(|r| r.start < s.start && r.end < s.end);
                refs.get(i).is_none_or(|r| r.start > s.end)
            }
            Self::Containing => {
                let i = refs.partition_point(|r| r.start < s.start);
                refs.get(i).is_some_and(|r| r.end <= s.end)
            }
            Self::ContainedBy | Self::NotContainedBy => {
                let i = refs.partition_point(|r| r.end < s.end);
                refs.get(i).is_some_and(|r| r.start <= s.start) != (self == Self::NotContainedBy)
            }
        }
    }
}

// Extend the latest non-overlapping prefix for each right edge. Retain child
// widths so gaps internal to a child aren't charged again to its parent.
fn ordered(lists: &[Vec<Span>], max_gaps: Option<u32>) -> Vec<Span> {
    let mut windows: Vec<_> = lists[0].iter().map(|&s| (s, s.width())).collect();
    for list in &lists[1..] {
        let mut i = 0;
        let mut next = Vec::new();
        for &right in list {
            while i < windows.len() && windows[i].0.end < right.start {
                i += 1;
            }
            if i == 0 {
                continue;
            }
            let (left, width) = windows[i - 1];
            next.push((
                Span {
                    start: left.start,
                    end: right.end,
                },
                width + right.width(),
            ));
        }
        if next.is_empty() {
            return vec![];
        }
        windows = next;
    }
    minimal(
        windows
            .into_iter()
            .filter_map(|(s, width)| {
                max_gaps
                    .is_none_or(|n| s.width() <= width + u64::from(n))
                    .then_some(s)
            })
            .collect(),
    )
}

// Sweep one cursor per child. Equal children consume distinct occurrences.
// Each step advances at least one cursor, avoiding a Cartesian product.
fn unordered(children: &[Rule], lists: &[Vec<Span>], max_gaps: Option<u32>) -> Vec<Span> {
    let mut cursors = vec![0; lists.len()];
    let mut previous = Vec::new();
    for (i, child) in children.iter().enumerate() {
        previous.push(children[..i].iter().rposition(|c| c == child));
    }
    let mut out = Vec::new();
    loop {
        let mut start = u32::MAX;
        let mut end = 0;
        let mut width = 0;
        let mut earliest = 0;
        for (i, list) in lists.iter().enumerate() {
            if let Some(p) = previous[i] {
                cursors[i] = cursors[i].max(cursors[p] + 1);
            }
            let Some(&s) = list.get(cursors[i]) else {
                return minimal(out);
            };
            if s.start < start {
                start = s.start;
                earliest = i;
            }
            end = end.max(s.end);
            width += s.width();
        }
        let span = Span { start, end };
        if max_gaps.is_none_or(|n| span.width() <= width + u64::from(n)) {
            out.push(span);
        }
        cursors[earliest] += 1;
    }
}

pub(super) struct TreeScorer {
    rule: Arc<Rule>,
    leaves: Vec<LeafPostings>,
    positions: Vec<Vec<u32>>,
    scratch: Vec<u32>,
    doc: DocId,
    boost: Score,
    score: Score,
}
impl TreeScorer {
    pub(super) fn new(rule: Arc<Rule>, leaves: Vec<LeafPostings>, boost: Score) -> Self {
        let mut scorer = Self {
            rule,
            positions: vec![Vec::new(); leaves.len()],
            leaves,
            scratch: vec![],
            doc: 0,
            boost,
            score: 0.,
        };
        scorer.align(0);
        scorer
    }
    fn align(&mut self, mut target: DocId) -> DocId {
        while target != TERMINATED {
            for leaf in &mut self.leaves {
                leaf.seek(target);
            }
            let candidate = self.rule.candidate(&self.leaves);
            if candidate != target {
                target = candidate;
                continue;
            }
            for (leaf, positions) in self.leaves.iter_mut().zip(&mut self.positions) {
                leaf.fill_positions(target, positions, &mut self.scratch);
            }
            let hits = self.rule.spans(&self.positions);
            if !hits.is_empty() {
                let extent = self.rule.extent();
                let freq: f64 = hits
                    .iter()
                    .map(|s| 1. / (1 + s.width().saturating_sub(extent)) as f64)
                    .sum();
                self.score = self.boost * (freq / (1. + freq)) as Score;
                break;
            }
            target += 1;
        }
        self.doc = target;
        target
    }
}
impl DocSet for TreeScorer {
    fn doc(&self) -> DocId {
        self.doc
    }
    fn advance(&mut self) -> DocId {
        self.align(self.doc.saturating_add(1))
    }
    fn seek(&mut self, target: DocId) -> DocId {
        if target <= self.doc {
            self.doc
        } else {
            self.align(target)
        }
    }
    fn size_hint(&self) -> u32 {
        posting_size_hint(
            self.leaves
                .iter()
                .flat_map(|l| l.postings.iter().map(DocSet::size_hint)),
        )
    }
}
impl Scorer for TreeScorer {
    fn score(&mut self) -> Score {
        self.score
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn relation_edges_match_the_elasticsearch_8_13_overlap_cases() {
        let pair = Span { start: 0, end: 1 };
        let first = Span { start: 0, end: 0 };
        let second = Span { start: 1, end: 1 };
        let next = Span { start: 1, end: 2 };
        assert!(Relation::Before.accepts(first, &[pair]));
        assert!(!Relation::Before.accepts(second, &[next]));
        assert!(!Relation::NotContaining.accepts(second, &[pair]));
        assert!(!Relation::NotContaining.accepts(pair, &[next]));
        assert!(Relation::NotContaining.accepts(next, &[pair]));
        assert!(Relation::Containing.accepts(pair, &[second]));
    }
}
