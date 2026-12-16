use std::cmp::Ordering;

use tantivy::postings::{Postings, SegmentPostings};
use tantivy::query::{EmptyScorer, EnableScoring, Explanation, Query, Scorer, Weight};
use tantivy::schema::{Field, IndexRecordOption};
use tantivy::{DocId, DocSet, Score, SegmentReader, Term, TERMINATED};

/// Leaf inside an ES `intervals` rule: either an exact analyzed term or a literal prefix.
#[derive(Debug, Clone)]
pub enum IntervalLeafTerm {
    Exact(Term),
    Prefix {
        field: Field,
        prefix: String,
        max_expansions: usize,
    },
}

/// Custom Tantivy `Query` implementing Elasticsearch `intervals` proximity & ordered matching:
/// - `ordered = true, max_gaps = N`: terms must appear in order with at most `N` intervening gaps.
/// - `ordered = false, max_gaps = N`: all terms must appear within a window whose total gaps
///   (`max_pos - min_pos + 1 - k`) is `<= N` (unordered proximity search).
#[derive(Debug, Clone)]
pub struct IntervalsQuery {
    pub field: Field,
    pub leaves: Vec<IntervalLeafTerm>,
    pub ordered: bool,
    pub max_gaps: u32,
    pub boost: Score,
}

impl IntervalsQuery {
    pub fn new(
        field: Field,
        leaves: Vec<IntervalLeafTerm>,
        ordered: bool,
        max_gaps: u32,
        boost: Score,
    ) -> Self {
        Self {
            field,
            leaves,
            ordered,
            max_gaps,
            boost,
        }
    }
}

impl Query for IntervalsQuery {
    fn weight(&self, _enable_scoring: EnableScoring<'_>) -> tantivy::Result<Box<dyn Weight>> {
        Ok(Box::new(IntervalsWeight {
            field: self.field,
            leaves: self.leaves.clone(),
            ordered: self.ordered,
            max_gaps: self.max_gaps,
            boost: self.boost,
        }))
    }
}

struct IntervalsWeight {
    field: Field,
    leaves: Vec<IntervalLeafTerm>,
    ordered: bool,
    max_gaps: u32,
    boost: Score,
}

impl Weight for IntervalsWeight {
    fn scorer(&self, reader: &SegmentReader, boost: Score) -> tantivy::Result<Box<dyn Scorer>> {
        if self.leaves.is_empty() {
            return Ok(Box::new(EmptyScorer));
        }
        let inv = reader.inverted_index(self.field)?;
        let mut leaf_postings = Vec::with_capacity(self.leaves.len());

        for leaf in &self.leaves {
            let mut postings_list = Vec::new();
            match leaf {
                IntervalLeafTerm::Exact(term) => {
                    if let Some(p) =
                        inv.read_postings(term, IndexRecordOption::WithFreqsAndPositions)?
                    {
                        if p.doc() != TERMINATED {
                            postings_list.push(p);
                        }
                    }
                }
                IntervalLeafTerm::Prefix {
                    field,
                    prefix,
                    max_expansions,
                } => {
                    let prefix_bytes = prefix.as_bytes();
                    let mut stream = inv.terms().range().ge(prefix_bytes).into_stream()?;
                    let mut expanded = 0usize;
                    while stream.advance() && expanded < *max_expansions {
                        let term_bytes = stream.key();
                        if !term_bytes.starts_with(prefix_bytes) {
                            break;
                        }
                        let term = Term::from_field_bytes(*field, term_bytes);
                        if let Some(p) =
                            inv.read_postings(&term, IndexRecordOption::WithFreqsAndPositions)?
                        {
                            if p.doc() != TERMINATED {
                                postings_list.push(p);
                                expanded += 1;
                            }
                        }
                    }
                }
            }
            if postings_list.is_empty() {
                return Ok(Box::new(EmptyScorer));
            }
            leaf_postings.push(LeafPostings::new(postings_list));
        }

        let mut scorer = IntervalsScorer::new(
            leaf_postings,
            self.ordered,
            self.max_gaps,
            self.boost * boost,
        );
        scorer.find_first_match();
        Ok(Box::new(scorer))
    }

    fn explain(&self, reader: &SegmentReader, doc: DocId) -> tantivy::Result<Explanation> {
        let mut scorer = self.scorer(reader, 1.0)?;
        if scorer.seek(doc) != doc {
            return Err(tantivy::TantivyError::InvalidArgument(format!(
                "Document #{doc} does not match intervals query"
            )));
        }
        Ok(Explanation::new("IntervalsQuery", scorer.score()))
    }
}

/// Union of one or more `SegmentPostings` representing a single interval leaf.
struct LeafPostings {
    postings: Vec<SegmentPostings>,
    current_doc: DocId,
}

impl LeafPostings {
    fn new(postings: Vec<SegmentPostings>) -> Self {
        let current_doc = postings
            .iter()
            .map(|p| p.doc())
            .min()
            .unwrap_or(TERMINATED);
        Self {
            postings,
            current_doc,
        }
    }

    #[inline]
    fn doc(&self) -> DocId {
        self.current_doc
    }

    #[inline]
    fn seek(&mut self, target: DocId) -> DocId {
        if self.current_doc >= target || self.current_doc == TERMINATED {
            return self.current_doc;
        }
        let mut min_doc = TERMINATED;
        for p in &mut self.postings {
            let mut d = p.doc();
            if d < target {
                d = p.seek(target);
            }
            if d < min_doc {
                min_doc = d;
            }
        }
        self.current_doc = min_doc;
        min_doc
    }

    #[inline]
    fn advance(&mut self) -> DocId {
        if self.current_doc == TERMINATED {
            return TERMINATED;
        }
        let next_target = self.current_doc.saturating_add(1);
        self.seek(next_target)
    }

    fn fill_positions(&mut self, doc: DocId, out: &mut Vec<u32>, scratch: &mut Vec<u32>) {
        out.clear();
        if self.postings.len() == 1 {
            if self.postings[0].doc() == doc {
                self.postings[0].positions(out);
            }
            return;
        }
        for p in &mut self.postings {
            if p.doc() == doc {
                scratch.clear();
                p.positions(scratch);
                out.extend_from_slice(scratch);
            }
        }
        out.sort_unstable();
        out.dedup();
    }
}

struct IntervalsScorer {
    leaves: Vec<LeafPostings>,
    ordered: bool,
    max_gaps: u32,
    boost: Score,
    current_doc: DocId,
    current_score: Score,
    pos_bufs: Vec<Vec<u32>>,
    scratch: Vec<u32>,
    idx_buf: Vec<usize>,
}

impl IntervalsScorer {
    fn new(leaves: Vec<LeafPostings>, ordered: bool, max_gaps: u32, boost: Score) -> Self {
        let k = leaves.len();
        Self {
            leaves,
            ordered,
            max_gaps,
            boost,
            current_doc: TERMINATED,
            current_score: 0.0,
            pos_bufs: (0..k).map(|_| Vec::with_capacity(16)).collect(),
            scratch: Vec::with_capacity(16),
            idx_buf: vec![0; k],
        }
    }

    fn find_first_match(&mut self) {
        let start = self
            .leaves
            .iter()
            .map(|l| l.doc())
            .max()
            .unwrap_or(TERMINATED);
        if start == TERMINATED {
            self.current_doc = TERMINATED;
            return;
        }
        self.align_and_verify(start);
    }

    /// Leapfrog-intersect all leaves starting at `target`, then verify interval positions.
    fn align_and_verify(&mut self, mut candidate: DocId) -> DocId {
        let k = self.leaves.len();
        loop {
            if candidate == TERMINATED {
                self.current_doc = TERMINATED;
                self.current_score = 0.0;
                return TERMINATED;
            }

            // Intersect all leaves at `candidate`.
            let mut aligned = true;
            for i in 0..k {
                let d = self.leaves[i].seek(candidate);
                match d.cmp(&candidate) {
                    Ordering::Equal => {}
                    Ordering::Greater => {
                        candidate = d;
                        aligned = false;
                        break;
                    }
                    Ordering::Less => unreachable!("seek cannot return < candidate"),
                }
            }
            if !aligned {
                continue;
            }

            // All leaves are positioned at `candidate`. Load positions and test intervals.
            if k == 1 {
                self.leaves[0].fill_positions(candidate, &mut self.pos_bufs[0], &mut self.scratch);
                let tf = self.pos_bufs[0].len() as f32;
                if tf > 0.0 {
                    self.current_doc = candidate;
                    self.current_score = self.boost * (tf / (tf + 1.2));
                    return candidate;
                }
            } else {
                let mut any_empty = false;
                for i in 0..k {
                    self.leaves[i].fill_positions(
                        candidate,
                        &mut self.pos_bufs[i],
                        &mut self.scratch,
                    );
                    if self.pos_bufs[i].is_empty() {
                        any_empty = true;
                        break;
                    }
                }
                if !any_empty {
                    let matches = if self.ordered {
                        count_ordered_intervals(&self.pos_bufs, self.max_gaps)
                    } else {
                        count_unordered_intervals(&self.pos_bufs, self.max_gaps, &mut self.idx_buf)
                    };
                    if matches > 0 {
                        let tf = matches as f32;
                        self.current_doc = candidate;
                        self.current_score = self.boost * (tf / (tf + 1.2));
                        return candidate;
                    }
                }
            }

            // Candidate doc failed positional check; advance past it.
            candidate = self.leaves[0].advance();
        }
    }
}

impl DocSet for IntervalsScorer {
    fn advance(&mut self) -> DocId {
        if self.current_doc == TERMINATED {
            return TERMINATED;
        }
        let next = self.leaves[0].advance();
        self.align_and_verify(next)
    }

    fn seek(&mut self, target: DocId) -> DocId {
        if target <= self.current_doc || self.current_doc == TERMINATED {
            return self.current_doc;
        }
        self.align_and_verify(target)
    }

    #[inline]
    fn doc(&self) -> DocId {
        self.current_doc
    }

    fn size_hint(&self) -> u32 {
        self.leaves
            .iter()
            .map(|l| l.postings.iter().map(|p| p.size_hint()).sum::<u32>())
            .min()
            .unwrap_or(0)
    }
}

impl Scorer for IntervalsScorer {
    #[inline]
    fn score(&mut self) -> Score {
        self.current_score
    }
}

/// Count valid ordered intervals `p_0 < p_1 < ... < p_{k-1}` where
/// `(p_{k-1} - p_0) - (k - 1) <= max_gaps`.
fn count_ordered_intervals(lists: &[Vec<u32>], max_gaps: u32) -> u32 {
    let k = lists.len();
    let max_span = (k as u32 - 1).saturating_add(max_gaps);
    let mut count = 0u32;

    'outer: for &start_pos in &lists[0] {
        let mut prev = start_pos;
        for list in &lists[1..] {
            let idx = list.partition_point(|&p| p <= prev);
            if idx >= list.len() {
                break 'outer;
            }
            prev = list[idx];
            if prev - start_pos > max_span {
                continue 'outer;
            }
        }
        if prev - start_pos <= max_span {
            count += 1;
        }
    }
    count
}

/// Count valid unordered intervals picking one distinct position from each leaf such that
/// `max(p) - min(p) - (k - 1) <= max_gaps`.
fn count_unordered_intervals(lists: &[Vec<u32>], max_gaps: u32, idxs: &mut [usize]) -> u32 {
    let k = lists.len();
    let max_span = (k as u32 - 1).saturating_add(max_gaps);
    for idx in idxs.iter_mut() {
        *idx = 0;
    }
    let mut count = 0u32;

    loop {
        let mut min_i = 0usize;
        let mut min_val = lists[0][idxs[0]];
        let mut max_val = min_val;

        for i in 1..k {
            let v = lists[i][idxs[i]];
            if v < min_val {
                min_val = v;
                min_i = i;
            }
            if v > max_val {
                max_val = v;
            }
        }

        // Check if two leaves point to the exact same token position (e.g. duplicate term or overlapping prefix).
        let mut duplicate_i: Option<usize> = None;
        'dup: for i in 0..k {
            let vi = lists[i][idxs[i]];
            for j in (i + 1)..k {
                if vi == lists[j][idxs[j]] {
                    // Advance whichever of (i, j) has a next position; prefer advancing the one with smaller next pos.
                    let next_i = lists[i].get(idxs[i] + 1).copied().unwrap_or(u32::MAX);
                    let next_j = lists[j].get(idxs[j] + 1).copied().unwrap_or(u32::MAX);
                    duplicate_i = Some(if next_i <= next_j { i } else { j });
                    break 'dup;
                }
            }
        }

        if let Some(advance_i) = duplicate_i {
            idxs[advance_i] += 1;
            if idxs[advance_i] >= lists[advance_i].len() {
                break;
            }
            continue;
        }

        if max_val - min_val <= max_span {
            count += 1;
        }

        idxs[min_i] += 1;
        if idxs[min_i] >= lists[min_i].len() {
            break;
        }
    }
    count
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordered_intervals_gaps() {
        let lists = vec![vec![1, 10], vec![2, 15], vec![3, 18]];
        assert_eq!(count_ordered_intervals(&lists, 0), 1); // [1,2,3]
        assert_eq!(count_ordered_intervals(&lists, 6), 2); // [1,2,3] and [10,15,18] (span 8, gaps 6)
        assert_eq!(count_ordered_intervals(&lists, 5), 1);
    }

    #[test]
    fn unordered_intervals_proximity() {
        // "royalties" at 2, "license" at 5, "agreement" at 6 -> span = 6-2 = 4, gaps = 4 - 2 = 2
        let lists = vec![vec![5, 40], vec![6, 50], vec![2, 60]];
        let mut idxs = vec![0; 3];
        assert_eq!(count_unordered_intervals(&lists, 1, &mut idxs), 0);
        assert_eq!(count_unordered_intervals(&lists, 2, &mut idxs), 1);
    }

    #[test]
    fn unordered_intervals_duplicate_term() {
        // Same term appearing at positions 4 and 6: requires distinct positions -> gaps = 6-4-1 = 1
        let lists = vec![vec![4, 6], vec![4, 6]];
        let mut idxs = vec![0; 2];
        assert_eq!(count_unordered_intervals(&lists, 0, &mut idxs), 0);
        assert_eq!(count_unordered_intervals(&lists, 1, &mut idxs), 1);
    }
}
