mod compile;
mod options;
mod tree;

use std::cmp::Ordering;

use tantivy::postings::{Postings, SegmentPostings};
use tantivy::query::{EmptyScorer, EnableScoring, Explanation, Query, Scorer, Weight};
use tantivy::schema::{Field, IndexRecordOption};
use tantivy::{DocId, DocSet, Score, SegmentReader, TantivyError, Term, TERMINATED};

pub(super) use options::IntervalOptions;

const MAX_INTERVAL_POSTING_LISTS: usize = 1_024;

/// Leaf inside an ES `intervals` rule: either an exact analyzed term or a literal prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IntervalLeafTerm {
    Exact(Term),
    Prefix {
        field: Field,
        prefix: String,
        max_expansions: usize,
    },
}

/// Custom Tantivy `Query` implementing Elasticsearch / Lucene 9.10 `intervals`
/// proximity & ordered matching with width-based scoring:
/// - `ordered = true, max_gaps = N`: terms must appear in order with at most `N` intervening gaps.
/// - `ordered = false, max_gaps = N`: minimal unordered windows across grouped sources; identical
///   sources require distinct positions, while distinct overlapping sources (e.g. `cash` + `cas*`)
///   may share a token position.
/// - Scoring follows Lucene 9.10 `IntervalScorer`: each minimal span contributes
///   `1 / max(1, width - min_extent + 1)` to `freq`, with score `boost * freq / (1 + freq)`.
#[derive(Debug, Clone)]
pub struct IntervalsQuery {
    pub field: Field,
    pub leaves: Vec<IntervalLeafTerm>,
    pub ordered: bool,
    pub max_gaps: Option<u32>,
    pub boost: Score,
}

impl IntervalsQuery {
    pub fn new(
        field: Field,
        leaves: Vec<IntervalLeafTerm>,
        ordered: bool,
        max_gaps: Option<u32>,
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

    fn grouped_leaves(&self) -> Vec<(IntervalLeafTerm, usize)> {
        if self.ordered {
            return self.leaves.iter().cloned().map(|leaf| (leaf, 1)).collect();
        }

        // Only identical sources require distinct positions. An exact term and
        // an overlapping prefix remain separate even if they match the same token.
        let mut groups: Vec<(IntervalLeafTerm, usize)> = Vec::with_capacity(self.leaves.len());
        for leaf in &self.leaves {
            if let Some((_, count)) = groups.iter_mut().find(|(existing, _)| existing == leaf) {
                *count += 1;
            } else {
                groups.push((leaf.clone(), 1));
            }
        }
        groups
    }
}

impl Query for IntervalsQuery {
    fn weight(&self, _enable_scoring: EnableScoring<'_>) -> tantivy::Result<Box<dyn Weight>> {
        Ok(Box::new(IntervalsWeight {
            field: self.field,
            groups: self.grouped_leaves(),
            tree: None,
            ordered: self.ordered,
            max_gaps: self.max_gaps,
            boost: self.boost,
        }))
    }
}

struct IntervalsWeight {
    tree: Option<std::sync::Arc<tree::Rule>>,
    field: Field,
    groups: Vec<(IntervalLeafTerm, usize)>,
    ordered: bool,
    max_gaps: Option<u32>,
    boost: Score,
}

impl Weight for IntervalsWeight {
    fn scorer(&self, reader: &SegmentReader, boost: Score) -> tantivy::Result<Box<dyn Scorer>> {
        if self.groups.is_empty() {
            return Ok(Box::new(EmptyScorer));
        }
        let inv = reader.inverted_index(self.field)?;

        let mut leaf_postings = Vec::with_capacity(self.groups.len());
        let mut required_counts = Vec::with_capacity(self.groups.len());
        let mut total_postings = 0usize;

        for (leaf, req) in &self.groups {
            let mut postings_list = Vec::new();
            match leaf {
                IntervalLeafTerm::Exact(term) => {
                    if let Some(p) =
                        inv.read_postings(term, IndexRecordOption::WithFreqsAndPositions)?
                    {
                        if p.doc() != TERMINATED {
                            total_postings += 1;
                            if total_postings > MAX_INTERVAL_POSTING_LISTS {
                                return Err(TantivyError::InvalidArgument(format!(
                                    "interval query exceeds {MAX_INTERVAL_POSTING_LISTS} posting lists"
                                )));
                            }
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
                    let mut dict_matches = 0usize;
                    while stream.advance() {
                        let term_bytes = stream.key();
                        if !term_bytes.starts_with(prefix_bytes) {
                            break;
                        }
                        dict_matches += 1;
                        if dict_matches > *max_expansions {
                            return Err(TantivyError::InvalidArgument(format!(
                                "interval prefix '{prefix}' exceeds {max_expansions} dictionary terms"
                            )));
                        }
                        let term = Term::from_field_bytes(*field, term_bytes);
                        if let Some(p) =
                            inv.read_postings(&term, IndexRecordOption::WithFreqsAndPositions)?
                        {
                            if p.doc() != TERMINATED {
                                total_postings += 1;
                                if total_postings > MAX_INTERVAL_POSTING_LISTS {
                                    return Err(TantivyError::InvalidArgument(format!(
                                        "interval query exceeds {MAX_INTERVAL_POSTING_LISTS} posting lists"
                                    )));
                                }
                                postings_list.push(p);
                            }
                        }
                    }
                }
            }
            if self.tree.is_none() && postings_list.is_empty() {
                return Ok(Box::new(EmptyScorer));
            }
            leaf_postings.push(LeafPostings::new(postings_list));
            required_counts.push(*req);
        }

        if let Some(rule) = &self.tree {
            return Ok(Box::new(tree::TreeScorer::new(
                rule.clone(),
                leaf_postings,
                self.boost * boost,
            )));
        }
        let mut scorer = IntervalsScorer::new(
            leaf_postings,
            required_counts,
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
            return Err(TantivyError::InvalidArgument(format!(
                "Document #{doc} does not match intervals query"
            )));
        }
        Ok(Explanation::new("IntervalsQuery", scorer.score()))
    }
}

/// Union of one or more `SegmentPostings` representing a single interval leaf source.
struct LeafPostings {
    postings: Vec<SegmentPostings>,
    current_doc: DocId,
}

impl LeafPostings {
    fn new(postings: Vec<SegmentPostings>) -> Self {
        let current_doc = postings.iter().map(|p| p.doc()).min().unwrap_or(TERMINATED);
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
    required: Vec<usize>,
    ordered: bool,
    max_gaps: Option<u32>,
    boost: Score,
    current_doc: DocId,
    current_score: Score,
    pos_bufs: Vec<Vec<u32>>,
    scratch: Vec<u32>,
    idx_buf: Vec<usize>,
}

impl IntervalsScorer {
    fn new(
        leaves: Vec<LeafPostings>,
        required: Vec<usize>,
        ordered: bool,
        max_gaps: Option<u32>,
        boost: Score,
    ) -> Self {
        let k = leaves.len();
        Self {
            leaves,
            required,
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

    /// Leapfrog-intersect all leaves starting at `candidate`, then verify interval positions.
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
            for leaf in &mut self.leaves {
                let d = leaf.seek(candidate);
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

            // All leaves are positioned at `candidate`. Load positions and compute Lucene width-based freq.
            let mut enough = true;
            for i in 0..k {
                self.leaves[i].fill_positions(candidate, &mut self.pos_bufs[i], &mut self.scratch);
                if self.pos_bufs[i].len() < self.required[i] {
                    enough = false;
                    break;
                }
            }

            if enough {
                let freq = if k == 1 && self.required[0] == 1 {
                    self.pos_bufs[0].len() as f64
                } else if self.ordered {
                    score_ordered_intervals(&self.pos_bufs, self.max_gaps)
                } else {
                    score_unordered_intervals(
                        &self.pos_bufs,
                        &self.required,
                        self.max_gaps,
                        &mut self.idx_buf,
                    )
                };
                if freq > 0.0 {
                    self.current_doc = candidate;
                    self.current_score = (self.boost as f64 * (freq / (1.0 + freq))) as Score;
                    return candidate;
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
            .map(|l| posting_size_hint(l.postings.iter().map(DocSet::size_hint)))
            .min()
            .unwrap_or(0)
    }
}

fn posting_size_hint(sizes: impl Iterator<Item = u32>) -> u32 {
    sizes.fold(0, u32::saturating_add)
}

impl Scorer for IntervalsScorer {
    #[inline]
    fn score(&mut self) -> Score {
        self.current_score
    }
}

/// Compute Lucene 9.10 width-weighted frequency over minimal ordered intervals
/// `p_0 < p_1 < ... < p_{k-1}` where `(p_{k-1} - p_0 + 1) - k <= max_gaps`.
fn score_ordered_intervals(lists: &[Vec<u32>], max_gaps: Option<u32>) -> f64 {
    let k = lists.len() as u32;
    let mut freq = 0.0;
    let mut previous = None;
    let contribution = |start: u32, end: u32| {
        let gaps = (end - start).saturating_sub(k - 1);
        if max_gaps.is_none_or(|max| gaps <= max) {
            1.0 / (gaps as f64 + 1.0)
        } else {
            0.0
        }
    };

    'outer: for &start_pos in &lists[0] {
        let mut prev = start_pos;
        for list in &lists[1..] {
            let idx = list.partition_point(|&p| p <= prev);
            if idx >= list.len() {
                break 'outer;
            }
            prev = list[idx];
        }
        // Keep only minimal intervals: if a later start_pos reaches the same end_pos,
        // it strictly tightens the previous interval and replaces it.
        if let Some((start, end)) = previous.replace((start_pos, prev)) {
            if end != prev {
                freq += contribution(start, end);
            }
        }
    }
    if let Some((start, end)) = previous {
        freq += contribution(start, end);
    }
    freq
}

/// Compute Lucene 9.10 width-weighted frequency over minimal unordered intervals.
///
/// Each source group `g` supplies a consecutive block of `required[g]` distinct positions.
/// Identical leaves are merged into one group with `required[g] > 1`; distinct sources
/// (such as `Exact("cash")` and `Prefix("cas")`) stay in separate groups and may overlap
/// on the same token position.
fn score_unordered_intervals(
    lists: &[Vec<u32>],
    required: &[usize],
    max_gaps: Option<u32>,
    cursors: &mut [usize],
) -> f64 {
    let num_groups = lists.len();
    let mut total_required = 0usize;
    for g in 0..num_groups {
        if lists[g].len() < required[g] {
            return 0.0;
        }
        cursors[g] = 0;
        total_required += required[g];
    }

    let mut prev_left: Option<u32> = None;
    let mut prev_right: u32 = 0;
    let mut freq = 0.0f64;

    let emit = |pl: Option<u32>, pr: u32, freq: &mut f64| {
        let Some(l) = pl else {
            return;
        };
        let width = (pr - l + 1) as usize;
        let gaps = width.saturating_sub(total_required);
        if max_gaps.is_none_or(|max| gaps <= max as usize) {
            let denom = width.saturating_sub(num_groups) + 1;
            *freq += 1.0 / (denom.max(1) as f64);
        }
    };

    loop {
        let mut first = 0usize;
        let mut left = lists[0][cursors[0]];
        let mut first_right = lists[0][cursors[0] + required[0] - 1];
        let mut right = first_right;

        for g in 1..num_groups {
            let l = lists[g][cursors[g]];
            let r = lists[g][cursors[g] + required[g] - 1];
            if l < left || (l == left && r > first_right) {
                first = g;
                left = l;
                first_right = r;
            }
            if r > right {
                right = r;
            }
        }

        if prev_left != Some(left) {
            if prev_left.is_some() && right != prev_right {
                emit(prev_left, prev_right, &mut freq);
            }
            prev_left = Some(left);
            prev_right = right;
        }

        cursors[first] += 1;
        if cursors[first] + required[first] > lists[first].len() {
            break;
        }
    }

    emit(prev_left, prev_right, &mut freq);
    freq
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_terms_and_prefixes_match_across_segments() -> tantivy::Result<()> {
        use tantivy::collector::Count;
        use tantivy::merge_policy::NoMergePolicy;
        use tantivy::schema::{Schema, TEXT};
        use tantivy::{doc, Index};

        let mut schema = Schema::builder();
        let field = schema.add_text_field("body", TEXT);
        let index = Index::create_in_ram(schema.build());
        let mut writer = index.writer_with_num_threads(1, 15_000_000)?;
        writer.set_merge_policy(Box::new(NoMergePolicy));
        for text in ["risk return risk", "risk risk returns", "risk return"] {
            writer.add_document(doc!(field => text))?;
            writer.commit()?;
        }
        let searcher = index.reader()?.searcher();
        assert_eq!(searcher.segment_readers().len(), 3);

        let risk = || IntervalLeafTerm::Exact(Term::from_field_text(field, "risk"));
        let prefix = |text: &str| IntervalLeafTerm::Prefix {
            field,
            prefix: text.to_owned(),
            max_expansions: 1,
        };
        let count = |leaves, ordered| {
            let query = IntervalsQuery::new(field, leaves, ordered, Some(0), 1.0);
            searcher.search(&query, &Count)
        };

        // Each segment expands "ret" independently. Repeated terms need two positions.
        assert_eq!(count(vec![risk(), prefix("ret"), risk()], true)?, 1);
        assert_eq!(count(vec![risk(), prefix("ret"), risk()], false)?, 2);
        // An exact term and a prefix can match the same position.
        assert_eq!(count(vec![risk(), prefix("ris")], false)?, 3);
        Ok(())
    }

    #[test]
    fn unlimited_intervals_have_no_implicit_distance_cap() {
        let lists = [vec![0], vec![10_002]];
        assert!(score_ordered_intervals(&lists, None) > 0.0);
        assert_eq!(score_ordered_intervals(&lists, Some(50)), 0.0);
        let mut indices = vec![0; 2];
        assert!(score_unordered_intervals(&lists, &[1, 1], None, &mut indices) > 0.0);
        assert_eq!(
            score_unordered_intervals(&lists, &[1, 1], Some(50), &mut indices),
            0.0
        );
    }

    #[test]
    fn prefix_size_hint_saturates() {
        assert_eq!(posting_size_hint([12, 20].into_iter()), 32);
        let sizes = std::iter::repeat_n(1 << 22, MAX_INTERVAL_POSTING_LISTS);
        assert_eq!(posting_size_hint(sizes), u32::MAX);
    }

    #[test]
    fn ordered_intervals_width_scoring() {
        let lists = vec![vec![1, 10], vec![2, 15], vec![3, 18]];
        // [1,2,3] has gaps=0 -> 1.0; [10,15,18] has span=8, gaps=6 -> 1/7
        let f0 = score_ordered_intervals(&lists, Some(0));
        assert!((f0 - 1.0).abs() < 1e-9);
        let f6 = score_ordered_intervals(&lists, Some(6));
        assert!((f6 - (1.0 + 1.0 / 7.0)).abs() < 1e-9);
        let f5 = score_ordered_intervals(&lists, Some(5));
        assert!((f5 - 1.0).abs() < 1e-9);
    }

    #[test]
    fn unordered_intervals_tight_beats_wide() {
        // Doc A: tight adjacent match (gaps=0) -> freq = 1.0
        let tight = vec![vec![10], vec![11], vec![12]];
        let mut idxs = vec![0; 3];
        let f_tight = score_unordered_intervals(&tight, &[1, 1, 1], Some(10), &mut idxs);
        // Doc B: two wide matches with gaps=8 each -> freq = 2 * (1/9) = 0.222 < 1.0
        let wide = vec![vec![1, 50], vec![5, 55], vec![11, 60]];
        let f_wide = score_unordered_intervals(&wide, &[1, 1, 1], Some(10), &mut idxs);
        assert!(
            f_tight > f_wide,
            "tight={f_tight} should beat wide={f_wide}"
        );
    }

    #[test]
    fn unordered_intervals_duplicate_term_requires_distinct_positions() {
        // Same term repeated twice: grouped into 1 source with required=2.
        // At [4, 6]: width=3, gaps=1 -> rejected for max_gaps=0, accepted for max_gaps=1.
        let lists = vec![vec![4, 6]];
        let mut idxs = vec![0; 1];
        assert_eq!(
            score_unordered_intervals(&lists, &[2], Some(0), &mut idxs),
            0.0
        );
        assert!(score_unordered_intervals(&lists, &[2], Some(1), &mut idxs) > 0.0);

        // Adjacent duplicate at [4, 5]: width=2, num_groups=1 -> freq = 1/(2-1+1) = 0.5 -> score = 1/3
        let adj = vec![vec![4, 5]];
        let f = score_unordered_intervals(&adj, &[2], Some(0), &mut idxs);
        assert!((f - 0.5).abs() < 1e-9);
        let score = f / (1.0 + f);
        assert!((score - (1.0 / 3.0)).abs() < 1e-6);
    }

    #[test]
    fn unordered_intervals_distinct_overlapping_sources_share_position() {
        // Distinct sources (e.g. "cash" and "cas*") matching the same token at pos 4:
        // width=1, num_groups=2 -> freq = 1 / max(1, 1 - 2 + 1) = 1.0 -> score = 0.5
        let lists = vec![vec![4], vec![4]];
        let mut idxs = vec![0; 2];
        let f = score_unordered_intervals(&lists, &[1, 1], Some(0), &mut idxs);
        assert!((f - 1.0).abs() < 1e-9);
        assert!((f / (1.0 + f) - 0.5).abs() < 1e-9);
    }
}
