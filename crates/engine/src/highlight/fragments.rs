//! Rank passage windows by coverage, exact phrases and repetition.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::ops::Range;

use super::{
    boundary::snap_boundaries, render::render_fragment, HighlightFieldConfig, Span, TermWeights,
};

struct Fragment<'a> {
    start: usize,
    end: usize,
    hits: Range<usize>,
    terms: Vec<&'a str>,
    coverage: f64,
    exact_phrases: usize,
    // Only these two values change as we select other fragments.
    new_coverage: f64,
    repeats_hit: bool,
}

impl Fragment<'_> {
    fn priority(&self, other: &Self) -> Ordering {
        self.new_coverage
            .total_cmp(&other.new_coverage)
            .then_with(|| other.repeats_hit.cmp(&self.repeats_hit))
            .then_with(|| self.coverage.total_cmp(&other.coverage))
            .then_with(|| self.exact_phrases.cmp(&other.exact_phrases))
            .then_with(|| self.hits.len().cmp(&other.hits.len()))
            .then_with(|| other.start.cmp(&self.start))
    }
}

pub(super) fn best_fragments(
    text: &str,
    matches: &[Span<'_>],
    cfg: &HighlightFieldConfig,
    weights: Option<&TermWeights>,
) -> Vec<String> {
    let candidates = fragment_candidates(text, matches, cfg, weights);
    let selected = select_fragments(candidates, cfg.number_of_fragments, weights);
    let mut fragments = Vec::with_capacity(selected.len());
    for window in selected {
        let mut frag = render_fragment(text, window.start, window.end, &matches[window.hits], cfg);
        frag.truncate(frag.trim_end().len());
        let leading = frag.len() - frag.trim_start().len();
        if leading > 0 {
            frag.drain(..leading);
        }
        if !frag.is_empty() {
            fragments.push(frag);
        }
    }
    fragments
}

fn fragment_candidates<'a>(
    text: &str,
    matches: &[Span<'a>],
    cfg: &HighlightFieldConfig,
    weights: Option<&TermWeights>,
) -> Vec<Fragment<'a>> {
    let mut windows = Vec::new();
    let mut next = 0;
    while let Some(anchor) = matches.get(next) {
        let half = cfg.fragment_size / 2;
        let raw_start = text.floor_char_boundary(anchor.start.saturating_sub(half));
        let raw_end = text.ceil_char_boundary(raw_start.saturating_add(cfg.fragment_size));
        let (start, end) = snap_boundaries(text, raw_start, raw_end, cfg);

        // The anchor advances past the previous window, but the new window can
        // reach back into it. Score and render the same slice of matches.
        let first = matches.partition_point(|m| m.end <= start);
        let past = matches.partition_point(|m| m.start < end);
        let visible = &matches[first..past];
        next = past.max(next + 1);

        // Sum once per distinct word in a deterministic order.
        let mut terms: Vec<_> = visible.iter().filter_map(|m| m.term).collect();
        terms.sort_unstable();
        terms.dedup();
        let coverage = weights.map_or(0.0, |w| terms.iter().map(|term| w[*term]).sum());
        let exact_phrases = visible
            .iter()
            .filter(|m| m.start >= start && m.phrase_end != 0 && m.phrase_end <= end)
            .count();
        windows.push(Fragment {
            start,
            end,
            hits: first..past,
            terms,
            coverage,
            exact_phrases,
            new_coverage: coverage,
            repeats_hit: false,
        });
    }
    windows
}

fn select_fragments<'a>(
    mut candidates: Vec<Fragment<'a>>,
    limit: usize,
    weights: Option<&TermWeights>,
) -> Vec<Fragment<'a>> {
    // Candidates are already in reading order when they all fit.
    if candidates.len() <= limit {
        return candidates;
    }

    let mut selected = Vec::with_capacity(limit);
    let mut covered = BTreeSet::new();
    while selected.len() < limit {
        let (best, _) = candidates
            .iter()
            .enumerate()
            .max_by(|(_, a), (_, b)| a.priority(b))
            .expect("more candidates than requested fragments");
        let winner = candidates.swap_remove(best);
        if selected.len() + 1 < limit {
            covered.extend(winner.terms.iter().copied());
            for candidate in &mut candidates {
                // Shared context is fine. Prefer a different occurrence of a word.
                candidate.repeats_hit |= candidate.hits.start < winner.hits.end
                    && winner.hits.start < candidate.hits.end;
                // Patterns have no document frequency. Count an unseen pattern once.
                candidate.new_coverage = candidate
                    .terms
                    .iter()
                    .copied()
                    .filter(|term| !covered.contains(term))
                    .map(|term| weights.map_or(1.0, |w| w[term]))
                    .sum();
            }
        }
        selected.push(winner);
    }
    selected.sort_by_key(|w| w.start);
    selected
}
