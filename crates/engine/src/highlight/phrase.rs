//! Match analyzed positions while keeping byte offsets for rendering.

use super::spec::HighlightPhrase;
use super::{TokSpan, TokenMatch};

impl HighlightPhrase {
    fn matches(&self, token: &TokSpan<'_>, index: usize) -> bool {
        let target = &self.terms[index].1;
        if self.last_is_prefix && index + 1 == self.terms.len() {
            token.word.starts_with(target)
        } else {
            token.word == *target
        }
    }
}

pub(super) fn mark_phrase_matches(
    tokens: &[TokSpan<'_>],
    phrase: &HighlightPhrase,
    marked: &mut [TokenMatch],
) {
    let len = phrase.terms.len();
    if len < 2 || tokens.len() < len {
        return;
    }
    if phrase.slop == 0 && phrase.width == len {
        mark_exact(tokens, phrase, marked);
        return;
    }

    // A stop word may consume a position without emitting a token. The
    // ordered pass handles those gaps even for a zero-slop query.
    let mut chosen = Vec::with_capacity(len);
    mark_ordered(tokens, phrase, marked, &mut chosen);
    if !phrase.last_is_prefix && phrase.slop >= 2 {
        if len == 2 {
            mark_reversed_pair(tokens, phrase, marked);
        } else {
            mark_unordered(tokens, phrase, marked, &mut chosen);
        }
    }
}

fn mark_exact(tokens: &[TokSpan<'_>], phrase: &HighlightPhrase, marked: &mut [TokenMatch]) {
    let len = phrase.terms.len();
    for (start, window) in tokens.windows(len).enumerate() {
        let last = &window[len - 1];
        if last.position - window[0].position == len - 1
            && window.iter().enumerate().all(|(i, t)| phrase.matches(t, i))
        {
            if !phrase.last_is_prefix {
                marked[start].phrase_end = marked[start].phrase_end.max(last.end);
            }
            for mark in &mut marked[start..start + len] {
                mark.matched = true;
            }
        }
    }
}

fn mark_ordered(
    tokens: &[TokSpan<'_>],
    phrase: &HighlightPhrase,
    marked: &mut [TokenMatch],
    chosen: &mut Vec<usize>,
) {
    for (start, token) in tokens.iter().enumerate() {
        if !phrase.matches(token, 0) {
            continue;
        }
        chosen.clear();
        chosen.push(start);
        let mut prev = start;
        let mut remaining = phrase.slop;
        for (i, pair) in phrase.terms.windows(2).enumerate() {
            let expected = tokens[prev].position + (pair[1].0 - pair[0].0);
            let next = (prev + 1..tokens.len())
                .take_while(|&p| tokens[p].position <= expected.saturating_add(remaining))
                .find(|&p| {
                    tokens[p].position.abs_diff(expected) <= remaining
                        && phrase.matches(&tokens[p], i + 1)
                });
            let Some(next) = next else { break };
            remaining -= tokens[next].position.abs_diff(expected);
            chosen.push(next);
            prev = next;
        }
        if chosen.len() == phrase.terms.len() {
            if remaining == phrase.slop && !phrase.last_is_prefix {
                marked[start].phrase_end = marked[start].phrase_end.max(tokens[prev].end);
            }
            for &p in chosen.iter() {
                marked[p].matched = true;
            }
        }
    }
}

// Swapping adjacent terms costs two positions, plus any additional distance.
fn mark_reversed_pair(tokens: &[TokSpan<'_>], phrase: &HighlightPhrase, marked: &mut [TokenMatch]) {
    let distance = phrase.width - 1;
    for (i, first) in tokens.iter().enumerate() {
        if !phrase.matches(first, 1) {
            continue;
        }
        for (j, second) in tokens.iter().enumerate().skip(i + 1) {
            if second.position - first.position + distance > phrase.slop {
                break;
            }
            if phrase.matches(second, 0) {
                marked[i].matched = true;
                marked[j].matched = true;
            }
        }
    }
}

fn mark_unordered(
    tokens: &[TokSpan<'_>],
    phrase: &HighlightPhrase,
    marked: &mut [TokenMatch],
    chosen: &mut Vec<usize>,
) {
    let width = phrase.width;
    let span = width.saturating_add(phrase.slop);
    // Only clear the positions we used. A large slop should not turn every
    // anchor into a new allocation or a full-window reset.
    let mut used = vec![false; span.min(tokens.len())];
    for (anchor, token) in tokens.iter().enumerate() {
        if !(0..phrase.terms.len()).any(|i| phrase.matches(token, i)) {
            continue;
        }
        chosen.clear();
        for i in 0..phrase.terms.len() {
            let candidate = (anchor..tokens.len())
                .take_while(|&p| tokens[p].position - token.position < span)
                .find(|&p| !used[p - anchor] && phrase.matches(&tokens[p], i));
            let Some(p) = candidate else { break };
            used[p - anchor] = true;
            chosen.push(p);
        }
        for &p in chosen.iter() {
            used[p - anchor] = false;
        }
        if chosen.len() != phrase.terms.len() {
            continue;
        }
        let mut min = chosen[0];
        let mut max = min;
        let mut cost = 0usize;
        for (i, &p) in chosen.iter().enumerate() {
            min = min.min(p);
            max = max.max(p);
            cost = cost.saturating_add(2 * chosen[..i].iter().filter(|&&q| q > p).count());
            if cost > phrase.slop {
                break;
            }
        }
        let actual = tokens[max].position - tokens[min].position + 1;
        if cost.saturating_add(actual.abs_diff(width)) <= phrase.slop {
            for &p in chosen.iter() {
                marked[p].matched = true;
            }
        }
    }
}
