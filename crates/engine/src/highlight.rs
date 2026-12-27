//! Extract and analyze the requested source fields, then produce passages.

mod boundary;
mod collect;
mod fragments;
mod matcher;
mod options;
mod phrase;
mod render;
mod spec;
#[cfg(test)]
mod tests;

use std::borrow::Cow;
use tantivy::tokenizer::{Token, TokenStream};

use crate::schema::Analyzer;
pub use boundary::BoundaryScanner;
pub(crate) use collect::{Highlights, SourceText};
pub use options::{HighlightFieldConfig, HighlightRequest};
use phrase::mark_phrase_matches;
use spec::{FieldMatchers, TermWeights};
pub(super) use spec::{FoldedMatcher, HighlightSpec};

/// Render multiple values as one passage, but analyze each value separately.
/// A single value borrows its text and needs no separator storage.
struct FieldText<'a> {
    text: Cow<'a, str>,
    separators: Vec<usize>,
}

impl FieldText<'_> {
    fn visit_tokens(&self, kind: Analyzer, mut visit: impl FnMut(&Token, usize, usize)) {
        let mut analyzer = kind.build();
        let mut start = 0;
        let mut base = 0;
        for end in self
            .separators
            .iter()
            .copied()
            .chain(std::iter::once(self.text.len()))
        {
            let mut stream = analyzer.token_stream(&self.text[start..end]);
            let mut next = base;
            while stream.advance() {
                let t = stream.token();
                let position = base + t.position;
                next = next.max(position + t.position_length);
                visit(t, start, position);
            }
            // Tantivy leaves one extra position between indexed values.
            base = next + 1;
            start = end + 1;
        }
    }
}

struct Span<'a> {
    start: usize,
    end: usize,
    term: Option<&'a str>,
    phrase_end: usize,
}

#[derive(Clone, Copy, Default)]
struct TokenMatch {
    matched: bool,
    // End byte of a complete exact phrase starting here, or zero.
    phrase_end: usize,
}

struct TokSpan<'a> {
    start: usize,
    end: usize,
    position: usize,
    word: Cow<'a, str>,
}

/// Keep source offsets for rendering, even when the analyzer stems a word.
fn highlight_text(
    source: &FieldText<'_>,
    cfg: &HighlightFieldConfig,
    field: &FieldMatchers,
    analyzer: Analyzer,
    weights: &TermWeights,
) -> Vec<String> {
    let text = source.text.as_ref();
    let weights = (!weights.is_empty()).then_some(weights);
    let matching_term = field.term_matcher();
    let mut matches = Vec::new();
    if field.phrases.is_empty() {
        let track_terms =
            !field.prefixes.is_empty() || !field.wildcards.is_empty() || field.terms.len() > 1;
        source.visit_tokens(analyzer, |t, offset, _| {
            if let Some(term) = matching_term(&t.text) {
                matches.push(Span {
                    start: offset + t.offset_from,
                    end: offset + t.offset_to,
                    term: track_terms.then_some(term),
                    phrase_end: 0,
                });
            }
        });
    } else {
        let mut tokens = Vec::new();
        source.visit_tokens(analyzer, |t, offset, position| {
            // The stream reuses its scratch string on advance. Borrow the
            // original bytes only when analysis left them unchanged.
            let original = &text[offset + t.offset_from..offset + t.offset_to];
            tokens.push(TokSpan {
                start: offset + t.offset_from,
                end: offset + t.offset_to,
                position,
                word: if t.text == original {
                    Cow::Borrowed(original)
                } else {
                    Cow::Owned(t.text.clone())
                },
            });
        });
        let mut marked = vec![TokenMatch::default(); tokens.len()];
        for phrase in &field.phrases {
            mark_phrase_matches(&tokens, phrase, &mut marked);
        }
        // Reserve only for actual phrase hits. Sparse passages need little
        // space and dense passages avoid growing a second token-sized buffer.
        matches.reserve_exact(marked.iter().filter(|mark| mark.matched).count());
        for (token, mark) in tokens.iter().zip(marked) {
            let term = matching_term(&token.word);
            if mark.matched || term.is_some() {
                matches.push(Span {
                    start: token.start,
                    end: token.end,
                    term: term.or_else(|| {
                        weights?
                            .get_key_value(token.word.as_ref())
                            .map(|(t, _)| t.as_str())
                    }),
                    phrase_end: mark.phrase_end,
                });
            }
        }
    }

    fragments::best_fragments(text, &matches, cfg, weights)
}
