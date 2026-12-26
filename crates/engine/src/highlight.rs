//! Extract and analyze the requested source fields, then produce passages.

mod boundary;
mod fragments;
mod matcher;
mod options;
mod phrase;
mod render;
mod spec;
#[cfg(test)]
mod tests;

use serde_json::Value;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::ops::ControlFlow;
use tantivy::tokenizer::{Token, TokenStream};
use tantivy::Searcher;

use crate::error::Result;
use crate::schema::{Analyzer, CompiledSchema, KeywordOptions};
use crate::source_extract::visit_source_strings;
pub use boundary::BoundaryScanner;
pub use options::{HighlightFieldConfig, HighlightRequest};
use phrase::mark_phrase_matches;
use render::render_fragment;
use spec::{FieldMatchers, HighlightAnalysis, PreparedField, TermWeights};
pub(super) use spec::{FoldedMatcher, HighlightSpec};

impl HighlightRequest {
    // Unit fixtures have no index snapshot. They use the standard analyzer
    // and can provide explicit weights for passage selection.
    #[cfg(test)]
    pub(super) fn highlight_source(
        &self,
        source: &Value,
        spec: &HighlightSpec,
    ) -> Option<BTreeMap<String, Vec<String>>> {
        self.highlight_fields(source, spec, |_, field| {
            Ok(field.prepared.get_or_init(PreparedField::default))
        })
        .unwrap()
    }

    pub(super) fn highlight_hit(
        &self,
        source: &Value,
        spec: &HighlightSpec,
        searcher: &Searcher,
        schema: &CompiledSchema,
    ) -> Result<Option<BTreeMap<String, Vec<String>>>> {
        self.highlight_fields(source, spec, |name, field| {
            field.prepare(name, searcher, schema)
        })
    }

    fn highlight_fields<'a>(
        &self,
        source: &Value,
        spec: &'a HighlightSpec,
        prepare: impl Fn(&str, &'a FieldMatchers) -> Result<&'a PreparedField>,
    ) -> Result<Option<BTreeMap<String, Vec<String>>>> {
        let mut out = BTreeMap::new();
        for (field, cfg) in &self.fields {
            let Some(matchers) = spec.fields.get(field) else {
                continue;
            };
            let prepared = prepare(field, matchers)?;
            let path = prepared.source_path.as_deref().unwrap_or(field);
            let frags = match prepared.analysis {
                HighlightAnalysis::Keyword(options) => {
                    highlight_keywords(source, path, cfg, matchers, options)
                }
                HighlightAnalysis::Text(analyzer) => {
                    let Some(text) = FieldText::extract(source, path, cfg.max_analyzed_offset)
                    else {
                        continue;
                    };
                    highlight_text(&text, cfg, matchers, analyzer, &prepared.weights)
                }
            };
            if !frags.is_empty() {
                out.insert(field.clone(), frags);
            }
        }
        Ok((!out.is_empty()).then_some(out))
    }
}

// A raw tokenizer emits one token per value, even for an array of strings.
// Joining values here would create a term that never existed in the index.
fn highlight_keywords(
    source: &Value,
    path: &str,
    cfg: &HighlightFieldConfig,
    field: &FieldMatchers,
    options: KeywordOptions,
) -> Vec<String> {
    let matching_term = field.term_matcher();
    let mut remaining = cfg.max_analyzed_offset;
    let mut fragments = Vec::new();
    let _ = visit_source_strings(source, path, &mut |text| {
        if !options.accepts(text) {
            return ControlFlow::Continue(());
        }
        if text.len() > remaining {
            return ControlFlow::Break(());
        }
        remaining -= text.len();
        let term = options.normalize(Cow::Borrowed(text));
        if matching_term(&term).is_some() {
            let span = Span {
                start: 0,
                end: text.len(),
                term: None,
                phrase_end: 0,
            };
            let end = text.ceil_char_boundary(cfg.fragment_size);
            fragments.push(render_fragment(text, 0, end, &[span], cfg));
        }
        if remaining == 0 || fragments.len() >= cfg.number_of_fragments {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    });
    fragments
}

/// Render multiple values as one passage, but analyze each value separately.
/// A single value borrows its text and needs no separator storage.
struct FieldText<'a> {
    text: Cow<'a, str>,
    separators: Vec<usize>,
}

impl<'a> FieldText<'a> {
    fn extract(source: &'a Value, path: &str, limit: usize) -> Option<Self> {
        let mut field: Option<Self> = None;
        let mut remaining = limit;
        let _ = visit_source_strings(source, path, &mut |part| {
            if let Some(field) = &mut field {
                field.separators.push(field.text.len());
                field.text.to_mut().push(' ');
                remaining -= 1;
            }
            let end = part.floor_char_boundary(remaining);
            if let Some(field) = &mut field {
                field.text.to_mut().push_str(&part[..end]);
            } else {
                field = Some(Self {
                    text: Cow::Borrowed(&part[..end]),
                    separators: Vec::new(),
                });
            }
            remaining -= end;
            if end < part.len() || remaining == 0 {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        });
        field
    }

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
