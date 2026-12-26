//! Match information collected during query compilation. Each field's
//! analysis and term weights are prepared lazily against the pinned reader.

use crate::schema::{Analyzer, KeywordOptions};
use std::collections::{BTreeMap, HashSet};
use std::sync::OnceLock;

pub(super) type TermWeights = BTreeMap<String, f64>;

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum HighlightAnalysis {
    Text(Analyzer),
    Keyword(KeywordOptions),
}

impl Default for HighlightAnalysis {
    fn default() -> Self {
        Self::Text(Analyzer::default())
    }
}

/// Resolve only fields actually requested by a hit, once per pinned query.
#[derive(Debug, Clone, Default, PartialEq)]
pub(super) struct PreparedField {
    pub(super) analysis: HighlightAnalysis,
    pub(super) source_path: Option<String>,
    pub(super) weights: TermWeights,
}

/// Positions are the analyzer's original offsets, including stop-word gaps.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct HighlightPhrase {
    pub(crate) terms: Vec<(usize, String)>,
    pub(crate) width: usize,
    pub(crate) slop: usize,
    pub(crate) last_is_prefix: bool,
}

// Only case-insensitive queries against a case-sensitive dictionary need
// ASCII folding. Other clauses on the same field must keep their spelling.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum FoldedMatcher {
    Term(String),
    Prefix(String),
    Wildcard(String),
}

#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct FieldMatchers {
    pub(crate) folded: Vec<FoldedMatcher>,
    pub(crate) terms: HashSet<String>,
    pub(crate) prefixes: Vec<String>,
    pub(super) wildcards: Vec<String>,
    pub(crate) phrases: Vec<HighlightPhrase>,
    pub(super) prepared: OnceLock<PreparedField>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct HighlightSpec {
    pub(crate) fields: BTreeMap<String, FieldMatchers>,
}

impl HighlightSpec {
    fn field(&mut self, name: &str) -> &mut FieldMatchers {
        self.fields.entry(name.to_owned()).or_default()
    }

    pub(crate) fn add_folded(&mut self, field: &str, matcher: FoldedMatcher) {
        self.field(field).folded.push(matcher);
    }

    pub(crate) fn add_term(&mut self, field: &str, term: String) {
        self.field(field).terms.insert(term);
    }

    pub(crate) fn add_terms(&mut self, field: &str, terms: impl IntoIterator<Item = String>) {
        self.field(field).terms.extend(terms);
    }

    pub(crate) fn add_prefix(&mut self, field: &str, prefix: String) {
        let prefixes = &mut self.field(field).prefixes;
        if !prefixes.contains(&prefix) {
            prefixes.push(prefix);
        }
    }

    pub(crate) fn add_wildcard(&mut self, field: &str, pattern: String) {
        let wildcards = &mut self.field(field).wildcards;
        if !wildcards.contains(&pattern) {
            wildcards.push(pattern);
        }
    }

    pub(crate) fn add_analyzed_phrase(
        &mut self,
        field: &str,
        terms: Vec<(usize, String)>,
        slop: u32,
        last_is_prefix: bool,
    ) {
        if let [(first, _), .., (last, _)] = terms.as_slice() {
            self.field(field).phrases.push(HighlightPhrase {
                width: last - first + 1,
                terms,
                slop: slop as usize,
                last_is_prefix,
            });
        } else if let Some((_, word)) = terms.into_iter().next() {
            if last_is_prefix {
                self.add_prefix(field, word);
            } else {
                self.add_term(field, word);
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn add_phrase(
        &mut self,
        field: &str,
        terms: Vec<String>,
        slop: u32,
        last_is_prefix: bool,
    ) {
        self.add_analyzed_phrase(
            field,
            terms.into_iter().enumerate().collect(),
            slop,
            last_is_prefix,
        );
    }
}
