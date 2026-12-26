//! Resolve analysis and term weights once per field. Reuse them for every hit.

use tantivy::{Searcher, Term};

use super::spec::{FieldMatchers, FoldedMatcher, HighlightAnalysis, PreparedField, TermWeights};
use crate::error::Result;
use crate::schema::{CompiledSchema, FieldKind};
use crate::wildcard::wildcard_matches;

// 1 gives Quickwit's 1 / (1 + df). Lower toward 0 to soften the preference
// for rare words without changing document scores or the set of matches.
const RARITY_EXPONENT: f64 = 1.0;

impl FieldMatchers {
    pub(super) fn prepare(
        &self,
        name: &str,
        searcher: &Searcher,
        schema: &CompiledSchema,
    ) -> Result<&PreparedField> {
        if let Some(prepared) = self.prepared.get() {
            return Ok(prepared);
        }
        let mut prepared = PreparedField::default();
        if let Some(spec) = schema.field_spec(name) {
            if spec.source_path != name {
                prepared.source_path = Some(spec.source_path.clone());
            }
            prepared.analysis = match spec.kind {
                FieldKind::Keyword => HighlightAnalysis::Keyword(spec.keyword),
                _ => HighlightAnalysis::Text(spec.analyzer.unwrap_or_default()),
            };
            if spec.indexed && spec.kind == FieldKind::Text {
                prepared.weights = self.term_weights(name, searcher, schema)?;
            }
        }
        // Multiple hits may finish preparing the same field concurrently.
        Ok(self.prepared.get_or_init(|| prepared))
    }

    fn term_weights(
        &self,
        name: &str,
        searcher: &Searcher,
        schema: &CompiledSchema,
    ) -> Result<TermWeights> {
        let mut weights = TermWeights::new();
        let Some(field) = schema.field_handle(name) else {
            return Ok(weights);
        };
        let phrases = &self.phrases;
        // Patterns have no single posting list. Avoid expanding them or giving
        // unknown matches an arbitrary advantage over literal terms.
        if !self.folded.is_empty()
            || !self.prefixes.is_empty()
            || !self.wildcards.is_empty()
            || phrases.iter().any(|p| p.last_is_prefix)
        {
            return Ok(weights);
        }
        if self.terms.len() + phrases.len() < 2 {
            return Ok(weights);
        }
        for word in self.terms.iter().chain(
            phrases
                .iter()
                .flat_map(|p| p.terms.iter().map(|(_, word)| word)),
        ) {
            weights.insert(word.clone(), 0.0);
        }
        for (word, weight) in &mut weights {
            let df = searcher.doc_freq(&Term::from_field_text(field, word))?;
            *weight = (1.0 + df as f64).powf(-RARITY_EXPONENT);
        }
        Ok(weights)
    }
}

impl FieldMatchers {
    // Borrow a lone literal once per field. Comparing it directly avoids
    // hashing every document token for the most common single-term case.
    pub(super) fn term_matcher<'a>(&'a self) -> impl Fn(&str) -> Option<&'a str> + 'a {
        let single = if self.terms.len() == 1 {
            self.terms.iter().next()
        } else {
            None
        };
        move |word| {
            let literal = match single {
                Some(term) => (term == word).then_some(term),
                None => self.terms.get(word),
            };
            // Return the query term so expansions of one prefix count together.
            literal
                .or_else(|| self.prefixes.iter().find(|p| word.starts_with(p.as_str())))
                .or_else(|| self.wildcards.iter().find(|p| wildcard_matches(p, word)))
                .map(String::as_str)
                .or_else(|| {
                    self.folded.iter().find_map(|pattern| match pattern {
                        FoldedMatcher::Term(term) if term.eq_ignore_ascii_case(word) => {
                            Some(term.as_str())
                        }
                        FoldedMatcher::Prefix(prefix)
                            if word
                                .get(..prefix.len())
                                .is_some_and(|s| s.eq_ignore_ascii_case(prefix)) =>
                        {
                            Some(prefix.as_str())
                        }
                        FoldedMatcher::Wildcard(glob)
                            if wildcard_matches(glob, &word.to_ascii_lowercase()) =>
                        {
                            Some(glob.as_str())
                        }
                        _ => None,
                    })
                })
        }
    }
}
