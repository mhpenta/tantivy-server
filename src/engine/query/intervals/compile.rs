use tantivy::query::{EmptyQuery, Query, RegexQuery};
use tantivy::Term;

use super::options::{IntervalOptions, Leaf, Proximity, Rule};
use super::{IntervalLeafTerm, IntervalsQuery};
use crate::engine::query::{
    apply_boost, escape_regex, phrase_query, search_field, ClauseMode, CompileContext,
    HighlightSpec,
};
use crate::engine::schema::analyze_terms;
use crate::error::{AppError, Result};

impl IntervalOptions<'_> {
    pub(in crate::engine::query) fn compile(
        self,
        mode: ClauseMode,
        hl: &mut HighlightSpec,
        ctx: CompileContext<'_>,
    ) -> Result<Box<dyn Query>> {
        let field = self.field;
        let Some(spec) = search_field(ctx.schema, field)? else {
            return Ok(Box::new(EmptyQuery));
        };
        let Some(handle) = ctx.schema.field_handle(field) else {
            return Ok(Box::new(EmptyQuery));
        };
        let analyzer = spec.analyzer.unwrap_or_default().as_str();
        let exact = |(_, word): &(usize, String)| {
            IntervalLeafTerm::Exact(Term::from_field_text(handle, word))
        };
        let scoring = mode == ClauseMode::Scoring;

        let (leaves, proximity) = match self.rule()? {
            Rule::Match { query, proximity } => {
                let tokens = analyze_terms(ctx.index, analyzer, query);
                if tokens.is_empty() {
                    return Ok(Box::new(EmptyQuery));
                }
                if tokens.len() == 1 || (proximity.ordered && proximity.max_gaps == Some(0)) {
                    let query = phrase_query(handle, &tokens, 0, None);
                    if scoring {
                        hl.add_analyzed_phrase(field, tokens, 0, false);
                    }
                    return Ok(apply_boost(query, Some(self.boost)));
                }
                let leaves = tokens.iter().map(exact).collect();
                if scoring {
                    hl.add_terms(field, tokens.into_iter().map(|(_, word)| word));
                }
                (leaves, proximity)
            }
            Rule::Prefix(prefix) => {
                let prefix = prefix.to_lowercase();
                let pattern = format!("{}.*", escape_regex(&prefix));
                if scoring {
                    hl.add_prefix(field, prefix);
                }
                let query = RegexQuery::from_pattern(&pattern, handle)
                    .map_err(|e| AppError::Invalid(format!("invalid interval prefix: {e}")))?;
                return Ok(apply_boost(Box::new(query), Some(self.boost)));
            }
            Rule::AllOf { items, proximity } => {
                let mut leaves = Vec::new();
                for item in items {
                    match Leaf::try_from(item)? {
                        Leaf::Match(query) => {
                            let tokens = analyze_terms(ctx.index, analyzer, query);
                            if tokens.is_empty() {
                                return Ok(Box::new(EmptyQuery));
                            }
                            leaves.extend(tokens.iter().map(exact));
                            if scoring {
                                hl.add_terms(field, tokens.into_iter().map(|(_, word)| word));
                            }
                        }
                        Leaf::Prefix {
                            prefix,
                            max_expansions,
                        } => {
                            let prefix = prefix.to_lowercase();
                            if scoring {
                                hl.add_prefix(field, prefix.clone());
                            }
                            leaves.push(IntervalLeafTerm::Prefix {
                                field: handle,
                                prefix,
                                max_expansions,
                            });
                        }
                    }
                }
                if leaves.is_empty() {
                    return Ok(Box::new(EmptyQuery));
                }
                (leaves, proximity)
            }
        };
        let Proximity { ordered, max_gaps } = proximity;
        Ok(Box::new(IntervalsQuery::new(
            handle, leaves, ordered, max_gaps, self.boost,
        )))
    }
}
