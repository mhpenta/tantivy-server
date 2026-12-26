use serde_json::Value;
use std::ops::Bound;

use tantivy::query::{EmptyQuery, FuzzyTermQuery, Query, TermQuery};
use tantivy::schema::IndexRecordOption;
use tantivy::Term;

use super::{across_fields, resolve_fields, Operand, QsParser, QsToken, ResolvedFields, Target};
use crate::error::{AppError, Result};
use crate::query::options::{PatternInput, PatternKind, PatternOptions};
use crate::query::range::{self, DateBounds};
use crate::query::term::{compile_exists, compile_pattern};
use crate::query::{build_exact_term, phrase_query, ClauseMode};
use crate::schema::{analyze_terms, FieldKind};

impl QsParser<'_> {
    pub(super) fn parse_atom(
        &mut self,
        fields: &ResolvedFields,
        depth: usize,
        negated: bool,
    ) -> Result<Option<Operand>> {
        // Optional `field:` override
        let override_fields = if let Some(QsToken::FieldPrefix(fname)) = self.peek() {
            let name = fname.as_ref();
            self.pos += 1;
            if matches!(
                self.peek(),
                None | Some(QsToken::RParen) | Some(QsToken::And) | Some(QsToken::Or)
            ) {
                return Err(AppError::Invalid(format!(
                    "query_string syntax error: missing value after '{name}:'"
                )));
            }
            Some(resolve_fields(self.schema, [name])?)
        } else {
            None
        };

        let target_fields = override_fields.as_ref().unwrap_or(fields);

        let Some(tok) = self.take() else {
            return Err(AppError::Invalid(
                "query_string syntax error: expected search clause".into(),
            ));
        };

        match tok {
            QsToken::LParen => {
                if matches!(self.peek(), Some(QsToken::RParen)) {
                    return Err(AppError::Invalid(
                        "query_string syntax error: empty parentheses '()'".into(),
                    ));
                }
                let q = self.parse_group(target_fields, depth + 1, negated)?;
                if let Some(QsToken::GroupBoost(b)) = self.peek() {
                    let boost = *b;
                    self.pos += 1;
                    return Ok(q.map(|q| q.boosted(Some(boost))));
                }
                Ok(q)
            }
            QsToken::Exists { boost } => {
                let q = across_fields(&target_fields.targets, |field| {
                    let query = compile_exists(&field.spec.index_path, self.schema);
                    Ok(Some(Operand::Query(query)))
                })?;
                Ok(q.map(|q| q.boosted(*boost)))
            }
            QsToken::Phrase { text, slop, boost } => {
                let q = across_fields(target_fields.indexed()?, |field| {
                    self.compile_literal(field, text, Some(*slop), None, negated)
                })?;
                Ok(q.map(|q| q.boosted(*boost)))
            }
            QsToken::Range {
                lower_incl,
                upper_incl,
                lower,
                upper,
                boost,
            } => {
                let q = across_fields(target_fields.indexed()?, |field| {
                    self.compile_range(field, *lower_incl, *upper_incl, lower, upper)
                        .map(|q| Some(Operand::Query(q)))
                })?;
                Ok(q.map(|q| q.boosted(*boost)))
            }
            QsToken::Term {
                text,
                has_unescaped_wildcard,
                fuzziness,
                boost,
            } => {
                if *has_unescaped_wildcard && fuzziness.is_some() {
                    return Err(AppError::Invalid(
                        "query_string cannot combine wildcard and fuzziness on the same term"
                            .into(),
                    ));
                }
                let targets = target_fields.indexed()?;
                let q = across_fields(targets, |field| {
                    if *has_unescaped_wildcard {
                        self.compile_pattern(field, text, negated)
                            .map(|q| Some(Operand::Query(q)))
                    } else {
                        self.compile_literal(field, text, None, *fuzziness, negated)
                    }
                })?;
                Ok(q.map(|q| q.boosted(*boost)))
            }
            other => Err(AppError::Invalid(format!(
                "query_string syntax error: unexpected token {other:?}"
            ))),
        }
    }

    fn compile_pattern(
        &mut self,
        field: &Target,
        text: &str,
        negated: bool,
    ) -> Result<Box<dyn Query>> {
        let name = &field.spec.index_path;
        let (kind, value) = match text.strip_suffix('*') {
            Some(prefix) if !prefix.contains(['*', '?', '\\']) => (PatternKind::Prefix, prefix),
            _ => (PatternKind::Wildcard, text),
        };
        let input = PatternInput {
            field: name,
            value,
            options: PatternOptions::default(),
        };
        let mode = if negated {
            ClauseMode::Filter
        } else {
            self.mode
        };
        compile_pattern(kind, input, self.schema, mode, self.hl)
    }

    pub(super) fn compile_literal(
        &mut self,
        field: &Target,
        text: &str,
        slop: Option<u32>,
        fuzziness: Option<u8>,
        negated: bool,
    ) -> Result<Option<Operand>> {
        let spec = field.spec;
        let name = &spec.index_path;
        let mode = if negated {
            ClauseMode::Filter
        } else {
            self.mode
        };
        if spec.kind != FieldKind::Text {
            let val = Value::String(text.to_owned());
            let Some(term) = build_exact_term(self.schema, name, &val, self.ctx.now_ms)? else {
                return Ok(Some(Operand::Query(Box::new(EmptyQuery))));
            };
            if mode == ClauseMode::Scoring {
                if let Some(word) = term.value().as_str() {
                    self.hl.add_term(name, word.to_owned());
                }
            }
            if let Some(dist @ 1..=2) = fuzziness {
                if spec.kind != FieldKind::Keyword {
                    return Err(AppError::Invalid(format!(
                        "fuzziness requires text or keyword field, got '{name}'"
                    )));
                }
                return Ok(Some(Operand::Query(Box::new(FuzzyTermQuery::new(
                    term, dist, true,
                )))));
            }
            return Ok(Some(Operand::Query(Box::new(TermQuery::new(
                term,
                IndexRecordOption::Basic,
            )))));
        }
        let analyzer = spec.analyzer.unwrap_or_default().as_str();
        let mut tokens = analyze_terms(self.index, analyzer, text);
        if tokens.is_empty() {
            return Ok(None);
        }
        if let Some(slop) = slop {
            if tokens.len() > 1 && !spec.positions {
                if field.lenient {
                    return Ok(Some(Operand::Query(Box::new(EmptyQuery))));
                }
                return Err(AppError::Invalid(format!(
                    "query_string phrase requires indexed positions on '{name}', use match instead"
                )));
            }
            let query = phrase_query(field.handle, &tokens, slop, None)?;
            if mode == ClauseMode::Scoring {
                self.hl.add_analyzed_phrase(name, tokens, slop, false);
            }
            return Ok(Some(Operand::Query(query)));
        }
        if let [(_, word)] = tokens.as_mut_slice() {
            let term = Term::from_field_text(field.handle, word);
            if mode == ClauseMode::Scoring {
                self.hl.add_term(name, std::mem::take(word));
            }
            return Ok(Some(Operand::Query(match fuzziness {
                Some(dist @ 1..=2) => Box::new(FuzzyTermQuery::new(term, dist, true)),
                _ => Box::new(TermQuery::new(term, mode.record_option())),
            })));
        }
        if matches!(fuzziness, Some(1..=2)) {
            return Err(AppError::Invalid(
                "query_string fuzziness requires one token, use match for multiple tokens".into(),
            ));
        }
        let mut clauses = Vec::with_capacity(tokens.len());
        self.append_terms(field, tokens, negated, None, &mut clauses);
        Ok(Some(Operand::boolean(clauses)))
    }

    fn compile_range(
        &self,
        field: &Target,
        lower_incl: bool,
        upper_incl: bool,
        lower: &str,
        upper: &str,
    ) -> Result<Box<dyn Query>> {
        let lower_val = (lower != "*").then(|| Value::String(lower.to_string()));
        let upper_val = (upper != "*").then(|| Value::String(upper.to_string()));
        let lower_bound = match lower_val.as_ref() {
            None => Bound::Unbounded,
            Some(v) if lower_incl => Bound::Included(v),
            Some(v) => Bound::Excluded(v),
        };
        let upper_bound = match upper_val.as_ref() {
            None => Bound::Unbounded,
            Some(v) if upper_incl => Bound::Included(v),
            Some(v) => Bound::Excluded(v),
        };
        range::compile_resolved(
            field.spec,
            Some(field.handle),
            lower_bound,
            upper_bound,
            DateBounds::QueryString,
            self.ctx,
        )
    }
}
