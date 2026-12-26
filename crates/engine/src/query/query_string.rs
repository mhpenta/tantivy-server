mod atom;
mod lexer;
mod operand;

use super::parse_min_should_match;
use std::collections::BTreeMap;
use tantivy::query::{AllQuery, EmptyQuery, Occur, Query, TermQuery};
use tantivy::schema::Field;
use tantivy::{Index, Score, Term};

use super::options::{parse_field_boost, Operator, QueryStringOptions};
use super::{apply_boost, ClauseMode, CompileContext};
use crate::error::{AppError, Result};
use crate::highlight::HighlightSpec;
use crate::schema::{analyze_terms, CompiledSchema, FieldKind, FieldSpec};
use crate::wildcard::wildcard_matches;
use lexer::{lex_qs, QsToken};
use operand::{across_fields, Operand};

const MAX_NESTING_DEPTH: usize = 64;

struct Target<'a> {
    spec: &'a FieldSpec,
    handle: Field,
    boost: Option<Score>,
    lenient: bool,
}

struct ResolvedFields<'a> {
    targets: Vec<Target<'a>>,
    display_only: Option<&'a str>,
}

impl<'a> ResolvedFields<'a> {
    // Check explicit names only when a value is searched. A presence test
    // or a clause with its own field prefix does not search the default.
    fn indexed(&self) -> Result<&[Target<'a>]> {
        if let Some(name) = self.display_only {
            return Err(super::unindexed_field(name));
        }
        // Column-only targets follow the indexed fields and support presence.
        Ok(&self.targets[..self.targets.partition_point(|field| field.spec.indexed)])
    }
}

fn resolve_fields<'a, 's>(
    schema: &'a CompiledSchema,
    selectors: impl IntoIterator<Item = &'s str>,
) -> Result<ResolvedFields<'a>> {
    let mut fields = BTreeMap::<_, Target>::new();
    let mut display_only = None;
    for selector in selectors {
        let (name, boost) = parse_field_boost(selector, "query_string")?;
        let pattern = name.contains(['*', '?']);
        let mut add = |spec: &'a FieldSpec| -> Result<()> {
            if spec.indexed || spec.fast {
                // Overlapping selectors expand to a single query per field.
                // A bare wildcard must not erase a more specific boost.
                let target = fields
                    .entry((!spec.indexed, &spec.index_path))
                    .or_insert_with(|| Target {
                        spec,
                        handle: schema.field_handles[&spec.index_path],
                        boost: None,
                        lenient: true,
                    });
                target.lenient &= name == "*";
                if let Some(factor) = boost {
                    let combined = target.boost.unwrap_or(1.0) * factor;
                    if !combined.is_finite() {
                        return Err(AppError::Invalid(format!(
                            "combined query_string boost for '{}' is too large",
                            spec.index_path
                        )));
                    }
                    target.boost = Some(combined);
                }
            } else if !pattern {
                display_only.get_or_insert(spec.index_path.as_str());
            }
            Ok(())
        };
        if pattern {
            for (field, spec) in &schema.spec.fields {
                if wildcard_matches(name, field) {
                    add(spec)?;
                }
            }
        } else if let Some(spec) = schema.field_spec(name) {
            add(spec)?;
        }
    }
    Ok(ResolvedFields {
        targets: fields.into_values().collect(),
        display_only,
    })
}

/// Compile an Elasticsearch-compatible `query_string` clause with strict syntax validation.
///
/// Supports Boolean operators (`AND`, `OR`, `NOT`, `AND NOT`, `&&`, `||`, `!`, `+`, `-`),
/// grouping parentheses (including `field:(...)`), quoted phrases with optional `~slop`,
/// trailing prefixes and general wildcards (`*`, `?`) with mapped normalization, field
/// prefixes (`field:value`), range queries (`[a TO b]` / `{a TO b}`), fuzziness (`~1`/`~2`),
/// and boosts (`^2.0`). Invalid syntax returns `AppError::QueryShard` (HTTP 400 `parsing_exception`)
/// instead of silently dropping tokens.
pub(super) fn compile_query_string(
    options: &QueryStringOptions<'_>,
    mode: ClauseMode,
    hl: &mut HighlightSpec,
    ctx: CompileContext<'_>,
) -> Result<Box<dyn Query>> {
    let CompileContext { schema, index, .. } = ctx;
    // Validate even when the query simplifies to one leaf or match-all.
    if options.minimum_should_match.is_some() {
        parse_min_should_match(options.minimum_should_match, 0, false)?;
    }
    let default_operator = options.operator()?;
    let raw_query = options.query.trim();
    let boost = options.boost;
    let default_fields = if let Some(fields) = &options.fields {
        resolve_fields(schema, fields.iter().copied())?
    } else {
        resolve_fields(schema, [options.default_field.unwrap_or("*")])?
    };
    if raw_query.is_empty() {
        return Ok(Box::new(EmptyQuery));
    }
    if raw_query == "*:*"
        || (raw_query == "*"
            && options.fields.is_none()
            && options.default_field.unwrap_or("*") == "*")
    {
        return Ok(apply_boost(Box::new(AllQuery), boost));
    }

    // Always lex and parse strictly even if default_fields is empty so syntax errors still 400.
    let syntax_error = |err| match err {
        AppError::Invalid(message) => AppError::QueryShard(message),
        other => other,
    };
    let tokens = lex_qs(raw_query, options.phrase_slop).map_err(syntax_error)?;
    if tokens.is_empty() {
        return Ok(Box::new(EmptyQuery));
    }

    let mut parser = QsParser {
        tokens: &tokens,
        pos: 0,
        schema,
        index,
        ctx,
        default_operator,
        mode,
        hl,
    };
    let parsed = parser
        .parse_group(&default_fields, 0, false)
        .map_err(syntax_error)?;
    if parser.pos < parser.tokens.len() {
        return Err(AppError::QueryShard(format!(
            "query_string syntax error: unexpected token {:?}",
            parser.tokens[parser.pos]
        )));
    }
    Ok(match parsed {
        Some(query) => apply_boost(query.finish(options.minimum_should_match)?, boost),
        None => Box::new(EmptyQuery),
    })
}

#[derive(Default)]
struct Group {
    clauses: Vec<(Occur, Operand)>,
    // An explicit modifier or a removed first operand keeps the Boolean root.
    unwrap_first: bool,
}

impl Group {
    fn push(&mut self, occur: Occur, operand: Operand, first_unmodified: bool) {
        self.unwrap_first |= first_unmodified;
        self.clauses.push((occur, operand));
    }

    fn finish(mut self) -> Option<Operand> {
        if self.clauses.is_empty() {
            return None;
        }
        if self.unwrap_first && self.clauses.len() == 1 {
            return self.clauses.pop().map(|(_, operand)| operand);
        }
        if self.clauses.iter().all(|(o, _)| *o == Occur::MustNot) {
            self.clauses
                .push((Occur::Must, Operand::Query(Box::new(AllQuery))));
        }
        Some(Operand::boolean(self.clauses))
    }
}

struct QsParser<'a> {
    tokens: &'a [QsToken<'a>],
    pos: usize,
    schema: &'a CompiledSchema,
    index: &'a Index,
    ctx: CompileContext<'a>,
    default_operator: Operator,
    mode: ClauseMode,
    hl: &'a mut HighlightSpec,
}

impl<'a> QsParser<'a> {
    fn peek(&self) -> Option<&'a QsToken<'a>> {
        self.tokens.get(self.pos)
    }

    fn take(&mut self) -> Option<&'a QsToken<'a>> {
        let tok = self.tokens.get(self.pos)?;
        self.pos += 1;
        Some(tok)
    }

    // Lucene's MultiTerm production joins consecutive unmodified words.
    // Leave a word immediately before AND/OR for that operator to bind to.
    fn take_words(&mut self) -> Option<String> {
        let plain = |i| match self.tokens.get(i) {
            Some(QsToken::Term {
                text,
                has_unescaped_wildcard: false,
                fuzziness: None,
                boost: None,
            }) => Some(text.as_ref()),
            _ => None,
        };
        let first = plain(self.pos)?;
        let mut end = self.pos + 1;
        let mut words = String::new();
        while let Some(next) = plain(end) {
            if matches!(self.tokens.get(end + 1), Some(QsToken::And | QsToken::Or)) {
                break;
            }
            if words.is_empty() {
                words.reserve(first.len() + 1 + next.len());
                words.push_str(first);
            }
            words.push(' ');
            words.push_str(next);
            end += 1;
        }
        if words.is_empty() {
            return None;
        }
        self.pos = end;
        Some(words)
    }

    fn default_occur(&self) -> Occur {
        match self.default_operator {
            Operator::And => Occur::Must,
            Operator::Or => Occur::Should,
        }
    }

    // Single-field runs contribute their analyzed terms directly to the
    // surrounding Boolean group. A field alternative or a modified operand
    // instead uses the same analysis inside its own group.
    fn append_terms(
        &mut self,
        field: &Target,
        tokens: Vec<(usize, String)>,
        negated: bool,
        boost: Option<Score>,
        clauses: &mut Vec<(Occur, Operand)>,
    ) {
        let occur = self.default_occur();
        let mode = if negated {
            ClauseMode::Filter
        } else {
            self.mode
        };
        clauses.reserve(tokens.len());
        for (_, word) in &tokens {
            let term = Term::from_field_text(field.handle, word);
            let query = Box::new(TermQuery::new(term, mode.record_option()));
            clauses.push((occur, Operand::Query(apply_boost(query, boost))));
        }
        if mode == ClauseMode::Scoring && !tokens.is_empty() {
            self.hl.add_terms(
                &field.spec.index_path,
                tokens.into_iter().map(|(_, word)| word),
            );
        }
    }

    fn parse_group(
        &mut self,
        fields: &ResolvedFields,
        depth: usize,
        negated_context: bool,
    ) -> Result<Option<Operand>> {
        if depth > MAX_NESTING_DEPTH {
            return Err(AppError::Invalid(
                "query_string syntax error: boolean nesting too deep".into(),
            ));
        }

        let start = self.pos;
        let mut group = Group::default();
        let mut prev_was_required_prefix = false;

        while let Some(tok) = self.peek() {
            if matches!(tok, QsToken::RParen) {
                if depth == 0 {
                    return Err(AppError::Invalid(
                        "query_string syntax error: unmatched ')'".into(),
                    ));
                }
                self.pos += 1;
                return Ok(group.finish());
            }

            let first = self.pos == start;
            if let Some(words) = self.take_words() {
                let fields = fields.indexed()?;
                prev_was_required_prefix = false;
                if let [field] = fields {
                    if field.spec.kind == FieldKind::Text {
                        let analyzer = field.spec.analyzer.unwrap_or_default().as_str();
                        let tokens = analyze_terms(self.index, analyzer, &words);
                        if first && tokens.len() == 1 {
                            group.unwrap_first = true;
                        }
                        self.append_terms(
                            field,
                            tokens,
                            negated_context,
                            field.boost,
                            &mut group.clauses,
                        );
                        continue;
                    }
                }
                // In a multi-field run the entire string is one alternative
                // per field, including a single literal for keyword fields.
                if let Some(q) = across_fields(fields, |field| {
                    self.compile_literal(field, &words, None, None, negated_context)
                })? {
                    group.push(self.default_occur(), q, first);
                }
                continue;
            }

            let mut required = self.default_operator == Operator::And;
            match tok {
                QsToken::And => {
                    if self.pos == start {
                        return Err(AppError::Invalid(
                            "query_string syntax error: missing clause before AND".into(),
                        ));
                    }
                    self.pos += 1;
                    required = true;
                    if let Some((occur @ Occur::Should, _)) = group.clauses.last_mut() {
                        *occur = Occur::Must;
                    }
                }
                QsToken::Or => {
                    if self.pos == start {
                        return Err(AppError::Invalid(
                            "query_string syntax error: missing clause before OR".into(),
                        ));
                    }
                    if self.default_operator == Operator::And && !prev_was_required_prefix {
                        if let Some((occur @ Occur::Must, _)) = group.clauses.last_mut() {
                            *occur = Occur::Should;
                        }
                    }
                    self.pos += 1;
                    required = false;
                }
                _ => {}
            }

            let mut prohibited = false;
            let mut explicit_prefix = false;
            match self.peek() {
                Some(QsToken::Not) | Some(QsToken::Minus) => {
                    self.pos += 1;
                    prohibited = true;
                    explicit_prefix = true;
                }
                Some(QsToken::Plus) => {
                    self.pos += 1;
                    required = true;
                    explicit_prefix = true;
                }
                _ => {}
            }

            // Must have an operand after binary/prefix operators.
            match self.peek() {
                None | Some(QsToken::RParen) => {
                    return Err(AppError::Invalid(
                        "query_string syntax error: expected clause after operator".into(),
                    ));
                }
                Some(QsToken::And) | Some(QsToken::Or) => {
                    return Err(AppError::Invalid(
                        "query_string syntax error: unexpected boolean operator".into(),
                    ));
                }
                Some(QsToken::Not) | Some(QsToken::Plus) | Some(QsToken::Minus)
                    if explicit_prefix =>
                {
                    return Err(AppError::Invalid(
                        "query_string syntax error: duplicate unary operator".into(),
                    ));
                }
                _ => {}
            }

            let clause_negated = negated_context || prohibited;
            let Some(q) = self.parse_atom(fields, depth, clause_negated)? else {
                // An analyzer can remove the entire operand (e.g. a stop word).
                continue;
            };

            prev_was_required_prefix = explicit_prefix && !prohibited;
            let occur = if prohibited {
                Occur::MustNot
            } else if required {
                Occur::Must
            } else {
                Occur::Should
            };
            group.push(occur, q, first && !explicit_prefix);
        }

        if depth > 0 {
            return Err(AppError::Invalid(
                "query_string syntax error: unmatched '('".into(),
            ));
        }

        Ok(group.finish())
    }
}
