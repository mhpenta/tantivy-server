use std::collections::BTreeMap;
use std::ops::Bound;

use serde_json::Value;
use tantivy::query::{
    AllQuery, BooleanQuery, DisjunctionMaxQuery, EmptyQuery, FuzzyTermQuery, Occur, Query,
    TermQuery,
};
use tantivy::schema::{Field, IndexRecordOption};
use tantivy::{Index, Score, Term};

use crate::engine::highlight::wildcard_matches;
use crate::engine::query::min_should_match::MinShouldMatchQuery;
use crate::engine::query::options::{
    Operator, PatternInput, PatternKind, PatternOptions, QueryStringOptions,
};
use crate::engine::query::range::compile_qs_range;
use crate::engine::query::{
    apply_boost, build_exact_term, compile_exists, compile_pattern, parse_min_should_match,
    phrase_query, ClauseMode, CompileContext, HighlightSpec,
};
use crate::engine::schema::{analyze_terms, CompiledSchema, FieldKind, FieldSpec};
use crate::error::{AppError, Result};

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
        let (name, boost) = match selector.split_once('^') {
            Some((name, suffix)) => {
                let boost = suffix
                    .parse::<Score>()
                    .ok()
                    .filter(|b| b.is_finite() && *b >= 0.0)
                    .ok_or_else(|| {
                        AppError::Invalid(format!(
                            "invalid query_string field boost '{selector}', expected field^number"
                        ))
                    })?;
                (name, Some(boost))
            }
            None => (selector, None),
        };
        if name.trim().is_empty() {
            return Err(AppError::Invalid(
                "query_string field name cannot be empty".into(),
            ));
        }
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

#[derive(Debug, Clone, PartialEq)]
enum QsToken {
    LParen,
    RParen,
    GroupBoost(Score),
    And,
    Or,
    Not,
    Plus,
    Minus,
    FieldPrefix(String),
    Exists {
        boost: Option<Score>,
    },
    Phrase {
        text: String,
        slop: u32,
        boost: Option<Score>,
    },
    Range {
        lower_incl: bool,
        upper_incl: bool,
        lower: String,
        upper: String,
        boost: Option<Score>,
    },
    Term {
        text: String,
        has_unescaped_wildcard: bool,
        fuzziness: Option<u8>,
        boost: Option<Score>,
    },
}

/// Compile an Elasticsearch-compatible `query_string` clause with strict syntax validation.
///
/// Supports Boolean operators (`AND`, `OR`, `NOT`, `AND NOT`, `&&`, `||`, `!`, `+`, `-`),
/// grouping parentheses (including `field:(...)`), quoted phrases with optional `~slop`,
/// trailing prefixes and general wildcards (`*`, `?`) with mapped normalization, field
/// prefixes (`field:value`), range queries (`[a TO b]` / `{a TO b}`), fuzziness (`~1`/`~2`),
/// and boosts (`^2.0`). Invalid syntax returns `AppError::Invalid` (HTTP 400 `parsing_exception`)
/// instead of silently dropping tokens.
pub(super) fn compile_query_string(
    options: QueryStringOptions<'_>,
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
    let tokens = lex_qs(raw_query, options.phrase_slop)?;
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
    let parsed = parser.parse_group(&default_fields, 0, false)?;
    if parser.pos < parser.tokens.len() {
        return Err(AppError::Invalid(format!(
            "query_string syntax error: unexpected token {:?}",
            parser.tokens[parser.pos]
        )));
    }
    Ok(match parsed {
        Some(query) => apply_boost(query.finish(options.minimum_should_match)?, boost),
        None => Box::new(EmptyQuery),
    })
}

fn lex_qs(input: &str, phrase_slop: u32) -> Result<Vec<QsToken>> {
    let mut chars = input.chars();
    let mut tokens = Vec::new();

    while let Some(ch) = chars.clone().next() {
        match ch {
            c if c.is_whitespace() => {
                chars.next();
            }
            '(' | ')' | '!' => {
                chars.next();
                tokens.push(match ch {
                    '(' => QsToken::LParen,
                    ')' => QsToken::RParen,
                    _ => QsToken::Not,
                });
            }
            '&' if chars.as_str().starts_with("&&") => {
                chars.nth(1);
                tokens.push(QsToken::And);
            }
            '|' if chars.as_str().starts_with("||") => {
                chars.nth(1);
                tokens.push(QsToken::Or);
            }
            '+' | '-' => {
                chars.next();
                if chars
                    .clone()
                    .next()
                    .is_some_and(|c| !c.is_whitespace() && c != ')')
                {
                    tokens.push(if ch == '+' {
                        QsToken::Plus
                    } else {
                        QsToken::Minus
                    });
                }
            }
            '"' => {
                chars.next();
                let mut text = String::new();
                let mut closed = false;
                while let Some(c) = chars.next() {
                    match c {
                        '\\' => text.push(chars.next().ok_or_else(|| {
                            AppError::Invalid(
                                "query_string syntax error: dangling escape in quoted phrase"
                                    .into(),
                            )
                        })?),
                        '"' => {
                            closed = true;
                            break;
                        }
                        _ => text.push(c),
                    }
                }
                if !closed {
                    return Err(AppError::Invalid(
                        "query_string syntax error: unterminated quoted phrase".into(),
                    ));
                }
                let mut slop = phrase_slop;
                if chars.as_str().starts_with('~') {
                    chars.next();
                    let num_str = take_while(&mut chars, |c| c.is_ascii_digit());
                    if num_str.is_empty() {
                        return Err(AppError::Invalid(
                            "query_string syntax error: phrase proximity '~' requires a non-negative integer".into(),
                        ));
                    }
                    slop = num_str.parse::<i32>().map_err(|_| {
                        AppError::Invalid(format!(
                            "query_string syntax error: invalid phrase slop '{num_str}'"
                        ))
                    })? as u32;
                }
                let boost = lex_optional_boost(&mut chars)?;
                if let Some(ch) = chars.clone().next().filter(|&c| !is_token_boundary(c)) {
                    return Err(AppError::Invalid(format!(
                        "query_string syntax error: unexpected character '{}' after quoted phrase",
                        ch
                    )));
                }
                tokens.push(QsToken::Phrase { text, slop, boost });
            }
            '[' | '{' => {
                let lower_incl = ch == '[';
                chars.next();
                let inner = take_while(&mut chars, |c| c != ']' && c != '}');
                let Some(close_ch) = chars.next() else {
                    return Err(AppError::Invalid(
                        "query_string syntax error: unterminated range expression".into(),
                    ));
                };
                let upper_incl = close_ch == ']';
                let (lower, upper) = split_range_bounds(inner).ok_or_else(|| {
                    AppError::Invalid(format!(
                        "query_string syntax error: invalid range '[{inner}]'; expected '[lower TO upper]'"
                    ))
                })?;
                if chars.as_str().starts_with('~') {
                    return Err(AppError::Invalid(
                        "query_string syntax error: proximity '~' is not valid after bracket expression".into(),
                    ));
                }
                let boost = lex_optional_boost(&mut chars)?;
                if let Some(ch) = chars.clone().next().filter(|&c| !is_token_boundary(c)) {
                    return Err(AppError::Invalid(format!(
                        "query_string syntax error: unexpected character '{}' after range",
                        ch
                    )));
                }
                if lower == "*" && upper == "*" {
                    tokens.push(QsToken::Exists { boost });
                    continue;
                }
                tokens.push(QsToken::Range {
                    lower_incl,
                    upper_incl,
                    lower,
                    upper,
                    boost,
                });
            }
            ']' | '}' => {
                return Err(AppError::Invalid(format!(
                    "query_string syntax error: unexpected '{}'",
                    ch
                )));
            }
            '~' => {
                return Err(AppError::Invalid(
                    "query_string syntax error: unexpected '~'".into(),
                ));
            }
            '^' => {
                if matches!(tokens.last(), Some(QsToken::RParen)) {
                    if let Some(b) = lex_optional_boost(&mut chars)? {
                        tokens.push(QsToken::GroupBoost(b));
                        continue;
                    }
                }
                return Err(AppError::Invalid(
                    "query_string syntax error: unexpected '^'".into(),
                ));
            }
            ':' => {
                return Err(AppError::Invalid(
                    "query_string syntax error: unexpected ':' without field name".into(),
                ));
            }
            '/' if starts_regex(chars.as_str()) => {
                return Err(AppError::Invalid(
                    "query_string slash regex is unsupported, use OR or a wildcard, or quote literal slashes".into(),
                ));
            }
            _ => {
                let mut text = String::new();
                let raw_term = chars.as_str();
                let mut has_unescaped_wildcard = false;
                let mut has_escape = false;
                let mut is_field_prefix = false;
                while let Some(c) = chars.clone().next() {
                    if c == '\\' {
                        has_escape = true;
                        chars.next();
                        text.push(chars.next().ok_or_else(|| {
                            AppError::Invalid(
                                "query_string syntax error: dangling escape '\\'".into(),
                            )
                        })?);
                    } else if c == ':' {
                        chars.next();
                        is_field_prefix = true;
                        break;
                    } else if is_token_boundary(c)
                        || matches!(c, '"' | '[' | ']' | '{' | '}' | '~' | '^')
                        || chars.as_str().starts_with("&&")
                        || chars.as_str().starts_with("||")
                    {
                        break;
                    } else {
                        has_unescaped_wildcard |= matches!(c, '*' | '?');
                        text.push(c);
                        chars.next();
                    }
                }

                if is_field_prefix {
                    if text.is_empty() {
                        return Err(AppError::Invalid(
                            "query_string syntax error: empty field name before ':'".into(),
                        ));
                    }
                    tokens.push(QsToken::FieldPrefix(text));
                    continue;
                }

                if has_escape && has_unescaped_wildcard {
                    // Retain escapes for the wildcard compiler so a literal
                    // star in the same pattern as a real star stays literal.
                    text.clear();
                    text.push_str(&raw_term[..raw_term.len() - chars.as_str().len()]);
                }
                if !has_escape && !has_unescaped_wildcard {
                    match text.as_str() {
                        "AND" => {
                            tokens.push(QsToken::And);
                            continue;
                        }
                        "OR" => {
                            tokens.push(QsToken::Or);
                            continue;
                        }
                        "NOT" => {
                            tokens.push(QsToken::Not);
                            continue;
                        }
                        _ => {}
                    }
                }

                let mut fuzziness = None;
                if chars.as_str().starts_with('~') {
                    chars.next();
                    let fstr = take_while(&mut chars, |c| !is_token_boundary(c) && c != '^');
                    if fstr.is_empty() {
                        fuzziness = Some(2);
                    } else {
                        let dist = fstr.parse::<u8>().map_err(|_| {
                            AppError::Invalid(format!(
                                "query_string syntax error: invalid fuzziness '~{fstr}'"
                            ))
                        })?;
                        if dist > 2 {
                            return Err(AppError::Invalid(format!(
                                "query_string syntax error: fuzziness '~{dist}' exceeds maximum of 2"
                            )));
                        }
                        fuzziness = Some(dist);
                    }
                }

                let boost = lex_optional_boost(&mut chars)?;
                if let Some(ch) = chars.clone().next().filter(|&c| !is_token_boundary(c)) {
                    return Err(AppError::Invalid(format!(
                        "query_string syntax error: unexpected character '{}' after term '{text}'",
                        ch
                    )));
                }

                if has_unescaped_wildcard && text == "*" && fuzziness.is_none() {
                    tokens.push(QsToken::Exists { boost });
                    continue;
                }
                tokens.push(QsToken::Term {
                    text,
                    has_unescaped_wildcard,
                    fuzziness,
                    boost,
                });
            }
        }
    }

    Ok(tokens)
}

fn is_token_boundary(ch: char) -> bool {
    ch.is_whitespace() || matches!(ch, '(' | ')')
}

// Chars keeps the cursor on UTF-8 boundaries. Borrow the consumed slice for
// numeric suffixes and ranges instead of building temporary strings.
fn take_while<'a>(chars: &mut std::str::Chars<'a>, accept: impl Fn(char) -> bool) -> &'a str {
    let start = chars.as_str();
    while chars.clone().next().is_some_and(&accept) {
        chars.next();
    }
    &start[..start.len() - chars.as_str().len()]
}

fn lex_optional_boost(chars: &mut std::str::Chars<'_>) -> Result<Option<Score>> {
    if !chars.as_str().starts_with('^') {
        return Ok(None);
    }
    chars.next();
    let s = take_while(chars, |c| !is_token_boundary(c));
    if s.is_empty() {
        return Err(AppError::Invalid(
            "query_string syntax error: '^' requires a numeric boost".into(),
        ));
    }
    let b = s.parse::<Score>().map_err(|_| {
        AppError::Invalid(format!("query_string syntax error: invalid boost '^{s}'"))
    })?;
    if !b.is_finite() || b < 0.0 {
        return Err(AppError::Invalid(format!(
            "query_string syntax error: boost must be non-negative finite number, got '{s}'"
        )));
    }
    Ok(Some(b))
}

// A slash inside a token (10-Q/A), a quoted slash or an escaped slash
// is literal. Check the closing delimiter before lexing regex metacharacters.
fn starts_regex(input: &str) -> bool {
    let mut chars = input[1..].chars();
    while let Some(ch) = chars.next() {
        match ch {
            '\\' => {
                chars.next();
            }
            '/' => {
                return chars
                    .next()
                    .is_none_or(|c| is_token_boundary(c) || matches!(c, '^' | '~'))
            }
            _ => {}
        }
    }
    false
}

fn split_range_bounds(inner: &str) -> Option<(String, String)> {
    let mut parts = inner.split_whitespace();
    let lower = parts.next()?;
    if parts.next()? != "TO" {
        return None;
    }
    let upper = parts.next()?;
    parts
        .next()
        .is_none()
        .then(|| (lower.to_owned(), upper.to_owned()))
}

struct QsParser<'a> {
    tokens: &'a [QsToken],
    pos: usize,
    schema: &'a CompiledSchema,
    index: &'a Index,
    ctx: CompileContext<'a>,
    default_operator: Operator,
    mode: ClauseMode,
    hl: &'a mut HighlightSpec,
}

impl<'a> QsParser<'a> {
    fn peek(&self) -> Option<&'a QsToken> {
        self.tokens.get(self.pos)
    }

    fn take(&mut self) -> Option<&'a QsToken> {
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
            }) => Some(text.as_str()),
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
        clauses: &mut Vec<(Occur, Box<dyn Query>)>,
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
            clauses.push((occur, apply_boost(query, boost)));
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
                            group.first_boosts = Some(Vec::new());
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

    fn parse_atom(
        &mut self,
        fields: &ResolvedFields,
        depth: usize,
        negated: bool,
    ) -> Result<Option<Operand>> {
        // Optional `field:` override
        let override_fields = if let Some(QsToken::FieldPrefix(fname)) = self.peek() {
            let name = fname.as_str();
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
                    compile_exists(&field.spec.index_path, self.schema).map(Some)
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
                        .map(Some)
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
                        self.compile_pattern(field, text, negated).map(Some)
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

    fn compile_literal(
        &mut self,
        field: &Target,
        text: &str,
        slop: Option<u32>,
        fuzziness: Option<u8>,
        negated: bool,
    ) -> Result<Option<Box<dyn Query>>> {
        let spec = field.spec;
        let name = &spec.index_path;
        let mode = if negated {
            ClauseMode::Filter
        } else {
            self.mode
        };
        if spec.kind != FieldKind::Text {
            let val = Value::String(text.to_owned());
            let Some(term) = build_exact_term(self.schema, name, &val)? else {
                return Ok(Some(Box::new(EmptyQuery)));
            };
            if mode == ClauseMode::Scoring {
                self.hl.add_term(name, text.to_lowercase());
            }
            if let Some(dist @ 1..=2) = fuzziness {
                if spec.kind != FieldKind::Keyword {
                    return Err(AppError::Invalid(format!(
                        "fuzziness requires text or keyword field, got '{name}'"
                    )));
                }
                return Ok(Some(Box::new(FuzzyTermQuery::new(term, dist, true))));
            }
            return Ok(Some(Box::new(TermQuery::new(
                term,
                IndexRecordOption::Basic,
            ))));
        }
        let analyzer = spec.analyzer.unwrap_or_default().as_str();
        let mut tokens = analyze_terms(self.index, analyzer, text);
        if tokens.is_empty() {
            return Ok(None);
        }
        if let Some(slop) = slop {
            if tokens.len() > 1 && !spec.positions {
                if field.lenient {
                    return Ok(Some(Box::new(EmptyQuery)));
                }
                return Err(AppError::Invalid(format!(
                    "query_string phrase requires indexed positions on '{name}', use match instead"
                )));
            }
            let query = phrase_query(field.handle, &tokens, slop, None);
            if mode == ClauseMode::Scoring {
                self.hl.add_analyzed_phrase(name, tokens, slop, false);
            }
            return Ok(Some(query));
        }
        if tokens.len() == 1 {
            let (_, word) = tokens.pop().unwrap();
            let term = Term::from_field_text(field.handle, &word);
            if mode == ClauseMode::Scoring {
                self.hl.add_term(name, word);
            }
            return Ok(Some(match fuzziness {
                Some(dist @ 1..=2) => Box::new(FuzzyTermQuery::new(term, dist, true)),
                _ => Box::new(TermQuery::new(term, mode.record_option())),
            }));
        }
        if matches!(fuzziness, Some(1..=2)) {
            return Err(AppError::Invalid(
                "query_string fuzziness requires one token, use match for multiple tokens".into(),
            ));
        }
        let mut clauses = Vec::with_capacity(tokens.len());
        self.append_terms(field, tokens, negated, None, &mut clauses);
        Ok(Some(Box::new(BooleanQuery::new(clauses))))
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
        compile_qs_range(field.spec, field.handle, lower_bound, upper_bound, self.ctx)
    }
}

// Keep boosts outside the candidate root until the parser knows whether it
// is a Boolean query. Elasticsearch applies the threshold inside those boosts.
struct Operand {
    query: Box<dyn Query>,
    boosts: Vec<Score>,
}

impl Operand {
    fn new(query: Box<dyn Query>) -> Self {
        Self {
            query,
            boosts: Vec::new(),
        }
    }

    fn boosted(mut self, boost: Option<Score>) -> Self {
        if let Some(boost) = boost {
            if self.query.is::<BooleanQuery>() {
                self.boosts.push(boost);
            } else {
                self.query = apply_boost(self.query, Some(boost));
            }
        }
        self
    }

    fn into_query(self) -> Box<dyn Query> {
        self.boosts
            .into_iter()
            .fold(self.query, |q, b| apply_boost(q, Some(b)))
    }

    fn finish(mut self, minimum: Option<&Value>) -> Result<Box<dyn Query>> {
        if let (Some(raw), Some(group)) = (minimum, self.query.downcast_mut::<BooleanQuery>()) {
            let optional = group
                .clauses()
                .iter()
                .filter(|(o, _)| *o == Occur::Should)
                .count();
            let count = parse_min_should_match(Some(raw), optional, false)?;
            if count > optional {
                return Ok(Box::new(EmptyQuery));
            }
            if count >= 2 && count < optional {
                let mut should_queries = Vec::with_capacity(optional);
                let mut other_clauses = Vec::new();
                for (occur, sub) in group.clauses() {
                    if *occur == Occur::Should {
                        should_queries.push(sub.box_clone());
                    } else {
                        other_clauses.push((*occur, sub.box_clone()));
                    }
                }
                let quorum: Box<dyn Query> =
                    Box::new(MinShouldMatchQuery::new(should_queries, count));
                self.query = if other_clauses.is_empty() {
                    quorum
                } else {
                    other_clauses.push((Occur::Must, quorum));
                    Box::new(BooleanQuery::new(other_clauses))
                };
            } else if count > 0 {
                group.set_minimum_number_should_match(count);
            }
        }
        Ok(self.into_query())
    }
}

#[derive(Default)]
struct Group {
    clauses: Vec<(Occur, Box<dyn Query>)>,
    // Lucene unwraps the first unmodified query if no other clause survives.
    // A removed first operand or an explicit modifier keeps the Boolean root.
    first_boosts: Option<Vec<Score>>,
}

impl Group {
    fn push(&mut self, occur: Occur, operand: Operand, first_unmodified: bool) {
        let query = if first_unmodified {
            self.first_boosts = Some(operand.boosts);
            operand.query
        } else {
            operand.into_query()
        };
        self.clauses.push((occur, query));
    }

    fn finish(mut self) -> Option<Operand> {
        if self.clauses.is_empty() {
            return None;
        }
        if let Some(boosts) = self.first_boosts {
            if self.clauses.len() == 1 {
                return Some(Operand {
                    query: self.clauses.pop().unwrap().1,
                    boosts,
                });
            }
            if !boosts.is_empty() {
                let first = &mut self.clauses[0].1;
                let query = std::mem::replace(first, Box::new(EmptyQuery));
                *first = Operand { query, boosts }.into_query();
            }
        }
        let required = self.clauses.iter().any(|(o, _)| *o == Occur::Must);
        let optional = self.clauses.iter().any(|(o, _)| *o == Occur::Should);
        if !required && !optional {
            self.clauses.push((Occur::Must, Box::new(AllQuery)));
        }
        // Tantivy defaults to zero if a prohibited clause is present.
        let minimum = usize::from(!required && optional);
        Some(Operand::new(Box::new(
            BooleanQuery::with_minimum_required_clauses(self.clauses, minimum),
        )))
    }
}

fn across_fields(
    fields: &[Target],
    mut compile: impl FnMut(&Target) -> Result<Option<Box<dyn Query>>>,
) -> Result<Option<Operand>> {
    let mut subs = Vec::new();
    let mut first = None;
    let mut removed = false;
    for field in fields {
        match compile(field) {
            Ok(Some(q)) if first.is_none() && subs.is_empty() => {
                first = Some(Operand::new(q).boosted(field.boost));
            }
            Ok(Some(q)) => {
                if let Some(one) = first.take() {
                    subs.reserve(fields.len());
                    subs.push(one.into_query());
                }
                subs.push(apply_boost(q, field.boost));
            }
            Ok(None) => removed = true,
            // The all-fields selector also covers dates, booleans and numbers.
            // A literal can be inapplicable to some of those fields.
            Err(AppError::Invalid(_))
                if field.lenient
                    && !matches!(field.spec.kind, FieldKind::Text | FieldKind::Keyword) =>
            {
                continue
            }
            Err(e) => return Err(e),
        }
    }
    // Dropped words do not count toward minimum_should_match. An unmapped
    // field still represents a real clause that matches no documents.
    if let Some(one) = first {
        return Ok(Some(one));
    }
    if subs.is_empty() {
        return Ok((!removed).then(|| Operand::new(Box::new(EmptyQuery))));
    }
    Ok(Some(Operand::new(Box::new(DisjunctionMaxQuery::new(subs)))))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unicode_escapes_and_suffixes_keep_character_boundaries() {
        use QsToken::*;
        assert_eq!(
            lex_qs(r#"+名:("café \"猫\""~2^1.5 OR 雪\ 山~1)^3 && [ä TO 月}"#, 0).unwrap(),
            vec![
                Plus,
                FieldPrefix("名".into()),
                LParen,
                Phrase {
                    text: "café \"猫\"".into(),
                    slop: 2,
                    boost: Some(1.5)
                },
                Or,
                Term {
                    text: "雪 山".into(),
                    has_unescaped_wildcard: false,
                    fuzziness: Some(1),
                    boost: None
                },
                RParen,
                GroupBoost(3.0),
                And,
                Range {
                    lower_incl: true,
                    upper_incl: false,
                    lower: "ä".into(),
                    upper: "月".into(),
                    boost: None
                },
            ]
        );
        for invalid in [
            "é\\",
            "\"月\\",
            "月^猫",
            "月~猫",
            "[ä TO 雪 extra]",
            "\"猫\"~",
        ] {
            assert!(lex_qs(invalid, 0).is_err(), "{invalid}");
        }
    }
}
