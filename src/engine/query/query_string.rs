use std::ops::Bound;

use serde_json::Value;
use tantivy::query::{
    AllQuery, BooleanQuery, EmptyQuery, FuzzyTermQuery, Occur, PhraseQuery, Query, RangeQuery,
    RegexQuery, TermQuery,
};
use tantivy::schema::IndexRecordOption;
use tantivy::{Index, Score, Term};

use crate::engine::query::{
    apply_boost, build_exact_term, build_range_bound_term, escape_regex, wildcard_to_regex,
    HighlightSpec,
};
use crate::engine::schema::{analyze_terms, CompiledSchema, FieldKind};
use crate::error::{AppError, Result};

const MAX_NESTING_DEPTH: usize = 64;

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
/// trailing prefixes and general wildcards (`*`, `?`) lowercased on text fields, field
/// prefixes (`field:value`), range queries (`[a TO b]` / `{a TO b}`), fuzziness (`~1`/`~2`),
/// and boosts (`^2.0`). Invalid syntax returns `AppError::Invalid` (HTTP 400 `parsing_exception`)
/// instead of silently dropping tokens.
pub(crate) fn compile_query_string(
    val: &Value,
    schema: &CompiledSchema,
    index: &Index,
    filter_context: bool,
    hl: &mut HighlightSpec,
) -> Result<Box<dyn Query>> {
    let obj = val
        .as_object()
        .ok_or_else(|| AppError::Invalid("query_string must be an object".into()))?;
    let raw_query = obj
        .get("query")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim();
    let boost = obj
        .get("boost")
        .and_then(|v| v.as_f64())
        .map(|b| b as Score);

    if raw_query.is_empty() {
        return Ok(Box::new(EmptyQuery));
    }
    if raw_query == "*" || raw_query == "*:*" {
        return Ok(apply_boost(Box::new(AllQuery), boost));
    }

    let default_field_name = obj.get("default_field").and_then(|v| v.as_str());
    let default_fields: Vec<String> = if let Some(df) = default_field_name {
        if schema.field_handle(df).is_some() {
            vec![df.to_string()]
        } else {
            Vec::new()
        }
    } else {
        schema
            .spec
            .fields
            .iter()
            .filter(|(_, s)| s.kind == FieldKind::Text && s.indexed)
            .map(|(name, _)| name.clone())
            .collect()
    };

    let default_and = match obj.get("default_operator").and_then(|v| v.as_str()) {
        None => false,
        Some(op) if op.eq_ignore_ascii_case("or") => false,
        Some(op) if op.eq_ignore_ascii_case("and") => true,
        Some(other) => {
            return Err(AppError::Invalid(format!(
                "invalid query_string.default_operator '{other}'"
            )));
        }
    };

    // Always lex and parse strictly even if default_fields is empty so syntax errors still 400.
    let tokens = lex_qs(raw_query)?;
    if tokens.is_empty() {
        return Ok(Box::new(EmptyQuery));
    }

    let mut parser = QsParser {
        tokens: &tokens,
        pos: 0,
        schema,
        index,
        default_and,
        filter_context,
        hl,
    };
    let parsed = parser.parse_group(&default_fields, 0, false)?;
    if parser.pos < parser.tokens.len() {
        return Err(AppError::Invalid(format!(
            "query_string syntax error: unexpected token {:?}",
            parser.tokens[parser.pos]
        )));
    }
    Ok(apply_boost(parsed, boost))
}

fn lex_qs(input: &str) -> Result<Vec<QsToken>> {
    let chars: Vec<char> = input.chars().collect();
    let len = chars.len();
    let mut i = 0usize;
    let mut tokens = Vec::new();

    while i < len {
        // Skip whitespace
        while i < len && chars[i].is_whitespace() {
            i += 1;
        }
        if i >= len {
            break;
        }

        match chars[i] {
            '(' => {
                tokens.push(QsToken::LParen);
                i += 1;
            }
            ')' => {
                tokens.push(QsToken::RParen);
                i += 1;
            }
            '!' => {
                tokens.push(QsToken::Not);
                i += 1;
            }
            '&' if i + 1 < len && chars[i + 1] == '&' => {
                tokens.push(QsToken::And);
                i += 2;
            }
            '|' if i + 1 < len && chars[i + 1] == '|' => {
                tokens.push(QsToken::Or);
                i += 2;
            }
            '+' => {
                if i + 1 < len && !chars[i + 1].is_whitespace() && chars[i + 1] != ')' {
                    tokens.push(QsToken::Plus);
                }
                i += 1;
            }
            '-' => {
                if i + 1 < len && !chars[i + 1].is_whitespace() && chars[i + 1] != ')' {
                    tokens.push(QsToken::Minus);
                }
                i += 1;
            }
            '"' => {
                i += 1; // consume opening quote
                let mut text = String::new();
                let mut closed = false;
                while i < len {
                    if chars[i] == '\\' {
                        i += 1;
                        if i >= len {
                            return Err(AppError::Invalid(
                                "query_string syntax error: dangling escape in quoted phrase".into(),
                            ));
                        }
                        text.push(chars[i]);
                        i += 1;
                    } else if chars[i] == '"' {
                        i += 1;
                        closed = true;
                        break;
                    } else {
                        text.push(chars[i]);
                        i += 1;
                    }
                }
                if !closed {
                    return Err(AppError::Invalid(
                        "query_string syntax error: unterminated quoted phrase".into(),
                    ));
                }
                let mut slop = 0u32;
                if i < len && chars[i] == '~' {
                    i += 1;
                    let start = i;
                    while i < len && chars[i].is_ascii_digit() {
                        i += 1;
                    }
                    if i == start {
                        return Err(AppError::Invalid(
                            "query_string syntax error: phrase proximity '~' requires a non-negative integer".into(),
                        ));
                    }
                    let num_str: String = chars[start..i].iter().collect();
                    slop = num_str.parse::<u32>().map_err(|_| {
                        AppError::Invalid(format!(
                            "query_string syntax error: invalid phrase slop '{num_str}'"
                        ))
                    })?;
                }
                let boost = lex_optional_boost(&chars, &mut i)?;
                if i < len && !is_token_boundary(chars[i]) {
                    return Err(AppError::Invalid(format!(
                        "query_string syntax error: unexpected character '{}' after quoted phrase",
                        chars[i]
                    )));
                }
                tokens.push(QsToken::Phrase { text, slop, boost });
            }
            '[' | '{' => {
                let lower_incl = chars[i] == '[';
                i += 1;
                let mut inner = String::new();
                let mut closed_with: Option<char> = None;
                while i < len {
                    if chars[i] == ']' || chars[i] == '}' {
                        closed_with = Some(chars[i]);
                        i += 1;
                        break;
                    }
                    inner.push(chars[i]);
                    i += 1;
                }
                let Some(close_ch) = closed_with else {
                    return Err(AppError::Invalid(
                        "query_string syntax error: unterminated range expression".into(),
                    ));
                };
                let upper_incl = close_ch == ']';
                let (lower, upper) = split_range_bounds(&inner).ok_or_else(|| {
                    AppError::Invalid(format!(
                        "query_string syntax error: invalid range '[{inner}]'; expected '[lower TO upper]'"
                    ))
                })?;
                if i < len && chars[i] == '~' {
                    return Err(AppError::Invalid(
                        "query_string syntax error: proximity '~' is not valid after bracket expression".into(),
                    ));
                }
                let boost = lex_optional_boost(&chars, &mut i)?;
                if i < len && !is_token_boundary(chars[i]) {
                    return Err(AppError::Invalid(format!(
                        "query_string syntax error: unexpected character '{}' after range",
                        chars[i]
                    )));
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
                    chars[i]
                )));
            }
            '~' => {
                return Err(AppError::Invalid(
                    "query_string syntax error: unexpected '~'".into(),
                ));
            }
            '^' => {
                if matches!(tokens.last(), Some(QsToken::RParen)) {
                    if let Some(b) = lex_optional_boost(&chars, &mut i)? {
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
            _ => {
                let mut text = String::new();
                let mut has_unescaped_wildcard = false;
                let mut has_escape = false;
                let mut is_field_prefix = false;
                while i < len {
                    let ch = chars[i];
                    if ch == '\\' {
                        has_escape = true;
                        i += 1;
                        if i >= len {
                            return Err(AppError::Invalid(
                                "query_string syntax error: dangling escape '\\'".into(),
                            ));
                        }
                        text.push(chars[i]);
                        i += 1;
                    } else if ch == ':' {
                        i += 1;
                        is_field_prefix = true;
                        break;
                    } else if ch.is_whitespace()
                        || matches!(ch, '(' | ')' | '"' | '[' | ']' | '{' | '}' | '~' | '^')
                    {
                        break;
                    } else if ch == '&' && i + 1 < len && chars[i + 1] == '&' {
                        break;
                    } else if ch == '|' && i + 1 < len && chars[i + 1] == '|' {
                        break;
                    } else {
                        if ch == '*' || ch == '?' {
                            has_unescaped_wildcard = true;
                        }
                        text.push(ch);
                        i += 1;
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
                if i < len && chars[i] == '~' {
                    i += 1;
                    let start = i;
                    while i < len && !is_token_boundary(chars[i]) && chars[i] != '^' {
                        i += 1;
                    }
                    if i == start {
                        fuzziness = Some(2);
                    } else {
                        let fstr: String = chars[start..i].iter().collect();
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

                let boost = lex_optional_boost(&chars, &mut i)?;
                if i < len && !is_token_boundary(chars[i]) {
                    return Err(AppError::Invalid(format!(
                        "query_string syntax error: unexpected character '{}' after term '{text}'",
                        chars[i]
                    )));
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

fn lex_optional_boost(chars: &[char], i: &mut usize) -> Result<Option<Score>> {
    if *i >= chars.len() || chars[*i] != '^' {
        return Ok(None);
    }
    *i += 1;
    let start = *i;
    while *i < chars.len() && !is_token_boundary(chars[*i]) {
        *i += 1;
    }
    if *i == start {
        return Err(AppError::Invalid(
            "query_string syntax error: '^' requires a numeric boost".into(),
        ));
    }
    let s: String = chars[start..*i].iter().collect();
    let b = s.parse::<f64>().map_err(|_| {
        AppError::Invalid(format!("query_string syntax error: invalid boost '^{s}'"))
    })?;
    if !b.is_finite() || b < 0.0 {
        return Err(AppError::Invalid(format!(
            "query_string syntax error: boost must be non-negative finite number, got '{s}'"
        )));
    }
    Ok(Some(b as Score))
}

fn split_range_bounds(inner: &str) -> Option<(String, String)> {
    let trimmed = inner.trim();
    let parts: Vec<&str> = trimmed.split_whitespace().collect();
    if parts.len() == 3 && parts[1] == "TO" {
        return Some((parts[0].to_string(), parts[2].to_string()));
    }
    None
}

struct QsParser<'a> {
    tokens: &'a [QsToken],
    pos: usize,
    schema: &'a CompiledSchema,
    index: &'a Index,
    default_and: bool,
    filter_context: bool,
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

    fn parse_group(
        &mut self,
        fields: &[String],
        depth: usize,
        negated_context: bool,
    ) -> Result<Box<dyn Query>> {
        if depth > MAX_NESTING_DEPTH {
            return Err(AppError::Invalid(
                "query_string syntax error: boolean nesting too deep".into(),
            ));
        }

        let mut clauses: Vec<(Occur, Box<dyn Query>)> = Vec::new();
        let mut prev_was_optional = false;

        while let Some(tok) = self.peek() {
            if matches!(tok, QsToken::RParen) {
                if depth == 0 {
                    return Err(AppError::Invalid(
                        "query_string syntax error: unmatched ')'".into(),
                    ));
                }
                self.pos += 1;
                return Ok(finalize_group(clauses));
            }

            let mut required = self.default_and;
            let mut explicit_binary = false;
            match tok {
                QsToken::And => {
                    if clauses.is_empty() {
                        return Err(AppError::Invalid(
                            "query_string syntax error: missing clause before AND".into(),
                        ));
                    }
                    self.pos += 1;
                    explicit_binary = true;
                    required = true;
                    if prev_was_optional {
                        if let Some(last) = clauses.last_mut() {
                            last.0 = Occur::Must;
                        }
                    }
                }
                QsToken::Or => {
                    if clauses.is_empty() {
                        return Err(AppError::Invalid(
                            "query_string syntax error: missing clause before OR".into(),
                        ));
                    }
                    self.pos += 1;
                    explicit_binary = true;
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

            let _ = explicit_binary;
            let clause_negated = negated_context || prohibited;
            let q = self.parse_atom(fields, depth, clause_negated)?;

            let occur = if prohibited {
                prev_was_optional = false;
                Occur::MustNot
            } else if required {
                prev_was_optional = false;
                Occur::Must
            } else {
                prev_was_optional = true;
                Occur::Should
            };
            clauses.push((occur, q));
        }

        if depth > 0 {
            return Err(AppError::Invalid(
                "query_string syntax error: unmatched '('".into(),
            ));
        }
        if clauses.is_empty() {
            return Err(AppError::Invalid(
                "query_string syntax error: empty query group".into(),
            ));
        }

        Ok(finalize_group(clauses))
    }

    fn parse_atom(
        &mut self,
        fields: &[String],
        depth: usize,
        negated: bool,
    ) -> Result<Box<dyn Query>> {
        // Optional `field:` override
        let override_fields: Option<Vec<String>> =
            if let Some(QsToken::FieldPrefix(fname)) = self.peek() {
                let name = fname.clone();
                self.pos += 1;
                if matches!(
                    self.peek(),
                    None | Some(QsToken::RParen) | Some(QsToken::And) | Some(QsToken::Or)
                ) {
                    return Err(AppError::Invalid(format!(
                        "query_string syntax error: missing value after '{name}:'"
                    )));
                }
                Some(vec![name])
            } else {
                None
            };

        let target_fields: &[String] = match &override_fields {
            Some(v) => v.as_slice(),
            None => fields,
        };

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
                    return Ok(apply_boost(q, Some(boost)));
                }
                Ok(q)
            }
            QsToken::Phrase { text, slop, boost } => {
                let q = self.compile_phrase_across_fields(target_fields, text, *slop, negated)?;
                Ok(apply_boost(q, *boost))
            }
            QsToken::Range {
                lower_incl,
                upper_incl,
                lower,
                upper,
                boost,
            } => {
                let q = self.compile_range_across_fields(
                    target_fields,
                    *lower_incl,
                    *upper_incl,
                    lower,
                    upper,
                )?;
                Ok(apply_boost(q, *boost))
            }
            QsToken::Term {
                text,
                has_unescaped_wildcard,
                fuzziness,
                boost,
            } => {
                let q = self.compile_term_across_fields(
                    target_fields,
                    text,
                    *has_unescaped_wildcard,
                    *fuzziness,
                    negated,
                )?;
                Ok(apply_boost(q, *boost))
            }
            other => Err(AppError::Invalid(format!(
                "query_string syntax error: unexpected token {other:?}"
            ))),
        }
    }

    fn compile_term_across_fields(
        &mut self,
        fields: &[String],
        text: &str,
        has_unescaped_wildcard: bool,
        fuzziness: Option<u8>,
        negated: bool,
    ) -> Result<Box<dyn Query>> {
        if has_unescaped_wildcard && text == "*" {
            return Ok(Box::new(AllQuery));
        }
        if fields.is_empty() {
            return Ok(Box::new(EmptyQuery));
        }

        let mut subs: Vec<(Occur, Box<dyn Query>)> = Vec::with_capacity(fields.len());
        for field_name in fields {
            let q = self.compile_term_for_field(
                field_name,
                text,
                has_unescaped_wildcard,
                fuzziness,
                negated,
            )?;
            subs.push((Occur::Should, q));
        }
        Ok(combine_field_disjunction(subs))
    }

    fn compile_term_for_field(
        &mut self,
        field_name: &str,
        text: &str,
        has_unescaped_wildcard: bool,
        fuzziness: Option<u8>,
        negated: bool,
    ) -> Result<Box<dyn Query>> {
        let Some(handle) = self.schema.field_handle(field_name) else {
            return Ok(Box::new(EmptyQuery));
        };
        let Some(spec) = self.schema.field_spec(field_name) else {
            return Ok(Box::new(EmptyQuery));
        };

        if has_unescaped_wildcard {
            if !matches!(spec.kind, FieldKind::Text | FieldKind::Keyword) {
                return Ok(Box::new(EmptyQuery));
            }
            let lower_field = spec.kind == FieldKind::Text || spec.lowercase_normalizer;
            let pat = if lower_field {
                text.to_lowercase()
            } else {
                text.to_string()
            };

            // Fast path for pure trailing prefix (`prefix*`)
            if let Some(prefix) = pat.strip_suffix('*') {
                if !prefix.is_empty() && !prefix.contains('*') && !prefix.contains('?') {
                    if !negated && !self.filter_context {
                        self.hl.add_prefix(field_name, prefix.to_lowercase());
                    }
                    let regex_pat = format!("{}.*", escape_regex(prefix));
                    return Ok(Box::new(RegexQuery::from_pattern(&regex_pat, handle).map_err(
                        |e| AppError::Invalid(format!("invalid prefix pattern '{text}': {e}")),
                    )?));
                }
            }

            if !negated && !self.filter_context {
                self.hl.add_wildcard(field_name, pat.to_lowercase());
            }
            let regex_str = wildcard_to_regex(&pat, false);
            return Ok(Box::new(RegexQuery::from_pattern(&regex_str, handle).map_err(
                |e| AppError::Invalid(format!("invalid wildcard pattern '{text}': {e}")),
            )?));
        }

        match spec.kind {
            FieldKind::Text => {
                let analyzer = spec.analyzer.as_deref().unwrap_or("standard");
                let toks = analyze_terms(self.index, analyzer, text);
                if toks.is_empty() {
                    return Ok(Box::new(EmptyQuery));
                }
                if toks.len() == 1 {
                    let (_, tok) = &toks[0];
                    if !negated && !self.filter_context {
                        self.hl.add_term(field_name, tok.clone());
                    }
                    let term = Term::from_field_text(handle, tok);
                    if let Some(dist) = fuzziness.filter(|&d| d > 0) {
                        return Ok(Box::new(FuzzyTermQuery::new(term, dist, true)));
                    }
                    return Ok(Box::new(TermQuery::new(term, IndexRecordOption::WithFreqs)));
                }
                // Multi-token unquoted term (e.g. "10-K" -> ["10", "k"]): match consecutive phrase.
                let words: Vec<String> = toks.iter().map(|(_, t)| t.clone()).collect();
                if !negated && !self.filter_context {
                    self.hl.add_phrase(field_name, words, 0, false);
                }
                let terms_with_pos: Vec<(usize, Term)> = toks
                    .into_iter()
                    .map(|(pos, t)| (pos, Term::from_field_text(handle, &t)))
                    .collect();
                Ok(Box::new(PhraseQuery::new_with_offset(terms_with_pos)))
            }
            _ => {
                let val = Value::String(text.to_string());
                let Some(term) = build_exact_term(self.schema, field_name, &val)? else {
                    return Ok(Box::new(EmptyQuery));
                };
                if !negated && !self.filter_context {
                    self.hl.add_term(field_name, text.to_lowercase());
                }
                Ok(Box::new(TermQuery::new(term, IndexRecordOption::Basic)))
            }
        }
    }

    fn compile_phrase_across_fields(
        &mut self,
        fields: &[String],
        phrase_text: &str,
        slop: u32,
        negated: bool,
    ) -> Result<Box<dyn Query>> {
        if fields.is_empty() {
            return Ok(Box::new(EmptyQuery));
        }

        let mut subs: Vec<(Occur, Box<dyn Query>)> = Vec::with_capacity(fields.len());
        for field_name in fields {
            let Some(handle) = self.schema.field_handle(field_name) else {
                continue;
            };
            let Some(spec) = self.schema.field_spec(field_name) else {
                continue;
            };

            let q: Box<dyn Query> = match spec.kind {
                FieldKind::Text => {
                    let analyzer = spec.analyzer.as_deref().unwrap_or("standard");
                    let toks = analyze_terms(self.index, analyzer, phrase_text);
                    if toks.is_empty() {
                        Box::new(EmptyQuery)
                    } else if toks.len() == 1 {
                        let (_, tok) = &toks[0];
                        if !negated && !self.filter_context {
                            self.hl.add_term(field_name, tok.clone());
                        }
                        Box::new(TermQuery::new(
                            Term::from_field_text(handle, tok),
                            IndexRecordOption::WithFreqs,
                        ))
                    } else {
                        let words: Vec<String> = toks.iter().map(|(_, t)| t.clone()).collect();
                        if !negated && !self.filter_context {
                            self.hl
                                .add_phrase(field_name, words, slop as usize, false);
                        }
                        let terms_with_pos: Vec<(usize, Term)> = toks
                            .into_iter()
                            .map(|(pos, t)| (pos, Term::from_field_text(handle, &t)))
                            .collect();
                        let mut pq = PhraseQuery::new_with_offset(terms_with_pos);
                        if slop > 0 {
                            pq.set_slop(slop);
                        }
                        Box::new(pq)
                    }
                }
                _ => {
                    let val = Value::String(phrase_text.to_string());
                    match build_exact_term(self.schema, field_name, &val)? {
                        Some(term) => {
                            if !negated && !self.filter_context {
                                self.hl.add_term(field_name, phrase_text.to_lowercase());
                            }
                            Box::new(TermQuery::new(term, IndexRecordOption::Basic))
                        }
                        None => Box::new(EmptyQuery),
                    }
                }
            };
            subs.push((Occur::Should, q));
        }

        Ok(combine_field_disjunction(subs))
    }

    fn compile_range_across_fields(
        &self,
        fields: &[String],
        lower_incl: bool,
        upper_incl: bool,
        lower: &str,
        upper: &str,
    ) -> Result<Box<dyn Query>> {
        if fields.is_empty() {
            return Ok(Box::new(EmptyQuery));
        }
        let mut subs: Vec<(Occur, Box<dyn Query>)> = Vec::with_capacity(fields.len());
        for field_name in fields {
            let Some(handle) = self.schema.field_handle(field_name) else {
                continue;
            };
            let Some(spec) = self.schema.field_spec(field_name) else {
                continue;
            };
            let lower_bound = if lower == "*" {
                Bound::Unbounded
            } else {
                let term = build_range_bound_term(
                    handle,
                    spec.kind,
                    &Value::String(lower.to_string()),
                    false,
                )?;
                if lower_incl {
                    Bound::Included(term)
                } else {
                    Bound::Excluded(term)
                }
            };
            let upper_bound = if upper == "*" {
                Bound::Unbounded
            } else {
                let term = build_range_bound_term(
                    handle,
                    spec.kind,
                    &Value::String(upper.to_string()),
                    true,
                )?;
                if upper_incl {
                    Bound::Included(term)
                } else {
                    Bound::Excluded(term)
                }
            };
            subs.push((Occur::Should, Box::new(RangeQuery::new(lower_bound, upper_bound))));
        }
        Ok(combine_field_disjunction(subs))
    }
}

fn finalize_group(mut clauses: Vec<(Occur, Box<dyn Query>)>) -> Box<dyn Query> {
    if clauses.is_empty() {
        return Box::new(EmptyQuery);
    }
    let has_positive = clauses
        .iter()
        .any(|(o, _)| matches!(o, Occur::Must | Occur::Should));
    if !has_positive {
        clauses.push((Occur::Must, Box::new(AllQuery)));
    }
    if clauses.len() == 1 && matches!(clauses[0].0, Occur::Must | Occur::Should) {
        return clauses.pop().unwrap().1;
    }
    Box::new(BooleanQuery::new(clauses))
}

fn combine_field_disjunction(mut subs: Vec<(Occur, Box<dyn Query>)>) -> Box<dyn Query> {
    if subs.is_empty() {
        return Box::new(EmptyQuery);
    }
    if subs.len() == 1 {
        return subs.pop().unwrap().1;
    }
    Box::new(BooleanQuery::new(subs))
}
