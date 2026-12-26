//! Exact terms, document IDs, field existence and pattern queries.

use std::borrow::Cow;

use serde_json::Value;
use tantivy::query::{EmptyQuery, ExistsQuery, Query, RegexQuery, TermQuery, TermSetQuery};
use tantivy::schema::{Field, IndexRecordOption};
use tantivy::{DateTime, Term};

use super::options::{PatternInput, PatternKind, PatternOptions, TermOptions, TermsOptions};
use super::{apply_boost, search_field, ClauseMode, HighlightSpec};
use crate::error::{AppError, Result};
use crate::highlight::FoldedMatcher;
use crate::schema::{
    value_as_f64, value_as_i64, value_as_text, CompiledSchema, DayBoundary, FieldKind, FIELD_ID,
};

pub(super) fn compile_term(
    options: TermOptions<'_>,
    now_ms: i64,
    schema: &CompiledSchema,
    mode: ClauseMode,
    hl: &mut HighlightSpec,
) -> Result<Box<dyn Query>> {
    let TermOptions {
        field: field_name,
        value: term_val,
        case_insensitive,
        boost,
    } = options;
    if search_field(schema, field_name)?.is_some_and(|s| !s.indexed) {
        return Ok(Box::new(EmptyQuery));
    }
    let Some(term) = build_exact_term(schema, field_name, term_val, now_ms)? else {
        return Ok(Box::new(EmptyQuery));
    };

    if mode == ClauseMode::Scoring && !case_insensitive {
        if let Some(literal) = term.value().as_str() {
            hl.add_term(field_name, literal.to_owned());
        }
    }

    let q: Box<dyn Query> = if case_insensitive {
        let spec = schema
            .field_spec(field_name)
            .filter(|s| matches!(s.kind, FieldKind::Text | FieldKind::Keyword))
            .ok_or_else(|| {
                AppError::QueryShard(
                    "term.case_insensitive requires a text or keyword field".into(),
                )
            })?;
        let value = term.value();
        let literal = value.as_str().ok_or_else(|| {
            AppError::Internal(format!("non-text term for text field '{field_name}'"))
        })?;
        // Lowercasing analyzers already store one spelling. Never run a term
        // through the tokenizer, stop-word filter or stemmer.
        if spec.lowercases_terms() {
            let word = literal.to_ascii_lowercase();
            let folded = Term::from_field_text(term.field(), &word);
            if mode == ClauseMode::Scoring {
                hl.add_term(field_name, word);
            }
            Box::new(TermQuery::new(folded, mode.record_option()))
        } else {
            if mode == ClauseMode::Scoring {
                hl.add_folded(field_name, FoldedMatcher::Term(literal.to_owned()));
            }
            ascii_literal_query(term.field(), literal)?
        }
    } else {
        Box::new(TermQuery::new(term, mode.record_option()))
    };
    Ok(apply_boost(q, boost))
}

// One whole-term automaton, with no enumeration of case permutations.
// Unicode regex folding would also equate non-ASCII letters.
fn ascii_literal_query(field: Field, literal: &str) -> Result<Box<dyn Query>> {
    const MAX_BYTES: usize = 1024;
    if literal.len() > MAX_BYTES {
        return Err(AppError::Invalid(format!(
            "term.case_insensitive on a case-sensitive field supports up to {MAX_BYTES} bytes"
        )));
    }
    let mut pattern = String::with_capacity(literal.len());
    for ch in literal.chars() {
        push_literal(&mut pattern, ch, true);
    }
    Ok(Box::new(RegexQuery::from_pattern(&pattern, field)?))
}

pub(super) fn compile_terms(
    options: TermsOptions<'_>,
    now_ms: i64,
    schema: &CompiledSchema,
) -> Result<Box<dyn Query>> {
    let TermsOptions {
        field,
        values,
        boost,
    } = options;
    search_field(schema, field)?;
    let mut terms = Vec::with_capacity(values.len());
    for v in values {
        if let Some(t) = build_exact_term(schema, field, v, now_ms)? {
            terms.push(t);
        }
    }
    if terms.is_empty() {
        return Ok(Box::new(EmptyQuery));
    }
    let q: Box<dyn Query> = Box::new(TermSetQuery::new(terms));
    Ok(apply_boost(q, boost))
}

pub(super) fn compile_ids(values: &[Value], schema: &CompiledSchema) -> Box<dyn Query> {
    let terms: Vec<Term> = values
        .iter()
        .filter_map(value_as_text)
        .map(|s| Term::from_field_text(schema.id_field, &s))
        .collect();
    if terms.is_empty() {
        return Box::new(EmptyQuery);
    }
    Box::new(TermSetQuery::new(terms))
}

pub(super) fn compile_exists(field_name: &str, schema: &CompiledSchema) -> Box<dyn Query> {
    // The physical column records accepted values, including the empty
    // keyword, and excludes values dropped by ignore_above. Indexed keywords
    // have this column even when the mapping disables doc_values for sorting.
    if let Some(field) = schema.field_handle(field_name) {
        if schema
            .tantivy_schema
            .get_field_entry(field)
            .field_type()
            .is_fast()
        {
            return Box::new(ExistsQuery::new(field_name.to_owned(), false));
        }
    }
    let path = match schema.field_spec(field_name) {
        Some(spec) if spec.indexed => spec.source_path.as_str(),
        Some(_) => return Box::new(EmptyQuery),
        None if schema.dynamic_field.is_some() => field_name,
        None => {
            // Flattened objects have a path marker but no field of their own.
            let prefix = format!("{field_name}.");
            if !schema
                .spec
                .fields
                .range(prefix.clone()..)
                .next()
                .is_some_and(|(key, _)| key.starts_with(&prefix))
            {
                return Box::new(EmptyQuery);
            }
            field_name
        }
    };
    let term = Term::from_field_text(schema.exists_field, path);
    Box::new(TermQuery::new(term, IndexRecordOption::Basic))
}

pub(super) fn compile_pattern(
    kind: PatternKind,
    input: PatternInput<'_>,
    schema: &CompiledSchema,
    mode: ClauseMode,
    hl: &mut HighlightSpec,
) -> Result<Box<dyn Query>> {
    let PatternInput {
        field,
        value,
        options: PatternOptions {
            case_insensitive,
            boost,
        },
    } = input;
    let spec = search_field(schema, field)?;
    let Some(handle) = schema.field_handle(field) else {
        return Ok(Box::new(EmptyQuery));
    };
    if spec.is_some_and(|s| !s.indexed || !matches!(s.kind, FieldKind::Text | FieldKind::Keyword)) {
        return Ok(Box::new(EmptyQuery));
    }
    let lowercase = spec.is_some_and(|s| s.lowercases_terms());
    let pattern =
        if lowercase && (!value.is_ascii() || value.bytes().any(|ch| ch.is_ascii_uppercase())) {
            Cow::Owned(value.to_lowercase())
        } else {
            Cow::Borrowed(value)
        };
    let regex = pattern_regex(kind, &pattern, case_insensitive && !lowercase);
    let query = RegexQuery::from_pattern(&regex, handle).map_err(|err| match kind {
        PatternKind::Prefix => AppError::Invalid(format!("invalid prefix pattern: {err}")),
        PatternKind::Wildcard => AppError::Invalid(format!("invalid wildcard: {err}")),
    })?;
    if mode == ClauseMode::Scoring {
        if case_insensitive && !lowercase {
            let folded = pattern.to_ascii_lowercase();
            hl.add_folded(
                field,
                match kind {
                    PatternKind::Prefix => FoldedMatcher::Prefix(folded),
                    PatternKind::Wildcard => FoldedMatcher::Wildcard(folded),
                },
            );
        } else {
            match kind {
                PatternKind::Prefix => hl.add_prefix(field, pattern.into_owned()),
                PatternKind::Wildcard => hl.add_wildcard(field, pattern.into_owned()),
            }
        }
    }
    Ok(apply_boost(Box::new(query), boost))
}

pub(crate) fn build_exact_term(
    schema: &CompiledSchema,
    field_name: &str,
    val: &Value,
    now_ms: i64,
) -> Result<Option<Term>> {
    if field_name == FIELD_ID {
        let Some(s) = value_as_text(val) else {
            return Ok(None);
        };
        return Ok(Some(Term::from_field_text(schema.id_field, &s)));
    }
    let Some(spec) = schema.field_spec(field_name) else {
        return Ok(None);
    };
    let Some(handle) = schema.field_handle(field_name) else {
        return Ok(None);
    };

    match spec.kind {
        FieldKind::Text => {
            let Some(s) = value_as_text(val) else {
                return Ok(None);
            };
            Ok(Some(Term::from_field_text(handle, &s)))
        }
        FieldKind::Keyword => {
            let Some(s) = value_as_text(val) else {
                return Ok(None);
            };
            let s = spec.keyword.normalize(s);
            Ok(Some(Term::from_field_text(handle, &s)))
        }
        FieldKind::I64 => {
            let n = value_as_i64(val).ok_or_else(|| {
                AppError::QueryShard(format!("invalid integer term for '{field_name}': {val}"))
            })?;
            Ok(Some(Term::from_field_i64(handle, n)))
        }
        FieldKind::F64 => {
            let n = value_as_f64(val).ok_or_else(|| {
                AppError::QueryShard(format!("invalid float term for '{field_name}': {val}"))
            })?;
            Ok(Some(Term::from_field_f64(handle, n)))
        }
        FieldKind::Bool => {
            let b = match val {
                Value::Bool(b) => *b,
                Value::String(s) if s.eq_ignore_ascii_case("true") => true,
                Value::String(s) if s.eq_ignore_ascii_case("false") => false,
                _ => {
                    return Err(AppError::QueryShard(format!(
                        "invalid boolean term for '{field_name}': {val}"
                    )))
                }
            };
            Ok(Some(Term::from_field_bool(handle, b)))
        }
        FieldKind::Date => {
            let dt: DateTime = crate::date_math::query_date(val, DayBoundary::Start, now_ms)
                .ok_or_else(|| {
                    AppError::QueryShard(format!("invalid date term for '{field_name}': {val}"))
                })?;
            Ok(Some(Term::from_field_date(handle, dt)))
        }
    }
}

fn push_literal(out: &mut String, ch: char, fold_ascii: bool) {
    if fold_ascii && ch.is_ascii_alphabetic() {
        out.extend(['[', ch.to_ascii_lowercase(), ch.to_ascii_uppercase(), ']']);
        return;
    }
    if matches!(
        ch,
        '\\' | '.' | '+' | '*' | '?' | '(' | ')' | '|' | '[' | ']' | '{' | '}' | '^' | '$'
    ) {
        out.push('\\');
    }
    out.push(ch);
}

fn pattern_regex(kind: PatternKind, pattern: &str, fold_ascii: bool) -> String {
    let mut out = String::with_capacity(pattern.len() + 8);
    let mut chars = pattern.chars();
    while let Some(ch) = chars.next() {
        match (kind, ch) {
            (PatternKind::Wildcard, '*') => out.push_str(".*"),
            (PatternKind::Wildcard, '?') => out.push('.'),
            (PatternKind::Wildcard, '\\') => {
                push_literal(&mut out, chars.next().unwrap_or('\\'), fold_ascii)
            }
            _ => push_literal(&mut out, ch, fold_ascii),
        }
    }
    if kind == PatternKind::Prefix {
        out.push_str(".*");
    }
    out
}
