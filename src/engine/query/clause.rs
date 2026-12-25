//! Decode and compile one clause at a time. Child queries stay borrowed until
//! their parent supplies the appropriate scoring and conjunction context.

use serde_json::Value;
use tantivy::query::{AllQuery, EmptyQuery, Query};

use super::boolean::BoolOptions;
use super::full_text::{
    compile_dis_max, compile_match_field, compile_multi_match, compile_phrase_field,
};
use super::function_score::compile_function_score;
use super::intervals::IntervalOptions;
use super::named::query_name;
use super::options::{
    self, DisMaxOptions, MatchInput, MultiMatchOptions, NestedOptions, Operator, PatternKind,
    PhraseOptions, QueryStringOptions, TermOptions, TermsOptions,
};
use super::term::{compile_exists, compile_ids, compile_pattern, compile_term, compile_terms};
use super::{apply_boost, query_string, range, ClauseContext, CompileContext, HighlightSpec};
use crate::error::{AppError, Result};

// Selective inverted-index clauses anchor the intersection. Lazy range
// scorers run last so they can check just the surviving candidates.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Priority {
    Exact,
    PhraseOrConjunction,
    Normal,
    Range,
}

pub(super) struct CompiledClause {
    pub priority: Priority,
    pub query: Box<dyn Query>,
}

pub(super) fn compile(
    raw: &Value,
    clause: ClauseContext,
    hl: &mut HighlightSpec,
    ctx: CompileContext<'_>,
) -> Result<CompiledClause> {
    // Nested objects use dotted fields on the parent. Unwrap them in place
    // without changing the scoring mode or conjunction context.
    let mut current = raw;
    let mut nested = false;
    let mut wrapper_names = Vec::new();
    let (name, value) = loop {
        let obj = current
            .as_object()
            .ok_or_else(|| AppError::Invalid("query clause must be a JSON object".into()))?;
        let Some((name, value)) = obj.iter().next() else {
            return Ok(CompiledClause {
                priority: Priority::Normal,
                query: Box::new(AllQuery),
            });
        };
        if obj.len() != 1 {
            return Err(AppError::Invalid(format!(
                "query clause must have exactly one top-level key, got {}",
                obj.len()
            )));
        }
        if name != "nested" {
            break (name.as_str(), value);
        }
        if let Some(label) = query_name("nested", value)? {
            wrapper_names.push(label);
        }
        current = NestedOptions::try_from(value)?.query;
        nested = true;
    };

    let label = query_name(name, value)?;
    let CompileContext { schema, index, .. } = ctx;
    let mode = clause.mode;
    // Derive the priority from the parsed options while we have them. Only
    // direct children of must and filter are sorted by this priority.
    let mut priority = Priority::Normal;
    let query: Box<dyn Query> = match name {
        "match_all" | "match_none" => {
            let options = value
                .as_object()
                .ok_or_else(|| AppError::Invalid(format!("{name} requires an object")))?;
            if let Some(key) = options
                .keys()
                .find(|k| !matches!(k.as_str(), "boost" | "_name"))
            {
                return Err(AppError::Invalid(format!(
                    "unsupported {name} option '{key}'"
                )));
            }
            let boost = options
                .get("boost")
                .map(|v| options::boost_value(v, name))
                .transpose()?;
            if name == "match_all" {
                apply_boost(Box::new(AllQuery), boost)
            } else {
                Box::new(EmptyQuery)
            }
        }
        "more_like_this" => super::similar::compile(value, ctx)?,
        "bool" => BoolOptions::try_from(value)?.compile(mode, hl, ctx)?,
        "dis_max" => compile_dis_max(DisMaxOptions::try_from(value)?, mode, hl, ctx)?,
        "term" => {
            priority = Priority::Exact;
            compile_term(TermOptions::try_from(value)?, ctx.now_ms, schema, mode, hl)?
        }
        "terms" => {
            priority = Priority::Exact;
            compile_terms(TermsOptions::try_from(value)?, ctx.now_ms, schema)?
        }
        "ids" => {
            priority = Priority::Exact;
            compile_ids(options::ids(value)?, schema)?
        }
        "range" => {
            priority = Priority::Range;
            range::compile(value, ctx)?
        }
        "exists" => {
            priority = Priority::Exact;
            compile_exists(options::exists_field(value)?, schema)?
        }
        "prefix" | "wildcard" => {
            let kind = if name == "prefix" {
                PatternKind::Prefix
            } else {
                PatternKind::Wildcard
            };
            compile_pattern(kind, kind.parse(value)?, schema, mode, hl)?
        }
        "match" => {
            let (field, raw) = single_entry(value, name)?;
            let input = MatchInput::try_from(raw)?;
            if input.options.operator == Operator::And {
                priority = Priority::PhraseOrConjunction;
            }
            compile_match_field(field, input, ctx.now_ms, schema, index, clause, hl)?
        }
        "match_phrase" | "match_phrase_prefix" => {
            let (field, raw) = single_entry(value, name)?;
            let options = PhraseOptions::parse(raw, name)?;
            if name == "match_phrase" {
                priority = Priority::PhraseOrConjunction;
            }
            compile_phrase_field(field, options, schema, index, mode, hl)?
        }
        "multi_match" => compile_multi_match(
            MultiMatchOptions::try_from(value)?,
            ctx.now_ms,
            schema,
            index,
            mode,
            hl,
        )?,
        "intervals" => {
            priority = Priority::PhraseOrConjunction;
            IntervalOptions::try_from(value)?.compile(mode, hl, ctx)?
        }
        "function_score" => compile_function_score(value, mode, hl, ctx)?,
        "query_string" => {
            query_string::compile_query_string(QueryStringOptions::parse(value)?, mode, hl, ctx)?
        }
        other => {
            return Err(AppError::Invalid(format!(
                "unsupported query clause '{other}'"
            )))
        }
    };
    if let Some(names) = ctx.names {
        for label in label.into_iter().chain(wrapper_names) {
            names.borrow_mut().insert(label.into(), query.box_clone());
        }
    }
    // Only an immediate child of a boolean group can change its priority.
    if nested {
        priority = Priority::Normal;
    }
    Ok(CompiledClause { priority, query })
}

pub(super) fn single_entry<'a>(val: &'a Value, name: &str) -> Result<(&'a str, &'a Value)> {
    let obj = val
        .as_object()
        .ok_or_else(|| AppError::Invalid(format!("{name} query must be an object")))?;
    obj.iter()
        .next()
        .filter(|_| obj.len() == 1)
        .map(|(key, value)| (key.as_str(), value))
        .ok_or_else(|| AppError::Invalid(format!("{name} query must specify exactly one field")))
}
