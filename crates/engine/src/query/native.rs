//! Feed native clauses into the same field compilers, planner and highlighter
//! as Elasticsearch. A Boolean group may mix the two representations.

use serde_json::Value;
use tantivy::query::{AllQuery, Query};

use super::clause::{self, CompiledClause, Priority};
use super::full_text::{compile_match_field, compile_multi_match, compile_phrase_field};
use super::input::{self, Kind};
use super::options::{
    MatchInput, MultiMatchFields, MultiMatchOptions, MultiMatchType, PatternInput, PatternKind,
    PhraseOptions, TermOptions,
};
use super::term::{compile_exists, compile_pattern, compile_term};
use super::{range, ClauseContext, CompileContext, HighlightSpec};
use crate::error::{AppError, Result};

pub(crate) enum QueryRef<'a> {
    Es(&'a Value),
    Native(&'a input::Query),
}

impl<'a> From<&'a Value> for QueryRef<'a> {
    fn from(value: &'a Value) -> Self {
        Self::Es(value)
    }
}

impl<'a> From<&'a input::Query> for QueryRef<'a> {
    fn from(query: &'a input::Query) -> Self {
        Self::Native(query)
    }
}

impl QueryRef<'_> {
    pub(super) fn compile(
        self,
        clause: ClauseContext,
        hl: &mut HighlightSpec,
        ctx: CompileContext<'_>,
    ) -> Result<CompiledClause> {
        match self {
            Self::Es(raw) => clause::compile(raw, clause, hl, ctx),
            Self::Native(query) => query.compile(clause, hl, ctx),
        }
    }
}

impl input::Query {
    fn compile(
        &self,
        clause: ClauseContext,
        hl: &mut HighlightSpec,
        ctx: CompileContext<'_>,
    ) -> Result<CompiledClause> {
        let mode = clause.mode;
        let mut priority = Priority::Normal;
        let query: Box<dyn Query> = match &self.0 {
            Kind::Raw(raw) => return clause::compile(raw, clause, hl, ctx),
            Kind::All => Box::new(AllQuery),
            Kind::Exists(field) => {
                priority = Priority::Exact;
                compile_exists(field, ctx.schema)
            }
            Kind::Term(field, value) => {
                priority = Priority::Exact;
                let term = TermOptions {
                    field,
                    value: value.value()?,
                    case_insensitive: false,
                    boost: None,
                };
                compile_term(term, ctx.now_ms, ctx.schema, mode, hl)?
            }
            Kind::Prefix(field, value) => {
                if field.trim().is_empty() {
                    return Err(AppError::Invalid("prefix requires a nonblank field name, use query_string to search all fields".into()));
                }
                let pattern = PatternInput {
                    field,
                    value,
                    options: Default::default(),
                };
                compile_pattern(PatternKind::Prefix, pattern, ctx.schema, mode, hl)?
            }
            Kind::Match(field, text) => compile_match_field(
                field,
                MatchInput::simple(text.value()?),
                ctx.now_ms,
                ctx.schema,
                ctx.index,
                clause,
                hl,
            )?,
            Kind::Phrase { field, text, slop } => {
                priority = Priority::PhraseOrConjunction;
                let options = PhraseOptions {
                    text,
                    slop: *slop,
                    analyzer_override: None,
                    boost: None,
                    max_expansions: None,
                };
                compile_phrase_field(field, options, ctx, mode, hl)?
            }
            Kind::MultiMatch { fields, text } => {
                let options = MultiMatchOptions {
                    fields: MultiMatchFields::Native(fields),
                    mode: MultiMatchType::BestFields(MatchInput::simple(text.value()?)),
                    boost: None,
                    tie_breaker: 0.0,
                };
                compile_multi_match(options, ctx, mode, hl)?
            }
            Kind::Range(field, bounds) => {
                priority = Priority::Range;
                range::compile_native(field, &bounds.0, &bounds.1, ctx)?
            }
            Kind::Boolean(group) => group.compile(mode, hl, ctx)?,
        };
        Ok(CompiledClause { priority, query })
    }
}
