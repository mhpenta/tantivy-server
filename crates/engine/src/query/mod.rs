mod boolean;
mod clause;
mod fast_range;
mod fast_range_filter;
mod full_text;
mod function_score;
pub(super) mod input;
mod intervals;
mod inverted_range;
mod min_score;
mod min_should_match;
mod minimum;
mod named;
mod native;
mod options;
mod phrase_prefix;
mod post_filter;
mod pruning_phrase;
mod query_string;
mod range;
mod seek_union;
mod similar;
mod term;
#[cfg(test)]
mod tests;

use crate::highlight::HighlightSpec;
pub(super) use input::raw_needs_scoring_for_filter;
pub(super) use min_score::MinScoreQuery;
use minimum::parse_min_should_match;
use std::cell::{Cell, RefCell};
use std::sync::{Arc, OnceLock};

use serde_json::Value;
use tantivy::query::{BoostQuery, Query};
use tantivy::schema::IndexRecordOption;
use tantivy::{Index, Score, Searcher, Term};

use clause::single_entry;
use full_text::phrase_query;
pub(super) use term::build_exact_term;
use term::compile_exists;

use crate::error::{AppError, Result};
use crate::fast_field_cache::FastFieldCache;
use crate::schema::{CompiledSchema, FieldSpec};

/// Error surfaced from a scorer during query execution (where `DocSet`/`Scorer`
/// trait methods cannot return `Result`).
#[derive(Debug, Clone)]
pub(super) enum RuntimeQueryError {
    Invalid(String),
    Internal(String),
}

#[derive(Clone, Copy)]
struct CompileContext<'a> {
    now_ms: i64,
    requires_searcher: &'a Cell<bool>,
    names: Option<&'a RefCell<named::NamedQueries>>,
    schema: &'a CompiledSchema,
    index: &'a Index,
    runtime_error: &'a Arc<OnceLock<RuntimeQueryError>>,
    fast_field_cache: Option<&'a Arc<FastFieldCache>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ClauseMode {
    Scoring,
    Filter,
}

impl ClauseMode {
    fn standalone(self) -> ClauseContext {
        ClauseContext {
            mode: self,
            in_conjunction: false,
        }
    }

    fn record_option(self) -> IndexRecordOption {
        match self {
            Self::Scoring => IndexRecordOption::WithFreqs,
            Self::Filter => IndexRecordOption::Basic,
        }
    }
}

// Only direct members of a conjunction can use a seekable term union.
// A nested field preserves that position, while a new boolean group resets it.
#[derive(Clone, Copy)]
struct ClauseContext {
    mode: ClauseMode,
    in_conjunction: bool,
}

pub(super) struct CompiledQuery {
    pub(super) now_ms: i64,
    // Reader-dependent rewrites cannot run in Tantivy's schema-only delete path.
    pub(super) requires_searcher: bool,
    names: named::NamedQueries,
    pub(super) query: Box<dyn Query>,
    pub(super) highlight: HighlightSpec,
    pub(super) runtime_error: Arc<OnceLock<RuntimeQueryError>>,
}

impl CompiledQuery {
    pub(super) fn match_all(now_ms: i64) -> Self {
        Self {
            now_ms,
            requires_searcher: false,
            names: Default::default(),
            query: Box::new(tantivy::query::AllQuery),
            highlight: Default::default(),
            runtime_error: Default::default(),
        }
    }

    /// Some scorers can only report errors while visiting documents.
    pub(super) fn execute<T>(&self, run: impl FnOnce(&dyn Query) -> Result<T>) -> Result<T> {
        let value = run(&*self.query)?;
        self.check_runtime_error()?;
        Ok(value)
    }

    pub(super) fn execute_all<T>(queries: &[Self], run: impl FnOnce() -> Result<T>) -> Result<T> {
        let value = run()?;
        for query in queries {
            query.check_runtime_error()?;
        }
        Ok(value)
    }

    pub(super) fn check_runtime_error(&self) -> Result<()> {
        match self.runtime_error.get() {
            Some(RuntimeQueryError::Invalid(msg)) => Err(AppError::Invalid(msg.clone())),
            Some(RuntimeQueryError::Internal(msg)) => Err(AppError::Internal(msg.clone())),
            None => Ok(()),
        }
    }
}

#[cfg(any(test, feature = "server-support"))]
pub(super) fn compile_es_query(
    raw: &Value,
    schema: &CompiledSchema,
    index: &Index,
) -> Result<CompiledQuery> {
    compile_es_query_with_cache(raw, schema, index, None)
}

#[cfg(any(test, feature = "server-support"))]
pub(super) fn compile_es_query_with_cache(
    raw: &Value,
    schema: &CompiledSchema,
    index: &Index,
    fast_field_cache: Option<&Arc<FastFieldCache>>,
) -> Result<CompiledQuery> {
    compile_query(
        raw,
        schema,
        index,
        fast_field_cache,
        false,
        chrono::Utc::now().timestamp_millis(),
    )
}

pub(super) fn compile_query<'a>(
    raw: impl Into<native::QueryRef<'a>>,
    schema: &CompiledSchema,
    index: &Index,
    fast_field_cache: Option<&Arc<FastFieldCache>>,
    collect_names: bool,
    now_ms: i64,
) -> Result<CompiledQuery> {
    let names = RefCell::default();
    let requires_searcher = Cell::new(false);
    let mut highlight = HighlightSpec::default();
    let runtime_error = Arc::new(OnceLock::new());
    let compiled = raw.into().compile(
        ClauseMode::Scoring.standalone(),
        &mut highlight,
        CompileContext {
            now_ms,
            requires_searcher: &requires_searcher,
            schema,
            index,
            runtime_error: &runtime_error,
            fast_field_cache,
            names: collect_names.then_some(&names),
        },
    )?;
    Ok(CompiledQuery {
        now_ms,
        requires_searcher: requires_searcher.get(),
        names: names.into_inner(),
        query: compiled.query,
        highlight,
        runtime_error,
    })
}

/// Term selection and background counts use the same live population.
/// Only segments with deletions need to read postings.
pub(super) fn live_doc_freq(searcher: &Searcher, term: &Term) -> tantivy::Result<u64> {
    let mut total = 0;
    for segment in searcher.segment_readers() {
        let index = segment.inverted_index(term.field())?;
        let freq = match segment.alive_bitset() {
            None => index.doc_freq(term)?,
            Some(alive) => index
                .read_postings(term, IndexRecordOption::Basic)?
                .map_or(0, |postings| postings.doc_freq_given_deletes(alive)),
        };
        total += u64::from(freq);
    }
    Ok(total)
}

fn compile_clause(
    raw: &Value,
    clause: ClauseContext,
    hl: &mut HighlightSpec,
    ctx: CompileContext<'_>,
) -> Result<Box<dyn Query>> {
    Ok(clause::compile(raw, clause, hl, ctx)?.query)
}

fn unindexed_field(name: &str) -> AppError {
    AppError::QueryShard(format!(
        "field [{name}] is not indexed. Use an indexed field or subfield."
    ))
}

// An unmapped field can legitimately match nothing. A mapped, source-only
// field cannot be searched, even when another field in a multi_match can.
fn search_field<'a>(schema: &'a CompiledSchema, name: &str) -> Result<Option<&'a FieldSpec>> {
    let spec = schema.field_spec(name);
    if spec.is_some_and(|s| !s.indexed && !s.fast) {
        return Err(unindexed_field(name));
    }
    Ok(spec)
}

fn apply_boost(q: Box<dyn Query>, boost: Option<Score>) -> Box<dyn Query> {
    match boost {
        Some(b) if (b - 1.0).abs() > f32::EPSILON => Box::new(BoostQuery::new(q, b)),
        _ => q,
    }
}
