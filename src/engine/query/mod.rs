mod boolean;
mod clause;
pub mod fast_range;
mod fast_range_filter;
pub mod function_score;
pub mod intervals;
pub mod inverted_range;
pub mod min_should_match;
mod named;
mod options;
pub mod phrase_prefix;
mod post_filter;
mod pruning_phrase;
pub mod query_string;
mod range;
pub mod seek_union;
mod similar;

use std::borrow::Cow;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, OnceLock};

use serde_json::Value;
use tantivy::query::{
    AllQuery, BoostQuery, ConstScoreQuery, DisjunctionMaxQuery, EmptyQuery, ExistsQuery,
    FuzzyTermQuery, Occur, PhraseQuery, Query, RegexQuery, TermQuery, TermSetQuery,
};
use tantivy::schema::{Field, IndexRecordOption};
use tantivy::{DateTime, Index, Score, Searcher, Term};

use crate::engine::fast_field_cache::FastFieldCache;
use crate::engine::query::clause::single_entry;
use crate::engine::query::options::{
    DisMaxOptions, MatchInput, MultiMatchOptions, MultiMatchType, Operator, PatternInput,
    PatternKind, PatternOptions, PhraseOptions, TermOptions, TermsOptions,
};
use crate::engine::query::phrase_prefix::ScoredPhrasePrefixQuery;
use crate::engine::query::seek_union::SeekableTermUnionQuery;
use crate::engine::schema::{
    analyze_terms, value_as_f64, value_as_i64, value_as_string, Analyzer, CompiledSchema,
    DayBoundary, FieldKind, FieldSpec, FIELD_ID,
};
use crate::error::{AppError, Result};

/// Ordered phrase matcher for highlighting (prevents highlighting stray single words).
#[derive(Debug, Clone)]
pub struct HighlightPhrase {
    pub terms: Vec<String>,
    pub slop: usize,
    pub last_is_prefix: bool,
}

/// Highlight matchers extracted while compiling a query, keyed by field name.
#[derive(Debug, Clone, Default)]
pub struct HighlightSpec {
    /// Exact analyzed terms per field.
    pub terms: BTreeMap<String, HashSet<String>>,
    /// Prefix strings (lowercased) per field.
    pub prefixes: BTreeMap<String, Vec<String>>,
    /// General wildcard patterns (`*` / `?`, lowercased) per field.
    pub wildcards: BTreeMap<String, Vec<String>>,
    /// Phrases (with optional slop / trailing prefix) per field.
    pub phrases: BTreeMap<String, Vec<HighlightPhrase>>,
    /// Filled only when this pinned query actually produces highlighted hits.
    pub(super) weights: OnceLock<super::highlight::HighlightWeights>,
}

impl HighlightSpec {
    pub fn add_term(&mut self, field: &str, term: String) {
        self.add_terms(field, [term]);
    }

    fn add_terms(&mut self, field: &str, terms: impl IntoIterator<Item = String>) {
        let entry = self.terms.entry(field.to_owned()).or_default();
        for term in terms {
            entry.insert(term);
        }
    }

    pub fn add_prefix(&mut self, field: &str, prefix: String) {
        let entry = self.prefixes.entry(field.to_string()).or_default();
        if !entry.contains(&prefix) {
            entry.push(prefix);
        }
    }

    pub fn add_wildcard(&mut self, field: &str, pattern: String) {
        let entry = self.wildcards.entry(field.to_string()).or_default();
        if !entry.contains(&pattern) {
            entry.push(pattern);
        }
    }

    fn add_analyzed_phrase(
        &mut self,
        field: &str,
        tokens: Vec<(usize, String)>,
        slop: u32,
        last_is_prefix: bool,
    ) {
        let words = tokens.into_iter().map(|(_, word)| word);
        self.add_phrase_words(field, words, slop as usize, last_is_prefix);
    }

    pub fn add_phrase(
        &mut self,
        field: &str,
        terms: Vec<String>,
        slop: usize,
        last_is_prefix: bool,
    ) {
        self.add_phrase_words(field, terms.into_iter(), slop, last_is_prefix);
    }

    fn add_phrase_words(
        &mut self,
        field: &str,
        mut words: impl ExactSizeIterator<Item = String>,
        slop: usize,
        last_is_prefix: bool,
    ) {
        if words.len() >= 2 {
            self.phrases
                .entry(field.to_string())
                .or_default()
                .push(HighlightPhrase {
                    terms: words.collect(),
                    slop,
                    last_is_prefix,
                });
        } else if let Some(single) = words.next() {
            if last_is_prefix {
                self.add_prefix(field, single);
            } else {
                self.add_term(field, single);
            }
        }
    }
}

/// Error surfaced from a scorer during query execution (where `DocSet`/`Scorer`
/// trait methods cannot return `Result`).
#[derive(Debug, Clone)]
pub enum RuntimeQueryError {
    Invalid(String),
    Internal(String),
}

#[derive(Clone, Copy)]
pub(crate) struct CompileContext<'a> {
    pub(crate) now_ms: i64,
    requires_searcher: &'a Cell<bool>,
    names: Option<&'a RefCell<named::NamedQueries>>,
    pub(crate) schema: &'a CompiledSchema,
    pub(crate) index: &'a Index,
    pub(crate) runtime_error: &'a Arc<OnceLock<RuntimeQueryError>>,
    pub(crate) fast_field_cache: Option<&'a Arc<FastFieldCache>>,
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

pub struct CompiledQuery {
    pub(super) now_ms: i64,
    // Reader-dependent rewrites cannot run in Tantivy's schema-only delete path.
    pub(super) requires_searcher: bool,
    names: named::NamedQueries,
    pub query: Box<dyn Query>,
    pub highlight: HighlightSpec,
    pub runtime_error: Arc<OnceLock<RuntimeQueryError>>,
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
    pub(crate) fn execute<T>(&self, run: impl FnOnce(&dyn Query) -> Result<T>) -> Result<T> {
        let value = run(&*self.query)?;
        self.check_runtime_error()?;
        Ok(value)
    }

    pub(crate) fn execute_all<T>(queries: &[Self], run: impl FnOnce() -> Result<T>) -> Result<T> {
        let value = run()?;
        for query in queries {
            query.check_runtime_error()?;
        }
        Ok(value)
    }

    pub fn check_runtime_error(&self) -> Result<()> {
        match self.runtime_error.get() {
            Some(RuntimeQueryError::Invalid(msg)) => Err(AppError::Invalid(msg.clone())),
            Some(RuntimeQueryError::Internal(msg)) => Err(AppError::Internal(msg.clone())),
            None => Ok(()),
        }
    }
}

pub fn compile_es_query(
    raw: &Value,
    schema: &CompiledSchema,
    index: &Index,
) -> Result<CompiledQuery> {
    compile_es_query_with_cache(raw, schema, index, None)
}

pub fn compile_es_query_with_cache(
    raw: &Value,
    schema: &CompiledSchema,
    index: &Index,
    fast_field_cache: Option<Arc<FastFieldCache>>,
) -> Result<CompiledQuery> {
    compile_query(
        raw,
        schema,
        index,
        fast_field_cache.as_ref(),
        false,
        chrono::Utc::now().timestamp_millis(),
    )
}

pub(super) fn compile_query(
    raw: &Value,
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
    let query = compile_clause(
        raw,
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
        query,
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

fn compile_term(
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

    if mode == ClauseMode::Scoring {
        if let Some(s) = value_as_string(term_val) {
            hl.add_term(field_name, s.to_lowercase());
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
        let literal = value.as_str().expect("text or keyword term");
        // Lowercasing analyzers already store one spelling. Never run a term
        // through the tokenizer, stop-word filter or stemmer.
        if spec.lowercases_terms() {
            let folded = Term::from_field_text(term.field(), &literal.to_ascii_lowercase());
            Box::new(TermQuery::new(folded, mode.record_option()))
        } else {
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

fn compile_terms(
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

fn compile_ids(values: &[Value], schema: &CompiledSchema) -> Result<Box<dyn Query>> {
    let terms: Vec<Term> = values
        .iter()
        .filter_map(value_as_string)
        .map(|s| Term::from_field_text(schema.id_field, &s))
        .collect();
    if terms.is_empty() {
        return Ok(Box::new(EmptyQuery));
    }
    Ok(Box::new(TermSetQuery::new(terms)))
}

fn compile_exists(field_name: &str, schema: &CompiledSchema) -> Result<Box<dyn Query>> {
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
            return Ok(Box::new(ExistsQuery::new(field_name.to_owned(), false)));
        }
    }
    let path = match schema.field_spec(field_name) {
        Some(spec) if spec.indexed => spec.source_path.as_str(),
        Some(_) => return Ok(Box::new(EmptyQuery)),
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
                return Ok(Box::new(EmptyQuery));
            }
            field_name
        }
    };
    let term = Term::from_field_text(schema.exists_field, path);
    Ok(Box::new(TermQuery::new(term, IndexRecordOption::Basic)))
}

fn compile_pattern(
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
        // Highlight tokens are lowercased independently of the field's dictionary.
        let highlight = if lowercase {
            pattern.into_owned()
        } else {
            pattern.to_lowercase()
        };
        match kind {
            PatternKind::Prefix => hl.add_prefix(field, highlight),
            PatternKind::Wildcard => hl.add_wildcard(field, highlight),
        }
    }
    Ok(apply_boost(Box::new(query), boost))
}

fn compile_match_field(
    field_name: &str,
    input: MatchInput<'_>,
    now_ms: i64,
    schema: &CompiledSchema,
    index: &Index,
    clause: ClauseContext,
    hl: &mut HighlightSpec,
) -> Result<Box<dyn Query>> {
    let MatchInput {
        query: query_val,
        options,
        fuzziness,
        minimum_should_match,
    } = input;
    let boost = options.boost;
    let operator = options.operator;
    let Some(spec) = search_field(schema, field_name)?.filter(|s| s.indexed) else {
        return Ok(Box::new(EmptyQuery));
    };
    let Some(handle) = schema.field_handle(field_name) else {
        return Ok(Box::new(EmptyQuery));
    };

    if spec.kind != FieldKind::Text {
        if options.analyzer.is_some()
            && !(spec.kind == FieldKind::Keyword && options.analyzer == Some(Analyzer::Raw))
        {
            return Err(AppError::QueryShard(format!(
                "match.analyzer requires a text field, use the mapped value for '{field_name}'"
            )));
        }
        let Some(term) = build_exact_term(schema, field_name, query_val, now_ms)? else {
            return Ok(Box::new(EmptyQuery));
        };
        if let Some(raw) = fuzziness.filter(|v| !v.is_null()) {
            let limit = Fuzziness::try_from(raw)?;
            if limit != Fuzziness::Exact {
                let value = term.value();
                let literal = value.as_str().ok_or_else(|| {
                    AppError::QueryShard(format!(
                        "match.fuzziness requires a text or keyword field, got '{field_name}'"
                    ))
                })?;
                let distance = limit.distance(literal);
                if distance > 0 {
                    return Ok(apply_boost(
                        Box::new(FuzzyTermQuery::new(term, distance, true)),
                        boost,
                    ));
                }
            }
        }
        let q: Box<dyn Query> = Box::new(TermQuery::new(term, IndexRecordOption::WithFreqs));
        return Ok(apply_boost(q, boost));
    }

    let converted;
    let text = if let Some(s) = query_val.as_str() {
        s
    } else {
        converted = value_as_string(query_val).unwrap_or_default();
        &converted
    };
    let analyzer = options
        .analyzer
        .or(spec.analyzer)
        .unwrap_or_default()
        .as_str();
    let tokens = analyze_terms(index, analyzer, text);
    if tokens.is_empty() {
        return Ok(Box::new(EmptyQuery));
    }

    let fuzziness = match fuzziness {
        Some(value) => Fuzziness::try_from(value)?,
        None => Fuzziness::Exact,
    };
    let rec_opt = clause.mode.record_option();
    let token_query = |word: &str| -> Box<dyn Query> {
        let term = Term::from_field_text(handle, word);
        match fuzziness.distance(word) {
            0 => Box::new(TermQuery::new(term, rec_opt)),
            dist => Box::new(FuzzyTermQuery::new(term, dist, true)),
        }
    };
    let min_should = if operator == Operator::And || tokens.len() == 1 {
        0
    } else {
        parse_min_should_match(minimum_should_match, tokens.len(), false)?
    };
    // AUTO can still produce an exact union when every token is short.
    let use_seekable_union = clause.in_conjunction
        && operator == Operator::Or
        && min_should <= 1
        && (2..=32).contains(&tokens.len())
        && (fuzziness == Fuzziness::Exact
            || tokens.iter().all(|(_, word)| fuzziness.distance(word) == 0));

    let query: Box<dyn Query> = if let [(_, word)] = tokens.as_slice() {
        apply_boost(token_query(word), boost)
    } else if min_should > tokens.len() {
        Box::new(EmptyQuery)
    } else if use_seekable_union {
        let terms = tokens
            .iter()
            .map(|(_, word)| (Term::from_field_text(handle, word), rec_opt))
            .collect();
        apply_boost(Box::new(SeekableTermUnionQuery::new(terms)), boost)
    } else {
        let (occur, minimum) = match operator {
            Operator::And => (Occur::Must, 0),
            Operator::Or => (Occur::Should, min_should.max(1)),
        };
        let clauses = tokens
            .iter()
            .map(|(_, word)| (occur, token_query(word)))
            .collect();
        apply_boost(boolean::at_least(clauses, minimum), boost)
    };

    if clause.mode == ClauseMode::Scoring {
        hl.add_terms(field_name, tokens.into_iter().map(|(_, word)| word));
    }
    Ok(query)
}

fn compile_phrase_field(
    field_name: &str,
    options: PhraseOptions<'_>,
    schema: &CompiledSchema,
    index: &Index,
    mode: ClauseMode,
    hl: &mut HighlightSpec,
) -> Result<Box<dyn Query>> {
    let PhraseOptions {
        text,
        slop,
        boost,
        analyzer_override,
        max_expansions,
    } = options;
    let Some(spec) = search_field(schema, field_name)? else {
        return Ok(Box::new(EmptyQuery));
    };
    let Some(handle) = schema.field_handle(field_name) else {
        return Ok(Box::new(EmptyQuery));
    };
    let analyzer = analyzer_override.unwrap_or_else(|| spec.analyzer.unwrap_or_default().as_str());
    let tokens = analyze_terms(index, analyzer, text);
    if tokens.is_empty() {
        return Ok(Box::new(EmptyQuery));
    }

    let query = phrase_query(handle, &tokens, slop, max_expansions);
    if mode == ClauseMode::Scoring {
        hl.add_analyzed_phrase(field_name, tokens, slop, max_expansions.is_some());
    }
    Ok(apply_boost(query, boost))
}

fn phrase_query(
    field: Field,
    tokens: &[(usize, String)],
    slop: u32,
    max_expansions: Option<u32>,
) -> Box<dyn Query> {
    match tokens {
        [] => return Box::new(EmptyQuery),
        [(_, word)] if max_expansions.is_none() => {
            let term = Term::from_field_text(field, word);
            return Box::new(TermQuery::new(term, IndexRecordOption::WithFreqs));
        }
        _ => {}
    }

    let terms = tokens
        .iter()
        .map(|(pos, word)| (*pos, Term::from_field_text(field, word)))
        .collect();
    if let Some(limit) = max_expansions {
        let mut query = ScoredPhrasePrefixQuery::new_with_offset(terms);
        query.set_max_expansions(limit);
        query.set_slop(slop);
        Box::new(query)
    } else if slop == 0 && terms.len() >= 2 {
        Box::new(pruning_phrase::PruningPhraseQuery::new_with_offset(terms))
    } else {
        Box::new(PhraseQuery::new_with_offset_and_slop(terms, slop))
    }
}

fn compile_dis_max(
    options: DisMaxOptions<'_>,
    mode: ClauseMode,
    hl: &mut HighlightSpec,
    ctx: CompileContext<'_>,
) -> Result<Box<dyn Query>> {
    let mut children = Vec::with_capacity(options.queries.len());
    for raw in options.queries {
        // The general compiler treats {} as match_all, which would silently
        // admit every document as a match for this group.
        if raw.as_object().is_some_and(|obj| obj.is_empty()) {
            return Err(AppError::Invalid(
                "dis_max.queries cannot contain an empty query".into(),
            ));
        }
        let mut child = compile_clause(raw, mode.standalone(), hl, ctx)?;
        if options.queries.len() == 1 {
            return Ok(apply_boost(child, options.boost));
        }
        // Tantivy folds bare AllScorers together. Preserve each contribution
        // when a nonzero tie breaker credits multiple match_all clauses.
        if options.tie_breaker > 0.0 && child.is::<AllQuery>() {
            child = Box::new(ConstScoreQuery::new(child, 1.0));
        }
        children.push(child);
    }
    let query = DisjunctionMaxQuery::with_tie_breaker(children, options.tie_breaker);
    Ok(apply_boost(Box::new(query), options.boost))
}

fn compile_multi_match(
    options: MultiMatchOptions<'_>,
    now_ms: i64,
    schema: &CompiledSchema,
    index: &Index,
    clause_mode: ClauseMode,
    hl: &mut HighlightSpec,
) -> Result<Box<dyn Query>> {
    let MultiMatchOptions {
        fields,
        mode,
        boost,
        tie_breaker,
    } = options;
    let mut sub_queries = Vec::with_capacity(fields.len());
    for field in fields.iter().filter_map(Value::as_str) {
        let (name, field_boost) = options::parse_field_boost(field, "multi_match")?;
        if let (Some(outer), Some(inner)) = (boost, field_boost) {
            if !(outer * inner).is_finite() {
                return Err(AppError::Invalid(format!(
                    "combined multi_match boost for '{name}' is too large"
                )));
            }
        }
        let sub = match mode {
            MultiMatchType::Phrase(phrase) => compile_phrase_field(
                name,
                PhraseOptions {
                    boost: field_boost,
                    ..phrase
                },
                schema,
                index,
                clause_mode,
                hl,
            )?,
            MultiMatchType::BestFields(mut input) | MultiMatchType::MostFields(mut input) => {
                input.options.boost = field_boost;
                compile_match_field(
                    name,
                    input,
                    now_ms,
                    schema,
                    index,
                    clause_mode.standalone(),
                    hl,
                )?
            }
        };
        sub_queries.push(sub);
    }

    if sub_queries.is_empty() {
        return Ok(Box::new(EmptyQuery));
    }
    if sub_queries.len() == 1 {
        return Ok(apply_boost(sub_queries.pop().unwrap(), boost));
    }

    let combined: Box<dyn Query> = if matches!(mode, MultiMatchType::MostFields(_)) {
        let clauses = sub_queries
            .into_iter()
            .map(|q| (Occur::Should, q))
            .collect();
        boolean::at_least(clauses, 1)
    } else {
        // ES `best_fields`, `phrase`, and `phrase_prefix` score via DisMax (max + tie_breaker * others).
        Box::new(DisjunctionMaxQuery::with_tie_breaker(
            sub_queries,
            tie_breaker,
        ))
    };
    Ok(apply_boost(combined, boost))
}

pub(crate) fn build_exact_term(
    schema: &CompiledSchema,
    field_name: &str,
    val: &Value,
    now_ms: i64,
) -> Result<Option<Term>> {
    if field_name == FIELD_ID {
        let Some(s) = value_as_string(val) else {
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
            let Some(s) = value_as_string(val) else {
                return Ok(None);
            };
            Ok(Some(Term::from_field_text(handle, &s)))
        }
        FieldKind::Keyword => {
            let Some(mut s) = value_as_string(val) else {
                return Ok(None);
            };
            if spec.lowercase_normalizer {
                s = s.to_lowercase();
            }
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
            let dt: DateTime =
                crate::engine::date_math::query_date(val, DayBoundary::Start, now_ms).ok_or_else(
                    || AppError::QueryShard(format!("invalid date term for '{field_name}': {val}")),
                )?;
            Ok(Some(Term::from_field_date(handle, dt)))
        }
    }
}

pub(crate) fn apply_boost(q: Box<dyn Query>, boost: Option<Score>) -> Box<dyn Query> {
    match boost {
        Some(b) if (b - 1.0).abs() > f32::EPSILON => Box::new(BoostQuery::new(q, b)),
        _ => q,
    }
}

fn parse_min_should_match(
    raw: Option<&Value>,
    clause_count: usize,
    has_must_or_filter: bool,
) -> Result<usize> {
    let Some(v) = raw else {
        return Ok(if has_must_or_filter || clause_count == 0 {
            0
        } else {
            1
        });
    };
    match v {
        Value::Number(n) => {
            let i = n
                .as_i64()
                .ok_or_else(|| AppError::Invalid("minimum_should_match must be integer".into()))?;
            if i < 0 {
                return Err(AppError::Invalid(
                    "negative minimum_should_match not supported".into(),
                ));
            }
            Ok(i as usize)
        }
        Value::String(s) => {
            let trimmed = s.trim();
            if let Some(pct) = trimmed.strip_suffix('%') {
                let p: f64 = pct
                    .parse()
                    .map_err(|_| AppError::Invalid(format!("invalid percentage '{s}'")))?;
                if !(0.0..=100.0).contains(&p) {
                    return Err(AppError::Invalid(format!(
                        "minimum_should_match percentage out of range: '{s}'"
                    )));
                }
                Ok(((clause_count as f64) * (p / 100.0)).floor() as usize)
            } else {
                let n: i64 = trimmed.parse().map_err(|_| {
                    AppError::Invalid(format!("invalid minimum_should_match '{s}'"))
                })?;
                if n < 0 {
                    return Err(AppError::Invalid(
                        "negative minimum_should_match not supported".into(),
                    ));
                }
                Ok(n as usize)
            }
        }
        _ => Err(AppError::Invalid(
            "minimum_should_match must be integer or string".into(),
        )),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fuzziness {
    Exact,
    Distance(u8),
    Auto,
}

impl TryFrom<&Value> for Fuzziness {
    type Error = AppError;

    fn try_from(raw: &Value) -> Result<Self> {
        match raw {
            Value::Number(n) => match n.as_u64() {
                Some(0) => Ok(Self::Exact),
                Some(1) => Ok(Self::Distance(1)),
                Some(2) => Ok(Self::Distance(2)),
                _ => Err(AppError::Invalid(
                    "fuzziness must be 0, 1, 2, or AUTO".into(),
                )),
            },
            Value::String(s) => match s.trim() {
                "0" => Ok(Self::Exact),
                "1" => Ok(Self::Distance(1)),
                "2" => Ok(Self::Distance(2)),
                v if v.eq_ignore_ascii_case("auto") => Ok(Self::Auto),
                _ => Err(AppError::Invalid(format!("unsupported fuzziness '{s}'"))),
            },
            _ => Err(AppError::Invalid("invalid fuzziness value".into())),
        }
    }
}

impl Fuzziness {
    /// AUTO counts Unicode characters in the analyzed token, up to its last threshold.
    fn distance(self, token: &str) -> u8 {
        match self {
            Self::Exact => 0,
            Self::Distance(edits) => edits,
            Self::Auto => match token.chars().take(6).count() {
                0..=2 => 0,
                3..=5 => 1,
                _ => 2,
            },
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tantivy::collector::Count;
    use tantivy::query::BooleanQuery;

    #[test]
    fn required_clauses_keep_priority_and_nested_conjunction_context() -> Result<()> {
        let mappings = json!({"properties":{"body":{"type":"text"},"rank":{"type":"long"}}});
        let schema = CompiledSchema::from_es_definition(None, Some(&mappings))?;
        let index = Index::create_in_ram(schema.tantivy_schema.clone());
        crate::engine::schema::register_analyzers(&index);
        let raw = json!({"bool":{"must":[
            {"range":{"rank":{"gte":1}}},
            {"nested":{"query":{"match":{"body":"net income"}}}},
            {"match_phrase_prefix":{"body":"net inc"}},
            {"nested":{"query":{"nested":{"query":{"term":{"rank":1}}}}}},
            {"match":{"body":{"query":"net income","operator":"AnD"}}},
            {"term":{"rank":2}}
        ]}});
        let compiled = compile_es_query(&raw, &schema, &index)?;
        let group = compiled.query.downcast_ref::<BooleanQuery>().unwrap();
        let clauses = group.clauses();
        assert_eq!(clauses.len(), 6);
        assert!(clauses[0].1.is::<TermQuery>());
        assert!(clauses[1].1.is::<BooleanQuery>());
        assert!(clauses[2].1.is::<SeekableTermUnionQuery>());
        assert!(clauses[3].1.is::<ScoredPhrasePrefixQuery>());
        // The nested term stays in place among normal-priority clauses.
        assert!(clauses[4].1.is::<TermQuery>());
        assert!(clauses[5].1.is::<tantivy::query::RangeQuery>());
        Ok(())
    }

    #[test]
    fn match_selects_a_seekable_union_only_for_eligible_clauses() -> Result<()> {
        let mappings = json!({"properties": {"body": {"type": "text"}}});
        let schema = CompiledSchema::from_es_definition(None, Some(&mappings))?;
        let index = Index::create_in_ram(schema.tantivy_schema.clone());
        crate::engine::schema::register_analyzers(&index);
        let compile = |raw: Value, clause| {
            compile_match_field(
                "body",
                MatchInput::try_from(&raw)?,
                0,
                &schema,
                &index,
                clause,
                &mut HighlightSpec::default(),
            )
        };

        let standalone = ClauseMode::Scoring.standalone();
        let required = ClauseContext {
            in_conjunction: true,
            ..standalone
        };
        assert!(compile(json!("net income"), standalone)?.is::<BooleanQuery>());
        for raw in [
            json!("net income"),
            json!("tax ".repeat(32)),
            json!({"query": "US EU", "fuzziness": "AUTO"}),
            json!({"query": "net income", "minimum_should_match": "50%"}),
        ] {
            assert!(compile(raw, required)?.is::<SeekableTermUnionQuery>());
        }
        for raw in [
            json!("tax ".repeat(33)),
            json!({"query": "US risk", "fuzziness": "AUTO"}),
            json!({"query": "net income", "fuzziness": 1}),
            json!({"query": "net income", "minimum_should_match": 2}),
            json!({"query": "net income", "operator": "and", "minimum_should_match": -1}),
        ] {
            assert!(compile(raw, required)?.is::<BooleanQuery>());
        }
        let single = json!({"query": "risk", "minimum_should_match": -1});
        assert!(compile(single, required)?.is::<TermQuery>());
        let impossible = json!({"query": "net income", "minimum_should_match": 3});
        assert!(compile(impossible, required)?.is::<EmptyQuery>());
        let invalid = json!({"query": "net income", "minimum_should_match": -1});
        assert!(compile(invalid, required).is_err());
        Ok(())
    }

    #[test]
    fn analyzed_highlights_preserve_term_phrase_and_prefix_rules() -> Result<()> {
        let mappings = json!({"properties": {"body": {"type": "text"}}});
        let schema = CompiledSchema::from_es_definition(None, Some(&mappings))?;
        let index = Index::create_in_ram(schema.tantivy_schema.clone());
        crate::engine::schema::register_analyzers(&index);
        let highlights = |query: Value| -> Result<HighlightSpec> {
            Ok(compile_es_query(&query, &schema, &index)?.highlight)
        };
        let hl = highlights(json!({"bool": {"must": [
            {"match": {"body": "Revenue"}},
            {"match_phrase": {"body": "Profit"}},
            {"match_phrase_prefix": {"body": "Oper"}},
            {"intervals": {"body": {"match": {"query": "Net Income"}}}},
            {"query_string": {"query": "Cash~1 AND \"Bonds\" NOT \"Tax Rate\" NOT Fee"}}
        ]}}))?;
        assert_eq!(
            hl.terms["body"],
            ["revenue", "profit", "net", "income", "cash", "bonds"]
                .map(String::from)
                .into()
        );
        assert_eq!(hl.prefixes["body"], ["oper"]);
        assert!(hl.phrases.is_empty());

        let clauses = json!([
            {"match": {"body": "Net net income"}},
            {"intervals": {"body": {"all_of": {"intervals": [
                {"match": {"query": "Gross Income"}},
                {"prefix": {"prefix": "Oper"}},
                {"match": {"query": "Gross Margin"}}
            ]}}}}
        ]);
        let hl = highlights(json!({"bool": {"must": clauses}}))?;
        assert_eq!(
            hl.terms["body"],
            ["net", "income", "gross", "margin"]
                .map(String::from)
                .into()
        );
        assert_eq!(hl.prefixes["body"], ["oper"]);
        let filtered = highlights(json!({"bool": {"filter": clauses}}))?;
        assert!(filtered.terms.is_empty());
        assert!(filtered.prefixes.is_empty());

        for (query, slop, prefix) in [
            (
                json!({"match_phrase": {"body": {"query": "Net Income", "slop": 2}}}),
                2,
                false,
            ),
            (
                json!({"match_phrase_prefix": {"body": "Net Income"}}),
                0,
                true,
            ),
            (
                json!({"intervals": {"body": {"match": {
                    "query": "Net Income", "ordered": true, "max_gaps": 0
                }}}}),
                0,
                false,
            ),
            (
                json!({"query_string": {"query": "\"Net Income\"~3"}}),
                3,
                false,
            ),
            (
                json!({"query_string": {"query": "\"Net-Income\""}}),
                0,
                false,
            ),
        ] {
            let hl = highlights(query.clone())?;
            assert!(hl.terms.is_empty());
            let phrases = &hl.phrases["body"];
            assert_eq!(phrases.len(), 1);
            assert_eq!(phrases[0].terms, ["net", "income"]);
            assert_eq!(phrases[0].slop, slop);
            assert_eq!(phrases[0].last_is_prefix, prefix);

            let filtered = highlights(json!({"bool": {"filter": query}}))?;
            assert!(filtered.terms.is_empty());
            assert!(filtered.prefixes.is_empty());
            assert!(filtered.phrases.is_empty());
        }
        Ok(())
    }

    #[test]
    fn phrase_queries_preserve_gaps_left_by_stop_words() -> Result<()> {
        let mappings = json!({"properties": {"body": {"type": "text", "analyzer": "english"}}});
        let schema = CompiledSchema::from_es_definition(None, Some(&mappings))?;
        let index = Index::create_in_ram(schema.tantivy_schema.clone());
        crate::engine::schema::register_analyzers(&index);
        let mut writer = index.writer_with_num_threads(1, 15_000_000)?;
        writer.add_document(schema.build_document("1", &json!({"body": "risk and return"}))?)?;
        writer.commit()?;
        let searcher = index.reader()?.searcher();
        for query in [
            json!({"match_phrase": {"body": "risk and return"}}),
            json!({"query_string": {"query": "\"risk and return\""}}),
            json!({"intervals": {"body": {"match": {
                "query": "risk and return", "ordered": true, "max_gaps": 0
            }}}}),
        ] {
            let compiled = compile_es_query(&query, &schema, &index)?;
            assert_eq!(searcher.search(&*compiled.query, &Count)?, 1, "{query}");
        }
        let adjacent = json!({"match_phrase": {"body": "risk return"}});
        let compiled = compile_es_query(&adjacent, &schema, &index)?;
        assert_eq!(searcher.search(&*compiled.query, &Count)?, 0);
        Ok(())
    }

    #[test]
    fn fuzziness_accepts_only_supported_edit_limits() -> Result<()> {
        let auto = Fuzziness::try_from(&json!("AUTO"))?;
        for tokens in [
            ["", "a", "ab", "tag", "stock", "report", "revenue"],
            ["", "猫", "éé", "São", "Mærsk", "Zürich", "société"],
        ] {
            assert_eq!(tokens.map(|s| auto.distance(s)), [0, 0, 0, 1, 1, 2, 2]);
        }
        for edits in 0..=2 {
            let fixed = Fuzziness::try_from(&json!(edits))?;
            assert_eq!(fixed, Fuzziness::try_from(&json!(edits.to_string()))?);
            assert_eq!(fixed.distance("猫"), edits);
            assert_eq!(fixed.distance("report"), edits);
        }
        for invalid in [json!(-1), json!(3), json!(1.5), json!("3"), json!(true)] {
            assert!(Fuzziness::try_from(&invalid).is_err());
        }
        Ok(())
    }

    #[test]
    fn fuzziness_applies_per_analyzed_token() -> Result<()> {
        let mappings = json!({"properties": {
            "title": {"type": "text"}, "tag": {"type": "keyword"}
        }});
        let schema = CompiledSchema::from_es_definition(None, Some(&mappings))?;
        let index = Index::create_in_ram(schema.tantivy_schema.clone());
        crate::engine::schema::register_analyzers(&index);
        let mut writer = index.writer_with_num_threads(1, 15_000_000)?;
        let doc = json!({"title": "ab rust planet éa Maersk", "tag": "rust"});
        writer.add_document(schema.build_document("1", &doc)?)?;
        writer.commit()?;
        let searcher = index.reader()?.searcher();
        let count = |query: Value| -> Result<usize> {
            let compiled = compile_es_query(&query, &schema, &index)?;
            Ok(searcher.search(&*compiled.query, &Count)?)
        };
        let auto = |text: &str| {
            count(json!({"match": {"title": {
                "query": text, "operator": "and", "fuzziness": " AuTo "
            }}}))
        };

        assert_eq!(auto("ab ruts planxx")?, 1);
        assert_eq!(auto("ac ruts planxx")?, 0);
        assert_eq!(auto("éa")?, 1);
        assert_eq!(auto("éé")?, 0);
        assert_eq!(auto("Mærsk")?, 0);
        let fixed = json!({"match": {"title": {"query": "Mærsk", "fuzziness": 2}}});
        assert_eq!(count(fixed)?, 1);
        assert_eq!(count(json!({"match": {"title": "ruts"}}))?, 0);
        let multi = json!({"multi_match": {
            "query": "ruts", "fields": ["title", "tag"], "fuzziness": "1"
        }});
        assert_eq!(count(multi)?, 1);

        // Validate fuzziness only when the field actually produces text tokens.
        let invalid = |field: &str, text: &str| {
            count(json!({"match": {(field): {"query": text, "fuzziness": null}}}))
        };
        assert!(matches!(
            invalid("title", "rust"),
            Err(AppError::Invalid(_))
        ));
        assert_eq!(invalid("title", "")?, 0);
        assert_eq!(invalid("tag", "rust")?, 1);
        assert_eq!(invalid("missing", "rust")?, 0);
        Ok(())
    }
}
