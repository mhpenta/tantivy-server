pub mod fast_range;
pub mod function_score;
pub mod intervals;
mod options;
pub mod phrase_prefix;
pub mod query_string;
mod range;
pub mod seek_union;

use std::borrow::Cow;
use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, OnceLock};

use serde_json::Value;
use tantivy::query::{
    AllQuery, BooleanQuery, BoostQuery, ConstScoreQuery, DisjunctionMaxQuery, EmptyQuery,
    FuzzyTermQuery, Occur, PhraseQuery, Query, RegexQuery, TermQuery, TermSetQuery,
};
use tantivy::schema::{Field, IndexRecordOption};
use tantivy::{DateTime, Index, Score, Term};

use crate::engine::fast_field_cache::FastFieldCache;
use crate::engine::query::function_score::compile_function_score;
use crate::engine::query::intervals::{IntervalLeafTerm, IntervalsQuery};
use crate::engine::query::options::{
    MatchInput, MultiMatchOptions, MultiMatchType, Operator, PatternInput, PatternKind,
    PatternOptions, PhraseOptions, TermOptions, TermsOptions,
};
use crate::engine::query::phrase_prefix::ScoredPhrasePrefixQuery;
use crate::engine::query::seek_union::SeekableTermUnionQuery;
use crate::engine::schema::{
    analyze_terms, parse_date_at, value_as_f64, value_as_i64, value_as_string, CompiledSchema,
    DayBoundary, FieldKind, FIELD_ID,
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

#[derive(Clone, Copy)]
pub(crate) struct CompileContext<'a> {
    pub(crate) schema: &'a CompiledSchema,
    pub(crate) index: &'a Index,
    pub(crate) runtime_error: &'a Arc<OnceLock<String>>,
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
    pub query: Box<dyn Query>,
    pub highlight: HighlightSpec,
    pub runtime_error: Arc<OnceLock<String>>,
}

impl CompiledQuery {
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
        if let Some(msg) = self.runtime_error.get() {
            return Err(AppError::Invalid(msg.clone()));
        }
        Ok(())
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
    let mut highlight = HighlightSpec::default();
    let runtime_error = Arc::new(OnceLock::new());
    let query = compile_clause(
        raw,
        ClauseMode::Scoring.standalone(),
        &mut highlight,
        CompileContext {
            schema,
            index,
            runtime_error: &runtime_error,
            fast_field_cache: fast_field_cache.as_ref(),
        },
    )?;
    Ok(CompiledQuery {
        query,
        highlight,
        runtime_error,
    })
}

fn compile_clause(
    raw: &Value,
    clause: ClauseContext,
    hl: &mut HighlightSpec,
    ctx: CompileContext<'_>,
) -> Result<Box<dyn Query>> {
    let CompileContext { schema, index, .. } = ctx;
    let mode = clause.mode;
    let obj = raw
        .as_object()
        .ok_or_else(|| AppError::Invalid("query clause must be a JSON object".into()))?;
    if obj.is_empty() {
        return Ok(Box::new(AllQuery));
    }
    if obj.len() != 1 {
        return Err(AppError::Invalid(format!(
            "query clause must have exactly one top-level key, got {}",
            obj.len()
        )));
    }
    let (key, val) = obj.iter().next().unwrap();
    let q = match key.as_str() {
        "match_all" => apply_boost(Box::new(AllQuery), options::boost(val)),
        "match_none" => Box::new(EmptyQuery),
        "bool" => compile_bool(val, mode, hl, ctx)?,
        "term" => compile_term(val, schema, mode, hl)?,
        "terms" => compile_terms(val, schema)?,
        "ids" => compile_ids(val, schema)?,
        "range" => range::compile(val, ctx)?,
        "exists" => compile_exists(val, schema)?,
        "prefix" => compile_pattern(PatternKind::Prefix, val, schema, mode, hl)?,
        "wildcard" => compile_pattern(PatternKind::Wildcard, val, schema, mode, hl)?,
        "match" => compile_match(val, schema, index, clause, hl)?,
        "match_phrase" | "match_phrase_prefix" => {
            let (field, raw) = single_entry(val, key)?;
            let options = PhraseOptions::parse(raw, key)?;
            compile_phrase_field(field, options, schema, index, mode, hl)?
        }
        "multi_match" => compile_multi_match(val, schema, index, mode, hl)?,
        "intervals" => compile_intervals(val, schema, index, mode, hl)?,
        "function_score" => compile_function_score(val, mode, hl, ctx)?,
        "nested" => compile_nested(val, clause, hl, ctx)?,
        "query_string" => query_string::compile_query_string(val, schema, index, mode, hl)?,
        other => {
            return Err(AppError::Invalid(format!(
                "unsupported query clause '{other}'"
            )))
        }
    };
    Ok(q)
}

fn must_clause_priority(raw: &Value) -> u8 {
    let Some(obj) = raw.as_object() else {
        return 2;
    };
    let Some((key, val)) = obj.iter().next() else {
        return 2;
    };
    match key.as_str() {
        // Selective inverted-index exact filters go first so Tantivy's
        // `create_aligned_scorers_for_intersection` short-circuits empty segments and
        // anchors `candidate` before phrase, union, or range scorers are initialized.
        "term" | "ids" | "exists" | "terms" => 0,
        "match_phrase" | "intervals" => 1,
        "match" => {
            let operator = val
                .as_object()
                .and_then(|fields| fields.values().next())
                .and_then(|inner| inner.get("operator"))
                .and_then(Value::as_str);
            match Operator::for_match(operator) {
                Operator::And => 1,
                Operator::Or => 2,
            }
        }
        // Range filters run last so their lazy `scorer_danger` performs O(1) point checks
        // against candidates supplied by the inverted-index clauses above.
        "range" => 3,
        _ => 2,
    }
}

fn compile_bool(
    val: &Value,
    mode: ClauseMode,
    hl: &mut HighlightSpec,
    ctx: CompileContext<'_>,
) -> Result<Box<dyn Query>> {
    let obj = val
        .as_object()
        .ok_or_else(|| AppError::Invalid("bool query must be an object".into()))?;

    let must_filter_count = obj
        .get("must")
        .map(|v| clause_list(v).len())
        .unwrap_or(0)
        + obj
            .get("filter")
            .map(|v| clause_list(v).len())
            .unwrap_or(0);
    let required = ClauseContext {
        mode,
        in_conjunction: must_filter_count >= 2,
    };

    let mut must_clauses: Vec<(u8, Box<dyn Query>)> = Vec::new();
    let mut must_not_clauses: Vec<(Occur, Box<dyn Query>)> = Vec::new();
    let mut should_clauses: Vec<(Occur, Box<dyn Query>)> = Vec::new();
    let has_must_or_filter = must_filter_count > 0;

    for (k, v) in obj {
        match k.as_str() {
            "must" => {
                for item in clause_list(v) {
                    let prio = must_clause_priority(item);
                    must_clauses.push((prio, compile_clause(item, required, hl, ctx)?));
                }
            }
            "filter" => {
                for item in clause_list(v) {
                    let prio = must_clause_priority(item);
                    let sub = compile_clause(
                        item,
                        ClauseContext {
                            mode: ClauseMode::Filter,
                            ..required
                        },
                        hl,
                        ctx,
                    )?;
                    must_clauses.push((prio, Box::new(ConstScoreQuery::new(sub, 0.0))));
                }
            }
            "must_not" => {
                for item in clause_list(v) {
                    let mut dummy_hl = HighlightSpec::default();
                    let sub =
                        compile_clause(item, ClauseMode::Filter.standalone(), &mut dummy_hl, ctx)?;
                    must_not_clauses.push((Occur::MustNot, sub));
                }
            }
            "should" => {
                for item in clause_list(v) {
                    should_clauses.push((
                        Occur::Should,
                        compile_clause(item, mode.standalone(), hl, ctx)?,
                    ));
                }
            }
            "minimum_should_match" | "boost" => {}
            other => {
                return Err(AppError::Invalid(format!(
                    "unsupported bool option '{other}'"
                )))
            }
        }
    }

    must_clauses.sort_by_key(|(prio, _)| *prio);
    let mut clauses = Vec::with_capacity(
        must_clauses.len() + must_not_clauses.len() + should_clauses.len() + 1,
    );
    for (_, q) in must_clauses {
        clauses.push((Occur::Must, q));
    }
    clauses.extend(must_not_clauses);

    let min_should = parse_min_should_match(
        obj.get("minimum_should_match"),
        should_clauses.len(),
        has_must_or_filter,
    )?;

    if !should_clauses.is_empty() {
        if min_should > should_clauses.len() {
            return Ok(Box::new(EmptyQuery));
        }
        if min_should > 0 {
            let mut should_bq = BooleanQuery::new(should_clauses);
            should_bq.set_minimum_number_should_match(min_should);
            if has_must_or_filter {
                clauses.push((Occur::Must, Box::new(should_bq)));
            } else if clauses.is_empty() {
                return Ok(apply_boost(Box::new(should_bq), options::boost(val)));
            } else {
                // Only must_not + should: require the should group to match.
                clauses.push((Occur::Must, Box::new(should_bq)));
            }
        } else {
            // Optional scoring boost clauses
            clauses.extend(should_clauses);
        }
    }

    if clauses.is_empty() {
        return Ok(Box::new(AllQuery));
    }

    // If only MustNot clauses exist, pair with AllQuery so Tantivy evaluates exclusions.
    if clauses.iter().all(|(o, _)| *o == Occur::MustNot) {
        clauses.push((Occur::Must, Box::new(AllQuery)));
    }

    let bq: Box<dyn Query> = Box::new(BooleanQuery::new(clauses));
    Ok(apply_boost(bq, options::boost(val)))
}

fn compile_term(
    val: &Value,
    schema: &CompiledSchema,
    mode: ClauseMode,
    hl: &mut HighlightSpec,
) -> Result<Box<dyn Query>> {
    let TermOptions {
        field: field_name,
        value: term_val,
        boost,
    } = TermOptions::try_from(val)?;
    let Some(term) = build_exact_term(schema, field_name, term_val)? else {
        return Ok(Box::new(EmptyQuery));
    };

    if mode == ClauseMode::Scoring {
        if let Some(s) = value_as_string(term_val) {
            hl.add_term(field_name, s.to_lowercase());
        }
    }

    let opt = mode.record_option();
    let q: Box<dyn Query> = Box::new(TermQuery::new(term, opt));
    Ok(apply_boost(q, boost))
}

fn compile_terms(val: &Value, schema: &CompiledSchema) -> Result<Box<dyn Query>> {
    let TermsOptions {
        field,
        values,
        boost,
    } = TermsOptions::try_from(val)?;
    let mut terms = Vec::with_capacity(values.len());
    for v in values {
        if let Some(t) = build_exact_term(schema, field, v)? {
            terms.push(t);
        }
    }
    if terms.is_empty() {
        return Ok(Box::new(EmptyQuery));
    }
    let q: Box<dyn Query> = Box::new(TermSetQuery::new(terms));
    Ok(apply_boost(q, boost))
}

fn compile_ids(val: &Value, schema: &CompiledSchema) -> Result<Box<dyn Query>> {
    let terms: Vec<Term> = options::ids(val)?
        .iter()
        .filter_map(value_as_string)
        .map(|s| Term::from_field_text(schema.id_field, &s))
        .collect();
    if terms.is_empty() {
        return Ok(Box::new(EmptyQuery));
    }
    Ok(Box::new(TermSetQuery::new(terms)))
}

fn compile_exists(val: &Value, schema: &CompiledSchema) -> Result<Box<dyn Query>> {
    let field_name = options::exists_field(val)?;
    let term = Term::from_field_text(schema.exists_field, field_name);
    Ok(Box::new(TermQuery::new(term, IndexRecordOption::Basic)))
}

fn compile_pattern(
    kind: PatternKind,
    val: &Value,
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
    } = kind.parse(val)?;
    let Some(handle) = schema.field_handle(field) else {
        return Ok(Box::new(EmptyQuery));
    };
    let lower_field = schema
        .field_spec(field)
        .is_some_and(|s| s.kind == FieldKind::Text || s.lowercase_normalizer);
    let pattern = if lower_field || (kind == PatternKind::Prefix && case_insensitive) {
        Cow::Owned(value.to_lowercase())
    } else {
        Cow::Borrowed(value)
    };
    let regex = match kind {
        PatternKind::Prefix => {
            if mode == ClauseMode::Scoring {
                hl.add_prefix(field, pattern.to_lowercase());
            }
            let flag = if case_insensitive && !lower_field {
                "(?i)"
            } else {
                ""
            };
            format!("{flag}{}.*", escape_regex(&pattern))
        }
        PatternKind::Wildcard => wildcard_to_regex(&pattern, case_insensitive),
    };
    let query = RegexQuery::from_pattern(&regex, handle).map_err(|err| match kind {
        PatternKind::Prefix => AppError::Invalid(format!("invalid prefix pattern: {err}")),
        PatternKind::Wildcard => AppError::Invalid(format!("invalid wildcard: {err}")),
    })?;
    Ok(apply_boost(Box::new(query), boost))
}

fn compile_match(
    val: &Value,
    schema: &CompiledSchema,
    index: &Index,
    clause: ClauseContext,
    hl: &mut HighlightSpec,
) -> Result<Box<dyn Query>> {
    let (field_name, raw_v) = single_entry(val, "match")?;
    compile_match_field(
        field_name,
        MatchInput::try_from(raw_v)?,
        schema,
        index,
        clause,
        hl,
    )
}

fn compile_match_field(
    field_name: &str,
    input: MatchInput<'_>,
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
    let Some(spec) = schema.field_spec(field_name) else {
        return Ok(Box::new(EmptyQuery));
    };
    let Some(handle) = schema.field_handle(field_name) else {
        return Ok(Box::new(EmptyQuery));
    };

    if spec.kind != FieldKind::Text {
        let Some(term) = build_exact_term(schema, field_name, query_val)? else {
            return Ok(Box::new(EmptyQuery));
        };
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
        .unwrap_or_else(|| spec.analyzer.unwrap_or_default().as_str());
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
        let occur = match operator {
            Operator::And => Occur::Must,
            Operator::Or => Occur::Should,
        };
        let clauses = tokens
            .iter()
            .map(|(_, word)| (occur, token_query(word)))
            .collect();
        let mut boolean = BooleanQuery::new(clauses);
        if min_should > 0 {
            boolean.set_minimum_number_should_match(min_should);
        }
        apply_boost(Box::new(boolean), boost)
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
    let Some(spec) = schema.field_spec(field_name) else {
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
    } else {
        Box::new(PhraseQuery::new_with_offset_and_slop(terms, slop))
    }
}

fn compile_multi_match(
    val: &Value,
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
    } = MultiMatchOptions::try_from(val)?;
    let mut sub_queries = Vec::with_capacity(fields.len());
    for field in fields.iter().filter_map(Value::as_str) {
        let (name, field_boost) = options::parse_field_boost(field);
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
                compile_match_field(name, input, schema, index, clause_mode.standalone(), hl)?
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
        let mut bq = BooleanQuery::new(clauses);
        bq.set_minimum_number_should_match(1);
        Box::new(bq)
    } else {
        // ES `best_fields`, `phrase`, and `phrase_prefix` score via DisMax (max + tie_breaker * others).
        Box::new(DisjunctionMaxQuery::with_tie_breaker(
            sub_queries,
            tie_breaker,
        ))
    };
    Ok(apply_boost(combined, boost))
}

fn parse_max_gaps(raw: Option<&Value>) -> Result<Option<u32>> {
    match raw.and_then(Value::as_i64) {
        None | Some(..=-1) => Ok(None),
        Some(n @ 0..=50) => Ok(Some(n as u32)),
        Some(_) => Err(AppError::Invalid(
            "intervals max_gaps must not exceed 50".into(),
        )),
    }
}

fn compile_intervals(
    val: &Value,
    schema: &CompiledSchema,
    index: &Index,
    mode: ClauseMode,
    hl: &mut HighlightSpec,
) -> Result<Box<dyn Query>> {
    let obj = val
        .as_object()
        .ok_or_else(|| AppError::Invalid("intervals query must be an object".into()))?;
    let mut top_boost: Option<Score> = None;
    let mut field_entry: Option<(&str, &Value)> = None;
    for (k, v) in obj {
        if k == "boost" {
            let b = v
                .as_f64()
                .ok_or_else(|| AppError::Invalid("intervals boost must be numeric".into()))?;
            if !b.is_finite() || b < 0.0 {
                return Err(AppError::Invalid(
                    "intervals boost must be finite nonnegative".into(),
                ));
            }
            top_boost = Some(b as Score);
        } else if field_entry.is_none() {
            field_entry = Some((k.as_str(), v));
        } else {
            return Err(AppError::Invalid(
                "intervals query must specify exactly one field".into(),
            ));
        }
    }
    let (field_name, rule_val) = field_entry
        .ok_or_else(|| AppError::Invalid("intervals query requires a field".into()))?;
    let rule = rule_val
        .as_object()
        .ok_or_else(|| AppError::Invalid("intervals rule must be an object".into()))?;

    let Some(spec) = schema.field_spec(field_name) else {
        return Ok(Box::new(EmptyQuery));
    };
    let Some(handle) = schema.field_handle(field_name) else {
        return Ok(Box::new(EmptyQuery));
    };
    let analyzer = spec.analyzer.unwrap_or_default().as_str();
    let rule_boost = options::boost(rule_val).unwrap_or(1.0);
    let boost = top_boost.unwrap_or(1.0) * rule_boost;
    let exact_leaf =
        |(_, word): &(usize, String)| IntervalLeafTerm::Exact(Term::from_field_text(handle, word));

    if let Some(match_rule) = rule.get("match").and_then(|v| v.as_object()) {
        let query_str = match_rule
            .get("query")
            .and_then(|v| v.as_str())
            .ok_or_else(|| AppError::Invalid("intervals.match requires 'query'".into()))?;
        let ordered = match_rule
            .get("ordered")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let max_gaps = parse_max_gaps(match_rule.get("max_gaps"))?;
        let tokens = analyze_terms(index, analyzer, query_str);
        if tokens.is_empty() {
            return Ok(Box::new(EmptyQuery));
        }

        if tokens.len() == 1 || (ordered && max_gaps == Some(0)) {
            let query = phrase_query(handle, &tokens, 0, None);
            if mode == ClauseMode::Scoring {
                hl.add_analyzed_phrase(field_name, tokens, 0, false);
            }
            return Ok(apply_boost(query, Some(boost)));
        }

        let leaves = tokens.iter().map(exact_leaf).collect();
        if mode == ClauseMode::Scoring {
            hl.add_terms(field_name, tokens.into_iter().map(|(_, word)| word));
        }
        return Ok(Box::new(IntervalsQuery::new(
            handle, leaves, ordered, max_gaps, boost,
        )));
    }

    if let Some(prefix_rule) = rule.get("prefix").and_then(|v| v.as_object()) {
        let p = prefix_rule
            .get("prefix")
            .and_then(|v| v.as_str())
            .ok_or_else(|| AppError::Invalid("intervals.prefix requires 'prefix'".into()))?
            .to_lowercase();
        let pattern = format!("{}.*", escape_regex(&p));
        if mode == ClauseMode::Scoring {
            hl.add_prefix(field_name, p);
        }
        let q: Box<dyn Query> = Box::new(
            RegexQuery::from_pattern(&pattern, handle)
                .map_err(|e| AppError::Invalid(format!("invalid interval prefix: {e}")))?,
        );
        return Ok(apply_boost(q, Some(boost)));
    }

    if let Some(all_of) = rule.get("all_of").and_then(|v| v.as_object()) {
        let ordered = all_of
            .get("ordered")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let max_gaps = parse_max_gaps(all_of.get("max_gaps"))?;
        let items = all_of
            .get("intervals")
            .and_then(|v| v.as_array())
            .ok_or_else(|| AppError::Invalid("intervals.all_of requires 'intervals' array".into()))?;
        if items.is_empty() {
            return Ok(Box::new(EmptyQuery));
        }

        let mut leaves = Vec::new();
        for item in items {
            let item_obj = item
                .as_object()
                .ok_or_else(|| AppError::Invalid("interval leaf must be an object".into()))?;
            if let Some(m) = item_obj.get("match").and_then(|v| v.as_object()) {
                if m.keys().any(|k| k != "query") {
                    return Err(AppError::Invalid(
                        "all_of match leaves accept only query text".into(),
                    ));
                }
                let qs = m
                    .get("query")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| AppError::Invalid("intervals leaf match requires 'query'".into()))?;
                let tokens = analyze_terms(index, analyzer, qs);
                if tokens.is_empty() {
                    return Ok(Box::new(EmptyQuery));
                }
                leaves.extend(tokens.iter().map(exact_leaf));
                if mode == ClauseMode::Scoring {
                    hl.add_terms(field_name, tokens.into_iter().map(|(_, word)| word));
                }
            } else if let Some(p) = item_obj.get("prefix").and_then(|v| v.as_object()) {
                let pref = p
                    .get("prefix")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| AppError::Invalid("intervals leaf prefix requires 'prefix'".into()))?
                    .to_lowercase();
                let max_exp = p
                    .get("max_expansions")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(128) as usize;
                if mode == ClauseMode::Scoring {
                    hl.add_prefix(field_name, pref.clone());
                }
                leaves.push(IntervalLeafTerm::Prefix {
                    field: handle,
                    prefix: pref,
                    max_expansions: max_exp,
                });
            } else {
                return Err(AppError::Invalid(
                    "unsupported leaf inside intervals.all_of (expected match or prefix)".into(),
                ));
            }
        }

        if leaves.is_empty() {
            return Ok(Box::new(EmptyQuery));
        }
        return Ok(Box::new(IntervalsQuery::new(
            handle, leaves, ordered, max_gaps, boost,
        )));
    }

    Err(AppError::Invalid(
        "intervals rule requires match, prefix, or all_of".into(),
    ))
}

fn compile_nested(
    val: &Value,
    clause: ClauseContext,
    hl: &mut HighlightSpec,
    ctx: CompileContext<'_>,
) -> Result<Box<dyn Query>> {
    // Nested objects are indexed as dotted fields on the parent document.
    let obj = val
        .as_object()
        .ok_or_else(|| AppError::Invalid("nested query must be an object".into()))?;
    let inner = obj
        .get("query")
        .ok_or_else(|| AppError::Invalid("nested query requires 'query'".into()))?;
    compile_clause(inner, clause, hl, ctx)
}

pub(crate) fn build_exact_term(
    schema: &CompiledSchema,
    field_name: &str,
    val: &Value,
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
            let n = value_as_i64(val)
                .ok_or_else(|| AppError::Invalid(format!("invalid integer term for '{field_name}': {val}")))?;
            Ok(Some(Term::from_field_i64(handle, n)))
        }
        FieldKind::F64 => {
            let n = value_as_f64(val)
                .ok_or_else(|| AppError::Invalid(format!("invalid float term for '{field_name}': {val}")))?;
            Ok(Some(Term::from_field_f64(handle, n)))
        }
        FieldKind::Bool => {
            let b = match val {
                Value::Bool(b) => *b,
                Value::String(s) if s.eq_ignore_ascii_case("true") => true,
                Value::String(s) if s.eq_ignore_ascii_case("false") => false,
                _ => {
                    return Err(AppError::Invalid(format!(
                        "invalid boolean term for '{field_name}': {val}"
                    )))
                }
            };
            Ok(Some(Term::from_field_bool(handle, b)))
        }
        FieldKind::Date => {
            let dt: DateTime = parse_date_at(val, DayBoundary::Start).ok_or_else(|| {
                AppError::Invalid(format!("invalid date term for '{field_name}': {val}"))
            })?;
            Ok(Some(Term::from_field_date(handle, dt)))
        }
    }
}

fn single_entry<'a>(val: &'a Value, name: &str) -> Result<(&'a str, &'a Value)> {
    let obj = val
        .as_object()
        .ok_or_else(|| AppError::Invalid(format!("{name} query must be an object")))?;
    if obj.len() != 1 {
        return Err(AppError::Invalid(format!(
            "{name} query must specify exactly one field"
        )));
    }
    let (k, v) = obj.iter().next().unwrap();
    Ok((k.as_str(), v))
}

fn clause_list(v: &Value) -> Vec<&Value> {
    match v {
        Value::Array(arr) => arr.iter().collect(),
        Value::Null => Vec::new(),
        other => vec![other],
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
                let n: i64 = trimmed
                    .parse()
                    .map_err(|_| AppError::Invalid(format!("invalid minimum_should_match '{s}'")))?;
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

pub(crate) fn escape_regex(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 8);
    for ch in s.chars() {
        if matches!(
            ch,
            '\\' | '.' | '+' | '*' | '?' | '(' | ')' | '|' | '[' | ']' | '{' | '}' | '^' | '$'
        ) {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

pub(crate) fn wildcard_to_regex(pat: &str, case_insensitive: bool) -> String {
    let mut out = String::with_capacity(pat.len() * 2 + 4);
    if case_insensitive {
        out.push_str("(?i)");
    }
    for ch in pat.chars() {
        match ch {
            '*' => out.push_str(".*"),
            '?' => out.push('.'),
            '\\' | '.' | '+' | '(' | ')' | '|' | '[' | ']' | '{' | '}' | '^' | '$' => {
                out.push('\\');
                out.push(ch);
            }
            c => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tantivy::collector::Count;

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
            (json!({"query_string": {"query": "Net-Income"}}), 0, false),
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
            ["", "a", "ab", "sec", "stock", "filing", "revenue"],
            ["", "猫", "éé", "São", "Mærsk", "Zürich", "société"],
        ] {
            assert_eq!(tokens.map(|s| auto.distance(s)), [0, 0, 0, 1, 1, 2, 2]);
        }
        for edits in 0..=2 {
            let fixed = Fuzziness::try_from(&json!(edits))?;
            assert_eq!(fixed, Fuzziness::try_from(&json!(edits.to_string()))?);
            assert_eq!(fixed.distance("猫"), edits);
            assert_eq!(fixed.distance("filing"), edits);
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
