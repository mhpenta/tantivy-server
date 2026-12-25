mod boolean;
mod clause;
mod fast_range;
mod fast_range_filter;
mod full_text;
pub(super) mod function_score;
mod intervals;
mod inverted_range;
mod min_should_match;
mod named;
mod options;
mod phrase_prefix;
mod post_filter;
mod pruning_phrase;
mod query_string;
mod range;
mod seek_union;
mod similar;
mod term;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, OnceLock};

use serde_json::Value;
use tantivy::query::{BoostQuery, Query};
use tantivy::schema::IndexRecordOption;
use tantivy::{Index, Score, Searcher, Term};

use clause::single_entry;
use full_text::phrase_query;
pub(crate) use term::build_exact_term;
use term::compile_exists;

use crate::engine::fast_field_cache::FastFieldCache;
use crate::engine::schema::{CompiledSchema, FieldSpec};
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

    #[cfg(test)]
    pub(super) fn add_phrase(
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

pub(crate) fn apply_boost(q: Box<dyn Query>, boost: Option<Score>) -> Box<dyn Query> {
    match boost {
        Some(b) if (b - 1.0).abs() > f32::EPSILON => Box::new(BoostQuery::new(q, b)),
        _ => q,
    }
}

// Shift the decimal point two places for percent, then multiply from the
// least significant digit. Only the carry is needed for the rounded-down
// clause count, even for fractions too long to fit in an integer.
fn percentage_count(raw: &str, count: usize) -> Result<usize> {
    let invalid = || AppError::Invalid(format!("invalid percentage '{raw}%'"));
    let out_of_range = || {
        AppError::Invalid(format!(
            "minimum_should_match percentage out of range: '{raw}%'"
        ))
    };
    let (number, exponent) = match raw.split_once(['e', 'E']) {
        Some((number, exp)) => (number, exp.parse::<isize>().map_err(|_| invalid())?),
        None => (raw, 0),
    };
    let unsigned = number.strip_prefix(['+', '-']).unwrap_or(number);
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    let digits = whole.bytes().chain(fraction.bytes());
    if whole.is_empty() && fraction.is_empty() || !digits.clone().all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    let Some(first) = digits.clone().position(|b| b != b'0') else {
        return Ok(0);
    };
    if number.starts_with('-') {
        return Err(out_of_range());
    }
    let places = (fraction.len() + 2)
        .checked_sub_signed(exponent)
        .ok_or_else(out_of_range)?;
    let significant = whole.len() + fraction.len() - first;
    if significant > places {
        // The only allowed value with a nonzero integer part is exactly 100%.
        let mut digits = digits.skip(first);
        return if significant == places + 1
            && digits.next() == Some(b'1')
            && digits.all(|d| d == b'0')
        {
            Ok(count)
        } else {
            Err(out_of_range())
        };
    }
    let mut carry = digits.rev().take(significant).fold(0u128, |carry, digit| {
        (u128::from(digit - b'0') * count as u128 + carry) / 10
    });
    // Leading fractional zeroes, including those implied by a negative exponent.
    for _ in significant..places {
        if carry == 0 {
            break;
        }
        carry /= 10;
    }
    Ok(carry as usize)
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
    let required = match v {
        Value::Number(n) => n
            .as_i64()
            .ok_or_else(|| AppError::Invalid("minimum_should_match must be integer".into()))?,
        Value::String(s) => {
            let trimmed = s.trim();
            if let Some(pct) = trimmed.strip_suffix('%') {
                return percentage_count(pct, clause_count);
            }
            trimmed
                .parse()
                .map_err(|_| AppError::Invalid(format!("invalid minimum_should_match '{s}'")))?
        }
        _ => {
            return Err(AppError::Invalid(
                "minimum_should_match must be integer or string".into(),
            ))
        }
    };
    if required < 0 {
        return Err(AppError::Invalid(
            "negative minimum_should_match not supported".into(),
        ));
    }
    usize::try_from(required)
        .map_err(|_| AppError::Invalid("minimum_should_match is too large".into()))
}

#[cfg(test)]
mod tests {
    use super::full_text::compile_match_field;
    use super::options::MatchInput;
    use super::phrase_prefix::ScoredPhrasePrefixQuery;
    use super::seek_union::SeekableTermUnionQuery;
    use super::*;
    use serde_json::json;
    use tantivy::collector::Count;
    use tantivy::query::{BooleanQuery, EmptyQuery, TermQuery};

    #[test]
    fn minimum_percentages_round_down_exactly() -> Result<()> {
        for clauses in [0, 3, 50, 100, 200, usize::MAX] {
            for pct in 0..=100u128 {
                let raw = json!(format!("{pct}%"));
                let expected = (clauses as u128 * pct / 100) as usize;
                assert_eq!(
                    parse_min_should_match(Some(&raw), clauses, false)?,
                    expected
                );
            }
        }
        for (pct, expected) in [
            ("29.5", 59),
            ("29.49999999999999999999", 58),
            (".5", 1),
            ("2.9e1", 58),
            ("000100.0", 200),
            ("1e-1000000", 0),
        ] {
            assert_eq!(percentage_count(pct, 200)?, expected, "{pct}%");
        }
        for pct in [
            "",
            ".",
            "NaN",
            "-1",
            "1.2.3",
            "1e3",
            "100.00000000000000001",
        ] {
            assert!(percentage_count(pct, 100).is_err(), "{pct}%");
        }
        Ok(())
    }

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
