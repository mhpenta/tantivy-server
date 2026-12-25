//! Select informative terms from supplied passages against the same pinned
//! reader as the search. No reader is opened or refreshed while rewriting.
use serde::Deserialize;
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};
use tantivy::query::{EmptyQuery, EnableScoring, Occur, Query, TermQuery, Weight};
use tantivy::schema::IndexRecordOption;
use tantivy::{TantivyError, Term};

use super::{apply_boost, boolean, options, parse_min_should_match, CompileContext};
use crate::engine::schema::{analyze_terms, FieldKind};
use crate::error::{AppError, Result};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Options<'a> {
    fields: Vec<String>,
    like: Value,
    #[serde(default)]
    unlike: Option<Value>,
    #[serde(default, borrow)]
    stop_words: Vec<&'a str>,
    min_term_freq: Option<u64>,
    min_doc_freq: Option<u64>,
    max_doc_freq: Option<u64>,
    min_word_length: Option<usize>,
    max_word_length: Option<usize>,
    max_query_terms: Option<usize>,
    minimum_should_match: Option<Value>,
    boost: Option<Value>,
    _name: Option<String>,
}

fn passages(input: &Value) -> Result<Vec<&str>> {
    let inputs = input
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_else(|| std::slice::from_ref(input));
    if !(1..=16).contains(&inputs.len()) {
        return Err(AppError::Invalid(
            "more_like_this expects 1-16 text passages".into(),
        ));
    }
    inputs.iter().map(|v| {
        v.as_str().filter(|s| !s.trim().is_empty()).ok_or_else(|| {
            AppError::Invalid(
                "more_like_this requires nonempty text passages, document references are unsupported".into()
            )
        })
    }).collect()
}

pub(super) fn compile(raw: &Value, ctx: CompileContext<'_>) -> Result<Box<dyn Query>> {
    let opts =
        Options::deserialize(raw).map_err(|e| AppError::Invalid(format!("more_like_this: {e}")))?;
    let limit = opts.max_query_terms.unwrap_or(25);
    let min_df = opts.min_doc_freq.unwrap_or(5);
    let max_df = opts.max_doc_freq.unwrap_or(u64::MAX);
    let min_len = opts.min_word_length.unwrap_or(0);
    let max_len = opts.max_word_length.unwrap_or(0);
    if !(1..=4).contains(&opts.fields.len())
        || opts.fields.iter().collect::<HashSet<_>>().len() != opts.fields.len()
        || !(1..=128).contains(&limit)
        || min_df > max_df
        || (max_len != 0 && min_len > max_len)
    {
        return Err(AppError::Invalid("more_like_this needs 1-4 distinct text fields, 1-128 query terms and consistent limits".into()));
    }
    let like = passages(&opts.like)?;
    let unlike = opts
        .unlike
        .as_ref()
        .map(passages)
        .transpose()?
        .unwrap_or_default();
    if opts.stop_words.len() > 1024
        || like.iter().chain(&unlike).map(|s| s.len()).sum::<usize>()
            + opts.stop_words.iter().map(|word| word.len()).sum::<usize>()
            > 65_536
    {
        return Err(AppError::Invalid(
            "more_like_this exceeds 64 KiB of input or 1024 stop words".into(),
        ));
    }
    let boost = opts
        .boost
        .as_ref()
        .map(|v| options::boost_value(v, "more_like_this"))
        .transpose()?;
    let minimum = opts
        .minimum_should_match
        .unwrap_or_else(|| Value::String("30%".into()));
    parse_min_should_match(Some(&minimum), limit, false)?;
    let stop_words: HashSet<_> = opts.stop_words.into_iter().collect();
    let mut terms = BTreeMap::new();
    for field in &opts.fields {
        let spec = ctx
            .schema
            .field_spec(field)
            .filter(|s| s.kind == FieldKind::Text && s.indexed)
            .ok_or_else(|| {
                AppError::Invalid(format!(
                    "more_like_this requires indexed text field '{field}'"
                ))
            })?;
        let handle = ctx
            .schema
            .field_handle(field)
            .ok_or_else(|| AppError::Invalid(format!("missing field '{field}'")))?;
        let analyzer = spec.analyzer.unwrap_or_default().as_str();
        let mut unlike_terms = HashSet::new();
        for passage in &unlike {
            unlike_terms.extend(
                analyze_terms(ctx.index, analyzer, passage)
                    .into_iter()
                    .map(|(_, t)| t),
            );
        }
        for passage in &like {
            for (_, word) in analyze_terms(ctx.index, analyzer, passage) {
                let len = word.chars().count();
                if stop_words.contains(word.as_str())
                    || unlike_terms.contains(&word)
                    || len < min_len
                    || (max_len != 0 && len > max_len)
                {
                    continue;
                }
                *terms
                    .entry(Term::from_field_text(handle, &word))
                    .or_insert(0u64) += 1;
                if terms.len() > 4096 {
                    return Err(AppError::Invalid(
                        "more_like_this exceeds 4096 distinct candidate terms".into(),
                    ));
                }
            }
        }
    }
    terms.retain(|_, tf| *tf >= opts.min_term_freq.unwrap_or(2));
    ctx.requires_searcher.set(true);
    Ok(apply_boost(
        Box::new(Similar {
            terms,
            min_df,
            max_df,
            limit,
            minimum,
        }),
        boost,
    ))
}

#[derive(Clone, Debug)]
struct Similar {
    terms: BTreeMap<Term, u64>,
    min_df: u64,
    max_df: u64,
    limit: usize,
    minimum: Value,
}

impl Query for Similar {
    fn weight(&self, scoring: EnableScoring<'_>) -> tantivy::Result<Box<dyn Weight>> {
        let searcher = scoring.searcher().ok_or_else(|| {
            TantivyError::InvalidArgument("more_like_this requires an index reader".into())
        })?;
        let mut ranked = Vec::new();
        for (term, tf) in &self.terms {
            let df = super::live_doc_freq(searcher, term)?;
            if df == 0 || df < self.min_df || df > self.max_df {
                continue;
            }
            let idf = 1. + ((searcher.num_docs() as f64 + 1.) / (df as f64 + 1.)).ln();
            ranked.push((*tf as f64 * idf, term));
        }
        ranked.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(b.1)));
        ranked.truncate(self.limit);
        let required = parse_min_should_match(Some(&self.minimum), ranked.len(), false)
            .map_err(|e| TantivyError::InvalidArgument(e.to_string()))?
            .max(1);
        if required > ranked.len() {
            return EmptyQuery.weight(scoring);
        }
        let clauses = ranked
            .into_iter()
            .map(|(_, term)| {
                let query: Box<dyn Query> =
                    Box::new(TermQuery::new(term.clone(), IndexRecordOption::WithFreqs));
                (Occur::Should, query)
            })
            .collect();
        boolean::at_least(clauses, required).weight(scoring)
    }
}
