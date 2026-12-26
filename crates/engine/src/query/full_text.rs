//! Compile analyzed matches, phrase queries and combinations across fields.

use serde_json::Value;
use tantivy::query::{
    AllQuery, ConstScoreQuery, DisjunctionMaxQuery, EmptyQuery, FuzzyTermQuery, Occur, PhraseQuery,
    Query, TermQuery,
};
use tantivy::schema::{Field, IndexRecordOption};
use tantivy::{Index, Term};

use super::options::{
    self, DisMaxOptions, MatchInput, MultiMatchFields, MultiMatchOptions, MultiMatchType, Operator,
    PhraseOptions,
};
use super::phrase_prefix::ScoredPhrasePrefixQuery;
use super::seek_union::SeekableTermUnionQuery;
use super::{
    apply_boost, boolean, build_exact_term, compile_clause, parse_min_should_match, pruning_phrase,
    search_field, ClauseContext, ClauseMode, CompileContext, HighlightSpec,
};
use crate::error::{AppError, Result};
use crate::schema::{analyze_terms, value_as_text, Analyzer, CompiledSchema, FieldKind};

pub(super) fn compile_match_field(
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
        return compile_exact_match(field_name, term, fuzziness, boost, clause.mode, hl);
    }

    let text = value_as_text(query_val).unwrap_or_default();
    let analyzer = options
        .analyzer
        .or(spec.analyzer)
        .unwrap_or_default()
        .as_str();
    let tokens = analyze_terms(index, analyzer, &text);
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

fn compile_exact_match(
    field_name: &str,
    term: Term,
    fuzziness: Option<&Value>,
    boost: Option<tantivy::Score>,
    mode: ClauseMode,
    hl: &mut HighlightSpec,
) -> Result<Box<dyn Query>> {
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
    if mode == ClauseMode::Scoring {
        if let Some(word) = term.value().as_str() {
            hl.add_term(field_name, word.to_owned());
        }
    }
    let q: Box<dyn Query> = Box::new(TermQuery::new(term, IndexRecordOption::WithFreqs));
    Ok(apply_boost(q, boost))
}

pub(super) fn compile_phrase_field(
    field_name: &str,
    options: PhraseOptions<'_>,
    ctx: CompileContext<'_>,
    mode: ClauseMode,
    hl: &mut HighlightSpec,
) -> Result<Box<dyn Query>> {
    let CompileContext { schema, index, .. } = ctx;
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

    if max_expansions.is_some() {
        // Resolve deletes against the same global prefix expansion as searches.
        ctx.requires_searcher.set(true);
    }
    let query = phrase_query(handle, &tokens, slop, max_expansions)?;
    if mode == ClauseMode::Scoring {
        hl.add_analyzed_phrase(field_name, tokens, slop, max_expansions.is_some());
    }
    Ok(apply_boost(query, boost))
}

pub(super) fn phrase_query(
    field: Field,
    tokens: &[(usize, String)],
    slop: u32,
    max_expansions: Option<u32>,
) -> Result<Box<dyn Query>> {
    if tokens.is_empty() {
        return Ok(Box::new(EmptyQuery));
    }
    if let Some(limit) = max_expansions {
        return Ok(Box::new(ScoredPhrasePrefixQuery::from_tokens(
            field, tokens, slop, limit,
        )?));
    }
    if let [(_, word)] = tokens {
        let term = Term::from_field_text(field, word);
        return Ok(Box::new(TermQuery::new(term, IndexRecordOption::WithFreqs)));
    }
    let terms = tokens
        .iter()
        .map(|(pos, word)| (*pos, Term::from_field_text(field, word)))
        .collect();
    if slop == 0 {
        Ok(Box::new(
            pruning_phrase::PruningPhraseQuery::new_with_offset(terms),
        ))
    } else {
        Ok(Box::new(PhraseQuery::new_with_offset_and_slop(terms, slop)))
    }
}

pub(super) fn compile_dis_max(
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

pub(super) fn compile_multi_match(
    options: MultiMatchOptions<'_>,
    ctx: CompileContext<'_>,
    clause_mode: ClauseMode,
    hl: &mut HighlightSpec,
) -> Result<Box<dyn Query>> {
    let MultiMatchOptions {
        fields,
        mode,
        boost,
        tie_breaker,
    } = options;
    let (es, native) = match fields {
        MultiMatchFields::Es(fields) => (fields, [].as_slice()),
        MultiMatchFields::Native(fields) => ([].as_slice(), fields),
    };
    let mut sub_queries = Vec::with_capacity(es.len() + native.len());
    let selectors = es
        .iter()
        .filter_map(Value::as_str)
        .map(|field| options::parse_field_boost(field, "multi_match"))
        .chain(native.iter().map(|field| field.resolve()));
    for selector in selectors {
        let (name, field_boost) = selector?;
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
                ctx,
                clause_mode,
                hl,
            )?,
            MultiMatchType::BestFields(mut input) | MultiMatchType::MostFields(mut input) => {
                input.options.boost = field_boost;
                compile_match_field(
                    name,
                    input,
                    ctx.now_ms,
                    ctx.schema,
                    ctx.index,
                    clause_mode.standalone(),
                    hl,
                )?
            }
        };
        sub_queries.push(sub);
    }

    let sub_queries = match <[_; 1]>::try_from(sub_queries) {
        Ok([single]) => return Ok(apply_boost(single, boost)),
        Err(queries) if queries.is_empty() => return Ok(Box::new(EmptyQuery)),
        Err(queries) => queries,
    };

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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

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
}
