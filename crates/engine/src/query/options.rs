//! Borrow query inputs from the parsed JSON. Validation that depends on the
//! mapped field or the analyzed token count stays in the query compiler.

use serde::Deserialize;
use serde_json::Value;
use tantivy::Score;

use crate::error::{AppError, Result};
use crate::schema::{normalize_analyzer_name, Analyzer};

pub(super) fn checked_boost(raw: &Value, clause: &str) -> Result<Option<Score>> {
    match raw.get("boost") {
        None | Some(Value::Null) => Ok(None),
        Some(value) => boost_value(value, clause).map(Some),
    }
}

pub(super) fn boost_value(value: &Value, clause: &str) -> Result<Score> {
    value.as_f64().and_then(score_boost).ok_or_else(|| {
        AppError::Invalid(format!(
            "{clause}.boost must be a finite non-negative number"
        ))
    })
}

pub(super) fn score_boost(number: f64) -> Option<Score> {
    let boost = number as Score;
    (number >= 0.0 && boost.is_finite()).then_some(boost)
}

fn unsupported(clause: &str, name: &str) -> AppError {
    AppError::Invalid(format!(
        "unsupported {clause} option '{name}', remove it or use a supported query"
    ))
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum Operator {
    And,
    #[default]
    Or,
}

impl Operator {
    fn parse(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case("and") {
            Some(Self::And)
        } else if name.eq_ignore_ascii_case("or") {
            Some(Self::Or)
        } else {
            None
        }
    }
}

#[derive(Clone, Copy, Default)]
pub(super) struct MatchOptions {
    pub(super) operator: Operator,
    pub(super) analyzer: Option<Analyzer>,
    pub(super) boost: Option<Score>,
}

#[derive(Clone, Copy)]
pub(super) struct MatchInput<'a> {
    pub(super) query: &'a Value,
    pub(super) options: MatchOptions,
    pub(super) fuzziness: Option<&'a Value>,
    pub(super) minimum_should_match: Option<&'a Value>,
}

impl<'a> TryFrom<&'a Value> for MatchInput<'a> {
    type Error = AppError;

    fn try_from(raw: &'a Value) -> Result<Self> {
        match raw {
            Value::Object(obj) => {
                let query = obj
                    .get("query")
                    .ok_or_else(|| AppError::Invalid("match object requires 'query'".into()))?;
                for (name, value) in obj {
                    match name.as_str() {
                        "query"
                        | "operator"
                        | "boost"
                        | "analyzer"
                        | "minimum_should_match"
                        | "fuzziness"
                        | "_name" => {}
                        // Some clients reuse the same options for match and
                        // match_phrase_prefix. Without fuzziness these are inert.
                        "slop" | "max_expansions" if !obj.contains_key("fuzziness") => {}
                        "prefix_length" if value == 0 => {}
                        "fuzzy_transpositions" | "auto_generate_synonyms_phrase_query"
                            if value == true => {}
                        "lenient" if value == false => {}
                        "zero_terms_query" if value == "none" => {}
                        _ => return Err(unsupported("match", name)),
                    }
                }
                let mut input = Self::expanded(query, raw)?;
                input.options.boost = checked_boost(raw, "match")?;
                input.options.analyzer = match obj.get("analyzer") {
                    None => None,
                    Some(Value::String(name)) if name == Analyzer::KeywordLowercase.as_str() => {
                        Some(Analyzer::KeywordLowercase)
                    }
                    Some(Value::String(name)) if !name.trim().is_empty() => {
                        Some(normalize_analyzer_name(name)?)
                    }
                    Some(_) => {
                        return Err(AppError::Invalid(
                            "match.analyzer must be a non-empty string".into(),
                        ))
                    }
                };
                Ok(input)
            }
            query => Ok(Self::simple(query)),
        }
    }
}

impl<'a> MatchInput<'a> {
    pub(super) fn simple(query: &'a Value) -> Self {
        Self {
            query,
            options: MatchOptions::default(),
            fuzziness: None,
            minimum_should_match: None,
        }
    }

    fn expanded(query: &'a Value, raw: &'a Value) -> Result<Self> {
        let operator = match raw.get("operator") {
            None => Operator::default(),
            Some(value) => value.as_str().and_then(Operator::parse).ok_or_else(|| {
                AppError::Invalid(format!(
                    "invalid match operator {value}, expected AND or OR"
                ))
            })?,
        };
        Ok(Self {
            query,
            options: MatchOptions {
                operator,
                analyzer: None,
                boost: None,
            },
            fuzziness: raw.get("fuzziness"),
            minimum_should_match: raw.get("minimum_should_match"),
        })
    }
}

const DEFAULT_MAX_EXPANSIONS: u32 = 50;

#[derive(Clone, Copy, Deserialize)]
pub(super) struct PhraseOptions<'a> {
    #[serde(rename = "query")]
    pub(super) text: &'a str,
    #[serde(default)]
    pub(super) slop: u32,
    #[serde(skip)]
    pub(super) boost: Option<Score>,
    #[serde(rename = "analyzer")]
    pub(super) analyzer_override: Option<&'a str>,
    pub(super) max_expansions: Option<u32>,
}

impl<'a> PhraseOptions<'a> {
    pub(super) fn parse(raw: &'a Value, clause: &str) -> Result<Self> {
        let mut options = match raw {
            Value::String(text) => Self {
                text,
                slop: 0,
                boost: None,
                analyzer_override: None,
                max_expansions: None,
            },
            Value::Object(_) => {
                Self::deserialize(raw).map_err(|e| AppError::Invalid(format!("{clause}: {e}")))?
            }
            _ => {
                return Err(AppError::Invalid(format!(
                    "{clause} must be a string or object"
                )))
            }
        };
        options.boost = checked_boost(raw, clause)?;
        options.max_expansions = (clause == "match_phrase_prefix")
            .then_some(options.max_expansions.unwrap_or(DEFAULT_MAX_EXPANSIONS));
        Ok(options)
    }
}

fn checked_tie_breaker(raw: &Value, clause: &str) -> Result<Score> {
    let Some(value) = raw.get("tie_breaker").filter(|v| !v.is_null()) else {
        return Ok(0.0);
    };
    let tie = value
        .as_f64()
        .ok_or_else(|| AppError::Invalid(format!("{clause} tie_breaker must be numeric")))?;
    if !(0.0..=1.0).contains(&tie) {
        return Err(AppError::Invalid(format!(
            "{clause} tie_breaker must be in [0.0, 1.0]"
        )));
    }
    Ok(tie as Score)
}

#[derive(Clone, Copy)]
pub(super) struct DisMaxOptions<'a> {
    pub(super) queries: &'a [Value],
    pub(super) tie_breaker: Score,
    pub(super) boost: Option<Score>,
}

impl<'a> TryFrom<&'a Value> for DisMaxOptions<'a> {
    type Error = AppError;

    fn try_from(raw: &'a Value) -> Result<Self> {
        let obj = raw
            .as_object()
            .ok_or_else(|| AppError::Invalid("dis_max must be an object".into()))?;
        let queries = obj
            .get("queries")
            .and_then(Value::as_array)
            .filter(|items| !items.is_empty())
            .ok_or_else(|| {
                AppError::Invalid("dis_max requires a non-empty 'queries' array".into())
            })?;
        for key in obj.keys() {
            match key.as_str() {
                "queries" | "_name" | "tie_breaker" | "boost" => {}
                other => return Err(unsupported("dis_max", other)),
            }
        }
        Ok(Self {
            queries,
            tie_breaker: checked_tie_breaker(raw, "dis_max")?,
            boost: checked_boost(raw, "dis_max")?,
        })
    }
}

#[derive(Clone, Copy)]
pub(super) enum MultiMatchType<'a> {
    BestFields(MatchInput<'a>),
    MostFields(MatchInput<'a>),
    // Phrase prefixes carry an expansion limit in their phrase options.
    Phrase(PhraseOptions<'a>),
}

#[derive(Clone, Copy)]
pub(super) enum MultiMatchFields<'a> {
    Es(&'a [Value]),
    Native(&'a [super::input::MatchField]),
}

#[derive(Clone, Copy)]
pub(super) struct MultiMatchOptions<'a> {
    pub(super) fields: MultiMatchFields<'a>,
    pub(super) mode: MultiMatchType<'a>,
    pub(super) boost: Option<Score>,
    pub(super) tie_breaker: Score,
}

impl<'a> TryFrom<&'a Value> for MultiMatchOptions<'a> {
    type Error = AppError;

    fn try_from(raw: &'a Value) -> Result<Self> {
        let obj = raw
            .as_object()
            .ok_or_else(|| AppError::Invalid("multi_match must be an object".into()))?;
        let Some(query @ Value::String(text)) = obj.get("query") else {
            return Err(AppError::Invalid("multi_match requires 'query'".into()));
        };
        let fields = obj
            .get("fields")
            .and_then(Value::as_array)
            .ok_or_else(|| AppError::Invalid("multi_match requires 'fields' array".into()))?;
        let kind = obj
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("best_fields");
        let mode = match kind {
            "best_fields" | "most_fields" => {
                let input = MatchInput::expanded(query, raw)?;
                if kind == "best_fields" {
                    MultiMatchType::BestFields(input)
                } else {
                    MultiMatchType::MostFields(input)
                }
            }
            "phrase" | "phrase_prefix" => {
                // Keep defaults for non-integer options, but never truncate a
                // supplied u64 into a different phrase query.
                let limit = |name: &str, default: u32| {
                    let Some(n) = obj.get(name).and_then(Value::as_u64) else {
                        return Ok(default);
                    };
                    u32::try_from(n).map_err(|_| {
                        AppError::Invalid(format!(
                            "multi_match.{name} must not exceed {}",
                            u32::MAX
                        ))
                    })
                };
                let phrase = PhraseOptions {
                    text,
                    slop: limit("slop", 0)?,
                    max_expansions: (kind == "phrase_prefix")
                        .then(|| limit("max_expansions", DEFAULT_MAX_EXPANSIONS))
                        .transpose()?,
                    analyzer_override: None,
                    boost: None,
                };
                MultiMatchType::Phrase(phrase)
            }
            other => {
                return Err(AppError::Invalid(format!(
                    "unsupported multi_match type '{other}'"
                )))
            }
        };
        // Each field has its own ^boost. Apply the overall boost once, after
        // combining the queries, regardless of the multi_match mode.
        let boost = checked_boost(raw, "multi_match")?;
        let tie_breaker = checked_tie_breaker(raw, "multi_match")?;
        Ok(Self {
            fields: MultiMatchFields::Es(fields),
            mode,
            boost,
            tie_breaker,
        })
    }
}

pub(super) fn parse_field_boost<'a>(
    selector: &'a str,
    clause: &str,
) -> Result<(&'a str, Option<Score>)> {
    let (name, boost) = match selector.split_once('^') {
        Some((name, suffix)) => {
            let boost = suffix
                .parse::<f64>()
                .ok()
                .and_then(score_boost)
                .ok_or_else(|| {
                    AppError::Invalid(format!(
                        "invalid {clause} field boost '{selector}', expected field^number"
                    ))
                })?;
            (name, Some(boost))
        }
        None => (selector, None),
    };
    if name.trim().is_empty() {
        return Err(AppError::Invalid(format!(
            "{clause} field name cannot be empty"
        )));
    }
    Ok((name, boost))
}

pub(super) struct QueryStringOptions<'a> {
    pub(super) query: &'a str,
    pub(super) default_field: Option<&'a str>,
    pub(super) fields: Option<Vec<&'a str>>,
    pub(super) minimum_should_match: Option<&'a Value>,
    pub(super) phrase_slop: u32,
    default_operator: Option<&'a Value>,
    pub(super) boost: Option<Score>,
}

impl<'a> QueryStringOptions<'a> {
    pub(super) fn parse(raw: &'a Value) -> Result<Self> {
        let obj = raw
            .as_object()
            .ok_or_else(|| AppError::Invalid("query_string must be an object".into()))?;
        // Only an explicit string may become an empty query. Negating a
        // silently defaulted value would otherwise select every document.
        let query = match obj.get("query") {
            Some(Value::String(text)) => text.as_str(),
            None => return Err(AppError::Invalid("query_string.query is required".into())),
            Some(_) => {
                return Err(AppError::Invalid(
                    "query_string.query must be a string".into(),
                ))
            }
        };
        for (name, value) in obj {
            match name.as_str() {
                "query"
                | "default_field"
                | "fields"
                | "default_operator"
                | "boost"
                | "minimum_should_match"
                | "phrase_slop"
                | "_name" => {}
                "allow_leading_wildcard"
                | "enable_position_increments"
                | "auto_generate_synonyms_phrase_query"
                | "fuzzy_transpositions"
                    if value == true => {}
                "analyze_wildcard" | "escape" if value == false => {}
                "fuzzy_prefix_length" if value == 0 => {}
                "type" if value == "best_fields" => {}
                "tie_breaker" if value.as_f64() == Some(0.0) => {}
                _ => return Err(unsupported("query_string", name)),
            }
        }
        let default_field = match obj.get("default_field") {
            None => None,
            Some(Value::String(s)) if !s.trim().is_empty() && !s.contains('^') => Some(s.as_str()),
            Some(_) => {
                return Err(AppError::Invalid(
                    "query_string.default_field requires a field name, use fields for boosts"
                        .into(),
                ))
            }
        };
        let fields = match obj.get("fields") {
            None => None,
            Some(Value::Array(values)) if !values.is_empty() => {
                let mut fields = Vec::with_capacity(values.len());
                for value in values {
                    fields.push(value.as_str().ok_or_else(|| {
                        AppError::Invalid("query_string.fields entries must be strings".into())
                    })?);
                }
                Some(fields)
            }
            Some(_) => {
                return Err(AppError::Invalid(
                    "query_string.fields must be a non-empty array of field names".into(),
                ))
            }
        };
        if fields.is_some() && default_field.is_some() {
            return Err(AppError::Invalid(
                "query_string accepts either fields or default_field, choose one".into(),
            ));
        }
        let phrase_slop = match obj.get("phrase_slop") {
            None => 0,
            Some(value) => value
                .as_u64()
                .and_then(|n| u32::try_from(n).ok())
                .filter(|n| i32::try_from(*n).is_ok())
                .ok_or_else(|| {
                    AppError::Invalid(
                        "query_string.phrase_slop must be a non-negative 32-bit integer".into(),
                    )
                })?,
        };
        Ok(Self {
            query,
            default_field,
            fields,
            default_operator: obj.get("default_operator"),
            minimum_should_match: obj.get("minimum_should_match"),
            phrase_slop,
            boost: checked_boost(raw, "query_string")?,
        })
    }

    pub(super) fn operator(&self) -> Result<Operator> {
        match self.default_operator {
            None => Ok(Operator::default()),
            Some(Value::String(name)) => Operator::parse(name).ok_or_else(|| {
                AppError::Invalid(format!("invalid query_string.default_operator '{name}'"))
            }),
            Some(_) => Err(AppError::Invalid(
                "query_string.default_operator must be AND or OR".into(),
            )),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum PatternKind {
    Prefix,
    Wildcard,
}

#[derive(Clone, Copy, Default)]
pub(super) struct PatternOptions {
    pub(super) case_insensitive: bool,
    pub(super) boost: Option<Score>,
}

#[derive(Clone, Copy)]
pub(super) struct PatternInput<'a> {
    pub(super) field: &'a str,
    pub(super) value: &'a str,
    pub(super) options: PatternOptions,
}

impl PatternKind {
    pub(super) fn parse(self, raw: &Value) -> Result<PatternInput<'_>> {
        let name = match self {
            Self::Prefix => "prefix",
            Self::Wildcard => "wildcard",
        };
        let (field, raw) = super::single_entry(raw, name)?;
        if field.trim().is_empty() {
            return Err(AppError::Invalid(format!(
                "{name} requires a nonblank field name, use query_string to search all fields"
            )));
        }
        let (value, options) = match raw {
            Value::String(text) => (text.as_str(), PatternOptions::default()),
            Value::Object(obj) => {
                let mut options = PatternOptions::default();
                let mut pattern = None;
                for (key, arg) in obj {
                    match key.as_str() {
                        "wildcard" if self == Self::Prefix => return Err(unsupported(name, key)),
                        "value" | "wildcard" => {
                            if pattern.is_some() {
                                return Err(AppError::Invalid(
                                    "wildcard accepts either 'value' or 'wildcard', specify only one".into(),
                                ));
                            }
                            pattern = Some((key, arg));
                        }
                        "case_insensitive" => {
                            options.case_insensitive = arg.as_bool().ok_or_else(|| {
                                AppError::Invalid(format!(
                                    "{name}.case_insensitive must be a boolean"
                                ))
                            })?;
                        }
                        "boost" => options.boost = Some(boost_value(arg, name)?),
                        "_name" => {}
                        _ => return Err(unsupported(name, key)),
                    }
                }
                let (key, arg) = pattern.ok_or_else(|| {
                    AppError::Invalid(match self {
                        Self::Prefix => "prefix requires a string 'value'".into(),
                        Self::Wildcard => "wildcard requires a string 'value' or 'wildcard'".into(),
                    })
                })?;
                let value = arg
                    .as_str()
                    .ok_or_else(|| AppError::Invalid(format!("{name}.{key} must be a string")))?;
                (value, options)
            }
            _ => {
                return Err(AppError::Invalid(
                    match self {
                        Self::Prefix => "prefix value must be string or object",
                        Self::Wildcard => "wildcard must be string or object",
                    }
                    .into(),
                ))
            }
        };
        Ok(PatternInput {
            field,
            value,
            options,
        })
    }
}

#[derive(Clone, Copy)]
pub(super) struct TermOptions<'a> {
    pub(super) field: &'a str,
    pub(super) value: &'a Value,
    pub(super) case_insensitive: bool,
    pub(super) boost: Option<Score>,
}

impl<'a> TryFrom<&'a Value> for TermOptions<'a> {
    type Error = AppError;

    fn try_from(raw: &'a Value) -> Result<Self> {
        let (field, raw) = super::single_entry(raw, "term")?;
        let value = match raw {
            Value::Object(obj) => {
                for name in obj.keys() {
                    if !matches!(
                        name.as_str(),
                        "value" | "case_insensitive" | "boost" | "_name"
                    ) {
                        return Err(unsupported("term", name));
                    }
                }
                obj.get("value")
                    .ok_or_else(|| AppError::Invalid("term object requires 'value'".into()))?
            }
            value => value,
        };
        let case_insensitive = match raw.get("case_insensitive") {
            None => false,
            Some(v) => v.as_bool().ok_or_else(|| {
                AppError::Invalid("term.case_insensitive must be a boolean".into())
            })?,
        };
        Ok(Self {
            field,
            value,
            case_insensitive,
            boost: checked_boost(raw, "term")?,
        })
    }
}

#[derive(Clone, Copy)]
pub(super) struct TermsOptions<'a> {
    pub(super) field: &'a str,
    pub(super) values: &'a [Value],
    pub(super) boost: Option<Score>,
}

impl<'a> TryFrom<&'a Value> for TermsOptions<'a> {
    type Error = AppError;

    fn try_from(raw: &'a Value) -> Result<Self> {
        let obj = raw
            .as_object()
            .ok_or_else(|| AppError::Invalid("terms query must be an object".into()))?;
        let mut fields = obj
            .iter()
            .filter(|(name, _)| !matches!(name.as_str(), "boost" | "_name"));
        let (field, values) = fields
            .next()
            .ok_or_else(|| AppError::Invalid("terms query requires a field".into()))?;
        if fields.next().is_some() {
            return Err(AppError::Invalid(
                "terms query accepts only one field".into(),
            ));
        }
        let values = values
            .as_array()
            .ok_or_else(|| AppError::Invalid("terms values must be an array".into()))?;
        Ok(Self {
            field,
            values,
            boost: checked_boost(raw, "terms")?,
        })
    }
}

pub(super) fn ids(raw: &Value) -> Result<&[Value]> {
    let obj = raw
        .as_object()
        .ok_or_else(|| AppError::Invalid("ids query must be an object".into()))?;
    match obj.get("values") {
        Some(Value::Array(values)) => Ok(values),
        _ => Err(AppError::Invalid(
            "ids query requires 'values' array".into(),
        )),
    }
}

pub(super) fn exists_field(raw: &Value) -> Result<&str> {
    raw.get("field")
        .and_then(Value::as_str)
        .ok_or_else(|| AppError::Invalid("exists query requires 'field'".into()))
}

/// Nested objects are indexed as dotted fields on the parent. The child query
/// inherits the surrounding clause context, regardless of path or score_mode.
pub(super) struct NestedOptions<'a> {
    pub(super) query: &'a Value,
}

impl<'a> TryFrom<&'a Value> for NestedOptions<'a> {
    type Error = AppError;

    fn try_from(raw: &'a Value) -> Result<Self> {
        let obj = raw
            .as_object()
            .ok_or_else(|| AppError::Invalid("nested query must be an object".into()))?;
        let query = obj
            .get("query")
            .ok_or_else(|| AppError::Invalid("nested query requires 'query'".into()))?;
        Ok(Self { query })
    }
}
