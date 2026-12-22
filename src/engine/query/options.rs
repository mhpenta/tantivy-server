//! Borrow query inputs from the parsed JSON. Validation that depends on the
//! mapped field or the analyzed token count stays in the query compiler.

use serde::{Deserialize, Deserializer};
use serde_json::Value;
use tantivy::Score;

use crate::engine::request::or_default;
use crate::error::{AppError, Result};

fn optional_boost<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Option<Score>, D::Error> {
    let number: Option<f64> = or_default(d)?;
    Ok(number.map(|n| n as Score))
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

    pub(super) fn for_match(name: Option<&str>) -> Self {
        name.and_then(Self::parse).unwrap_or_default()
    }

    fn deserialize_match<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        Ok(Self::for_match(or_default(d)?))
    }
}

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(default)]
pub(super) struct MatchOptions<'a> {
    #[serde(deserialize_with = "Operator::deserialize_match")]
    pub(super) operator: Operator,
    #[serde(borrow, deserialize_with = "or_default")]
    pub(super) analyzer: Option<&'a str>,
    #[serde(deserialize_with = "optional_boost")]
    pub(super) boost: Option<Score>,
}

#[derive(Clone, Copy)]
pub(super) struct MatchInput<'a> {
    pub(super) query: &'a Value,
    pub(super) options: MatchOptions<'a>,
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
                Self::expanded(query, raw)
            }
            query => Ok(Self {
                query,
                options: MatchOptions::default(),
                fuzziness: None,
                minimum_should_match: None,
            }),
        }
    }
}

impl<'a> MatchInput<'a> {
    fn expanded(query: &'a Value, raw: &'a Value) -> Result<Self> {
        Ok(Self {
            query,
            options: MatchOptions::deserialize(raw)?,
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
        options.max_expansions = (clause == "match_phrase_prefix")
            .then_some(options.max_expansions.unwrap_or(DEFAULT_MAX_EXPANSIONS));
        Ok(options)
    }
}

#[derive(Clone, Copy)]
pub(super) enum MultiMatchType<'a> {
    BestFields(MatchInput<'a>),
    MostFields(MatchInput<'a>),
    // Phrase prefixes carry an expansion limit in their phrase options.
    Phrase(PhraseOptions<'a>),
}

pub(super) struct MultiMatchOptions<'a> {
    pub(super) fields: &'a [Value],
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
        let (mode, boost) = match kind {
            "best_fields" | "most_fields" => {
                let mut input = MatchInput::expanded(query, raw)?;
                // Each field uses its mapped analyzer and its own ^boost.
                // Apply the overall boost once after combining the queries.
                input.options.analyzer = None;
                let boost = input.options.boost.take();
                let mode = if kind == "best_fields" {
                    MultiMatchType::BestFields(input)
                } else {
                    MultiMatchType::MostFields(input)
                };
                (mode, boost)
            }
            "phrase" | "phrase_prefix" => {
                // Multi-match ignores malformed optional numbers. Standalone
                // phrase queries validate those fields strictly.
                let phrase = PhraseOptions {
                    text,
                    slop: obj.get("slop").and_then(Value::as_u64).unwrap_or(0) as u32,
                    max_expansions: (kind == "phrase_prefix").then(|| {
                        obj.get("max_expansions")
                            .and_then(Value::as_u64)
                            .map_or(DEFAULT_MAX_EXPANSIONS, |n| n as u32)
                    }),
                    analyzer_override: None,
                    boost: None,
                };
                (MultiMatchType::Phrase(phrase), boost(raw))
            }
            other => {
                return Err(AppError::Invalid(format!(
                    "unsupported multi_match type '{other}'"
                )))
            }
        };
        let tie_breaker = match obj.get("tie_breaker") {
            None | Some(Value::Null) => 0.0,
            Some(value) => {
                let tie = value.as_f64().ok_or_else(|| {
                    AppError::Invalid("multi_match tie_breaker must be numeric".into())
                })?;
                if !(0.0..=1.0).contains(&tie) {
                    return Err(AppError::Invalid(
                        "multi_match tie_breaker must be in [0.0, 1.0]".into(),
                    ));
                }
                tie as Score
            }
        };
        Ok(Self {
            fields,
            mode,
            boost,
            tie_breaker,
        })
    }
}

pub(super) fn parse_field_boost(field: &str) -> (&str, Option<Score>) {
    if let Some((name, suffix)) = field.rsplit_once('^') {
        if let Ok(boost) = suffix.parse::<f64>() {
            return (name, boost.is_finite().then_some(boost as Score));
        }
    }
    (field, None)
}

pub(super) fn boost(raw: &Value) -> Option<Score> {
    raw.get("boost").and_then(Value::as_f64).map(|b| b as Score)
}

#[derive(Default, Deserialize)]
#[serde(default)]
pub(super) struct QueryStringOptions<'a> {
    #[serde(borrow, deserialize_with = "or_default")]
    pub(super) query: Option<&'a str>,
    #[serde(borrow, deserialize_with = "or_default")]
    pub(super) default_field: Option<&'a str>,
    #[serde(borrow, deserialize_with = "or_default")]
    default_operator: Option<&'a str>,
    #[serde(deserialize_with = "optional_boost")]
    pub(super) boost: Option<Score>,
}

impl<'a> QueryStringOptions<'a> {
    pub(super) fn parse(raw: &'a Value) -> Result<Self> {
        if !raw.is_object() {
            return Err(AppError::Invalid("query_string must be an object".into()));
        }
        Ok(Self::deserialize(raw)?)
    }

    // Empty queries and match-all shortcuts bypass operator validation.
    pub(super) fn operator(&self) -> Result<Operator> {
        match self.default_operator {
            None => Ok(Operator::default()),
            Some(name) => Operator::parse(name).ok_or_else(|| {
                AppError::Invalid(format!("invalid query_string.default_operator '{name}'"))
            }),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum PatternKind {
    Prefix,
    Wildcard,
}

#[derive(Default, Deserialize)]
#[serde(default)]
pub(super) struct PatternOptions {
    #[serde(deserialize_with = "or_default")]
    pub(super) case_insensitive: bool,
    #[serde(deserialize_with = "optional_boost")]
    pub(super) boost: Option<Score>,
}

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
        let (value, options) = match raw {
            Value::String(text) => (text.as_str(), PatternOptions::default()),
            Value::Object(obj) => {
                // An explicit "value", even null, takes precedence over the alias.
                let value = match self {
                    Self::Prefix => obj.get("value").and_then(Value::as_str).ok_or_else(|| {
                        AppError::Invalid("prefix object requires 'value'".into())
                    })?,
                    Self::Wildcard => obj
                        .get("value")
                        .or_else(|| obj.get("wildcard"))
                        .and_then(Value::as_str)
                        .ok_or_else(|| AppError::Invalid("wildcard requires 'value'".into()))?,
                };
                (value, PatternOptions::deserialize(raw)?)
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

pub(super) struct TermOptions<'a> {
    pub(super) field: &'a str,
    pub(super) value: &'a Value,
    pub(super) boost: Option<Score>,
}

impl<'a> TryFrom<&'a Value> for TermOptions<'a> {
    type Error = AppError;

    fn try_from(raw: &'a Value) -> Result<Self> {
        let (field, raw) = super::single_entry(raw, "term")?;
        let value = match raw {
            Value::Object(obj) => obj
                .get("value")
                .ok_or_else(|| AppError::Invalid("term object requires 'value'".into()))?,
            value => value,
        };
        Ok(Self {
            field,
            value,
            boost: boost(raw),
        })
    }
}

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
        let mut fields = obj.iter().filter(|(name, _)| *name != "boost");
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
            boost: boost(raw),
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
