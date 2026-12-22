//! Validate the field and top-level boost first. Rule validation only applies
//! to mapped fields, and all_of leaves are decoded as the analyzer reaches them.

use serde::Deserialize;
use serde_json::{Map, Value};
use tantivy::Score;

use crate::engine::query::options::boost;
use crate::engine::request::or_default;
use crate::error::{AppError, Result};

pub(in crate::engine::query) struct IntervalOptions<'a> {
    pub(super) field: &'a str,
    pub(super) boost: Score,
    rule: &'a Map<String, Value>,
}

impl<'a> TryFrom<&'a Value> for IntervalOptions<'a> {
    type Error = AppError;

    fn try_from(raw: &'a Value) -> Result<Self> {
        let obj = raw
            .as_object()
            .ok_or_else(|| AppError::Invalid("intervals query must be an object".into()))?;
        let mut top_boost = 1.0;
        let mut field = None;
        for (name, value) in obj {
            if name == "boost" {
                let number = value
                    .as_f64()
                    .ok_or_else(|| AppError::Invalid("intervals boost must be numeric".into()))?;
                if !number.is_finite() || number < 0.0 {
                    return Err(AppError::Invalid(
                        "intervals boost must be finite nonnegative".into(),
                    ));
                }
                top_boost = number as Score;
            } else if field.replace((name.as_str(), value)).is_some() {
                return Err(AppError::Invalid(
                    "intervals query must specify exactly one field".into(),
                ));
            }
        }
        let (field, raw_rule) =
            field.ok_or_else(|| AppError::Invalid("intervals query requires a field".into()))?;
        let rule = raw_rule
            .as_object()
            .ok_or_else(|| AppError::Invalid("intervals rule must be an object".into()))?;
        Ok(Self {
            field,
            boost: top_boost * boost(raw_rule).unwrap_or(1.0),
            rule,
        })
    }
}

pub(super) struct Proximity {
    pub ordered: bool,
    pub max_gaps: Option<u32>,
}

impl Proximity {
    fn parse(raw: &Map<String, Value>) -> Result<Self> {
        let ordered = raw.get("ordered").and_then(Value::as_bool).unwrap_or(false);
        let max_gaps = match raw.get("max_gaps").and_then(Value::as_i64) {
            None | Some(..=-1) => None,
            Some(n @ 0..=50) => Some(n as u32),
            Some(_) => {
                return Err(AppError::Invalid(
                    "intervals max_gaps must not exceed 50".into(),
                ))
            }
        };
        Ok(Self { ordered, max_gaps })
    }
}

pub(super) enum Rule<'a> {
    Match {
        query: &'a str,
        proximity: Proximity,
    },
    Prefix(&'a str),
    AllOf {
        items: &'a [Value],
        proximity: Proximity,
    },
}

impl<'a> IntervalOptions<'a> {
    pub(super) fn rule(&self) -> Result<Rule<'a>> {
        // Object-valued rules take precedence in this order, independent of key order.
        if let Some(raw) = self.rule.get("match").and_then(Value::as_object) {
            let query = raw
                .get("query")
                .and_then(Value::as_str)
                .ok_or_else(|| AppError::Invalid("intervals.match requires 'query'".into()))?;
            return Ok(Rule::Match {
                query,
                proximity: Proximity::parse(raw)?,
            });
        }
        if let Some(raw) = self.rule.get("prefix").and_then(Value::as_object) {
            let prefix = raw
                .get("prefix")
                .and_then(Value::as_str)
                .ok_or_else(|| AppError::Invalid("intervals.prefix requires 'prefix'".into()))?;
            return Ok(Rule::Prefix(prefix));
        }
        if let Some(raw) = self.rule.get("all_of").and_then(Value::as_object) {
            let proximity = Proximity::parse(raw)?;
            let items = raw
                .get("intervals")
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    AppError::Invalid("intervals.all_of requires 'intervals' array".into())
                })?;
            return Ok(Rule::AllOf { items, proximity });
        }
        Err(AppError::Invalid(
            "intervals rule requires match, prefix, or all_of".into(),
        ))
    }
}

#[derive(Deserialize)]
struct PrefixInput<'a> {
    prefix: &'a str,
    #[serde(default, deserialize_with = "or_default")]
    max_expansions: Option<u64>,
}

pub(super) enum Leaf<'a> {
    Match(&'a str),
    Prefix {
        prefix: &'a str,
        max_expansions: usize,
    },
}

impl<'a> TryFrom<&'a Value> for Leaf<'a> {
    type Error = AppError;

    fn try_from(raw: &'a Value) -> Result<Self> {
        let obj = raw
            .as_object()
            .ok_or_else(|| AppError::Invalid("interval leaf must be an object".into()))?;
        if let Some(raw) = obj.get("match").and_then(Value::as_object) {
            if raw.keys().any(|key| key != "query") {
                return Err(AppError::Invalid(
                    "all_of match leaves accept only query text".into(),
                ));
            }
            let query = raw
                .get("query")
                .and_then(Value::as_str)
                .ok_or_else(|| AppError::Invalid("intervals leaf match requires 'query'".into()))?;
            return Ok(Self::Match(query));
        }
        if let Some(raw) = obj.get("prefix").and_then(Value::as_object) {
            let input = PrefixInput::deserialize(raw)
                .map_err(|_| AppError::Invalid("intervals leaf prefix requires 'prefix'".into()))?;
            return Ok(Self::Prefix {
                prefix: input.prefix,
                max_expansions: input.max_expansions.unwrap_or(128) as usize,
            });
        }
        Err(AppError::Invalid(
            "unsupported leaf inside intervals.all_of (expected match or prefix)".into(),
        ))
    }
}
