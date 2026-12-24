use serde_json::{Map, Value};
use tantivy::Score;

use crate::engine::query::options::boost;
use crate::error::{AppError, Result};

pub(in crate::engine::query) struct IntervalOptions<'a> {
    pub(super) field: &'a str,
    pub(super) boost: Score,
    pub(super) rule: &'a Map<String, Value>,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Proximity {
    pub ordered: bool,
    pub max_gaps: Option<u32>,
}

impl Proximity {
    pub(super) fn parse(raw: &Map<String, Value>) -> Result<Self> {
        let ordered = raw.get("ordered").and_then(Value::as_bool).unwrap_or(false);
        let max_gaps = match raw
            .get("max_gaps")
            .map(|v| {
                v.as_i64().ok_or_else(|| {
                    AppError::Invalid("intervals max_gaps must be an integer".into())
                })
            })
            .transpose()?
        {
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
