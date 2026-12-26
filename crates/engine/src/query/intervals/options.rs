use serde_json::{Map, Value};
use tantivy::Score;

use crate::error::{AppError, Result};
use crate::query::options::{checked_boost, score_boost};

pub(in crate::query) struct IntervalOptions<'a> {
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
                top_boost = score_boost(number).ok_or_else(|| {
                    AppError::Invalid("intervals boost must be finite nonnegative".into())
                })?;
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
        let boost = top_boost * checked_boost(raw_rule, "intervals")?.unwrap_or(1.0);
        if !boost.is_finite() {
            return Err(AppError::Invalid(
                "combined intervals boost is too large".into(),
            ));
        }
        Ok(Self { field, boost, rule })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Proximity {
    pub(super) ordered: bool,
    pub(super) max_gaps: Option<u32>,
}

impl Proximity {
    pub(super) fn is_phrase(self) -> bool {
        self.ordered && self.max_gaps == Some(0)
    }

    pub(super) fn parse(raw: &Map<String, Value>) -> Result<Self> {
        let ordered = raw.get("ordered").and_then(Value::as_bool).unwrap_or(false);
        let max_gaps = match raw.get("max_gaps") {
            None => None,
            Some(value) => {
                let n = value.as_i64().ok_or_else(|| {
                    AppError::Invalid("intervals max_gaps must be an integer".into())
                })?;
                if n > 50 {
                    return Err(AppError::Invalid(
                        "intervals max_gaps must not exceed 50".into(),
                    ));
                }
                // A negative gap limit means unbounded.
                u32::try_from(n).ok()
            }
        };
        Ok(Self { ordered, max_gaps })
    }
}
