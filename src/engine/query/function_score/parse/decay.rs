//! Decode the dynamic field name first. Its mapping determines the units of
//! origin, scale and offset, so those inputs stay borrowed until validation.

use serde_json::Value;

use super::super::{DecayKind, DecayOrigin, MultiValueMode, ScoreFuncSpec};
use super::{nonnegative, parse_finite, parse_mode};
use crate::engine::schema::{parse_es_duration, CompiledSchema, DayBoundary, FieldKind};
use crate::error::{AppError, Result};

#[derive(Default)]
struct DecayInput<'a> {
    origin: Option<&'a Value>,
    scale: Option<&'a Value>,
    offset: Option<&'a Value>,
    decay: Option<&'a Value>,
}

impl<'a> DecayInput<'a> {
    fn parse(raw: &'a Value, path: &str) -> Result<Self> {
        let obj = raw
            .as_object()
            .ok_or_else(|| AppError::Invalid(format!("{path} must be an object")))?;
        let mut params = Self::default();
        for (key, value) in obj {
            let slot = match key.as_str() {
                "origin" => &mut params.origin,
                "scale" => &mut params.scale,
                "offset" => &mut params.offset,
                "decay" => &mut params.decay,
                _ => {
                    return Err(AppError::Invalid(format!(
                        "{path}: unsupported option '{key}'"
                    )))
                }
            };
            *slot = (!value.is_null()).then_some(value);
        }
        Ok(params)
    }

    fn decay(&self, path: &str) -> Result<f64> {
        let Some(value) = self.decay else {
            return Ok(0.5);
        };
        let decay = parse_finite(value, format_args!("{path}.decay"))?;
        if decay <= 0.0 || decay >= 1.0 {
            return Err(AppError::Invalid(format!("{path}.decay must be in (0, 1)")));
        }
        Ok(decay)
    }

    fn validate(
        &self,
        kind: FieldKind,
        now_ns: i64,
        path: &str,
        mode: Option<&str>,
    ) -> Result<DecayParams> {
        let decay = self.decay(path)?;
        let mv_mode = parse_mode(mode)?;
        let scale = self
            .scale
            .ok_or_else(|| AppError::Invalid(format!("{path}.scale is required")))?;
        if kind == FieldKind::Date {
            let origin = match self.origin {
                None => now_ns,
                Some(Value::String(s))
                    if s.trim().is_empty() || s.trim().eq_ignore_ascii_case("now") =>
                {
                    now_ns
                }
                Some(v) => {
                    crate::engine::date_math::query_date(v, DayBoundary::Start, now_ns / 1_000_000)
                        .ok_or_else(|| AppError::Invalid(format!("{path}.origin: invalid date")))?
                        .into_timestamp_nanos()
                }
            };
            let scale = parse_decay_duration_ns(scale, DecayDuration::Scale)
                .map_err(|e| AppError::Invalid(format!("{path}.scale: {e}")))?;
            let offset = self
                .offset
                .map(|v| parse_decay_duration_ns(v, DecayDuration::Offset))
                .transpose()
                .map_err(|e| AppError::Invalid(format!("{path}.offset: {e}")))?
                .unwrap_or_default();
            return Ok(DecayParams {
                decay,
                mv_mode,
                origin: DecayOrigin::DateNanos(origin),
                scale,
                offset,
            });
        }

        let origin = self.origin.ok_or_else(|| {
            AppError::Invalid(format!("{path}.origin is required for numeric decay"))
        })?;
        let origin = parse_finite(origin, format_args!("{path}.origin"))?;
        let scale = parse_finite(scale, format_args!("{path}.scale"))?;
        if scale <= 0.0 {
            return Err(AppError::Invalid(format!("{path}.scale must be positive")));
        }
        let offset = nonnegative(self.offset, format_args!("{path}.offset"))?.unwrap_or_default();
        let origin = if kind == FieldKind::I64 {
            DecayOrigin::I64(origin)
        } else {
            DecayOrigin::F64(origin)
        };
        Ok(DecayParams {
            decay,
            mv_mode,
            origin,
            scale,
            offset,
        })
    }
}

struct DecayParams {
    decay: f64,
    mv_mode: MultiValueMode,
    origin: DecayOrigin,
    scale: f64,
    offset: f64,
}

pub(super) fn compile_decay(
    scope: &str,
    decay_kind: DecayKind,
    raw: &Value,
    schema: &CompiledSchema,
    now_ns: i64,
) -> Result<ScoreFuncSpec> {
    let name = match decay_kind {
        DecayKind::Exp => "exp",
        DecayKind::Gauss => "gauss",
        DecayKind::Linear => "linear",
    };
    let scope = format_args!("{scope}.{name}");
    let obj = raw
        .as_object()
        .ok_or_else(|| AppError::Invalid(format!("{scope} must be an object")))?;
    let mut mode = None;
    let mut entry = None;
    for (key, value) in obj {
        if key == "multi_value_mode" {
            mode = Some(value.as_str().ok_or_else(|| {
                AppError::Invalid(format!("{scope}.multi_value_mode must be a string"))
            })?);
        } else if entry.replace((key, value)).is_some() {
            return Err(AppError::Invalid(format!(
                "{scope} must contain exactly one field"
            )));
        }
    }
    let (field, raw) =
        entry.ok_or_else(|| AppError::Invalid(format!("{scope} must contain a field")))?;
    let path = format!("{scope}.{field}");
    let params = DecayInput::parse(raw, &path)?;
    let spec = schema
        .field_spec(field)
        .ok_or_else(|| AppError::QueryShard(format!("{scope}: field '{field}' is not mapped")))?;
    if !matches!(spec.kind, FieldKind::I64 | FieldKind::F64 | FieldKind::Date) {
        return Err(AppError::QueryShard(format!(
            "{scope}: field '{field}' must be mapped as numeric or date"
        )));
    }
    if !spec.fast {
        return Err(AppError::QueryShard(format!(
            "{scope}: field '{field}' has doc_values disabled"
        )));
    }

    let DecayParams {
        decay,
        mv_mode,
        origin,
        scale,
        offset,
    } = params.validate(spec.kind, now_ns, &path, mode)?;
    let decay_const = match decay_kind {
        DecayKind::Exp => decay.ln() / scale,
        DecayKind::Gauss => decay.ln() / (scale * scale),
        DecayKind::Linear => scale / (1.0 - decay),
    };
    Ok(ScoreFuncSpec::Decay {
        decay_kind,
        field: field.clone(),
        origin,
        offset,
        decay_const,
        mv_mode,
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DecayDuration {
    Scale,
    Offset,
}

fn parse_decay_duration_ns(v: &Value, parameter: DecayDuration) -> Result<f64> {
    match v {
        Value::String(s) => {
            let trimmed = s.trim();
            if parameter == DecayDuration::Offset && trimmed == "0" {
                return Ok(0.0);
            }
            let d = parse_es_duration(trimmed)?;
            let ns = d.as_nanos() as f64;
            if parameter == DecayDuration::Scale && ns <= 0.0 {
                return Err(AppError::Invalid("duration must be positive".into()));
            }
            Ok(ns)
        }
        Value::Number(n) => {
            let ms = n
                .as_f64()
                .ok_or_else(|| AppError::Invalid("invalid number".into()))?;
            if !ms.is_finite() || ms < 0.0 || (parameter == DecayDuration::Scale && ms <= 0.0) {
                return Err(AppError::Invalid(
                    "duration ms must be positive finite number".into(),
                ));
            }
            Ok(ms * 1_000_000.0)
        }
        _ => Err(AppError::Invalid(
            "duration must be string or number".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn date_decay_defaults_to_the_query_time_and_converts_millis_to_nanos() -> Result<()> {
        let now_ns = 1_735_689_600_000_000_001;
        for raw in [
            json!({"scale":1000}),
            json!({"scale":"1s","origin":null,"offset":null}),
            json!({"scale":1000,"origin":"  "}),
            json!({"scale":"1s","origin":" NOW ","decay":null}),
        ] {
            let params = DecayInput::parse(&raw, "filed")?.validate(
                FieldKind::Date,
                now_ns,
                "filed",
                None,
            )?;
            assert!(matches!(params.origin, DecayOrigin::DateNanos(ns) if ns == now_ns));
            assert_eq!(params.scale, 1_000_000_000.0);
            assert_eq!(params.offset, 0.0);
            assert_eq!(params.decay, 0.5);
            assert_eq!(params.mv_mode, MultiValueMode::Min);
        }
        Ok(())
    }

    #[test]
    fn decay_accepts_zero_offset_but_requires_positive_scale() -> Result<()> {
        for zero in [Value::from(0), Value::from("0")] {
            assert_eq!(parse_decay_duration_ns(&zero, DecayDuration::Offset)?, 0.0);
            assert!(parse_decay_duration_ns(&zero, DecayDuration::Scale).is_err());
        }
        Ok(())
    }
}
