//! Parse score options without copying nested queries. Both the shorthand
//! and array forms feed the same function validation and compilation path.

use std::fmt;
use std::str::FromStr;
use std::sync::Arc;

use chrono::Utc;
use serde::Deserialize;
use serde_json::Value;
use tantivy::query::{AllQuery, Query};

use super::{
    BoostMode, CompiledScoreFunc, DecayKind, FunctionScoreQuery, FvfModifier, ScoreFuncSpec,
    ScoreMode,
};
use crate::engine::query::{compile_clause, ClauseMode, CompileContext, HighlightSpec};
use crate::engine::schema::{CompiledSchema, FieldKind};
use crate::error::{AppError, Result};

mod decay;

const ROOT: &str = "function_score";

#[derive(Default)]
struct FunctionScoreInput<'a> {
    query: Option<&'a Value>,
    score_mode: Option<&'a str>,
    boost_mode: Option<&'a str>,
    boost: Option<&'a Value>,
    max_boost: Option<&'a Value>,
    min_score: Option<&'a Value>,
    functions: Option<&'a Value>,
    shorthand: Option<FunctionInput<'a>>,
}

impl<'a> TryFrom<&'a Value> for FunctionScoreInput<'a> {
    type Error = AppError;

    fn try_from(raw: &'a Value) -> Result<Self> {
        let obj = raw
            .as_object()
            .ok_or_else(|| AppError::Invalid("function_score must be an object".into()))?;
        let mut options = Self::default();
        for (key, value) in obj {
            let present = (!value.is_null()).then_some(value);
            match key.as_str() {
                "query" => options.query = present,
                "_name" => {}
                "score_mode" => options.score_mode = value.as_str(),
                "boost_mode" => options.boost_mode = value.as_str(),
                "boost" => options.boost = present,
                "max_boost" => options.max_boost = present,
                "min_score" => options.min_score = present,
                // Even an explicit null selects a form and can cause a conflict.
                "functions" => options.functions = Some(value),
                _ => options
                    .shorthand
                    .get_or_insert_default()
                    .set(ROOT, key, present)?,
            }
        }
        Ok(options)
    }
}

enum Functions<'a> {
    Array(&'a [Value]),
    Shorthand(FunctionInput<'a>),
}

impl<'a> FunctionScoreInput<'a> {
    fn validate(self) -> Result<FunctionScoreOptions<'a>> {
        let score_mode = parse_mode(self.score_mode)?;
        let boost_mode = parse_mode(self.boost_mode)?;
        let boost = nonnegative(self.boost, "function_score.boost")?.unwrap_or(1.0);
        let max_boost = nonnegative(self.max_boost, "function_score.max_boost")?;
        let min_score = nonnegative(self.min_score, "function_score.min_score")?;
        let functions = match (self.functions, self.shorthand) {
            (Some(_), Some(_)) => return Err(AppError::Invalid(
                "function_score cannot specify both functions and top-level score function options"
                    .into(),
            )),
            (Some(raw), None) => Functions::Array(raw.as_array().ok_or_else(|| {
                AppError::Invalid("function_score.functions must be an array".into())
            })?),
            (None, Some(func)) => Functions::Shorthand(func),
            (None, None) => Functions::Array(&[]),
        };
        Ok(FunctionScoreOptions {
            score_mode,
            boost_mode,
            boost,
            max_boost,
            min_score,
            functions,
        })
    }
}

struct FunctionScoreOptions<'a> {
    score_mode: ScoreMode,
    boost_mode: BoostMode,
    boost: f64,
    max_boost: Option<f64>,
    min_score: Option<f64>,
    functions: Functions<'a>,
}

#[derive(Default)]
struct FunctionInput<'a> {
    filter: Option<&'a Value>,
    weight: Option<&'a Value>,
    function: FunctionChoice<'a>,
}

impl<'a> FunctionInput<'a> {
    fn array_entry(scope: &str, raw: &'a Value) -> Result<Self> {
        let obj = raw
            .as_object()
            .ok_or_else(|| AppError::Invalid(format!("{scope} must be an object")))?;
        let mut input = Self::default();
        for (key, value) in obj {
            let present = (!value.is_null()).then_some(value);
            if key == "filter" {
                input.filter = present;
            } else {
                input.set(scope, key, present)?;
            }
        }
        Ok(input)
    }

    fn set(&mut self, scope: &str, key: &str, value: Option<&'a Value>) -> Result<()> {
        let kind = match key {
            "weight" => {
                self.weight = value;
                return Ok(());
            }
            "field_value_factor" => value.map(FunctionChoice::FieldValueFactor),
            "exp" => value.map(|v| FunctionChoice::Decay(DecayKind::Exp, v)),
            "gauss" => value.map(|v| FunctionChoice::Decay(DecayKind::Gauss, v)),
            "linear" => value.map(|v| FunctionChoice::Decay(DecayKind::Linear, v)),
            _ => {
                return Err(AppError::Invalid(format!(
                    "{scope}: unsupported option '{key}'"
                )))
            }
        };
        if let Some(kind) = kind {
            self.function = match self.function {
                FunctionChoice::Missing => kind,
                _ => FunctionChoice::Multiple,
            };
        }
        Ok(())
    }

    fn compile(
        self,
        scope: &str,
        ctx: CompileContext<'_>,
        now_ns: i64,
    ) -> Result<CompiledScoreFunc> {
        let filter = match self.filter {
            Some(raw) => Some(compile_clause(
                raw,
                ClauseMode::Filter.standalone(),
                &mut HighlightSpec::default(),
                ctx,
            )?),
            None => None,
        };
        let weight = nonnegative(self.weight, format_args!("{scope}.weight"))?;
        let spec = match self.function {
            FunctionChoice::Missing if weight.is_some() => ScoreFuncSpec::WeightOnly,
            FunctionChoice::Missing => {
                return Err(AppError::Invalid(format!(
                    "{scope} must specify weight or one of field_value_factor, exp, gauss, linear"
                )))
            }
            FunctionChoice::Multiple => {
                return Err(AppError::Invalid(format!(
                    "{scope} must specify at most one of field_value_factor, exp, gauss, or linear"
                )))
            }
            FunctionChoice::FieldValueFactor(raw) => {
                compile_fvf(&format!("{scope}.field_value_factor"), raw, ctx.schema)?
            }
            FunctionChoice::Decay(kind, raw) => {
                decay::compile_decay(scope, kind, raw, ctx.schema, now_ns)?
            }
        };
        Ok(CompiledScoreFunc {
            filter,
            weight: weight.unwrap_or(1.0),
            spec,
        })
    }
}

// Delay a conflict until the filter and weight have been checked. The API
// reports errors in that order, regardless of the order of the JSON keys.
#[derive(Default)]
enum FunctionChoice<'a> {
    #[default]
    Missing,
    FieldValueFactor(&'a Value),
    Decay(DecayKind, &'a Value),
    Multiple,
}

impl Functions<'_> {
    fn compile(self, ctx: CompileContext<'_>) -> Result<Vec<CompiledScoreFunc>> {
        // All date functions in one query share the same origin for "now".
        let now_ns = Utc::now().timestamp_nanos_opt().unwrap_or(0);
        match self {
            Self::Shorthand(input) => Ok(vec![input.compile(ROOT, ctx, now_ns)?]),
            Self::Array(items) => items
                .iter()
                .enumerate()
                .map(|(index, raw)| {
                    let scope = format!("{ROOT}.functions[{index}]");
                    FunctionInput::array_entry(&scope, raw)?.compile(&scope, ctx, now_ns)
                })
                .collect(),
        }
    }
}

pub(in crate::engine::query) fn compile_function_score(
    val: &Value,
    mode: ClauseMode,
    hl: &mut HighlightSpec,
    ctx: CompileContext<'_>,
) -> Result<Box<dyn Query>> {
    // Unknown options take precedence over inner query errors, then scalar validation.
    let input = FunctionScoreInput::try_from(val)?;
    let inner: Box<dyn Query> = match input.query {
        // A threshold inside bool.filter or must_not needs term frequencies
        // without contributing any terms to the outer highlight request.
        Some(q) if mode == ClauseMode::Filter && input.min_score.is_some() => compile_clause(
            q,
            ClauseMode::Scoring.standalone(),
            &mut HighlightSpec::default(),
            ctx,
        )?,
        Some(q) => compile_clause(q, mode.standalone(), hl, ctx)?,
        None => Box::new(AllQuery),
    };
    let options = input.validate()?;
    Ok(Box::new(FunctionScoreQuery {
        inner,
        funcs: options.functions.compile(ctx)?,
        score_mode: options.score_mode,
        boost_mode: options.boost_mode,
        max_boost: options.max_boost,
        min_score: options.min_score,
        boost: options.boost,
        runtime_error: Arc::clone(ctx.runtime_error),
        fast_field_cache: ctx.fast_field_cache.cloned(),
    }))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FieldValueFactor<'a> {
    field: &'a str,
    factor: Option<f64>,
    modifier: Option<FvfModifier>,
    missing: Option<f64>,
}

fn compile_fvf(scope: &str, raw: &Value, schema: &CompiledSchema) -> Result<ScoreFuncSpec> {
    if !raw.is_object() {
        return Err(AppError::Invalid(format!("{scope} must be an object")));
    }
    let FieldValueFactor {
        field,
        factor,
        modifier,
        missing,
    } = FieldValueFactor::deserialize(raw)
        .map_err(|e| AppError::Invalid(format!("{scope}: {e}")))?;
    if field.is_empty() {
        return Err(AppError::Invalid(format!("{scope}.field is required")));
    }

    let spec = schema
        .field_spec(field)
        .ok_or_else(|| AppError::QueryShard(format!("{scope}: field '{field}' is not mapped")))?;
    if !matches!(spec.kind, FieldKind::I64 | FieldKind::F64) {
        return Err(AppError::QueryShard(format!(
            "{scope}: field '{field}' must be mapped as numeric"
        )));
    }
    if !spec.fast {
        return Err(AppError::QueryShard(format!(
            "{scope}: field '{field}' has doc_values disabled"
        )));
    }

    Ok(ScoreFuncSpec::FieldValueFactor {
        field: field.to_string(),
        kind: spec.kind,
        factor: factor.unwrap_or(1.0),
        modifier: modifier.unwrap_or_default(),
        missing,
    })
}

fn parse_finite(v: &Value, name: impl fmt::Display) -> Result<f64> {
    v.as_f64()
        .filter(|n| n.is_finite())
        .ok_or_else(|| AppError::Invalid(format!("{name} must be a finite number")))
}

fn nonnegative(value: Option<&Value>, name: impl fmt::Display) -> Result<Option<f64>> {
    let Some(v) = value else { return Ok(None) };
    let f = parse_finite(v, &name)?;
    if f < 0.0 {
        return Err(AppError::Invalid(format!(
            "{name} must be a finite nonnegative number"
        )));
    }
    Ok(Some(f))
}

fn parse_mode<T: FromStr<Err = AppError> + Default>(raw: Option<&str>) -> Result<T> {
    match raw {
        None | Some("") => Ok(T::default()),
        Some(value) => value.parse(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::query::function_score::MultiValueMode;

    #[test]
    fn modes_keep_their_defaults_and_distinct_names() -> Result<()> {
        for raw in [None, Some("")] {
            assert_eq!(parse_mode::<ScoreMode>(raw)?, ScoreMode::Multiply);
            assert_eq!(parse_mode::<BoostMode>(raw)?, BoostMode::Multiply);
            assert_eq!(parse_mode::<MultiValueMode>(raw)?, MultiValueMode::Min);
        }
        assert_eq!("first".parse::<ScoreMode>()?, ScoreMode::First);
        assert_eq!("replace".parse::<BoostMode>()?, BoostMode::Replace);
        assert_eq!("sum".parse::<MultiValueMode>()?, MultiValueMode::Sum);
        assert!("replace".parse::<ScoreMode>().is_err());
        assert!("first".parse::<BoostMode>().is_err());
        assert!("MIN".parse::<MultiValueMode>().is_err());
        Ok(())
    }
}
