mod parse;
pub(super) use parse::compile_function_score;

use std::fmt;
use std::str::FromStr;
use std::sync::{Arc, OnceLock};

use serde::Deserialize;
use tantivy::columnar::{Cardinality, Column};
use tantivy::query::{EmptyScorer, EnableScoring, Explanation, Query, Scorer, Weight};
use tantivy::{DateTime, DocId, DocSet, Score, SegmentReader, TERMINATED};

use super::RuntimeQueryError;
use crate::engine::fast_field_cache::FastFieldCache;
use crate::engine::schema::FieldKind;
use crate::error::{AppError, Result};

// A filter can discard the score it exposes, but min_score still needs real
// scores to decide which documents match. A schema alone cannot supply BM25.
fn threshold_scoring(scoring: EnableScoring<'_>) -> tantivy::Result<EnableScoring<'_>> {
    match scoring {
        EnableScoring::Enabled { .. } => Ok(scoring),
        EnableScoring::Disabled {
            searcher_opt: Some(searcher),
            ..
        } => Ok(EnableScoring::enabled_from_searcher(searcher)),
        EnableScoring::Disabled {
            searcher_opt: None, ..
        } => Err(tantivy::TantivyError::InvalidArgument(
            "min_score requires a searcher".into(),
        )),
    }
}

/// Wraps any query and drops documents whose score is strictly less than `min_score`.
/// Because filtering happens inside the `Scorer`, `hits.total`, `max_score`,
/// pagination, `search_after`, `scroll`, `collapse`, and `aggs` all stay consistent.
#[derive(Debug)]
pub struct MinScoreQuery {
    inner: Box<dyn Query>,
    min_score: f64,
}

impl Clone for MinScoreQuery {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.box_clone(),
            min_score: self.min_score,
        }
    }
}

impl MinScoreQuery {
    pub fn new(inner: Box<dyn Query>, min_score: f64) -> Self {
        Self { inner, min_score }
    }
}

impl Query for MinScoreQuery {
    fn weight(&self, enable_scoring: EnableScoring<'_>) -> tantivy::Result<Box<dyn Weight>> {
        let inner_weight = self.inner.weight(threshold_scoring(enable_scoring)?)?;
        Ok(Box::new(MinScoreWeight {
            inner: inner_weight,
            min_score: self.min_score,
        }))
    }
}

struct MinScoreWeight {
    inner: Box<dyn Weight>,
    min_score: f64,
}

impl Weight for MinScoreWeight {
    fn scorer(&self, reader: &SegmentReader, boost: Score) -> tantivy::Result<Box<dyn Scorer>> {
        let inner = self.inner.scorer(reader, boost)?;
        let mut s = MinScoreScorer {
            inner,
            min_score: self.min_score,
            current_doc: TERMINATED,
            current_score: 0.0,
        };
        s.skip_below_threshold();
        Ok(Box::new(s))
    }

    fn explain(&self, reader: &SegmentReader, doc: DocId) -> tantivy::Result<Explanation> {
        let mut s = self.scorer(reader, 1.0)?;
        if s.seek(doc) != doc {
            return Err(tantivy::TantivyError::InvalidArgument(format!(
                "Document #{doc} does not meet min_score"
            )));
        }
        Ok(Explanation::new("MinScoreQuery", s.score()))
    }
}

struct MinScoreScorer {
    inner: Box<dyn Scorer>,
    min_score: f64,
    current_doc: DocId,
    current_score: Score,
}

impl MinScoreScorer {
    fn skip_below_threshold(&mut self) {
        let mut doc = self.inner.doc();
        while doc != TERMINATED {
            let sc = self.inner.score();
            if (sc as f64) >= self.min_score {
                self.current_doc = doc;
                self.current_score = sc;
                return;
            }
            doc = self.inner.advance();
        }
        self.current_doc = TERMINATED;
        self.current_score = 0.0;
    }
}

impl DocSet for MinScoreScorer {
    fn advance(&mut self) -> DocId {
        if self.current_doc == TERMINATED {
            return TERMINATED;
        }
        self.inner.advance();
        self.skip_below_threshold();
        self.current_doc
    }

    fn seek(&mut self, target: DocId) -> DocId {
        if target <= self.current_doc || self.current_doc == TERMINATED {
            return self.current_doc;
        }
        self.inner.seek(target);
        self.skip_below_threshold();
        self.current_doc
    }

    fn doc(&self) -> DocId {
        self.current_doc
    }

    fn size_hint(&self) -> u32 {
        self.inner.size_hint()
    }
}

impl Scorer for MinScoreScorer {
    fn score(&mut self) -> Score {
        self.current_score
    }
}

// --- function_score ---

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ScoreMode {
    #[default]
    Multiply,
    Sum,
    Avg,
    First,
    Max,
    Min,
}

impl FromStr for ScoreMode {
    type Err = AppError;

    fn from_str(raw: &str) -> Result<Self> {
        match raw {
            "multiply" => Ok(Self::Multiply),
            "sum" => Ok(Self::Sum),
            "avg" => Ok(Self::Avg),
            "first" => Ok(Self::First),
            "max" => Ok(Self::Max),
            "min" => Ok(Self::Min),
            _ => Err(AppError::Invalid(format!(
                "unsupported function_score.score_mode '{raw}'"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BoostMode {
    #[default]
    Multiply,
    Replace,
    Sum,
    Avg,
    Max,
    Min,
}

impl FromStr for BoostMode {
    type Err = AppError;

    fn from_str(raw: &str) -> Result<Self> {
        match raw {
            "multiply" => Ok(Self::Multiply),
            "replace" => Ok(Self::Replace),
            "sum" => Ok(Self::Sum),
            "avg" => Ok(Self::Avg),
            "max" => Ok(Self::Max),
            "min" => Ok(Self::Min),
            _ => Err(AppError::Invalid(format!(
                "unsupported function_score.boost_mode '{raw}'"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum FvfModifier {
    #[default]
    #[serde(alias = "")]
    None,
    Log,
    Log1p,
    Log2p,
    Ln,
    Ln1p,
    Ln2p,
    Square,
    Sqrt,
    Reciprocal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MultiValueMode {
    #[default]
    Min,
    Max,
    Avg,
    Sum,
}

impl FromStr for MultiValueMode {
    type Err = AppError;

    fn from_str(raw: &str) -> Result<Self> {
        match raw {
            "min" => Ok(Self::Min),
            "max" => Ok(Self::Max),
            "avg" => Ok(Self::Avg),
            "sum" => Ok(Self::Sum),
            _ => Err(AppError::Invalid(format!(
                "unsupported multi_value_mode '{raw}'"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecayKind {
    Exp,
    Gauss,
    Linear,
}

#[derive(Debug, Clone, Copy)]
pub enum DecayOrigin {
    I64(f64),
    F64(f64),
    DateNanos(i64),
}

#[derive(Debug, thiserror::Error)]
enum ScoreError {
    #[error("function_score produced a non-finite score")]
    NonFinite,
    #[error(
        "field_value_factor on '{field}': {modifier} requires value {constraint} (got {value})"
    )]
    InvalidInput {
        field: String,
        modifier: &'static str,
        constraint: &'static str,
        value: f64,
    },
    #[error("field_value_factor on '{field}': reciprocal requires non-zero value")]
    ZeroReciprocal { field: String },
}

type ScoreResult<T> = std::result::Result<T, ScoreError>;

#[derive(Debug, Clone)]
pub enum ScoreFuncSpec {
    WeightOnly,
    FieldValueFactor {
        field: String,
        kind: FieldKind,
        factor: f64,
        modifier: FvfModifier,
        missing: Option<f64>,
    },
    Decay {
        decay_kind: DecayKind,
        field: String,
        origin: DecayOrigin,
        offset: f64,
        decay_const: f64,
        mv_mode: MultiValueMode,
    },
}

pub struct CompiledScoreFunc {
    pub filter: Option<Box<dyn Query>>,
    pub weight: f64,
    pub spec: ScoreFuncSpec,
}

impl Clone for CompiledScoreFunc {
    fn clone(&self) -> Self {
        Self {
            filter: self.filter.as_ref().map(|q| q.box_clone()),
            weight: self.weight,
            spec: self.spec.clone(),
        }
    }
}

impl fmt::Debug for CompiledScoreFunc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompiledScoreFunc")
            .field("weight", &self.weight)
            .field("spec", &self.spec)
            .field("has_filter", &self.filter.is_some())
            .finish()
    }
}

#[derive(Debug)]
pub struct FunctionScoreQuery {
    inner: Box<dyn Query>,
    funcs: Vec<CompiledScoreFunc>,
    score_mode: ScoreMode,
    boost_mode: BoostMode,
    max_boost: Option<f64>,
    min_score: Option<f64>,
    boost: f64,
    runtime_error: Arc<OnceLock<RuntimeQueryError>>,
    fast_field_cache: Option<Arc<FastFieldCache>>,
}

impl Clone for FunctionScoreQuery {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.box_clone(),
            funcs: self.funcs.clone(),
            score_mode: self.score_mode,
            boost_mode: self.boost_mode,
            max_boost: self.max_boost,
            min_score: self.min_score,
            boost: self.boost,
            runtime_error: Arc::clone(&self.runtime_error),
            fast_field_cache: self.fast_field_cache.clone(),
        }
    }
}

impl Query for FunctionScoreQuery {
    fn weight(&self, enable_scoring: EnableScoring<'_>) -> tantivy::Result<Box<dyn Weight>> {
        let enable_scoring = if self.min_score.is_some() {
            threshold_scoring(enable_scoring)?
        } else {
            enable_scoring
        };
        let inner_weight = self.inner.weight(enable_scoring)?;
        let mut func_weights = Vec::with_capacity(self.funcs.len());
        for f in &self.funcs {
            let fw = match &f.filter {
                Some(fq) => Some(fq.weight(enable_scoring)?),
                None => None,
            };
            func_weights.push(WeightedFunction {
                filter: fw,
                weight: f.weight,
                spec: f.spec.clone(),
            });
        }
        Ok(Box::new(FunctionScoreWeight {
            inner: inner_weight,
            funcs: func_weights,
            score_mode: self.score_mode,
            boost_mode: self.boost_mode,
            max_boost: self.max_boost,
            min_score: self.min_score,
            boost: self.boost,
            runtime_error: Arc::clone(&self.runtime_error),
            fast_field_cache: self.fast_field_cache.clone(),
        }))
    }
}

struct WeightedFunction {
    filter: Option<Box<dyn Weight>>,
    weight: f64,
    spec: ScoreFuncSpec,
}

struct FunctionScoreWeight {
    inner: Box<dyn Weight>,
    funcs: Vec<WeightedFunction>,
    score_mode: ScoreMode,
    boost_mode: BoostMode,
    max_boost: Option<f64>,
    min_score: Option<f64>,
    boost: f64,
    runtime_error: Arc<OnceLock<RuntimeQueryError>>,
    fast_field_cache: Option<Arc<FastFieldCache>>,
}

enum FastCol {
    None,
    I64(Option<Column<i64>>),
    F64(Option<Column<f64>>),
    Date(Option<Column<DateTime>>),
}

struct CompiledSegmentFunc {
    filter: Option<Box<dyn Scorer>>,
    weight: f64,
    spec: ScoreFuncSpec,
    col: FastCol,
}

impl Weight for FunctionScoreWeight {
    fn scorer(&self, reader: &SegmentReader, boost: Score) -> tantivy::Result<Box<dyn Scorer>> {
        let inner = self.inner.scorer(reader, 1.0)?;
        if inner.doc() == TERMINATED {
            return Ok(Box::new(EmptyScorer));
        }
        let ff = reader.fast_fields();
        let cache = self.fast_field_cache.as_deref();
        let mut seg_funcs = Vec::with_capacity(self.funcs.len());
        for WeightedFunction {
            filter: fw,
            weight,
            spec,
        } in &self.funcs
        {
            let filter = match fw {
                Some(w) => Some(w.scorer(reader, 1.0)?),
                None => None,
            };
            let col = match spec {
                ScoreFuncSpec::WeightOnly => FastCol::None,
                ScoreFuncSpec::FieldValueFactor { field, kind, .. } => match kind {
                    FieldKind::I64 => FastCol::I64(match cache {
                        Some(c) => c.get_i64(reader, field)?,
                        None => ff.column_opt(field)?,
                    }),
                    FieldKind::F64 => FastCol::F64(match cache {
                        Some(c) => c.get_f64(reader, field)?,
                        None => ff.column_opt(field)?,
                    }),
                    _ => FastCol::None,
                },
                ScoreFuncSpec::Decay { field, origin, .. } => match origin {
                    DecayOrigin::I64(_) => FastCol::I64(match cache {
                        Some(c) => c.get_i64(reader, field)?,
                        None => ff.column_opt(field)?,
                    }),
                    DecayOrigin::F64(_) => FastCol::F64(match cache {
                        Some(c) => c.get_f64(reader, field)?,
                        None => ff.column_opt(field)?,
                    }),
                    DecayOrigin::DateNanos(_) => FastCol::Date(match cache {
                        Some(c) => c.get_date(reader, field)?,
                        None => ff.column_opt(field)?,
                    }),
                },
            };
            seg_funcs.push(CompiledSegmentFunc {
                filter,
                weight: *weight,
                spec: spec.clone(),
                col,
            });
        }

        let mut scorer = FunctionScoreScorer {
            inner,
            funcs: seg_funcs,
            score_mode: self.score_mode,
            boost_mode: self.boost_mode,
            max_boost: self.max_boost,
            min_score: self.min_score,
            boost: self.boost,
            outer_boost: boost,
            runtime_error: Arc::clone(&self.runtime_error),
            current_doc: TERMINATED,
            current_score: 0.0,
        };
        scorer.align_current();
        Ok(Box::new(scorer))
    }

    fn explain(&self, reader: &SegmentReader, doc: DocId) -> tantivy::Result<Explanation> {
        let mut s = self.scorer(reader, 1.0)?;
        if s.seek(doc) != doc {
            return Err(tantivy::TantivyError::InvalidArgument(format!(
                "Document #{doc} does not match function_score"
            )));
        }
        Ok(Explanation::new("FunctionScoreQuery", s.score()))
    }
}

struct FunctionScoreScorer {
    inner: Box<dyn Scorer>,
    funcs: Vec<CompiledSegmentFunc>,
    score_mode: ScoreMode,
    boost_mode: BoostMode,
    max_boost: Option<f64>,
    min_score: Option<f64>,
    boost: f64,
    outer_boost: Score,
    runtime_error: Arc<OnceLock<RuntimeQueryError>>,
    current_doc: DocId,
    current_score: Score,
}

impl FunctionScoreScorer {
    fn record_error(&self, msg: String) {
        let _ = self.runtime_error.set(RuntimeQueryError::Invalid(msg));
    }

    fn align_current(&mut self) {
        let mut doc = self.inner.doc();
        while doc != TERMINATED {
            let base_score = self.inner.score() as f64;
            match self.eval_doc(doc, base_score) {
                Ok(Some(final_score)) => {
                    self.current_doc = doc;
                    self.current_score = final_score;
                    return;
                }
                Ok(None) => {
                    doc = self.inner.advance();
                }
                Err(msg) => {
                    self.record_error(msg.to_string());
                    self.current_doc = TERMINATED;
                    self.current_score = 0.0;
                    return;
                }
            }
        }
        self.current_doc = TERMINATED;
        self.current_score = 0.0;
    }

    fn eval_doc(&mut self, doc: DocId, base_score: f64) -> ScoreResult<Option<Score>> {
        let mut final_score = match self.combine_functions(doc)? {
            None => base_score,
            Some(mut score) => {
                if let Some(cap) = self.max_boost.filter(|&cap| score > cap) {
                    score = cap;
                }
                combine_boost_mode(self.boost_mode, base_score, score)
            }
        } * self.boost;

        if !final_score.is_finite() {
            return Err(ScoreError::NonFinite);
        }
        if final_score < 0.0 {
            final_score = 0.0;
        }
        if let Some(ms) = self.min_score {
            if final_score < ms {
                return Ok(None);
            }
        }
        // Only this function's own boost participates in its min_score.
        // Scale the accepted score before narrowing it to Tantivy's f32.
        let score = (final_score * f64::from(self.outer_boost)) as Score;
        if !score.is_finite() {
            return Err(ScoreError::NonFinite);
        }
        Ok(Some(score))
    }

    // Keep the absence of a matching function distinct from a score of zero.
    fn combine_functions(&mut self, doc: DocId) -> ScoreResult<Option<f64>> {
        let mut combined: Option<f64> = None;
        let mut total_weight = 0.0;
        for func in &mut self.funcs {
            if let Some(filter) = &mut func.filter {
                let current = filter.doc();
                if current > doc || (current < doc && filter.seek(doc) != doc) {
                    continue;
                }
            }
            let value = eval_weighted(func, doc)?;
            combined = Some(match self.score_mode {
                ScoreMode::First => return Ok(Some(value)),
                ScoreMode::Multiply => combined.unwrap_or(1.0) * value,
                ScoreMode::Sum => combined.unwrap_or(0.0) + value,
                ScoreMode::Max => combined.unwrap_or(f64::NEG_INFINITY).max(value),
                ScoreMode::Min => combined.unwrap_or(f64::INFINITY).min(value),
                ScoreMode::Avg => {
                    total_weight += if matches!(func.spec, ScoreFuncSpec::WeightOnly) {
                        1.0
                    } else {
                        func.weight
                    };
                    combined.unwrap_or(0.0) + value
                }
            });
        }
        if self.score_mode == ScoreMode::Avg {
            return Ok(combined.map(|sum| {
                if total_weight == 0.0 {
                    0.0
                } else {
                    sum / total_weight
                }
            }));
        }
        Ok(combined)
    }
}

impl DocSet for FunctionScoreScorer {
    fn advance(&mut self) -> DocId {
        if self.current_doc == TERMINATED {
            return TERMINATED;
        }
        self.inner.advance();
        self.align_current();
        self.current_doc
    }

    fn seek(&mut self, target: DocId) -> DocId {
        if target <= self.current_doc || self.current_doc == TERMINATED {
            return self.current_doc;
        }
        self.inner.seek(target);
        self.align_current();
        self.current_doc
    }

    fn doc(&self) -> DocId {
        self.current_doc
    }

    fn size_hint(&self) -> u32 {
        self.inner.size_hint()
    }
}

impl Scorer for FunctionScoreScorer {
    fn score(&mut self) -> Score {
        self.current_score
    }
}

fn eval_weighted(func: &CompiledSegmentFunc, doc: DocId) -> ScoreResult<f64> {
    if matches!(func.spec, ScoreFuncSpec::WeightOnly) {
        return Ok(func.weight);
    }
    Ok(eval_raw(func, doc)? * func.weight)
}

fn eval_raw(func: &CompiledSegmentFunc, doc: DocId) -> ScoreResult<f64> {
    match &func.spec {
        ScoreFuncSpec::WeightOnly => Ok(1.0),
        ScoreFuncSpec::FieldValueFactor {
            field,
            factor,
            modifier,
            missing,
            ..
        } => {
            let mut min_val: Option<f64> = None;
            match &func.col {
                FastCol::I64(Some(c)) => {
                    for v in c.values_for_doc(doc) {
                        let f = v as f64;
                        min_val = Some(min_val.map_or(f, |m| m.min(f)));
                    }
                }
                FastCol::F64(Some(c)) => {
                    for f in c.values_for_doc(doc) {
                        min_val = Some(min_val.map_or(f, |m| m.min(f)));
                    }
                }
                _ => {}
            }
            let val = match min_val {
                Some(v) => v,
                None => match missing {
                    Some(m) => *m,
                    None => return Ok(1.0),
                },
            };
            apply_fvf_modifier(field, *modifier, *factor * val)
        }
        ScoreFuncSpec::Decay {
            decay_kind,
            origin,
            offset,
            decay_const,
            mv_mode,
            ..
        } => {
            let distance = match (&func.col, origin) {
                (FastCol::Date(Some(c)), DecayOrigin::DateNanos(origin_ns)) => {
                    column_distance(c, doc, *mv_mode, |v| {
                        abs_i64_diff(v.into_timestamp_nanos(), *origin_ns)
                    })
                }
                (FastCol::I64(Some(c)), DecayOrigin::I64(origin_num)) => {
                    column_distance(c, doc, *mv_mode, |v| (v as f64 - origin_num).abs())
                }
                (FastCol::F64(Some(c)), DecayOrigin::F64(origin_num)) => {
                    column_distance(c, doc, *mv_mode, |v| (v - origin_num).abs())
                }
                _ => None,
            };
            let Some(dist) = distance else { return Ok(1.0) };
            let d = dist - *offset;
            if d <= 0.0 {
                return Ok(1.0);
            }
            match decay_kind {
                DecayKind::Exp => Ok((decay_const * d).exp()),
                DecayKind::Gauss => Ok((decay_const * d * d).exp()),
                DecayKind::Linear => {
                    let s = (decay_const - d) / decay_const;
                    Ok(s.max(0.0))
                }
            }
        }
    }
}

fn apply_fvf_modifier(field: &str, modifier: FvfModifier, v: f64) -> ScoreResult<f64> {
    let invalid = |modifier, constraint| ScoreError::InvalidInput {
        field: field.into(),
        modifier,
        constraint,
        value: v,
    };
    match modifier {
        FvfModifier::None => Ok(v),
        FvfModifier::Log => {
            if v <= 0.0 {
                return Err(invalid("log", "> 0"));
            }
            Ok(v.log10())
        }
        FvfModifier::Log1p => {
            if v + 1.0 <= 0.0 {
                return Err(invalid("log1p", "> -1"));
            }
            Ok((v + 1.0).log10())
        }
        FvfModifier::Log2p => {
            if v + 2.0 <= 0.0 {
                return Err(invalid("log2p", "> -2"));
            }
            Ok((v + 2.0).log10())
        }
        FvfModifier::Ln => {
            if v <= 0.0 {
                return Err(invalid("ln", "> 0"));
            }
            Ok(v.ln())
        }
        FvfModifier::Ln1p => {
            if v + 1.0 <= 0.0 {
                return Err(invalid("ln1p", "> -1"));
            }
            Ok(v.ln_1p())
        }
        FvfModifier::Ln2p => {
            if v + 2.0 <= 0.0 {
                return Err(invalid("ln2p", "> -2"));
            }
            Ok((v + 2.0).ln())
        }
        FvfModifier::Square => Ok(v * v),
        FvfModifier::Sqrt => {
            if v < 0.0 {
                return Err(invalid("sqrt", ">= 0"));
            }
            Ok(v.sqrt())
        }
        FvfModifier::Reciprocal => {
            if v == 0.0 {
                return Err(ScoreError::ZeroReciprocal {
                    field: field.into(),
                });
            }
            Ok(1.0 / v)
        }
    }
}

#[inline]
fn column_distance<T>(
    column: &Column<T>,
    doc: DocId,
    mode: MultiValueMode,
    distance: impl Fn(T) -> f64,
) -> Option<f64>
where
    T: Copy + PartialOrd + fmt::Debug + Send + Sync + 'static,
{
    // All four modes give the same result for a single value.
    if column.get_cardinality() == Cardinality::Full {
        return Some(distance(column.values.get_val(doc)));
    }
    aggregate_distances(column.values_for_doc(doc).map(distance), mode)
}

fn aggregate_distances(
    mut distances: impl Iterator<Item = f64>,
    mode: MultiValueMode,
) -> Option<f64> {
    let first = distances.next()?;
    Some(match mode {
        MultiValueMode::Min => distances.fold(first, f64::min),
        MultiValueMode::Max => distances.fold(first, f64::max),
        MultiValueMode::Sum => distances.fold(first, |sum, d| sum + d),
        MultiValueMode::Avg => {
            let (sum, n) = distances.fold((first, 1u64), |(sum, n), d| (sum + d, n + 1));
            sum / n as f64
        }
    })
}

fn abs_i64_diff(a: i64, b: i64) -> f64 {
    (a as i128 - b as i128).unsigned_abs() as f64
}

fn combine_boost_mode(mode: BoostMode, query_score: f64, func_score: f64) -> f64 {
    match mode {
        BoostMode::Multiply => query_score * func_score,
        BoostMode::Replace => func_score,
        BoostMode::Sum => query_score + func_score,
        BoostMode::Avg => (query_score + func_score) / 2.0,
        BoostMode::Max => query_score.max(func_score),
        BoostMode::Min => query_score.min(func_score),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn streaming_decay_handles_absent_and_multivalued_fields() {
        use MultiValueMode::*;
        for (mode, expected) in [(Min, 0.5), (Max, 4.0), (Sum, 6.0), (Avg, 2.0)] {
            assert_eq!(aggregate_distances(std::iter::empty(), mode), None);
            assert_eq!(
                aggregate_distances([1.5, 4.0, 0.5].into_iter(), mode),
                Some(expected)
            );
        }
        assert_eq!(abs_i64_diff(i64::MIN, i64::MAX), u64::MAX as f64);
    }
}
