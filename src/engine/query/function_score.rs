use std::fmt;
use std::sync::{Arc, Mutex};

use chrono::Utc;
use serde_json::Value;
use tantivy::columnar::Column;
use tantivy::query::{AllQuery, EmptyScorer, EnableScoring, Explanation, Query, Scorer, Weight};
use tantivy::{DateTime, DocId, DocSet, Index, Score, SegmentReader, TERMINATED};

use crate::engine::fast_field_cache::FastFieldCache;
use crate::engine::query::{compile_clause, HighlightSpec};
use crate::engine::schema::{
    parse_date_value, parse_es_duration, CompiledSchema, FieldKind,
};
use crate::error::{AppError, Result};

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
        let inner_weight = self.inner.weight(enable_scoring)?;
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScoreMode {
    Multiply,
    Sum,
    Avg,
    First,
    Max,
    Min,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoostMode {
    Multiply,
    Replace,
    Sum,
    Avg,
    Max,
    Min,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FvfModifier {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MultiValueMode {
    Min,
    Max,
    Avg,
    Sum,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecayKind {
    Exp,
    Gauss,
    Linear,
}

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
        field_kind: FieldKind,
        origin_num: f64,
        origin_ns: i64,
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
    runtime_error: Arc<Mutex<Option<String>>>,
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
        let inner_weight = self.inner.weight(enable_scoring)?;
        let mut func_weights = Vec::with_capacity(self.funcs.len());
        for f in &self.funcs {
            let fw = match &f.filter {
                Some(fq) => Some(fq.weight(enable_scoring)?),
                None => None,
            };
            func_weights.push((fw, f.weight, f.spec.clone()));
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

struct FunctionScoreWeight {
    inner: Box<dyn Weight>,
    funcs: Vec<(Option<Box<dyn Weight>>, f64, ScoreFuncSpec)>,
    score_mode: ScoreMode,
    boost_mode: BoostMode,
    max_boost: Option<f64>,
    min_score: Option<f64>,
    boost: f64,
    runtime_error: Arc<Mutex<Option<String>>>,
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
        for (fw, weight, spec) in &self.funcs {
            let filter = match fw {
                Some(w) => Some(w.scorer(reader, 1.0)?),
                None => None,
            };
            let col = match spec {
                ScoreFuncSpec::WeightOnly => FastCol::None,
                ScoreFuncSpec::FieldValueFactor { field, kind, .. } => match kind {
                    FieldKind::I64 => FastCol::I64(match cache {
                        Some(c) => c.get_i64(reader, field),
                        None => ff.i64(field).ok(),
                    }),
                    FieldKind::F64 => FastCol::F64(match cache {
                        Some(c) => c.get_f64(reader, field),
                        None => ff.f64(field).ok(),
                    }),
                    _ => FastCol::None,
                },
                ScoreFuncSpec::Decay {
                    field, field_kind, ..
                } => match field_kind {
                    FieldKind::I64 => FastCol::I64(match cache {
                        Some(c) => c.get_i64(reader, field),
                        None => ff.i64(field).ok(),
                    }),
                    FieldKind::F64 => FastCol::F64(match cache {
                        Some(c) => c.get_f64(reader, field),
                        None => ff.f64(field).ok(),
                    }),
                    FieldKind::Date => FastCol::Date(match cache {
                        Some(c) => c.get_date(reader, field),
                        None => ff.date(field).ok(),
                    }),
                    _ => FastCol::None,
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
            boost: self.boost * (boost as f64),
            runtime_error: Arc::clone(&self.runtime_error),
            current_doc: TERMINATED,
            current_score: 0.0,
            matched_buf: Vec::with_capacity(self.funcs.len()),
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
    runtime_error: Arc<Mutex<Option<String>>>,
    current_doc: DocId,
    current_score: Score,
    matched_buf: Vec<usize>,
}

impl FunctionScoreScorer {
    fn record_error(&self, msg: String) {
        if let Ok(mut guard) = self.runtime_error.lock() {
            if guard.is_none() {
                *guard = Some(msg);
            }
        }
    }

    fn align_current(&mut self) {
        let mut doc = self.inner.doc();
        while doc != TERMINATED {
            let base_score = self.inner.score() as f64;
            match self.eval_doc(doc, base_score) {
                Ok(Some(final_score)) => {
                    self.current_doc = doc;
                    self.current_score = final_score as Score;
                    return;
                }
                Ok(None) => {
                    doc = self.inner.advance();
                }
                Err(msg) => {
                    self.record_error(msg);
                    self.current_doc = TERMINATED;
                    self.current_score = 0.0;
                    return;
                }
            }
        }
        self.current_doc = TERMINATED;
        self.current_score = 0.0;
    }

    fn eval_doc(&mut self, doc: DocId, base_score: f64) -> std::result::Result<Option<f64>, String> {
        self.matched_buf.clear();
        for (i, func) in self.funcs.iter_mut().enumerate() {
            let matches = match &mut func.filter {
                None => true,
                Some(fs) => {
                    let cur = fs.doc();
                    if cur == TERMINATED {
                        false
                    } else if cur == doc {
                        true
                    } else if cur > doc {
                        false
                    } else {
                        fs.seek(doc) == doc
                    }
                }
            };
            if matches {
                self.matched_buf.push(i);
                if self.score_mode == ScoreMode::First {
                    break;
                }
            }
        }

        let mut final_score = if self.matched_buf.is_empty() {
            base_score * self.boost
        } else {
            let mut func_score = self.combine_functions(doc)?;
            if let Some(mb) = self.max_boost {
                if func_score > mb {
                    func_score = mb;
                }
            }
            let combined = combine_boost_mode(self.boost_mode, base_score, func_score);
            combined * self.boost
        };

        if final_score.is_nan() || final_score.is_infinite() {
            return Err("function_score produced a non-finite score".into());
        }
        if final_score < 0.0 {
            final_score = 0.0;
        }
        if let Some(ms) = self.min_score {
            if final_score < ms {
                return Ok(None);
            }
        }
        Ok(Some(final_score))
    }

    fn combine_functions(&self, doc: DocId) -> std::result::Result<f64, String> {
        match self.score_mode {
            ScoreMode::Multiply => {
                let mut prod = 1.0;
                for &idx in &self.matched_buf {
                    prod *= eval_weighted(&self.funcs[idx], doc)?;
                }
                Ok(prod)
            }
            ScoreMode::Sum => {
                let mut sum = 0.0;
                for &idx in &self.matched_buf {
                    sum += eval_weighted(&self.funcs[idx], doc)?;
                }
                Ok(sum)
            }
            ScoreMode::Avg => {
                let mut total_score = 0.0;
                let mut total_weight = 0.0;
                for &idx in &self.matched_buf {
                    let func = &self.funcs[idx];
                    if matches!(func.spec, ScoreFuncSpec::WeightOnly) {
                        total_score += func.weight;
                        total_weight += 1.0;
                    } else {
                        let raw = eval_raw(func, doc)?;
                        total_score += func.weight * raw;
                        total_weight += func.weight;
                    }
                }
                if total_weight == 0.0 {
                    Ok(0.0)
                } else {
                    Ok(total_score / total_weight)
                }
            }
            ScoreMode::First => eval_weighted(&self.funcs[self.matched_buf[0]], doc),
            ScoreMode::Max => {
                let mut best = f64::NEG_INFINITY;
                for &idx in &self.matched_buf {
                    let v = eval_weighted(&self.funcs[idx], doc)?;
                    if v > best {
                        best = v;
                    }
                }
                Ok(best)
            }
            ScoreMode::Min => {
                let mut best = f64::INFINITY;
                for &idx in &self.matched_buf {
                    let v = eval_weighted(&self.funcs[idx], doc)?;
                    if v < best {
                        best = v;
                    }
                }
                Ok(best)
            }
        }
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

fn eval_weighted(func: &CompiledSegmentFunc, doc: DocId) -> std::result::Result<f64, String> {
    if matches!(func.spec, ScoreFuncSpec::WeightOnly) {
        return Ok(func.weight);
    }
    Ok(eval_raw(func, doc)? * func.weight)
}

fn eval_raw(func: &CompiledSegmentFunc, doc: DocId) -> std::result::Result<f64, String> {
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
            origin_num,
            origin_ns,
            offset,
            decay_const,
            mv_mode,
            ..
        } => {
            let dist = match &func.col {
                FastCol::Date(Some(c)) => {
                    let mut vals = Vec::new();
                    for dt in c.values_for_doc(doc) {
                        vals.push(dt.into_timestamp_nanos());
                    }
                    if vals.is_empty() {
                        return Ok(1.0);
                    }
                    aggregate_date_distance(&vals, *origin_ns, *mv_mode)
                }
                FastCol::I64(Some(c)) => {
                    let mut vals = Vec::new();
                    for v in c.values_for_doc(doc) {
                        vals.push(v as f64);
                    }
                    if vals.is_empty() {
                        return Ok(1.0);
                    }
                    aggregate_numeric_distance(&vals, *origin_num, *mv_mode)
                }
                FastCol::F64(Some(c)) => {
                    let mut vals = Vec::new();
                    for v in c.values_for_doc(doc) {
                        vals.push(v);
                    }
                    if vals.is_empty() {
                        return Ok(1.0);
                    }
                    aggregate_numeric_distance(&vals, *origin_num, *mv_mode)
                }
                _ => return Ok(1.0),
            };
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

fn apply_fvf_modifier(
    field: &str,
    modifier: FvfModifier,
    v: f64,
) -> std::result::Result<f64, String> {
    match modifier {
        FvfModifier::None => Ok(v),
        FvfModifier::Log => {
            if v <= 0.0 {
                return Err(format!(
                    "field_value_factor on '{field}': log requires value > 0 (got {v})"
                ));
            }
            Ok(v.log10())
        }
        FvfModifier::Log1p => {
            if v + 1.0 <= 0.0 {
                return Err(format!(
                    "field_value_factor on '{field}': log1p requires value > -1 (got {v})"
                ));
            }
            Ok((v + 1.0).log10())
        }
        FvfModifier::Log2p => {
            if v + 2.0 <= 0.0 {
                return Err(format!(
                    "field_value_factor on '{field}': log2p requires value > -2 (got {v})"
                ));
            }
            Ok((v + 2.0).log10())
        }
        FvfModifier::Ln => {
            if v <= 0.0 {
                return Err(format!(
                    "field_value_factor on '{field}': ln requires value > 0 (got {v})"
                ));
            }
            Ok(v.ln())
        }
        FvfModifier::Ln1p => {
            if v + 1.0 <= 0.0 {
                return Err(format!(
                    "field_value_factor on '{field}': ln1p requires value > -1 (got {v})"
                ));
            }
            Ok(v.ln_1p())
        }
        FvfModifier::Ln2p => {
            if v + 2.0 <= 0.0 {
                return Err(format!(
                    "field_value_factor on '{field}': ln2p requires value > -2 (got {v})"
                ));
            }
            Ok((v + 2.0).ln())
        }
        FvfModifier::Square => Ok(v * v),
        FvfModifier::Sqrt => {
            if v < 0.0 {
                return Err(format!(
                    "field_value_factor on '{field}': sqrt requires value >= 0 (got {v})"
                ));
            }
            Ok(v.sqrt())
        }
        FvfModifier::Reciprocal => {
            if v == 0.0 {
                return Err(format!(
                    "field_value_factor on '{field}': reciprocal requires non-zero value"
                ));
            }
            Ok(1.0 / v)
        }
    }
}

fn aggregate_numeric_distance(vals: &[f64], origin: f64, mode: MultiValueMode) -> f64 {
    if vals.len() == 1 {
        return (vals[0] - origin).abs();
    }
    match mode {
        MultiValueMode::Min => vals
            .iter()
            .map(|v| (v - origin).abs())
            .fold(f64::INFINITY, f64::min),
        MultiValueMode::Max => vals
            .iter()
            .map(|v| (v - origin).abs())
            .fold(f64::NEG_INFINITY, f64::max),
        MultiValueMode::Avg => {
            vals.iter().map(|v| (v - origin).abs()).sum::<f64>() / (vals.len() as f64)
        }
        MultiValueMode::Sum => vals.iter().map(|v| (v - origin).abs()).sum::<f64>(),
    }
}

fn abs_i64_diff(a: i64, b: i64) -> f64 {
    (a as i128 - b as i128).unsigned_abs() as f64
}

fn aggregate_date_distance(vals: &[i64], origin_ns: i64, mode: MultiValueMode) -> f64 {
    if vals.len() == 1 {
        return abs_i64_diff(vals[0], origin_ns);
    }
    match mode {
        MultiValueMode::Min => vals
            .iter()
            .map(|&v| abs_i64_diff(v, origin_ns))
            .fold(f64::INFINITY, f64::min),
        MultiValueMode::Max => vals
            .iter()
            .map(|&v| abs_i64_diff(v, origin_ns))
            .fold(f64::NEG_INFINITY, f64::max),
        MultiValueMode::Avg => {
            vals.iter().map(|&v| abs_i64_diff(v, origin_ns)).sum::<f64>() / (vals.len() as f64)
        }
        MultiValueMode::Sum => vals.iter().map(|&v| abs_i64_diff(v, origin_ns)).sum::<f64>(),
    }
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

// --- Parsing & Compilation ---

pub fn compile_function_score(
    val: &Value,
    schema: &CompiledSchema,
    index: &Index,
    filter_context: bool,
    hl: &mut HighlightSpec,
    runtime_error: &Arc<Mutex<Option<String>>>,
    fast_field_cache: Option<&Arc<FastFieldCache>>,
) -> Result<Box<dyn Query>> {
    let obj = val
        .as_object()
        .ok_or_else(|| AppError::Invalid("function_score must be an object".into()))?;

    let allowed = [
        "query",
        "functions",
        "score_mode",
        "boost_mode",
        "max_boost",
        "min_score",
        "boost",
        "weight",
        "field_value_factor",
        "exp",
        "gauss",
        "linear",
    ];
    for k in obj.keys() {
        if !allowed.contains(&k.as_str()) {
            return Err(AppError::Invalid(format!(
                "function_score: unsupported option '{k}'"
            )));
        }
    }

    let inner: Box<dyn Query> = match obj.get("query") {
        Some(q) if !q.is_null() => compile_clause(
            q,
            schema,
            index,
            filter_context,
            hl,
            runtime_error,
            fast_field_cache,
        )?,
        _ => Box::new(AllQuery),
    };

    let score_mode = parse_score_mode(obj.get("score_mode").and_then(|v| v.as_str()))?;
    let boost_mode = parse_boost_mode(obj.get("boost_mode").and_then(|v| v.as_str()))?;
    let boost = match obj.get("boost") {
        Some(v) if !v.is_null() => parse_finite_nonneg(v, "function_score.boost")?,
        _ => 1.0,
    };
    let max_boost = match obj.get("max_boost") {
        Some(v) if !v.is_null() => Some(parse_finite_nonneg(v, "function_score.max_boost")?),
        _ => None,
    };
    let min_score = match obj.get("min_score") {
        Some(v) if !v.is_null() => Some(parse_finite_nonneg(v, "function_score.min_score")?),
        _ => None,
    };

    let has_functions = obj.contains_key("functions");
    let has_shorthand = ["weight", "field_value_factor", "exp", "gauss", "linear"]
        .iter()
        .any(|k| obj.contains_key(*k));
    if has_functions && has_shorthand {
        return Err(AppError::Invalid(
            "function_score cannot specify both functions and top-level score function options"
                .into(),
        ));
    }

    let now_ns = Utc::now().timestamp_nanos_opt().unwrap_or(0);
    let mut funcs = Vec::new();
    if has_functions {
        let arr = obj
            .get("functions")
            .and_then(|v| v.as_array())
            .ok_or_else(|| AppError::Invalid("function_score.functions must be an array".into()))?;
        for (i, item) in arr.iter().enumerate() {
            let fn_obj = item.as_object().ok_or_else(|| {
                AppError::Invalid(format!("function_score.functions[{i}] must be an object"))
            })?;
            funcs.push(compile_score_func(
                &format!("function_score.functions[{i}]"),
                fn_obj,
                true,
                schema,
                index,
                now_ns,
                runtime_error,
                fast_field_cache,
            )?);
        }
    } else if has_shorthand {
        funcs.push(compile_score_func(
            "function_score",
            obj,
            false,
            schema,
            index,
            now_ns,
            runtime_error,
            fast_field_cache,
        )?);
    }

    Ok(Box::new(FunctionScoreQuery {
        inner,
        funcs,
        score_mode,
        boost_mode,
        max_boost,
        min_score,
        boost,
        runtime_error: Arc::clone(runtime_error),
        fast_field_cache: fast_field_cache.cloned(),
    }))
}

#[allow(clippy::too_many_arguments)]
fn compile_score_func(
    scope: &str,
    obj: &serde_json::Map<String, Value>,
    allow_filter: bool,
    schema: &CompiledSchema,
    index: &Index,
    now_ns: i64,
    runtime_error: &Arc<Mutex<Option<String>>>,
    fast_field_cache: Option<&Arc<FastFieldCache>>,
) -> Result<CompiledScoreFunc> {
    if allow_filter {
        let allowed = [
            "filter",
            "weight",
            "field_value_factor",
            "exp",
            "gauss",
            "linear",
        ];
        for k in obj.keys() {
            if !allowed.contains(&k.as_str()) {
                return Err(AppError::Invalid(format!(
                    "{scope}: unsupported option '{k}'"
                )));
            }
        }
    }

    let filter = if allow_filter {
        match obj.get("filter") {
            Some(f) if !f.is_null() => {
                let mut dummy_hl = HighlightSpec::default();
                Some(compile_clause(
                    f,
                    schema,
                    index,
                    true,
                    &mut dummy_hl,
                    runtime_error,
                    fast_field_cache,
                )?)
            }
            _ => None,
        }
    } else {
        None
    };

    let (weight, has_weight) = match obj.get("weight") {
        Some(v) if !v.is_null() => (parse_finite_nonneg(v, &format!("{scope}.weight"))?, true),
        _ => (1.0, false),
    };

    let mut fn_count = 0usize;
    let fvf_val = obj.get("field_value_factor").filter(|v| !v.is_null());
    let exp_val = obj.get("exp").filter(|v| !v.is_null());
    let gauss_val = obj.get("gauss").filter(|v| !v.is_null());
    let linear_val = obj.get("linear").filter(|v| !v.is_null());
    if fvf_val.is_some() {
        fn_count += 1;
    }
    if exp_val.is_some() {
        fn_count += 1;
    }
    if gauss_val.is_some() {
        fn_count += 1;
    }
    if linear_val.is_some() {
        fn_count += 1;
    }

    if fn_count > 1 {
        return Err(AppError::Invalid(format!(
            "{scope} must specify at most one of field_value_factor, exp, gauss, or linear"
        )));
    }
    if fn_count == 0 {
        if !has_weight {
            return Err(AppError::Invalid(format!(
                "{scope} must specify weight or one of field_value_factor, exp, gauss, linear"
            )));
        }
        return Ok(CompiledScoreFunc {
            filter,
            weight,
            spec: ScoreFuncSpec::WeightOnly,
        });
    }

    let spec = if let Some(fvf) = fvf_val {
        compile_fvf(&format!("{scope}.field_value_factor"), fvf, schema)?
    } else if let Some(v) = exp_val {
        compile_decay(&format!("{scope}.exp"), DecayKind::Exp, v, schema, now_ns)?
    } else if let Some(v) = gauss_val {
        compile_decay(
            &format!("{scope}.gauss"),
            DecayKind::Gauss,
            v,
            schema,
            now_ns,
        )?
    } else {
        compile_decay(
            &format!("{scope}.linear"),
            DecayKind::Linear,
            linear_val.unwrap(),
            schema,
            now_ns,
        )?
    };

    Ok(CompiledScoreFunc {
        filter,
        weight,
        spec,
    })
}

fn compile_fvf(scope: &str, raw: &Value, schema: &CompiledSchema) -> Result<ScoreFuncSpec> {
    let obj = raw
        .as_object()
        .ok_or_else(|| AppError::Invalid(format!("{scope} must be an object")))?;
    for k in obj.keys() {
        if !matches!(k.as_str(), "field" | "factor" | "modifier" | "missing") {
            return Err(AppError::Invalid(format!(
                "{scope}: unsupported option '{k}'"
            )));
        }
    }
    let field = obj
        .get("field")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AppError::Invalid(format!("{scope}.field is required")))?;

    let spec = schema
        .field_spec(field)
        .ok_or_else(|| AppError::Invalid(format!("{scope}: field '{field}' is not mapped")))?;
    if !matches!(spec.kind, FieldKind::I64 | FieldKind::F64) {
        return Err(AppError::Invalid(format!(
            "{scope}: field '{field}' must be mapped as numeric"
        )));
    }
    if !spec.fast {
        return Err(AppError::Invalid(format!(
            "{scope}: field '{field}' has doc_values disabled"
        )));
    }

    let factor = match obj.get("factor") {
        Some(v) if !v.is_null() => parse_finite(v, &format!("{scope}.factor"))?,
        _ => 1.0,
    };
    let modifier = parse_fvf_modifier(obj.get("modifier").and_then(|v| v.as_str()))?;
    let missing = match obj.get("missing") {
        Some(v) if !v.is_null() => Some(parse_finite(v, &format!("{scope}.missing"))?),
        _ => None,
    };

    Ok(ScoreFuncSpec::FieldValueFactor {
        field: field.to_string(),
        kind: spec.kind,
        factor,
        modifier,
        missing,
    })
}

fn compile_decay(
    scope: &str,
    decay_kind: DecayKind,
    raw: &Value,
    schema: &CompiledSchema,
    now_ns: i64,
) -> Result<ScoreFuncSpec> {
    let obj = raw
        .as_object()
        .ok_or_else(|| AppError::Invalid(format!("{scope} must be an object")))?;
    let mut mv_mode_str: Option<&str> = None;
    let mut field_entry: Option<(&str, &Value)> = None;
    for (k, v) in obj {
        if k == "multi_value_mode" {
            mv_mode_str = Some(
                v.as_str()
                    .ok_or_else(|| AppError::Invalid(format!("{scope}.multi_value_mode must be a string")))?,
            );
        } else if field_entry.is_none() {
            field_entry = Some((k.as_str(), v));
        } else {
            return Err(AppError::Invalid(format!(
                "{scope} must contain exactly one field"
            )));
        }
    }
    let (field, params_val) =
        field_entry.ok_or_else(|| AppError::Invalid(format!("{scope} must contain a field")))?;
    let params = params_val
        .as_object()
        .ok_or_else(|| AppError::Invalid(format!("{scope}.{field} must be an object")))?;
    for k in params.keys() {
        if !matches!(k.as_str(), "origin" | "scale" | "offset" | "decay") {
            return Err(AppError::Invalid(format!(
                "{scope}.{field}: unsupported option '{k}'"
            )));
        }
    }

    let field_spec = schema
        .field_spec(field)
        .ok_or_else(|| AppError::Invalid(format!("{scope}: field '{field}' is not mapped")))?;
    if !matches!(
        field_spec.kind,
        FieldKind::I64 | FieldKind::F64 | FieldKind::Date
    ) {
        return Err(AppError::Invalid(format!(
            "{scope}: field '{field}' must be mapped as numeric or date"
        )));
    }
    if !field_spec.fast {
        return Err(AppError::Invalid(format!(
            "{scope}: field '{field}' has doc_values disabled"
        )));
    }

    let decay = match params.get("decay") {
        Some(v) if !v.is_null() => {
            let d = parse_finite(v, &format!("{scope}.{field}.decay"))?;
            if d <= 0.0 || d >= 1.0 {
                return Err(AppError::Invalid(format!(
                    "{scope}.{field}.decay must be in (0, 1)"
                )));
            }
            d
        }
        _ => 0.5,
    };
    let mv_mode = parse_mv_mode(mv_mode_str)?;
    let scale_val = params
        .get("scale")
        .filter(|v| !v.is_null())
        .ok_or_else(|| AppError::Invalid(format!("{scope}.{field}.scale is required")))?;

    let (origin_num, origin_ns, scale, offset) = if field_spec.kind == FieldKind::Date {
        let orig_ns = match params.get("origin") {
            None | Some(Value::Null) => now_ns,
            Some(Value::String(s)) if s.trim().is_empty() || s.trim().eq_ignore_ascii_case("now") => {
                now_ns
            }
            Some(v) => parse_date_value(v, false)
                .ok_or_else(|| AppError::Invalid(format!("{scope}.{field}.origin: invalid date")))?
                .into_timestamp_nanos(),
        };
        let sc = parse_decay_duration_ns(scale_val, false)
            .map_err(|e| AppError::Invalid(format!("{scope}.{field}.scale: {e}")))?;
        let off = match params.get("offset") {
            Some(v) if !v.is_null() => parse_decay_duration_ns(v, true)
                .map_err(|e| AppError::Invalid(format!("{scope}.{field}.offset: {e}")))?,
            _ => 0.0,
        };
        (0.0, orig_ns, sc, off)
    } else {
        let orig_val = params
            .get("origin")
            .filter(|v| !v.is_null())
            .ok_or_else(|| {
                AppError::Invalid(format!(
                    "{scope}.{field}.origin is required for numeric decay"
                ))
            })?;
        let orig = parse_finite(orig_val, &format!("{scope}.{field}.origin"))?;
        let sc = parse_finite(scale_val, &format!("{scope}.{field}.scale"))?;
        if sc <= 0.0 {
            return Err(AppError::Invalid(format!(
                "{scope}.{field}.scale must be positive"
            )));
        }
        let off = match params.get("offset") {
            Some(v) if !v.is_null() => {
                parse_finite_nonneg(v, &format!("{scope}.{field}.offset"))?
            }
            _ => 0.0,
        };
        (orig, 0, sc, off)
    };

    let decay_const = match decay_kind {
        DecayKind::Exp => decay.ln() / scale,
        DecayKind::Gauss => decay.ln() / (scale * scale),
        DecayKind::Linear => scale / (1.0 - decay),
    };

    Ok(ScoreFuncSpec::Decay {
        decay_kind,
        field: field.to_string(),
        field_kind: field_spec.kind,
        origin_num,
        origin_ns,
        offset,
        decay_const,
        mv_mode,
    })
}

fn parse_decay_duration_ns(v: &Value, allow_zero: bool) -> std::result::Result<f64, String> {
    match v {
        Value::String(s) => {
            let trimmed = s.trim();
            if allow_zero && trimmed == "0" {
                return Ok(0.0);
            }
            let d = parse_es_duration(trimmed).map_err(|e| e.to_string())?;
            let ns = d.as_nanos() as f64;
            if !allow_zero && ns <= 0.0 {
                return Err("duration must be positive".into());
            }
            Ok(ns)
        }
        Value::Number(n) => {
            let ms = n.as_f64().ok_or_else(|| "invalid number".to_string())?;
            if !ms.is_finite() || ms < 0.0 || (!allow_zero && ms <= 0.0) {
                return Err("duration ms must be positive finite number".into());
            }
            Ok(ms * 1_000_000.0)
        }
        _ => Err("duration must be string or number".into()),
    }
}

fn parse_finite(v: &Value, name: &str) -> Result<f64> {
    let f = v
        .as_f64()
        .ok_or_else(|| AppError::Invalid(format!("{name} must be a finite number")))?;
    if !f.is_finite() {
        return Err(AppError::Invalid(format!("{name} must be a finite number")));
    }
    Ok(f)
}

fn parse_finite_nonneg(v: &Value, name: &str) -> Result<f64> {
    let f = parse_finite(v, name)?;
    if f < 0.0 {
        return Err(AppError::Invalid(format!(
            "{name} must be a finite nonnegative number"
        )));
    }
    Ok(f)
}

fn parse_score_mode(raw: Option<&str>) -> Result<ScoreMode> {
    match raw {
        None | Some("") | Some("multiply") => Ok(ScoreMode::Multiply),
        Some("sum") => Ok(ScoreMode::Sum),
        Some("avg") => Ok(ScoreMode::Avg),
        Some("first") => Ok(ScoreMode::First),
        Some("max") => Ok(ScoreMode::Max),
        Some("min") => Ok(ScoreMode::Min),
        Some(other) => Err(AppError::Invalid(format!(
            "unsupported function_score.score_mode '{other}'"
        ))),
    }
}

fn parse_boost_mode(raw: Option<&str>) -> Result<BoostMode> {
    match raw {
        None | Some("") | Some("multiply") => Ok(BoostMode::Multiply),
        Some("replace") => Ok(BoostMode::Replace),
        Some("sum") => Ok(BoostMode::Sum),
        Some("avg") => Ok(BoostMode::Avg),
        Some("max") => Ok(BoostMode::Max),
        Some("min") => Ok(BoostMode::Min),
        Some(other) => Err(AppError::Invalid(format!(
            "unsupported function_score.boost_mode '{other}'"
        ))),
    }
}

fn parse_fvf_modifier(raw: Option<&str>) -> Result<FvfModifier> {
    match raw {
        None | Some("") | Some("none") => Ok(FvfModifier::None),
        Some("log") => Ok(FvfModifier::Log),
        Some("log1p") => Ok(FvfModifier::Log1p),
        Some("log2p") => Ok(FvfModifier::Log2p),
        Some("ln") => Ok(FvfModifier::Ln),
        Some("ln1p") => Ok(FvfModifier::Ln1p),
        Some("ln2p") => Ok(FvfModifier::Ln2p),
        Some("square") => Ok(FvfModifier::Square),
        Some("sqrt") => Ok(FvfModifier::Sqrt),
        Some("reciprocal") => Ok(FvfModifier::Reciprocal),
        Some(other) => Err(AppError::Invalid(format!(
            "unsupported field_value_factor modifier '{other}'"
        ))),
    }
}

fn parse_mv_mode(raw: Option<&str>) -> Result<MultiValueMode> {
    match raw {
        None | Some("") | Some("min") => Ok(MultiValueMode::Min),
        Some("max") => Ok(MultiValueMode::Max),
        Some("avg") => Ok(MultiValueMode::Avg),
        Some("sum") => Ok(MultiValueMode::Sum),
        Some(other) => Err(AppError::Invalid(format!(
            "unsupported multi_value_mode '{other}'"
        ))),
    }
}
