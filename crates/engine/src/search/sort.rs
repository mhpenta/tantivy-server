//! Sort definitions, ordering rules and search_after cursors shared across collectors.

use std::cmp::Ordering;
use std::sync::Arc;

use serde::Serialize;
use serde_json::Value;

use crate::error::{AppError, Result};
use crate::schema::{CompiledSchema, FieldKind};

/// Where documents without a sort value appear, independent of direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortMissing {
    /// Place missing values before present values.
    First,
    /// Place missing values after present values.
    Last,
}

/// An explicit score sort has the same ordering as relevance but emits sort keys.
#[derive(Debug, Clone, Default)]
pub(crate) enum SortOrder {
    #[default]
    Relevance,
    Explicit(Vec<SortSpec>),
}

impl SortOrder {
    pub(crate) fn parse(raw: Option<&Value>, schema: &CompiledSchema) -> Result<Self> {
        match raw {
            Some(value) => Self::resolve(&Sort::parse_es(value)?, schema),
            None => Ok(Self::Relevance),
        }
    }

    pub(crate) fn resolve(sort: &[Sort], schema: &CompiledSchema) -> Result<Self> {
        if sort.is_empty() {
            return Ok(Self::Relevance);
        }
        sort.iter()
            .map(|s| s.resolve(schema))
            .collect::<Result<_>>()
            .map(Self::Explicit)
    }

    pub(crate) fn specs(&self) -> &[SortSpec] {
        match self {
            Self::Relevance => &[SortSpec::Score { desc: true }],
            Self::Explicit(specs) => specs,
        }
    }

    pub(crate) fn is_explicit(&self) -> bool {
        matches!(self, Self::Explicit(_))
    }
}

#[derive(Debug, Clone)]
pub(crate) enum SortSpec {
    Score {
        desc: bool,
    },
    Id {
        desc: bool,
    },
    Doc {
        desc: bool,
    },
    Field {
        name: String,
        kind: FieldKind,
        desc: bool,
        missing: SortMissing,
    },
}

/// One element of a hit's sort tuple or a pagination cursor.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub enum SortValue {
    /// Floating-point sort value or relevance score.
    F64(f64),
    /// Signed integer sort value.
    I64(i64),
    /// Keyword or other string sort key.
    Str(String),
    /// No value for this field.
    Missing,
}

impl From<SortValue> for Value {
    fn from(value: SortValue) -> Self {
        match value {
            SortValue::F64(f) => f.into(),
            SortValue::I64(i) => i.into(),
            SortValue::Str(s) => Self::String(s),
            SortValue::Missing => Self::Null,
        }
    }
}

impl SortValue {
    /// Convert this key to its JSON cursor representation.
    pub fn to_json(&self) -> Value {
        self.clone().into()
    }

    pub(crate) fn from_es(value: Value) -> Result<Self> {
        match value {
            Value::Null => Ok(Self::Missing),
            Value::String(s) => Ok(Self::Str(s)),
            Value::Number(n) => n
                .as_i64()
                .map(Self::I64)
                .or_else(|| n.as_f64().map(Self::F64))
                .ok_or_else(|| AppError::Invalid("invalid search_after number".into())),
            _ => Err(AppError::Invalid(
                "search_after values must be strings, numbers or null".into(),
            )),
        }
    }

    fn for_spec(&self, spec: &SortSpec) -> Result<Self> {
        use FieldKind::{Bool, Date, Keyword, Text, F64, I64};
        use SortSpec::{Doc, Field, Id, Score};
        let error = match (self, spec) {
            (Self::Missing, _) => return Ok(Self::Missing),
            (Self::F64(v), _) if !v.is_finite() => "search_after number must be finite",
            (Self::I64(n), Score { .. }) => return Ok(Self::F64(*n as f64)),
            // A cursor from another index can have a different numeric mapping.
            (Self::F64(_), Score { .. })
            | (
                Self::I64(_) | Self::F64(_),
                Field {
                    kind: I64 | F64, ..
                },
            )
            | (
                Self::I64(_),
                Doc { .. }
                | Field {
                    kind: Date | Bool, ..
                },
            )
            | (
                Self::Str(_),
                Id { .. }
                | Field {
                    kind: Keyword | Text,
                    ..
                },
            ) => return Ok(self.clone()),
            (_, Score { .. }) => "search_after score must be numeric",
            (_, Id { .. }) => "search_after _id must be string",
            (_, Doc { .. }) => "search_after _doc must be integer",
            (
                _,
                Field {
                    kind: I64 | F64, ..
                },
            ) => "search_after value must be numeric",
            (
                _,
                Field {
                    kind: Date | Bool, ..
                },
            ) => "search_after value must be an integer",
            (
                _,
                Field {
                    kind: Keyword | Text,
                    ..
                },
            ) => "search_after keyword must be string",
        };
        Err(AppError::Invalid(error.into()))
    }

    fn cmp_with_order(&self, other: &Self, desc: bool, missing: SortMissing) -> Ordering {
        match (self, other) {
            (SortValue::Missing, SortValue::Missing) => Ordering::Equal,
            (SortValue::Missing, _) => match missing {
                SortMissing::First => Ordering::Less,
                SortMissing::Last => Ordering::Greater,
            },
            (_, SortValue::Missing) => match missing {
                SortMissing::First => Ordering::Greater,
                SortMissing::Last => Ordering::Less,
            },
            (a, b) => {
                let ord = match (a, b) {
                    (SortValue::F64(x), SortValue::F64(y)) => x.total_cmp(y),
                    (SortValue::I64(x), SortValue::F64(y)) => compare_integer_float(*x, *y),
                    (SortValue::F64(x), SortValue::I64(y)) => {
                        compare_integer_float(*y, *x).reverse()
                    }
                    (SortValue::I64(x), SortValue::I64(y)) => x.cmp(y),
                    (SortValue::Str(x), SortValue::Str(y)) => x.cmp(y),
                    _ => Ordering::Equal,
                };
                if desc {
                    ord.reverse()
                } else {
                    ord
                }
            }
        }
    }
}

// Casting both operands to f64 would equate adjacent integers above 2^53.
fn compare_integer_float(integer: i64, float: f64) -> Ordering {
    if float >= -(i64::MIN as f64) {
        return Ordering::Less;
    }
    if float < i64::MIN as f64 {
        return Ordering::Greater;
    }
    integer
        .cmp(&(float as i64))
        .then_with(|| (integer as f64).total_cmp(&float))
}

impl SortSpec {
    pub(crate) fn includes_score(specs: &[Self]) -> bool {
        specs.iter().any(|spec| matches!(spec, Self::Score { .. }))
    }

    pub(crate) fn check_compatible(left: &[Self], right: &[Self]) -> Result<()> {
        for (a, b) in left.iter().zip(right) {
            if let (Self::Field { kind: x, name, .. }, Self::Field { kind: y, .. }) = (a, b) {
                if x != y
                    && !matches!(
                        (x, y),
                        (FieldKind::I64, FieldKind::F64) | (FieldKind::F64, FieldKind::I64)
                    )
                {
                    return Err(AppError::Invalid(format!(
                        "incompatible sort mappings for '{name}'"
                    )));
                }
            }
        }
        Ok(())
    }

    pub(super) fn is_desc(&self) -> bool {
        match self {
            SortSpec::Score { desc }
            | SortSpec::Id { desc }
            | SortSpec::Doc { desc }
            | SortSpec::Field { desc, .. } => *desc,
        }
    }

    pub(super) fn missing(&self) -> SortMissing {
        match self {
            SortSpec::Field { missing, .. } => *missing,
            _ => SortMissing::Last,
        }
    }
}

/// One explicit sort key. Append keys in priority order with
/// [`SearchRequest::with_sort`](crate::SearchRequest::with_sort).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sort {
    field: String,
    desc: bool,
    missing: SortMissing,
}

impl Sort {
    /// Sort by increasing values of the given field.
    pub fn asc(field: impl Into<String>) -> Self {
        Self {
            field: field.into(),
            desc: false,
            missing: SortMissing::Last,
        }
    }

    /// Sort by decreasing values of the given field.
    pub fn desc(field: impl Into<String>) -> Self {
        Self {
            field: field.into(),
            desc: true,
            missing: SortMissing::Last,
        }
    }

    /// Descending relevance with an explicit score key in each returned hit.
    pub fn score() -> Self {
        Self::desc("_score")
    }

    /// Set missing-value placement for a mapped field. Defaults to last.
    #[must_use]
    pub fn missing(mut self, placement: SortMissing) -> Self {
        self.missing = placement;
        self
    }

    pub(crate) fn parse_es(raw: &Value) -> Result<Vec<Self>> {
        let items: &[Value] = match raw {
            Value::Array(arr) => arr,
            other => std::slice::from_ref(other),
        };
        let mut specs = Vec::with_capacity(items.len());
        for item in items {
            match item {
                Value::String(field) => {
                    specs.push(match field.strip_prefix('-') {
                        Some(name) => Self::desc(name),
                        None if field == "_score" => Self::score(),
                        None => Self::asc(field),
                    });
                }
                Value::Object(obj) => {
                    let (field, v) =
                        obj.iter()
                            .next()
                            .filter(|_| obj.len() == 1)
                            .ok_or_else(|| {
                                AppError::Invalid("sort entry must have one field".into())
                            })?;
                    let (order_str, missing) = match v {
                        Value::String(s) => (Some(s.as_str()), SortMissing::Last),
                        Value::Object(o) => {
                            let ord = o.get("order").and_then(|x| x.as_str());
                            let miss = match o.get("missing") {
                                None | Some(Value::Null) => SortMissing::Last,
                                Some(Value::String(s)) if s == "_first" => SortMissing::First,
                                Some(Value::String(s)) if s == "_last" => SortMissing::Last,
                                Some(other) => {
                                    return Err(AppError::Invalid(format!(
                                        "sort missing must be '_first' or '_last', got {other}"
                                    )));
                                }
                            };
                            (ord, miss)
                        }
                        _ => return Err(AppError::Invalid("invalid sort field options".into())),
                    };
                    let desc = match order_str {
                        None => field == "_score",
                        Some(s) if s.eq_ignore_ascii_case("desc") => true,
                        Some(s) if s.eq_ignore_ascii_case("asc") => false,
                        Some(other) => {
                            return Err(AppError::Invalid(format!("invalid sort order '{other}'")))
                        }
                    };
                    specs.push(Self {
                        field: field.clone(),
                        desc,
                        missing,
                    });
                }
                _ => return Err(AppError::Invalid("invalid sort clause".into())),
            }
        }
        if specs.is_empty() {
            specs.push(Self::score());
        }
        Ok(specs)
    }

    fn resolve(&self, schema: &CompiledSchema) -> Result<SortSpec> {
        let desc = self.desc;
        match self.field.as_str() {
            "_score" => Ok(SortSpec::Score { desc }),
            "_id" => Ok(SortSpec::Id { desc }),
            "_doc" => Ok(SortSpec::Doc { desc }),
            other => {
                let spec = schema.field_spec(other).ok_or_else(|| {
                    AppError::Invalid(format!("cannot sort on unmapped field '{other}'"))
                })?;
                if !spec.fast {
                    return Err(AppError::Invalid(format!(
                        "cannot sort on field '{other}' with doc_values: false"
                    )));
                }
                Ok(SortSpec::Field {
                    name: other.to_string(),
                    kind: spec.kind,
                    desc,
                    missing: self.missing,
                })
            }
        }
    }
}

/// Local cursor bound. For equal local keys, only indexes ordered after
/// the cursor's index may emit the matching document.
#[derive(Clone)]
pub(crate) struct SearchAfter {
    pub(crate) keys: Arc<[SortValue]>,
    pub(crate) include_equal: bool,
}

impl SearchAfter {
    pub(crate) fn parse(
        values: &[SortValue],
        specs: &[SortSpec],
        index: Option<&str>,
    ) -> Result<Self> {
        let expected = specs.len() + usize::from(index.is_some());
        if values.len() != expected {
            return Err(AppError::Invalid(format!(
                "search_after requires {expected} values including any tie-breakers"
            )));
        }
        let include_equal = if let Some(index) = index {
            let SortValue::Str(cursor_index) = &values[specs.len()] else {
                return Err(AppError::Invalid(
                    "search_after index must be a string".into(),
                ));
            };
            index > cursor_index.as_str()
        } else {
            false
        };
        let keys = values
            .iter()
            .zip(specs)
            .map(|(value, spec)| value.for_spec(spec))
            .collect::<Result<Arc<[_]>>>()?;
        Ok(Self {
            keys,
            include_equal,
        })
    }

    pub(super) fn accepts(&self, order: Ordering) -> bool {
        order.is_gt() || (self.include_equal && order.is_eq())
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum SortKeys {
    Single(SortValue),
    Multi(Vec<SortValue>),
}

impl SortKeys {
    #[inline]
    pub(crate) fn cmp_with(&self, other: &Self, specs: &[SortSpec]) -> Ordering {
        match (self, other) {
            (SortKeys::Single(a), SortKeys::Single(b)) => {
                let spec = &specs[0];
                a.cmp_with_order(b, spec.is_desc(), spec.missing())
            }
            (SortKeys::Multi(a), SortKeys::Multi(b)) => cmp_sort_keys(a, b, specs),
            _ => Ordering::Equal,
        }
    }

    #[inline]
    pub(super) fn cmp_slice(&self, other: &[SortValue], specs: &[SortSpec]) -> Ordering {
        match self {
            SortKeys::Single(a) => {
                let spec = &specs[0];
                a.cmp_with_order(&other[0], spec.is_desc(), spec.missing())
            }
            SortKeys::Multi(a) => cmp_sort_keys(a, other, specs),
        }
    }

    pub(super) fn push(&mut self, value: SortValue) {
        match self {
            Self::Single(first) => {
                let first = std::mem::replace(first, SortValue::Missing);
                *self = Self::Multi(vec![first, value]);
            }
            Self::Multi(keys) => keys.push(value),
        }
    }

    pub(crate) fn into_vec(self) -> Vec<SortValue> {
        match self {
            SortKeys::Single(v) => vec![v],
            SortKeys::Multi(v) => v,
        }
    }
}

pub(crate) fn cmp_sort_keys(a: &[SortValue], b: &[SortValue], specs: &[SortSpec]) -> Ordering {
    for ((va, vb), spec) in a.iter().zip(b.iter()).zip(specs.iter()) {
        let ord = va.cmp_with_order(vb, spec.is_desc(), spec.missing());
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}
