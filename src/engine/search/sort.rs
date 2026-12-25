//! Sort definitions, ordering rules and search_after cursors shared across collectors.

use std::cmp::Ordering;
use std::sync::Arc;

use serde::Serialize;
use serde_json::Value;

use crate::engine::schema::{CompiledSchema, FieldKind};
use crate::error::{AppError, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortMissing {
    First,
    Last,
}

#[derive(Debug, Clone)]
pub enum SortSpec {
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

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub enum SortValue {
    F64(f64),
    I64(i64),
    Str(String),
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
    pub fn to_json(&self) -> Value {
        self.clone().into()
    }

    fn from_json(v: &Value, spec: &SortSpec) -> Result<Self> {
        if v.is_null() {
            return Ok(SortValue::Missing);
        }
        match spec {
            SortSpec::Score { .. } => v
                .as_f64()
                .map(SortValue::F64)
                .ok_or_else(|| AppError::Invalid("search_after score must be numeric".into())),
            SortSpec::Id { .. } => v
                .as_str()
                .map(|s| SortValue::Str(s.to_string()))
                .ok_or_else(|| AppError::Invalid("search_after _id must be string".into())),
            SortSpec::Doc { .. } => v
                .as_i64()
                .map(SortValue::I64)
                .ok_or_else(|| AppError::Invalid("search_after _doc must be integer".into())),
            SortSpec::Field { kind, .. } => match kind {
                // The cursor may have come from an index with a different
                // numeric mapping. Preserve its original precision.
                FieldKind::I64 | FieldKind::F64 => v
                    .as_i64()
                    .map(Self::I64)
                    .or_else(|| v.as_f64().map(Self::F64))
                    .ok_or_else(|| AppError::Invalid("search_after value must be numeric".into())),
                FieldKind::Date | FieldKind::Bool => v.as_i64().map(Self::I64).ok_or_else(|| {
                    AppError::Invalid("search_after value must be an integer".into())
                }),
                FieldKind::Keyword | FieldKind::Text => v
                    .as_str()
                    .map(|s| SortValue::Str(s.to_string()))
                    .ok_or_else(|| AppError::Invalid("search_after keyword must be string".into())),
            },
        }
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
    pub(in crate::engine) fn includes_score(specs: &[Self]) -> bool {
        specs.iter().any(|spec| matches!(spec, Self::Score { .. }))
    }

    pub(in crate::engine) fn check_compatible(left: &[Self], right: &[Self]) -> Result<()> {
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

    pub fn is_desc(&self) -> bool {
        match self {
            SortSpec::Score { desc }
            | SortSpec::Id { desc }
            | SortSpec::Doc { desc }
            | SortSpec::Field { desc, .. } => *desc,
        }
    }

    pub fn missing(&self) -> SortMissing {
        match self {
            SortSpec::Field { missing, .. } => *missing,
            _ => SortMissing::Last,
        }
    }

    pub fn parse_es_sort(raw: &Value, schema: &CompiledSchema) -> Result<Vec<Self>> {
        let items: Vec<&Value> = match raw {
            Value::Array(arr) => arr.iter().collect(),
            other => vec![other],
        };
        let mut specs = Vec::with_capacity(items.len());
        for item in items {
            match item {
                Value::String(field) => {
                    if let Some(stripped) = field.strip_prefix('-') {
                        specs.push(Self::from_field_and_opts(
                            stripped,
                            Some("desc"),
                            SortMissing::Last,
                            schema,
                        )?);
                    } else {
                        specs.push(Self::from_field_and_opts(
                            field,
                            None,
                            SortMissing::Last,
                            schema,
                        )?);
                    }
                }
                Value::Object(obj) => {
                    if obj.len() != 1 {
                        return Err(AppError::Invalid("sort entry must have one field".into()));
                    }
                    let (field, v) = obj.iter().next().unwrap();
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
                    specs.push(Self::from_field_and_opts(
                        field, order_str, missing, schema,
                    )?);
                }
                _ => return Err(AppError::Invalid("invalid sort clause".into())),
            }
        }
        if specs.is_empty() {
            specs.push(SortSpec::Score { desc: true });
        }
        Ok(specs)
    }

    fn from_field_and_opts(
        field: &str,
        order: Option<&str>,
        missing: SortMissing,
        schema: &CompiledSchema,
    ) -> Result<Self> {
        let parse_order = |default_desc: bool| -> Result<bool> {
            match order {
                None => Ok(default_desc),
                Some(s) if s.eq_ignore_ascii_case("desc") => Ok(true),
                Some(s) if s.eq_ignore_ascii_case("asc") => Ok(false),
                Some(other) => Err(AppError::Invalid(format!("invalid sort order '{other}'"))),
            }
        };

        match field {
            "_score" => Ok(SortSpec::Score {
                desc: parse_order(true)?,
            }),
            "_id" => Ok(SortSpec::Id {
                desc: parse_order(false)?,
            }),
            "_doc" => Ok(SortSpec::Doc {
                desc: parse_order(false)?,
            }),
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
                    desc: parse_order(false)?,
                    missing,
                })
            }
        }
    }
}

/// Local cursor bound. For equal local keys, only indexes ordered after
/// the cursor's index may emit the matching document.
#[derive(Clone)]
pub(in crate::engine) struct SearchAfter {
    pub(in crate::engine) keys: Arc<[SortValue]>,
    pub(in crate::engine) include_equal: bool,
}

impl SearchAfter {
    pub(in crate::engine) fn parse(
        values: &[Value],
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
            let cursor_index = values[specs.len()]
                .as_str()
                .ok_or_else(|| AppError::Invalid("search_after index must be a string".into()))?;
            index > cursor_index
        } else {
            false
        };
        let keys = values
            .iter()
            .zip(specs)
            .map(|(value, spec)| SortValue::from_json(value, spec))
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
pub(in crate::engine) enum SortKeys {
    Single(SortValue),
    Multi(Vec<SortValue>),
}

impl SortKeys {
    #[inline]
    pub(in crate::engine) fn cmp_with(&self, other: &Self, specs: &[SortSpec]) -> Ordering {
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

    pub(in crate::engine) fn into_vec(self) -> Vec<SortValue> {
        match self {
            SortKeys::Single(v) => vec![v],
            SortKeys::Multi(v) => v,
        }
    }
}

pub fn cmp_sort_keys(a: &[SortValue], b: &[SortValue], specs: &[SortSpec]) -> Ordering {
    for ((va, vb), spec) in a.iter().zip(b.iter()).zip(specs.iter()) {
        let ord = va.cmp_with_order(vb, spec.is_desc(), spec.missing());
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}
