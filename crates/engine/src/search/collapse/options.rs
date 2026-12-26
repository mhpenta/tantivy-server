use serde_json::Value;
use std::collections::HashSet;
use std::ops::RangeInclusive;

use crate::error::{AppError, Result};
use crate::highlight::HighlightRequest;
use crate::schema::{CompiledSchema, FieldKind};
use crate::search::{SortOrder, SortSpec, SourceFilter};

#[derive(Debug, Clone)]
pub(super) struct InnerHitsSpec {
    pub(super) name: String,
    pub(super) size: usize,
    pub(super) from: usize,
    pub(super) sort: SortOrder,
    pub(super) source_filter: SourceFilter,
    pub(super) highlight: Option<HighlightRequest>,
}

#[derive(Debug, Clone)]
pub(crate) struct CollapseSpec {
    pub(super) field: String,
    pub(super) kind: FieldKind,
    pub(super) inner_hits: Vec<InnerHitsSpec>,
}

fn bounded_integer(
    raw: Option<&Value>,
    name: &str,
    range: RangeInclusive<usize>,
) -> Result<Option<usize>> {
    let Some(value) = raw.filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let n = value
        .as_u64()
        .and_then(|n| usize::try_from(n).ok())
        .filter(|n| range.contains(n))
        .ok_or_else(|| {
            AppError::Invalid(format!(
                "collapse.{name} must be an integer in [{},{}]",
                range.start(),
                range.end()
            ))
        })?;
    Ok(Some(n))
}

impl CollapseSpec {
    pub(crate) fn check_compatible(&self, other: &Self) -> Result<()> {
        if self.kind != other.kind {
            return Err(AppError::Invalid(format!(
                "incompatible collapse mappings for '{}'",
                self.field
            )));
        }
        for (x, y) in self.inner_hits.iter().zip(&other.inner_hits) {
            SortSpec::check_compatible(x.sort.specs(), y.sort.specs())?;
        }
        Ok(())
    }

    pub(crate) fn from_es(raw: &Value, outer_size: usize, schema: &CompiledSchema) -> Result<Self> {
        let obj = raw
            .as_object()
            .ok_or_else(|| AppError::Invalid("collapse must be an object".into()))?;
        for k in obj.keys() {
            if !matches!(
                k.as_str(),
                "field" | "inner_hits" | "max_concurrent_group_searches"
            ) {
                return Err(AppError::Invalid(format!(
                    "collapse: unsupported option '{k}'"
                )));
            }
        }
        let field = obj
            .get("field")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AppError::Invalid("collapse.field must be a nonempty string".into()))?;
        bounded_integer(
            obj.get("max_concurrent_group_searches"),
            "max_concurrent_group_searches",
            1..=16,
        )?;

        let fspec = schema
            .field_spec(field)
            .ok_or_else(|| AppError::Invalid(format!("collapse field '{field}' is not mapped")))?;
        if !matches!(
            fspec.kind,
            FieldKind::Keyword | FieldKind::I64 | FieldKind::F64 | FieldKind::Date
        ) {
            return Err(AppError::Invalid(format!(
                "collapse field '{field}' must be keyword, numeric, or date"
            )));
        }
        if !fspec.fast {
            return Err(AppError::Invalid(format!(
                "collapse field '{field}' requires doc_values: true"
            )));
        }

        let mut inner_hits = Vec::new();
        if let Some(raw_inner) = obj.get("inner_hits").filter(|v| !v.is_null()) {
            let items: &[Value] = match raw_inner {
                Value::Object(_) => std::slice::from_ref(raw_inner),
                Value::Array(arr) => {
                    if arr.is_empty() {
                        return Err(AppError::Invalid(
                            "collapse.inner_hits array must not be empty".into(),
                        ));
                    }
                    arr
                }
                _ => {
                    return Err(AppError::Invalid(
                        "collapse.inner_hits must be an object or array of objects".into(),
                    ));
                }
            };
            let require_name = items.len() > 1;
            let mut seen_names = HashSet::new();
            let mut total_inner_size = 0usize;
            let mut total_window = 0usize;
            if items.len() > 16 {
                return Err(AppError::Invalid(
                    "collapse supports up to 16 inner_hits definitions".into(),
                ));
            }
            for item in items {
                let ih_obj = item.as_object().ok_or_else(|| {
                    AppError::Invalid("collapse.inner_hits entry must be an object".into())
                })?;
                if ih_obj.contains_key("collapse") {
                    return Err(AppError::Invalid(
                        "collapse.inner_hits: nested collapse is not supported".into(),
                    ));
                }
                for k in ih_obj.keys() {
                    if !matches!(
                        k.as_str(),
                        "name" | "size" | "from" | "sort" | "_source" | "highlight"
                    ) {
                        return Err(AppError::Invalid(format!(
                            "collapse.inner_hits: unsupported option '{k}'"
                        )));
                    }
                }
                let name = match ih_obj.get("name").filter(|v| !v.is_null()) {
                    Some(v) => v
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| {
                            AppError::Invalid(
                                "collapse.inner_hits.name must be a nonempty string".into(),
                            )
                        })?
                        .to_string(),
                    None if require_name => {
                        return Err(AppError::Invalid(
                            "collapse.inner_hits.name is required when multiple inner_hits are specified"
                                .into(),
                        ));
                    }
                    None => field.to_string(),
                };
                if !seen_names.insert(name.clone()) {
                    return Err(AppError::Invalid(format!(
                        "collapse.inner_hits: duplicate name '{name}'"
                    )));
                }
                let size =
                    bounded_integer(ih_obj.get("size"), "inner_hits.size", 0..=100)?.unwrap_or(3);
                let from = bounded_integer(ih_obj.get("from"), "inner_hits.from", 0..=10_000)?
                    .unwrap_or(0);
                if from.saturating_add(size) > 10_000 {
                    return Err(AppError::Invalid(
                        "collapse.inner_hits from + size must be <= 10000".into(),
                    ));
                }
                total_inner_size += size;
                if size > 0 {
                    total_window += from + size;
                }
                if outer_size.saturating_mul(total_window) > 100_000 {
                    return Err(AppError::Invalid(
                        "combined inner_hits windows exceed 100000 candidates".into(),
                    ));
                }
                let sort = SortOrder::parse(ih_obj.get("sort").filter(|v| !v.is_null()), schema)?;
                let source_filter = SourceFilter::from_es(ih_obj.get("_source"))?;
                let highlight = match ih_obj.get("highlight").filter(|v| !v.is_null()) {
                    Some(h) => Some(HighlightRequest::from_es_value(h)?),
                    None => None,
                };
                inner_hits.push(InnerHitsSpec {
                    name,
                    size,
                    from,
                    sort,
                    source_filter,
                    highlight,
                });
            }
            if outer_size.saturating_mul(total_inner_size) > 1_000 {
                return Err(AppError::Invalid(format!(
                    "collapse size * inner_hits.size ({}) exceeds maximum of 1000",
                    outer_size.saturating_mul(total_inner_size)
                )));
            }
        }

        Ok(CollapseSpec {
            field: field.to_string(),
            kind: fspec.kind,
            inner_hits,
        })
    }
}
