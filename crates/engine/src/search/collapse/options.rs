use serde_json::Value;
use std::collections::HashSet;
use std::ops::RangeInclusive;

use crate::error::{AppError, Result};
use crate::highlight::HighlightRequest;
use crate::schema::{CompiledSchema, FieldKind};
use crate::search::{Sort, SortOrder, SortSpec, SourceFilter};

/// Group matching documents by a keyword, numeric or date field with doc values.
///
/// ```
/// use tantivy_server_engine::{Collapse, InnerHitsRequest, SearchRequest, Sort};
///
/// let groups = Collapse::new("author").with_inner_hits(
///     InnerHitsRequest::new("latest").with_size(2).with_sort(Sort::desc("published")),
/// );
/// let request = SearchRequest::default().with_collapse(groups);
/// ```
#[derive(Debug, Clone)]
#[must_use]
pub struct Collapse {
    field: String,
    inner_hits: Vec<InnerHitsRequest>,
}

/// A named page of documents to return within each group.
#[derive(Debug, Clone)]
#[must_use]
pub struct InnerHitsRequest {
    name: String,
    size: usize,
    from: usize,
    sort: Vec<Sort>,
    source_filter: SourceFilter,
    highlight: Option<HighlightRequest>,
}

impl InnerHitsRequest {
    /// Start with the top three hits by relevance and full stored source.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            size: 3,
            from: 0,
            sort: Vec::new(),
            source_filter: SourceFilter::All,
            highlight: None,
        }
    }

    /// Return at most this many members of each group, up to 100.
    pub fn with_size(mut self, size: usize) -> Self {
        self.size = size;
        self
    }

    /// Skip members within each group. Offset plus size cannot exceed 10,000.
    pub fn with_offset(mut self, offset: usize) -> Self {
        self.from = offset;
        self
    }

    /// Append an inner sort key independently of the outer sort.
    pub fn with_sort(mut self, sort: Sort) -> Self {
        self.sort.push(sort);
        self
    }

    /// Choose the source fields to return for each group member.
    pub fn with_source_filter(mut self, filter: SourceFilter) -> Self {
        self.source_filter = filter;
        self
    }

    /// Request snippets for the inner hits, using the outer search query.
    pub fn with_highlight(mut self, mut highlight: HighlightRequest) -> Self {
        highlight.normalize();
        self.highlight = Some(highlight);
        self
    }
}

// Keep the common search request compact and defer raw decoding until planning.
#[derive(Debug, Clone)]
pub(crate) enum CollapseInput {
    Raw(Value),
    Typed(Box<Collapse>),
}

impl CollapseInput {
    pub(in crate::search) fn resolve(
        &self,
        size: usize,
        schema: &CompiledSchema,
    ) -> Result<CollapseSpec> {
        let request = match self {
            Self::Typed(request) => request.as_ref().clone(),
            Self::Raw(raw) => Collapse::from_es(raw)?,
        };
        request.resolve(size, schema)
    }
}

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
}

fn check_count(count: usize) -> Result<()> {
    if count > 16 {
        return Err(AppError::Invalid(
            "collapse supports up to 16 inner_hits definitions".into(),
        ));
    }
    Ok(())
}

impl Collapse {
    /// Select the field that identifies each group.
    pub fn new(field: impl Into<String>) -> Self {
        Self {
            field: field.into(),
            inner_hits: Vec::new(),
        }
    }

    /// Add a uniquely named expansion. A search may request up to 16 definitions
    /// and 1,000 inner hits across its outer page.
    pub fn with_inner_hits(mut self, hits: InnerHitsRequest) -> Self {
        self.inner_hits.push(hits);
        self
    }

    fn from_es(raw: &Value) -> Result<Self> {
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
            check_count(items.len())?;
            let default_name = (items.len() == 1).then_some(field);
            for item in items {
                inner_hits.push(InnerHitsRequest::from_es(item, default_name)?);
            }
        }
        Ok(Self {
            field: field.to_owned(),
            inner_hits,
        })
    }

    fn resolve(self, outer_size: usize, schema: &CompiledSchema) -> Result<CollapseSpec> {
        let field = self.field.as_str();
        if field.is_empty() {
            return Err(AppError::Invalid(
                "collapse.field must be a nonempty string".into(),
            ));
        }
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

        check_count(self.inner_hits.len())?;
        let mut seen_names = HashSet::new();
        let mut total_inner_size = 0usize;
        let mut total_window = 0usize;
        for request in &self.inner_hits {
            let name = &request.name;
            let size = request.size;
            let from = request.from;
            if name.is_empty() {
                return Err(AppError::Invalid(
                    "collapse.inner_hits.name must be a nonempty string".into(),
                ));
            }
            if !seen_names.insert(name) {
                return Err(AppError::Invalid(format!(
                    "collapse.inner_hits: duplicate name '{name}'"
                )));
            }
            if size > 100 {
                return Err(AppError::Invalid(
                    "collapse.inner_hits.size must be an integer in [0,100]".into(),
                ));
            }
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
        }
        if outer_size.saturating_mul(total_inner_size) > 1_000 {
            return Err(AppError::Invalid(format!(
                "collapse size * inner_hits.size ({}) exceeds maximum of 1000",
                outer_size.saturating_mul(total_inner_size)
            )));
        }

        let inner_hits = self
            .inner_hits
            .into_iter()
            .map(|request| {
                Ok(InnerHitsSpec {
                    name: request.name,
                    size: request.size,
                    from: request.from,
                    sort: SortOrder::resolve(&request.sort, schema)?,
                    source_filter: request.source_filter,
                    highlight: request.highlight,
                })
            })
            .collect::<Result<_>>()?;
        Ok(CollapseSpec {
            field: self.field,
            kind: fspec.kind,
            inner_hits,
        })
    }
}

impl InnerHitsRequest {
    fn from_es(item: &Value, default_name: Option<&str>) -> Result<Self> {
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
            Some(value) => value.as_str().ok_or_else(|| {
                AppError::Invalid("collapse.inner_hits.name must be a nonempty string".into())
            })?,
            None => default_name.ok_or_else(|| {
                AppError::Invalid(
                    "collapse.inner_hits.name is required when multiple inner_hits are specified"
                        .into(),
                )
            })?,
        };
        let size = bounded_integer(ih_obj.get("size"), "inner_hits.size", 0..=100)?.unwrap_or(3);
        let from = bounded_integer(ih_obj.get("from"), "inner_hits.from", 0..=10_000)?.unwrap_or(0);
        let sort = ih_obj
            .get("sort")
            .filter(|v| !v.is_null())
            .map(Sort::parse_es)
            .transpose()?
            .unwrap_or_default();
        let source_filter = SourceFilter::from_es(ih_obj.get("_source"))?;
        let highlight = match ih_obj.get("highlight").filter(|v| !v.is_null()) {
            Some(h) => Some(HighlightRequest::from_es_value(h)?),
            None => None,
        };
        Ok(Self {
            name: name.to_owned(),
            size,
            from,
            sort,
            source_filter,
            highlight,
        })
    }
}
