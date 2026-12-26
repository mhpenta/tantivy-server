//! Owned inputs for embedded callers. Only the raw escape hatch holds a DSL
//! object. Scalar leaves use the same conversions as stored document fields.

use std::ops::{Bound, RangeBounds};

use serde_json::Value;

use crate::error::{AppError, Result};

/// An owned query that can be reused for search, count and deletion.
///
/// ```
/// use tantivy_server_engine::{Query, SearchRequest};
///
/// let query = Query::boolean()
///     .must(Query::phrase("title", "rust book"))
///     .filter(Query::range("year", 2020..))
///     .must_not(Query::term("archived", true));
/// let request = SearchRequest::new(query).with_size(5);
/// ```
#[derive(Debug, Clone)]
pub struct Query(pub(super) Kind);

#[derive(Debug, Clone)]
pub(super) enum Kind {
    All,
    Exists(String),
    Term(String, Scalar),
    Prefix(String, String),
    Match(String, Scalar),
    Phrase {
        field: String,
        text: String,
        slop: u32,
    },
    MultiMatch {
        fields: Vec<MatchField>,
        text: Scalar,
    },
    Range(String, Box<(Bound<Scalar>, Bound<Scalar>)>),
    Boolean(Box<BoolQuery>),
    Raw(Value),
}

impl Query {
    /// Match every live document, including documents without indexed fields.
    pub fn match_all() -> Self {
        Self(Kind::All)
    }

    /// Match documents with an indexed value for this field.
    pub fn exists(field: impl Into<String>) -> Self {
        Self(Kind::Exists(field.into()))
    }

    /// Match an exact term using the field's mapped type and normalization.
    pub fn term(field: impl Into<String>, value: impl Into<Scalar>) -> Self {
        Self(Kind::Term(field.into(), value.into()))
    }

    /// Match an indexed term beginning with this literal prefix.
    pub fn prefix(field: impl Into<String>, prefix: impl Into<String>) -> Self {
        Self(Kind::Prefix(field.into(), prefix.into()))
    }

    /// Analyze the text using the mapped analyzer and match any resulting term.
    pub fn matches(field: impl Into<String>, text: impl Into<String>) -> Self {
        Self(Kind::Match(field.into(), Scalar::from(text.into())))
    }

    /// Match the analyzed phrase at its original token positions.
    pub fn phrase(field: impl Into<String>, text: impl Into<String>) -> Self {
        Self::phrase_with_slop(field, text, 0)
    }

    /// Match a phrase with up to `slop` positional moves.
    pub fn phrase_with_slop(field: impl Into<String>, text: impl Into<String>, slop: u32) -> Self {
        Self(Kind::Phrase {
            field: field.into(),
            text: text.into(),
            slop,
        })
    }

    /// Use the best matching field's score. Accepts field names, or
    /// [`MatchField`]s with individual boosts. Names are literal.
    pub fn multi_match(
        text: impl Into<String>,
        fields: impl IntoIterator<Item = impl Into<MatchField>>,
    ) -> Self {
        Self(Kind::MultiMatch {
            fields: fields.into_iter().map(Into::into).collect(),
            text: Scalar::from(text.into()),
        })
    }

    /// Match a Rust range such as `10..=20`, `"2025-01-01"..` or a pair of
    /// [`Bound`]s. A fully unbounded range tests for field existence.
    pub fn range<T: Clone + Into<Scalar>>(
        field: impl Into<String>,
        bounds: impl RangeBounds<T>,
    ) -> Self {
        let lower = bounds.start_bound().cloned().map(Into::into);
        let upper = bounds.end_bound().cloned().map(Into::into);
        Self(Kind::Range(field.into(), Box::new((lower, upper))))
    }

    /// Start a group of required, optional and excluded clauses.
    pub fn boolean() -> BoolQuery {
        BoolQuery::default()
    }

    /// Use an Elasticsearch query clause, without an outer `"query"` envelope.
    /// Validation is deferred until execution against the selected mappings.
    pub fn raw(clause: Value) -> Self {
        Self(Kind::Raw(clause))
    }

    pub(crate) fn needs_scoring_for_filter(&self) -> bool {
        match &self.0 {
            Kind::Raw(raw) => raw_needs_scoring_for_filter(raw),
            Kind::Boolean(group) => group
                .must
                .iter()
                .chain(&group.filter)
                .chain(&group.should)
                .chain(&group.must_not)
                .any(Self::needs_scoring_for_filter),
            _ => false,
        }
    }

    pub(crate) fn is_explicit(&self) -> bool {
        match &self.0 {
            Kind::Raw(raw) => raw.as_object().is_some_and(|o| !o.is_empty()),
            Kind::Boolean(group) => {
                !(group.must.is_empty()
                    && group.filter.is_empty()
                    && group.should.is_empty()
                    && group.must_not.is_empty())
            }
            _ => true,
        }
    }
}

/// A string, numeric or Boolean query literal. Non-finite numbers are rejected
/// at compilation, including on unmapped fields.
#[derive(Debug, Clone)]
pub struct Scalar(Value);

macro_rules! scalar_from {
    ($($ty:ty),* $(,)?) => {$(
        impl From<$ty> for Scalar {
            fn from(value: $ty) -> Self {
                Self(value.into())
            }
        }
    )*};
}
scalar_from!(String, &str, bool, i8, i16, i32, i64, u8, u16, u32, u64, f32, f64);

impl From<&String> for Scalar {
    fn from(value: &String) -> Self {
        Self::from(value.as_str())
    }
}

impl Scalar {
    pub(super) fn value(&self) -> Result<&Value> {
        if self.0.is_null() {
            return Err(AppError::Invalid("query number must be finite".into()));
        }
        Ok(&self.0)
    }

    pub(super) fn range_value(&self) -> Result<&Value> {
        let value = self.value()?;
        if value.is_boolean() {
            return Err(AppError::Invalid(
                "range bound must be a number or string".into(),
            ));
        }
        Ok(value)
    }
}

/// A literal field name and optional weight for [`Query::multi_match`].
#[derive(Debug, Clone)]
pub struct MatchField {
    name: String,
    boost: Option<f32>,
}

impl MatchField {
    /// Select a field with no explicit boost.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            boost: None,
        }
    }

    /// Multiply this field's score by a finite, non-negative factor.
    #[must_use]
    pub fn boost(mut self, factor: f32) -> Self {
        self.boost = Some(factor);
        self
    }

    pub(super) fn resolve(&self) -> Result<(&str, Option<f32>)> {
        if self.name.trim().is_empty() {
            return Err(AppError::Invalid(
                "multi_match field name cannot be empty".into(),
            ));
        }
        if self.boost.is_some_and(|b| !b.is_finite() || b < 0.0) {
            return Err(AppError::Invalid(
                "multi_match field boost must be finite and non-negative".into(),
            ));
        }
        Ok((&self.name, self.boost))
    }
}

impl From<&str> for MatchField {
    fn from(name: &str) -> Self {
        Self::new(name)
    }
}
impl From<String> for MatchField {
    fn from(name: String) -> Self {
        Self::new(name)
    }
}

/// Compose clauses with [`Query::boolean`]. Pass the group directly to
/// [`SearchRequest::new`](crate::SearchRequest::new) or convert it with `.into()`.
#[must_use]
#[derive(Debug, Default, Clone)]
pub struct BoolQuery {
    pub(super) must: Vec<Query>,
    pub(super) filter: Vec<Query>,
    pub(super) should: Vec<Query>,
    pub(super) must_not: Vec<Query>,
    pub(super) minimum: Option<usize>,
}

impl BoolQuery {
    /// Require a match and include the clause's score.
    pub fn must(mut self, query: impl Into<Query>) -> Self {
        self.must.push(query.into());
        self
    }

    /// Require a match without adding to the score or highlighting terms.
    pub fn filter(mut self, query: impl Into<Query>) -> Self {
        self.filter.push(query.into());
        self
    }

    /// Add a scoring alternative. With no required clauses at least one
    /// alternative must match.
    pub fn should(mut self, query: impl Into<Query>) -> Self {
        self.should.push(query.into());
        self
    }

    /// Exclude matching documents.
    pub fn must_not(mut self, query: impl Into<Query>) -> Self {
        self.must_not.push(query.into());
        self
    }

    /// Require at least this many optional clauses to match.
    pub fn minimum_should_match(mut self, count: usize) -> Self {
        self.minimum = Some(count);
        self
    }
}

impl From<BoolQuery> for Query {
    fn from(group: BoolQuery) -> Self {
        Self(Kind::Boolean(Box::new(group)))
    }
}

// Score-dependent filters must also receive real scores during a count or
// delete. Raw clauses can contain function_score below arbitrary wrappers.
pub(crate) fn raw_needs_scoring_for_filter(raw: &Value) -> bool {
    match raw {
        Value::Object(map) => {
            map.contains_key("function_score") || map.values().any(raw_needs_scoring_for_filter)
        }
        Value::Array(items) => items.iter().any(raw_needs_scoring_for_filter),
        _ => false,
    }
}
