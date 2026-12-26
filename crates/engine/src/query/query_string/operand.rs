use serde_json::Value;
use tantivy::query::{DisjunctionMaxQuery, EmptyQuery, Occur, Query};
use tantivy::Score;

use super::Target;
use crate::error::{AppError, Result};
use crate::query::boolean::at_least;
use crate::query::{apply_boost, parse_min_should_match};
use crate::schema::FieldKind;

// Keep a possible Boolean root unbuilt until analysis and grouping have
// determined which optional clauses the request's threshold applies to.
pub(super) enum Operand {
    Query(Box<dyn Query>),
    Boolean {
        clauses: Vec<(Occur, Box<dyn Query>)>,
        boosts: Vec<Score>,
    },
}

impl Operand {
    pub(super) fn boolean(clauses: Vec<(Occur, Operand)>) -> Self {
        Self::Boolean {
            clauses: clauses
                .into_iter()
                .map(|(occur, child)| (occur, child.into_query()))
                .collect(),
            boosts: Vec::new(),
        }
    }

    pub(super) fn boosted(mut self, boost: Option<Score>) -> Self {
        match self {
            Self::Query(q) => Self::Query(apply_boost(q, boost)),
            Self::Boolean { ref mut boosts, .. } => {
                boosts.extend(boost);
                self
            }
        }
    }

    pub(super) fn finish(self, minimum: Option<&Value>) -> Result<Box<dyn Query>> {
        let count = match (&self, minimum) {
            (Self::Boolean { clauses, .. }, Some(raw)) => {
                let optional = clauses.iter().filter(|(o, _)| *o == Occur::Should).count();
                let count = parse_min_should_match(Some(raw), optional, false)?;
                if count > optional {
                    return Ok(Box::new(EmptyQuery));
                }
                count
            }
            _ => 0,
        };
        Ok(self.build(count))
    }

    fn into_query(self) -> Box<dyn Query> {
        self.build(0)
    }

    fn build(self, minimum: usize) -> Box<dyn Query> {
        match self {
            Self::Query(query) => query,
            Self::Boolean { clauses, boosts } => {
                // A prohibited clause alone must not reduce the default from one.
                let required = clauses.iter().any(|(o, _)| *o == Occur::Must);
                let query = at_least(clauses, minimum.max(usize::from(!required)));
                boosts
                    .into_iter()
                    .fold(query, |q, b| apply_boost(q, Some(b)))
            }
        }
    }
}

pub(super) fn across_fields(
    fields: &[Target],
    mut compile: impl FnMut(&Target) -> Result<Option<Operand>>,
) -> Result<Option<Operand>> {
    let mut subs = Vec::new();
    let mut first = None;
    let mut removed = false;
    for field in fields {
        match compile(field) {
            Ok(Some(q)) if first.is_none() && subs.is_empty() => {
                first = Some(q.boosted(field.boost));
            }
            Ok(Some(q)) => {
                if let Some(one) = first.take() {
                    subs.reserve(fields.len());
                    subs.push(one.into_query());
                }
                subs.push(apply_boost(q.into_query(), field.boost));
            }
            Ok(None) => removed = true,
            // The all-fields selector also covers dates, booleans and numbers.
            // A literal can be inapplicable to some of those fields.
            Err(AppError::Invalid(_) | AppError::QueryShard(_))
                if field.lenient
                    && !matches!(field.spec.kind, FieldKind::Text | FieldKind::Keyword) =>
            {
                continue
            }
            Err(e) => return Err(e),
        }
    }
    // Dropped words do not count toward minimum_should_match. An unmapped
    // field still represents a real clause that matches no documents.
    if let Some(one) = first {
        return Ok(Some(one));
    }
    if subs.is_empty() {
        return Ok((!removed).then(|| Operand::Query(Box::new(EmptyQuery))));
    }
    Ok(Some(Operand::Query(Box::new(DisjunctionMaxQuery::new(
        subs,
    )))))
}
