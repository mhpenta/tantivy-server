//! Borrow boolean groups in request order. Compiling a group can fail before
//! a later unknown option, so validation of groups is deliberately lazy.

use serde_json::{Map, Value};
use tantivy::query::{AllQuery, BooleanQuery, ConstScoreQuery, EmptyQuery, Occur, Query};
use tantivy::Score;

use super::min_should_match::MinShouldMatchQuery;
use super::{
    apply_boost, clause, compile_clause, options, parse_min_should_match, ClauseContext,
    ClauseMode, CompileContext, HighlightSpec,
};
use crate::error::{AppError, Result};

pub(super) struct BoolOptions<'a> {
    groups: &'a Map<String, Value>,
    required_count: usize,
    minimum_should_match: Option<&'a Value>,
    boost: Option<Score>,
}

enum Group<'a> {
    Must(&'a [Value]),
    Filter(&'a [Value]),
    MustNot(&'a [Value]),
    Should(&'a [Value]),
}

// Null is an absent group. A null *inside* an array is still an invalid clause.
fn clauses(value: &Value) -> &[Value] {
    match value {
        Value::Null => &[],
        Value::Array(items) => items,
        single => std::slice::from_ref(single),
    }
}

impl<'a> TryFrom<&'a Value> for BoolOptions<'a> {
    type Error = AppError;

    fn try_from(raw: &'a Value) -> Result<Self> {
        let groups = raw
            .as_object()
            .ok_or_else(|| AppError::Invalid("bool query must be an object".into()))?;
        let count = |name: &str| groups.get(name).map_or(0, |group| clauses(group).len());
        Ok(Self {
            groups,
            required_count: count("must") + count("filter"),
            minimum_should_match: groups.get("minimum_should_match"),
            boost: options::boost(raw),
        })
    }
}

impl BoolOptions<'_> {
    fn groups(&self) -> impl Iterator<Item = Result<Group<'_>>> {
        self.groups
            .iter()
            .filter_map(|(name, raw)| match name.as_str() {
                "must" => Some(Ok(Group::Must(clauses(raw)))),
                "filter" => Some(Ok(Group::Filter(clauses(raw)))),
                "must_not" => Some(Ok(Group::MustNot(clauses(raw)))),
                "should" => Some(Ok(Group::Should(clauses(raw)))),
                "minimum_should_match" | "boost" => None,
                other => Some(Err(AppError::Invalid(format!(
                    "unsupported bool option '{other}'"
                )))),
            })
    }

    pub(super) fn compile(
        self,
        mode: ClauseMode,
        hl: &mut HighlightSpec,
        ctx: CompileContext<'_>,
    ) -> Result<Box<dyn Query>> {
        let required = ClauseContext {
            mode,
            in_conjunction: self.required_count >= 2,
        };
        let mut must = Vec::with_capacity(self.required_count);
        let mut must_not = Vec::new();
        let mut should = Vec::new();

        for group in self.groups() {
            match group? {
                Group::Must(items) => {
                    for raw in items {
                        must.push(clause::compile(raw, required, hl, ctx)?);
                    }
                }
                Group::Filter(items) => {
                    let filter = ClauseContext {
                        mode: ClauseMode::Filter,
                        ..required
                    };
                    for raw in items {
                        let mut compiled = clause::compile(raw, filter, hl, ctx)?;
                        compiled.query = Box::new(ConstScoreQuery::new(compiled.query, 0.0));
                        must.push(compiled);
                    }
                }
                Group::MustNot(items) => {
                    for raw in items {
                        let query = compile_clause(
                            raw,
                            ClauseMode::Filter.standalone(),
                            &mut HighlightSpec::default(),
                            ctx,
                        )?;
                        must_not.push((Occur::MustNot, query));
                    }
                }
                Group::Should(items) => {
                    for raw in items {
                        should.push((
                            Occur::Should,
                            compile_clause(raw, mode.standalone(), hl, ctx)?,
                        ));
                    }
                }
            }
        }

        let min_should = parse_min_should_match(
            self.minimum_should_match,
            should.len(),
            self.required_count > 0,
        )?;
        must.sort_by_key(|clause| clause.priority);
        let mut clauses = Vec::with_capacity(must.len() + must_not.len() + should.len() + 1);
        clauses.extend(must.into_iter().map(|clause| (Occur::Must, clause.query)));
        clauses.extend(must_not);

        if !should.is_empty() {
            if min_should > should.len() {
                return Ok(Box::new(EmptyQuery));
            }
            if min_should > 0 {
                let group: Box<dyn Query> = if min_should >= 2 && min_should < should.len() {
                    let queries = should.into_iter().map(|(_, q)| q).collect();
                    Box::new(MinShouldMatchQuery::new(queries, min_should))
                } else {
                    let mut group = BooleanQuery::new(should);
                    group.set_minimum_number_should_match(min_should);
                    Box::new(group)
                };
                if clauses.is_empty() {
                    return Ok(apply_boost(group, self.boost));
                }
                clauses.push((Occur::Must, group));
            } else {
                clauses.extend(should);
            }
        }

        if clauses.is_empty() {
            return Ok(Box::new(AllQuery));
        }
        // Tantivy needs a positive clause for a pure exclusion.
        if clauses.iter().all(|(occur, _)| *occur == Occur::MustNot) {
            clauses.push((Occur::Must, Box::new(AllQuery)));
        }
        Ok(apply_boost(
            Box::new(BooleanQuery::new(clauses)),
            self.boost,
        ))
    }
}
