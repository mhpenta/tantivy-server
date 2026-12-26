//! Borrow boolean groups in request order. Compiling a group can fail before
//! a later unknown option, so validation of groups is deliberately lazy.

use serde_json::{Map, Value};
use tantivy::query::{AllQuery, BooleanQuery, ConstScoreQuery, EmptyQuery, Occur, Query};
use tantivy::Score;

use super::fast_range::CachedFastFieldRangeQuery;
use super::fast_range_filter::FastRangeFilteredQuery;
use super::min_should_match::MinShouldMatchQuery;
use super::seek_union::SeekableTermUnionQuery;
use super::{
    apply_boost, clause, input::BoolQuery, native::QueryRef, options, parse_min_should_match,
    ClauseContext, ClauseMode, CompileContext, HighlightSpec,
};
use crate::error::{AppError, Result};

pub(super) struct BoolOptions<'a> {
    groups: &'a Map<String, Value>,
    required_count: usize,
    minimum_should_match: Option<&'a Value>,
    boost: Option<Score>,
}

enum Group<'a, T = Value> {
    Must(&'a [T]),
    Filter(&'a [T]),
    MustNot(&'a [T]),
    Should(&'a [T]),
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
            boost: options::checked_boost(raw, "bool")?,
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
                "minimum_should_match" | "boost" | "_name" => None,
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
        let (groups, ranges) = compile_groups(self.groups(), self.required_count, mode, hl, ctx)?;
        let minimum = parse_min_should_match(
            self.minimum_should_match,
            groups.should.len(),
            self.required_count > 0,
        )?;
        Ok(groups.finish(ranges, minimum, self.boost))
    }
}

impl BoolQuery {
    pub(super) fn compile(
        &self,
        mode: ClauseMode,
        hl: &mut HighlightSpec,
        ctx: CompileContext<'_>,
    ) -> Result<Box<dyn Query>> {
        let required = self.must.len() + self.filter.len();
        let input = [
            Group::Must(&self.must),
            Group::Filter(&self.filter),
            Group::MustNot(&self.must_not),
            Group::Should(&self.should),
        ];
        let (groups, ranges) = compile_groups(input.into_iter().map(Ok), required, mode, hl, ctx)?;
        let minimum = self
            .minimum
            .unwrap_or_else(|| usize::from(required == 0 && !self.should.is_empty()));
        Ok(groups.finish(ranges, minimum, None))
    }
}

// Share the conjunction, scoring and range optimizations even when native
// and Elasticsearch clauses are nested in the same group.
fn compile_groups<'a, T: 'a>(
    groups_input: impl Iterator<Item = Result<Group<'a, T>>>,
    required_count: usize,
    mode: ClauseMode,
    hl: &mut HighlightSpec,
    ctx: CompileContext<'_>,
) -> Result<(CompiledGroups, Vec<CachedFastFieldRangeQuery>)>
where
    QueryRef<'a>: From<&'a T>,
{
    let required = ClauseContext {
        mode,
        in_conjunction: required_count >= 2,
    };
    let mut groups = CompiledGroups {
        must: Vec::with_capacity(required_count),
        ..Default::default()
    };

    let mut ranges = Vec::new();
    for group in groups_input {
        match group? {
            Group::Must(items) => {
                for raw in items {
                    groups
                        .must
                        .push(QueryRef::from(raw).compile(required, hl, ctx)?);
                }
            }
            Group::Filter(items) => {
                let filter = ClauseContext {
                    mode: ClauseMode::Filter,
                    ..required
                };
                for raw in items {
                    let mut compiled = QueryRef::from(raw).compile(filter, hl, ctx)?;
                    match compiled.query.downcast::<CachedFastFieldRangeQuery>() {
                        Ok(range) => ranges.push(*range),
                        Err(query) => {
                            compiled.query = Box::new(ConstScoreQuery::new(query, 0.0));
                            groups.must.push(compiled);
                        }
                    }
                }
            }
            Group::MustNot(items) => {
                for raw in items {
                    let query = QueryRef::from(raw).compile(
                        ClauseMode::Filter.standalone(),
                        &mut HighlightSpec::default(),
                        ctx,
                    )?;
                    groups.must_not.push((Occur::MustNot, query.query));
                }
            }
            Group::Should(items) => {
                for raw in items {
                    groups.should.push((
                        Occur::Should,
                        QueryRef::from(raw)
                            .compile(mode.standalone(), hl, ctx)?
                            .query,
                    ));
                }
            }
        }
    }

    Ok((groups, ranges))
}

#[derive(Default)]
struct CompiledGroups {
    must: Vec<clause::CompiledClause>,
    must_not: Vec<(Occur, Box<dyn Query>)>,
    should: Vec<(Occur, Box<dyn Query>)>,
}

impl CompiledGroups {
    // A positive query can drive a batch range check and preserve Block-Max WAND.
    // Optional clauses and match_all intersections need Tantivy's normal scoring.
    fn can_wrap_ranges(&self, minimum: usize, boost: Option<Score>) -> bool {
        if boost == Some(0.0) {
            return false;
        }
        if !self.should.is_empty() {
            return minimum > 0;
        }
        match self.must.as_slice() {
            [] => false,
            [only] => !only.query.is::<AllQuery>(),
            _ => true,
        }
    }

    fn finish(
        mut self,
        ranges: Vec<CachedFastFieldRangeQuery>,
        minimum: usize,
        boost: Option<Score>,
    ) -> Box<dyn Query> {
        if !self.should.is_empty() && minimum > self.should.len() {
            return Box::new(EmptyQuery);
        }
        if !ranges.is_empty() && self.can_wrap_ranges(minimum, boost) {
            let inner = self.filtered_inner(minimum);
            return Box::new(FastRangeFilteredQuery::new(inner, ranges, boost));
        }

        // In a normal BooleanQuery each filter contributes zero to the score.
        self.must
            .extend(ranges.into_iter().map(|range| clause::CompiledClause {
                priority: clause::Priority::Range,
                query: Box::new(ConstScoreQuery::new(Box::new(range), 0.0)),
            }));
        if self.must.is_empty() && self.must_not.is_empty() && self.should.is_empty() {
            return Box::new(AllQuery);
        }
        apply_boost(self.combine(minimum), boost)
    }

    fn filtered_inner(self, minimum: usize) -> Box<dyn Query> {
        if !self.should.is_empty() {
            return self.combine(minimum);
        }
        let only = match <[_; 1]>::try_from(self.must) {
            Ok([only]) => only,
            Err(must) => return Self { must, ..self }.combine(minimum),
        };
        // The union no longer drives an intersection. Let Tantivy use
        // its pruning and buffered union scorers, even with exclusions.
        let query: Box<dyn Query> = match only.query.downcast::<SeekableTermUnionQuery>() {
            Ok(union) => Box::new(union.into_boolean_query()),
            Err(other) => other,
        };
        if self.must_not.is_empty() {
            return query;
        }
        let mut clauses = self.must_not;
        clauses.insert(0, (Occur::Must, query));
        Box::new(BooleanQuery::new(clauses))
    }

    fn combine(mut self, minimum: usize) -> Box<dyn Query> {
        if self.must.is_empty() && self.must_not.is_empty() && minimum > 0 {
            return at_least(self.should, minimum);
        }
        self.must.sort_by_key(|clause| clause.priority);
        // A required should group becomes one clause. Pure exclusions need match_all.
        let extra = if minimum > 0 {
            1
        } else {
            self.should.len().max(1)
        };
        let mut clauses = Vec::with_capacity(self.must.len() + self.must_not.len() + extra);
        clauses.extend(
            self.must
                .into_iter()
                .map(|clause| (Occur::Must, clause.query)),
        );
        clauses.extend(self.must_not);
        if !self.should.is_empty() {
            if minimum > 0 {
                clauses.push((Occur::Must, at_least(self.should, minimum)));
            } else {
                clauses.extend(self.should);
            }
        }
        // Tantivy needs a positive clause for a pure exclusion.
        if clauses.iter().all(|(occur, _)| *occur == Occur::MustNot) {
            clauses.push((Occur::Must, Box::new(AllQuery)));
        }
        Box::new(BooleanQuery::new(clauses))
    }
}

/// Use the seekable scorer only for a partial quorum. Required and prohibited
/// clauses stay outside that scorer and keep their original occurrence.
pub(super) fn at_least(clauses: Vec<(Occur, Box<dyn Query>)>, minimum: usize) -> Box<dyn Query> {
    if minimum < 2 || minimum >= clauses.iter().filter(|(o, _)| *o == Occur::Should).count() {
        return Box::new(BooleanQuery::with_minimum_required_clauses(
            clauses, minimum,
        ));
    }
    let mut optional = Vec::with_capacity(clauses.len());
    let mut other = Vec::new();
    for (occur, query) in clauses {
        if occur == Occur::Should {
            optional.push(query);
        } else {
            other.push((occur, query));
        }
    }
    let quorum = Box::new(MinShouldMatchQuery::new(optional, minimum));
    if other.is_empty() {
        quorum
    } else {
        other.push((Occur::Must, quorum));
        Box::new(BooleanQuery::new(other))
    }
}
