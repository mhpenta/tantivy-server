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
        let required = ClauseContext {
            mode,
            in_conjunction: self.required_count >= 2,
        };
        let mut must = Vec::with_capacity(self.required_count);
        let mut fast_range_filters = Vec::new();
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
                        if let Some(fast_range) =
                            compiled.query.downcast_ref::<CachedFastFieldRangeQuery>()
                        {
                            fast_range_filters.push(fast_range.clone());
                            continue;
                        }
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
        // Extract cached fast-field range filters into `FastRangeFilteredQuery` when
        // there is a non-trivial positive inner query and no optional `should` clauses.
        // This preserves Block-Max WAND pruning (`for_each_pruning`) on filtered OR
        // queries and runs batch fast-field filtering on `for_each_no_score`.
        let has_positive_inner = !must.is_empty() || (!should.is_empty() && min_should > 0);
        let has_optional_should = !should.is_empty() && min_should == 0;
        // An exclusion must not change how Tantivy scores match_all in an intersection.
        let single_all_inner =
            must.len() == 1 && must[0].query.is::<AllQuery>() && should.is_empty();
        let can_wrap_fast_ranges = !fast_range_filters.is_empty()
            && has_positive_inner
            && !has_optional_should
            && !single_all_inner
            && self.boost != Some(0.0);

        if can_wrap_fast_ranges {
            if !should.is_empty() && min_should > should.len() {
                return Ok(Box::new(EmptyQuery));
            }
            must.sort_by_key(|clause| clause.priority);
            // If only one positive `Must` clause remains after extracting fast-field
            // range filters, there is no other inverted-index clause driving an
            // intersection. Convert `SeekableTermUnionQuery` back to `BooleanQuery::union`
            // so Tantivy's Block-Max WAND (`for_each_pruning`) and SIMD `BufferedUnionScorer`
            // (`for_each` / `for_each_no_score`) run at full speed.
            if must.len() == 1 && should.is_empty() {
                let mut only = must.pop().unwrap();
                only.query = match only.query.downcast::<SeekableTermUnionQuery>() {
                    Ok(seek_union) => Box::new(seek_union.into_boolean_query()),
                    Err(other) => other,
                };
                must.push(only);
            }
            let mut inner_clauses =
                Vec::with_capacity(must.len() + must_not.len() + usize::from(!should.is_empty()));
            inner_clauses.extend(must.into_iter().map(|clause| (Occur::Must, clause.query)));
            inner_clauses.extend(must_not);
            if !should.is_empty() {
                let group = at_least(should, min_should);
                if inner_clauses.is_empty() {
                    return Ok(Box::new(FastRangeFilteredQuery::new(
                        group,
                        fast_range_filters,
                        self.boost,
                    )));
                }
                inner_clauses.push((Occur::Must, group));
            }
            let inner: Box<dyn Query> =
                if inner_clauses.len() == 1 && inner_clauses[0].0 == Occur::Must {
                    inner_clauses.pop().unwrap().1
                } else {
                    Box::new(BooleanQuery::new(inner_clauses))
                };
            return Ok(Box::new(FastRangeFilteredQuery::new(
                inner,
                fast_range_filters,
                self.boost,
            )));
        }

        // Fall back to standard BooleanQuery with fast-field ranges as zero-score Must clauses.
        for fast_range in fast_range_filters {
            must.push(clause::CompiledClause {
                priority: clause::Priority::Range,
                query: Box::new(ConstScoreQuery::new(Box::new(fast_range), 0.0)),
            });
        }
        must.sort_by_key(|clause| clause.priority);

        let mut clauses = Vec::with_capacity(must.len() + must_not.len() + should.len() + 1);
        clauses.extend(must.into_iter().map(|clause| (Occur::Must, clause.query)));
        clauses.extend(must_not);

        if !should.is_empty() {
            if min_should > should.len() {
                return Ok(Box::new(EmptyQuery));
            }
            if min_should > 0 {
                let group = at_least(should, min_should);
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
