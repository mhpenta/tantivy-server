//! Compile against a pinned index. The mapping determines the query, sort
//! and cursor types, while the coordinator chooses the scope of each shard.

use std::time::{Duration, Instant};

use super::{
    CollapseSpec, Deadline, HighlightContext, HitContext, ScoreMode, SearchAfter, SearchContext,
    SearchRequest, SortOrder, SortSpec,
};
use crate::error::Result;
use crate::index::{PinnedReader, SearchShard};
use crate::query::{compile_query, CompiledQuery, MinScoreQuery};
use crate::schema::CompiledSchema;
use tantivy::query::Query;

// Only ordinary pages can carry an offset or a search_after cursor. The
// two may be combined to skip additional hits after the cursor.
pub(crate) enum Pagination {
    Hits(HitPage),
    Scroll(ScrollPage),
}

pub(crate) struct HitPage {
    pub(crate) from: usize,
    pub(crate) size: usize,
    pub(crate) after: Option<Vec<super::SortValue>>,
    pub(crate) deadline: Deadline,
}

impl HitPage {
    fn window(&self, scope: SearchScope, collapsed: bool) -> (usize, usize) {
        if scope == SearchScope::Distributed && !collapsed {
            (
                0,
                if self.size == 0 {
                    0
                } else {
                    self.from + self.size
                },
            )
        } else {
            (self.from, self.size)
        }
    }
}

pub(crate) struct ScrollPage {
    pub(crate) ttl: Duration,
    pub(crate) deadline: Deadline,
}

pub(crate) struct QueryPlan {
    pub(crate) compiled: CompiledQuery,
    agg_query: Option<Box<dyn Query>>,
    pub(crate) sort: SortOrder,
}

impl PinnedReader {
    pub(crate) fn plan(
        &self,
        schema: &CompiledSchema,
        request: &SearchRequest,
        now_ms: i64,
    ) -> Result<QueryPlan> {
        let mut compiled = match &request.query {
            Some(q) => compile_query(
                q,
                schema,
                &self.index,
                Some(&self.cache),
                request.size > 0 || request.aggregations.is_some(),
                now_ms,
            )?,
            None => CompiledQuery::match_all(now_ms),
        };
        if let Some(ms) = request.min_score {
            compiled.query = Box::new(MinScoreQuery::new(compiled.query, ms));
        }
        // Only a request with both aggregations and a post-filter needs two queries.
        let mut agg_query = None;
        if let Some(filter) = &request.post_filter {
            if request.aggregations.as_ref().is_some_and(|a| !a.is_empty()) {
                agg_query = Some(compiled.query.box_clone());
            }
            compiled = compiled.with_post_filter(filter, schema, &self.index, &self.cache)?;
        }
        let sort = SortOrder::resolve(&request.sort, schema)?;
        Ok(QueryPlan {
            compiled,
            agg_query,
            sort,
        })
    }
}

impl SearchShard {
    pub(crate) fn plan<'a>(
        &'a self,
        request: &'a SearchRequest,
        page: &HitPage,
        scoring: bool,
        scope: SearchScope,
        now_ms: i64,
    ) -> Result<ShardPlan<'a>> {
        let started = Instant::now();
        page.deadline.check()?;
        let schema = &self.managed.schema;
        let QueryPlan {
            mut compiled,
            agg_query,
            mut sort,
        } = self.reader.plan(schema, request, now_ms)?;
        page.deadline.check()?;
        compiled.query = page.deadline.query(compiled.query);
        let agg_query = agg_query.map(|q| page.deadline.query(q));
        // Distributed search_after needs a stable ID tie-breaker. Scrolls
        // carry the pinned segment and document address in their own cursor.
        let global_cursor = scope == SearchScope::Distributed && sort.is_explicit();
        if let (SearchScope::Distributed, SortOrder::Explicit(specs)) = (scope, &mut sort) {
            if !specs.iter().any(|spec| matches!(spec, SortSpec::Id { .. })) {
                specs.push(SortSpec::Id { desc: false });
            }
        }

        let search_after = page
            .after
            .as_deref()
            .map(|values| {
                SearchAfter::parse(
                    values,
                    sort.specs(),
                    global_cursor.then_some(&self.managed.name),
                )
            })
            .transpose()?;

        let collapse_spec = request
            .collapse
            .as_ref()
            .map(|clause| clause.resolve(page.size, schema))
            .transpose()?;

        Ok(ShardPlan {
            shard: self,
            request,
            scoring,
            window: page.window(scope, collapse_spec.is_some()),
            deadline: page.deadline,
            compiled,
            agg_query,
            sort,
            search_after,
            collapse: collapse_spec,
            compile_ms: crate::millis(started.elapsed()),
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum SearchScope {
    Single,
    Distributed,
}

pub(crate) struct ShardPlan<'a> {
    pub(crate) shard: &'a SearchShard,
    pub(crate) request: &'a SearchRequest,
    pub(crate) scoring: bool,
    window: (usize, usize),
    pub(crate) deadline: Deadline,
    pub(crate) compiled: CompiledQuery,
    pub(crate) agg_query: Option<Box<dyn Query>>,
    pub(crate) sort: SortOrder,
    search_after: Option<SearchAfter>,
    pub(crate) collapse: Option<CollapseSpec>,
    pub(crate) compile_ms: u64,
}

impl ShardPlan<'_> {
    pub(crate) fn context(&self) -> SearchContext<'_> {
        let request = self.request;
        let (from, size) = self.window;
        SearchContext {
            hit: HitContext {
                searcher: &self.shard.reader.searcher,
                schema: &self.shard.managed.schema,
                index_name: &self.shard.managed.name,
                deadline: self.deadline,
                fast_field_cache: Some(&self.shard.reader.cache),
                source_filter: &request.source_filter,
                highlight: request.highlight.as_ref().map(|request| HighlightContext {
                    request,
                    spec: &self.compiled.highlight,
                }),
            },
            query: &*self.compiled.query,
            from,
            size,
            track_total_hits: request.track_total_hits.into(),
            scores: if size == 0 && self.collapse.is_none() {
                ScoreMode::for_count(self.scoring)
            } else {
                ScoreMode::for_hits(&self.sort, request.track_scores, self.scoring)
            },
            sort: &self.sort,
            search_after: self.search_after.as_ref(),
            collapse: self
                .collapse
                .as_ref()
                .map(|spec| (spec, &self.compiled.highlight)),
        }
    }
}
