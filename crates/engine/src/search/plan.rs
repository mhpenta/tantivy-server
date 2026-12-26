//! Compile against a pinned index. The mapping determines the query, sort
//! and cursor types, while the coordinator chooses the scope of each shard.

use std::time::Instant;

use super::{
    CollapseSpec, HighlightContext, HitContext, ScoreMode, SearchAfter, SearchContext,
    SearchRequest, SortOrder, SortSpec,
};
use crate::error::Result;
use crate::index::{PinnedReader, SearchShard};
use crate::query::{compile_query, CompiledQuery, MinScoreQuery};
use crate::schema::CompiledSchema;
use tantivy::query::Query;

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
        scoring: bool,
        scope: SearchScope,
        now_ms: i64,
    ) -> Result<ShardPlan<'a>> {
        let started = Instant::now();
        let schema = &self.managed.schema;
        let QueryPlan {
            compiled,
            agg_query,
            mut sort,
        } = self.reader.plan(schema, request, now_ms)?;
        // Distributed search_after needs a stable ID tie-breaker. Scrolls
        // carry the pinned segment and document address in their own cursor.
        let global_cursor = scope == SearchScope::Distributed && sort.is_explicit();
        if let (SearchScope::Distributed, SortOrder::Explicit(specs)) = (scope, &mut sort) {
            if !specs.iter().any(|spec| matches!(spec, SortSpec::Id { .. })) {
                specs.push(SortSpec::Id { desc: false });
            }
        }

        let search_after = request
            .search_after
            .as_deref()
            .map(|values| {
                SearchAfter::parse(
                    values,
                    sort.specs(),
                    global_cursor.then_some(&self.managed.name),
                )
            })
            .transpose()?;

        let collapse_spec = match &request.collapse {
            Some(c) if !c.is_null() => Some(CollapseSpec::from_es(c, request.size, schema)?),
            _ => None,
        };

        Ok(ShardPlan {
            shard: self,
            request,
            scoring,
            scope,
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
    pub(crate) scope: SearchScope,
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
        let (from, size) = if self.scope == SearchScope::Distributed && self.collapse.is_none() {
            (0, request.from + request.size)
        } else {
            (request.from, request.size)
        };
        SearchContext {
            hit: HitContext {
                searcher: &self.shard.reader.searcher,
                schema: &self.shard.managed.schema,
                index_name: &self.shard.managed.name,
                source_filter: &request.source_filter,
                highlight: request.highlight.as_ref().map(|request| HighlightContext {
                    request,
                    spec: &self.compiled.highlight,
                }),
            },
            query: &*self.compiled.query,
            from,
            size,
            track_total_hits: request.track_total_hits.enabled(),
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
            fast_field_cache: Some(&self.shard.reader.cache),
        }
    }
}
