use std::cell::{Cell, RefCell};
use std::sync::Arc;

use tantivy::query::{BooleanQuery, ConstScoreQuery};
use tantivy::Index;

use super::{
    input::Query, native::QueryRef, ClauseMode, CompileContext, CompiledQuery, HighlightSpec,
};
use crate::error::Result;
use crate::fast_field_cache::FastFieldCache;
use crate::schema::CompiledSchema;

impl CompiledQuery {
    pub(crate) fn with_post_filter(
        mut self,
        query: &Query,
        schema: &CompiledSchema,
        index: &Index,
        cache: &Arc<FastFieldCache>,
    ) -> Result<Self> {
        // Share deferred errors with the main query, but never highlight filter terms.
        let names = RefCell::new(self.names);
        let requires_searcher = Cell::new(self.requires_searcher);
        let filter = QueryRef::from(query).compile(
            ClauseMode::Filter.standalone(),
            &mut HighlightSpec::default(),
            CompileContext {
                now_ms: self.now_ms,
                requires_searcher: &requires_searcher,
                names: Some(&names),
                schema,
                index,
                runtime_error: &self.runtime_error,
                fast_field_cache: Some(cache),
            },
        )?;
        self.names = names.into_inner();
        self.requires_searcher = requires_searcher.get();
        self.query = Box::new(BooleanQuery::intersection(vec![
            self.query,
            Box::new(ConstScoreQuery::new(filter.query, 0.0)),
        ]));
        Ok(self)
    }
}
