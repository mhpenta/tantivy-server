use std::cell::{Cell, RefCell};
use std::sync::Arc;

use serde_json::Value;
use tantivy::query::{BooleanQuery, ConstScoreQuery};
use tantivy::Index;

use super::{compile_clause, ClauseMode, CompileContext, CompiledQuery, HighlightSpec};
use crate::engine::fast_field_cache::FastFieldCache;
use crate::engine::schema::CompiledSchema;
use crate::error::Result;

impl CompiledQuery {
    pub(in crate::engine) fn with_post_filter(
        mut self,
        raw: &Value,
        schema: &CompiledSchema,
        index: &Index,
        cache: &Arc<FastFieldCache>,
    ) -> Result<Self> {
        // Share deferred errors with the main query, but never highlight filter terms.
        let names = RefCell::new(self.names);
        let requires_searcher = Cell::new(self.requires_searcher);
        let filter = compile_clause(
            raw,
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
            Box::new(ConstScoreQuery::new(filter, 0.0)),
        ]));
        Ok(self)
    }
}
