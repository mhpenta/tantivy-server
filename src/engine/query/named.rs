//! Named queries are evaluated independently on the final page. A child can
//! match even when its enclosing bool did not contribute to the main query.
use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::Value;
use tantivy::query::{EnableScoring, Query};
use tantivy::{DocAddress, Searcher, SeekDangerResult};

use super::CompiledQuery;
use crate::error::{AppError, Result};

pub(in crate::engine) type NamedQueries = BTreeMap<Arc<str>, Box<dyn Query>>;

// Field-oriented queries put _name inside the field options. Other clauses
// (including terms) put it alongside their other top-level options.
pub(super) fn query_name<'a>(kind: &str, value: &'a Value) -> Result<Option<&'a str>> {
    let options = match kind {
        "term"
        | "match"
        | "match_phrase"
        | "match_phrase_prefix"
        | "prefix"
        | "wildcard"
        | "range" => value.as_object().and_then(|obj| obj.values().next()),
        "intervals" => value
            .as_object()
            .and_then(|obj| obj.iter().find(|(k, _)| *k != "boost").map(|(_, v)| v)),
        _ => Some(value),
    };
    options
        .and_then(|o| o.get("_name"))
        .map(|label| {
            label
                .as_str()
                .ok_or_else(|| AppError::Invalid(format!("{kind}._name must be a string")))
        })
        .transpose()
}

impl CompiledQuery {
    pub(in crate::engine) fn has_names(&self) -> bool {
        !self.names.is_empty()
    }

    /// Results follow the caller's address order, including duplicate addresses.
    pub(in crate::engine) fn matched_queries(
        &self,
        searcher: &Searcher,
        addresses: impl Iterator<Item = DocAddress>,
    ) -> Result<Vec<Vec<Arc<str>>>> {
        let mut page: Vec<_> = addresses.enumerate().collect();
        if page.is_empty() {
            return Ok(Vec::new());
        }
        let mut matches = vec![Vec::new(); page.len()];
        // One forward-only scorer per name and segment keeps broad inverted
        // ranges on their candidate-driven path.
        page.sort_unstable_by_key(|(_, addr)| *addr);
        for (name, query) in &self.names {
            let weight = query.weight(EnableScoring::disabled_from_searcher(searcher))?;
            for segment in page.chunk_by(|a, b| a.1.segment_ord == b.1.segment_ord) {
                let first = segment[0].1;
                let reader = searcher.segment_reader(first.segment_ord);
                let (mut result, mut scorer) = weight.scorer_danger(reader, first.doc_id, 1.0)?;
                let mut previous = first.doc_id;
                for &(slot, addr) in segment {
                    // A group head may also be an inner hit. Only seek to
                    // strictly increasing targets and honor the lower bound.
                    if matches!(result, SeekDangerResult::SeekLowerBound(next) if next > addr.doc_id)
                    {
                        continue;
                    }
                    if addr.doc_id > previous {
                        result = scorer.seek_danger(addr.doc_id);
                        previous = addr.doc_id;
                    }
                    if result == SeekDangerResult::Found {
                        matches[slot].push(Arc::clone(name));
                    }
                }
            }
        }
        self.check_runtime_error()?;
        Ok(matches)
    }
}
