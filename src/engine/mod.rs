pub mod agg;
mod catalog;
mod coordinator;
mod documents;
pub mod fast_field_cache;
pub mod highlight;
pub mod index;
pub mod query;
mod request;
mod result;
mod routing;
pub mod schema;
pub mod scroll;
pub mod search;
pub mod tokenizer;
pub mod tz;
pub mod writer;

pub use catalog::{validate_index_name, AliasOp, CreateIndexRequest};
pub use documents::{
    BulkItem, CountResult, DeleteByQueryResult, DocumentRead, Operation, WriteOutcome, WriteResult,
};
pub use request::{SearchRequest, TrackTotalHits};
pub use result::{SearchResponse, TotalHits};
pub use routing::BulkRequest;

use catalog::Catalog;
use std::path::Path;
use std::sync::Arc;

use crate::config::{DataConfig, WriterConfig};
use crate::error::Result;
use scroll::ScrollManager;
use serde_json::{json, Value};

#[derive(Clone)]
pub struct Engine {
    catalog: Arc<Catalog>,
    data_cfg: DataConfig,
    scrolls: Arc<ScrollManager>,
}

impl Engine {
    pub fn open(data_cfg: DataConfig, writer_cfg: WriterConfig) -> Result<Self> {
        Ok(Self {
            catalog: Arc::new(Catalog::open(&data_cfg, writer_cfg)?),
            data_cfg,
            scrolls: Arc::new(ScrollManager::new()),
        })
    }

    pub async fn shutdown(&self) {
        self.scrolls.clear_all();
        for idx in self.catalog.shutdown_targets().await {
            if let Err(e) = idx.shutdown().await {
                tracing::error!(index = %idx.name, error = %e, "error shutting down index");
            }
        }
    }

    pub async fn health(&self) -> (bool, Value) {
        let mut ready = true;
        let mut issues = Vec::new();

        if !self.data_cfg.required_file.is_empty()
            && !Path::new(&self.data_cfg.required_file).exists()
        {
            ready = false;
            issues.push(format!(
                "required_file missing: {}",
                self.data_cfg.required_file
            ));
        }

        let infos = self.list_index_infos().await;
        for expected in &self.data_cfg.expected_indexes {
            let ok = infos
                .iter()
                .any(|i| &i.name == expected && i.state == index::IndexStatus::Open);
            if !ok {
                ready = false;
                issues.push(format!("expected index '{expected}' missing or closed"));
            }
        }

        let status = if ready { "green" } else { "red" };
        let body = json!({
            "status": status,
            "ready": ready,
            "index_count": infos.len(),
            "issues": issues,
        });
        (ready, body)
    }
}
