//! Compile the same DSL as search without opening a searcher or executing it.
use serde_json::{json, Value};
use tantivy::query::{AllQuery, EmptyQuery, TermQuery};

use super::{
    query::{compile_es_query, CompiledQuery},
    schema::{register_analyzers, CompiledSchema},
    Engine, IndexSelection,
};
use crate::error::{AppError, Result};

impl Engine {
    /// Check a query against the selected mappings without executing a search.
    ///
    /// # Errors
    ///
    /// Returns an error if the targets cannot be inspected or the worker fails. Query validity is reported in the response.
    pub async fn validate_query(
        &self,
        selection: IndexSelection<'_>,
        query: Value,
        explain: bool,
        all_shards: bool,
    ) -> Result<Value> {
        let resolved = match self.search_targets(selection).await {
            Ok(targets) if targets.is_empty() => {
                return validate_without_index(query, "_all".into()).await;
            }
            Err(AppError::IndexNotFound(name)) => return validate_without_index(query, name).await,
            other => other?,
        };
        let mut targets = Vec::with_capacity(resolved.len());
        for target in resolved {
            let index = target.query_index().await?;
            targets.push((target, index));
        }
        crate::blocking(move || {
            let count = targets.len();
            let now_ms = chrono::Utc::now().timestamp_millis();
            let explain = explain || all_shards;
            let mut valid = true;
            let mut explanations = Vec::new();
            for (target, index) in targets {
                let (ok, detail) = match super::query::compile_query(
                    &query,
                    &target.schema,
                    &index,
                    None,
                    false,
                    now_ms,
                ) {
                    Ok(compiled) => (
                        true,
                        explain.then(|| compiled.description(&target.schema, &query)),
                    ),
                    Err(AppError::QueryShard(message)) => (false, explain.then_some(message)),
                    Err(error) => return Err(error),
                };
                valid &= ok;
                if let Some(detail) = detail {
                    let mut entry = json!({"index":target.name, "valid":ok});
                    if all_shards {
                        entry["shard"] = json!(0);
                    }
                    entry[if ok { "explanation" } else { "error" }] = detail.into();
                    explanations.push(entry);
                }
            }
            let mut response =
                json!({"valid":valid,"_shards":{"total":count,"successful":count,"failed":0}});
            if !explanations.is_empty() {
                response["explanations"] = Value::Array(explanations);
            }
            Ok(response)
        })
        .await
    }
}

// Elasticsearch parses the DSL before resolving indices. Give the compiler
// an empty mapping on this error path only. Shard errors require a real target.
async fn validate_without_index(query: Value, name: String) -> Result<Value> {
    crate::blocking(move || {
        let schema = CompiledSchema::from_es_definition(None, None)?;
        let index = tantivy::Index::builder()
            .schema(schema.tantivy_schema.clone())
            .create_in_ram()?;
        register_analyzers(&index);
        match compile_es_query(&query, &schema, &index) {
            Ok(_) | Err(AppError::QueryShard(_)) => Err(AppError::IndexNotFound(name)),
            Err(error) => Err(error),
        }
    })
    .await
}

impl CompiledQuery {
    /// A bounded summary of compiled terms. Do not build a weight, enumerate
    /// the term dictionary, or expose internal query debug representations.
    fn description(&self, schema: &CompiledSchema, raw: &Value) -> String {
        if self.query.is::<AllQuery>() {
            return "*:*".into();
        }
        if self.query.is::<EmptyQuery>() {
            return "MatchNoDocsQuery".into();
        }
        let mut terms = Vec::new();
        self.query.query_terms(&mut |term, _| {
            if terms.len() >= 16 || term.field() == schema.exists_field {
                return;
            }
            let name = schema.tantivy_schema.get_field_name(term.field());
            let value = term.value();
            if let Some(text) = value.as_str() {
                terms.push(format!("{name}:{text}"));
            } else if let Some(number) = value.as_i64() {
                terms.push(format!("{name}:{number}"));
            }
        });
        let kind = raw
            .as_object()
            .and_then(|o| o.keys().next())
            .map_or("query", String::as_str);
        if terms.is_empty() {
            format!("compiled {kind} query")
        } else if self.query.is::<TermQuery>() || kind == "match" {
            terms.join(" ")
        } else {
            format!("{kind} terms [{}]", terms.join(" "))
        }
    }
}
