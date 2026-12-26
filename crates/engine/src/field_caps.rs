//! Report mapping capabilities, independent of the extra fast columns used
//! internally by some collectors.
use std::collections::{BTreeMap, BTreeSet};

use serde_json::{json, Value};

use super::schema::{FIELD_ID, FIELD_SOURCE};
use super::wildcard::wildcard_matches;
use super::{Engine, IndexSelection};
use crate::error::Result;

#[derive(Default)]
struct Capabilities<'a> {
    indices: Vec<&'a str>,
    non_searchable: Vec<&'a str>,
    non_aggregatable: Vec<&'a str>,
}

impl<'a> Capabilities<'a> {
    fn add(&mut self, index: &'a str, searchable: bool, aggregatable: bool) {
        self.indices.push(index);
        if !searchable {
            self.non_searchable.push(index);
        }
        if !aggregatable {
            self.non_aggregatable.push(index);
        }
    }

    fn response(&self, kind: &str, multiple_types: bool) -> Value {
        let mut result = json!({
            "type": kind,
            "metadata_field": matches!(kind, FIELD_ID | FIELD_SOURCE),
            "searchable": self.non_searchable.is_empty(),
            "aggregatable": self.non_aggregatable.is_empty(),
        });
        if multiple_types {
            result["indices"] = json!(self.indices);
        }
        for (key, excluded) in [
            ("non_searchable_indices", &self.non_searchable),
            ("non_aggregatable_indices", &self.non_aggregatable),
        ] {
            if !excluded.is_empty() && excluded.len() < self.indices.len() {
                result[key] = json!(excluded);
            }
        }
        result
    }
}

// The compiled schema widens all integers to i64 and flattens objects.
// Recover the declared ES type names from the persisted mapping.
fn mapped_types<'a>(props: &'a Value, prefix: &str, types: &mut BTreeMap<String, &'a str>) {
    let Some(props) = props.as_object() else {
        return;
    };
    for (name, mapping) in props {
        let path = format!("{prefix}{name}");
        let child = format!("{path}.");
        mapped_types(&mapping["properties"], &child, types);
        mapped_types(&mapping["fields"], &child, types);
        if let Some(kind) = mapping["type"].as_str() {
            types.insert(path, kind);
        } else if mapping["properties"].is_object() {
            types.insert(path, "object");
        }
    }
}

impl Engine {
    /// Report searchable and aggregatable field types matching the supplied wildcard patterns.
    ///
    /// # Errors
    ///
    /// Returns an error if the index selection cannot be resolved.
    pub async fn field_caps(
        &self,
        selection: IndexSelection<'_>,
        patterns: &[String],
        include_unmapped: bool,
        metadata: bool,
    ) -> Result<Value> {
        let mut targets = self.search_targets(selection).await?;
        targets.sort_by(|a, b| a.name.cmp(&b.name));
        let mut indices = Vec::new();
        let mut fields = BTreeMap::<String, BTreeMap<String, Capabilities>>::new();
        for target in &targets {
            let definition = target.definition().await;
            let mut types = BTreeMap::new();
            mapped_types(&definition.mappings["properties"], "", &mut types);
            if metadata {
                types.insert(FIELD_ID.into(), FIELD_ID);
                types.insert(FIELD_SOURCE.into(), FIELD_SOURCE);
            }
            indices.push(target.name.as_str());
            for (name, kind) in types {
                if !patterns.iter().any(|p| wildcard_matches(p, &name)) {
                    continue;
                }
                let spec = target.schema.field_spec(&name);
                let searchable = name == FIELD_ID || spec.is_some_and(|s| s.indexed || s.fast);
                let aggregatable = spec.is_some_and(|s| s.fast);
                fields
                    .entry(name)
                    .or_default()
                    .entry(kind.into())
                    .or_default()
                    .add(&target.name, searchable, aggregatable);
            }
        }
        let mut result = json!({"fields": {}, "indices": indices});
        for (field, mut types) in fields {
            if include_unmapped && targets.len() > 1 {
                let mapped: BTreeSet<_> = types
                    .values()
                    .flat_map(|c| c.indices.iter().copied())
                    .collect();
                for &index in &indices {
                    if !mapped.contains(index) {
                        types
                            .entry("unmapped".into())
                            .or_default()
                            .add(index, false, false);
                    }
                }
            }
            for (kind, caps) in &types {
                result["fields"][&field][kind] = caps.response(kind, types.len() > 1);
            }
        }
        Ok(result)
    }
}
