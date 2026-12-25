//! Parse Elasticsearch mappings and validate index sorting against the compiled fields.

use std::collections::{BTreeMap, HashSet};

use serde_json::Value;
use tantivy::index::{IndexSortByField, Order};

use super::{
    extract_custom_analyzers, extract_lowercase_normalizers, resolve_analyzer_name, Analyzer,
    CompiledSchema, FieldKind, FieldSpec, IndexSchemaSpec,
};
use crate::error::{AppError, Result};

impl CompiledSchema {
    pub fn from_es_definition(settings: Option<&Value>, mappings: Option<&Value>) -> Result<Self> {
        let lowercase_normalizers = extract_lowercase_normalizers(settings);
        let custom_analyzers = extract_custom_analyzers(settings);
        let mut fields = BTreeMap::new();

        let dynamic_setting = mappings
            .and_then(|m| m.get("dynamic"))
            .and_then(|v| match v {
                Value::Bool(b) => Some(*b),
                Value::String(s) => Some(s != "false" && s != "strict"),
                _ => None,
            });

        let root_analyzer = mappings
            .and_then(|m| m.get("analyzer"))
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());

        if let Some(props) = mappings
            .and_then(|m| m.get("properties"))
            .and_then(|p| p.as_object())
        {
            parse_properties(
                props,
                "",
                &lowercase_normalizers,
                &custom_analyzers,
                root_analyzer.as_deref(),
                &mut fields,
            )?;
        }

        // Enable a Tantivy JSON catch-all field only when no explicit properties were
        // defined (schemaless index) and dynamic indexing is not disabled.
        let dynamic_json = fields.is_empty() && dynamic_setting.unwrap_or(true);

        let spec = IndexSchemaSpec {
            fields,
            dynamic_json,
        };
        Ok(Self::from_spec(spec))
    }
}

fn parse_properties(
    props: &serde_json::Map<String, Value>,
    prefix: &str,
    lowercase_normalizers: &HashSet<String>,
    custom_analyzers: &BTreeMap<String, Analyzer>,
    default_analyzer: Option<&str>,
    out: &mut BTreeMap<String, FieldSpec>,
) -> Result<()> {
    for (name, raw_def) in props {
        let def = raw_def.as_object().ok_or_else(|| {
            AppError::Invalid(format!("mapping property '{name}' must be an object"))
        })?;
        let full_path = if prefix.is_empty() {
            name.clone()
        } else {
            format!("{prefix}.{name}")
        };

        let field_type = def.get("type").and_then(|v| v.as_str());
        let sub_default_analyzer = def
            .get("analyzer")
            .and_then(|v| v.as_str())
            .or(default_analyzer);

        if let Some(sub_props) = def.get("properties").and_then(|p| p.as_object()) {
            // Object or nested field: flatten into dotted field paths.
            parse_properties(
                sub_props,
                &full_path,
                lowercase_normalizers,
                custom_analyzers,
                sub_default_analyzer,
                out,
            )?;
            if field_type.is_none() || matches!(field_type, Some("object" | "nested")) {
                continue;
            }
        }

        let Some(ft) = field_type else {
            continue;
        };

        if matches!(ft, "object" | "nested") {
            continue;
        }

        let spec = parse_leaf_field(
            &full_path,
            &full_path,
            ft,
            def,
            lowercase_normalizers,
            custom_analyzers,
            default_analyzer,
        )?;
        out.insert(full_path.clone(), spec);

        // Multi-fields (e.g., category.keyword, name.keyword_case_insensitive)
        if let Some(multi) = def.get("fields").and_then(|f| f.as_object()) {
            for (sub_name, sub_raw) in multi {
                let sub_def = sub_raw.as_object().ok_or_else(|| {
                    AppError::Invalid(format!(
                        "multi-field '{full_path}.{sub_name}' must be an object"
                    ))
                })?;
                let sub_type = sub_def
                    .get("type")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| {
                        AppError::Invalid(format!(
                            "multi-field '{full_path}.{sub_name}' requires a type"
                        ))
                    })?;
                let sub_path = format!("{full_path}.{sub_name}");
                let sub_spec = parse_leaf_field(
                    &sub_path,
                    &full_path,
                    sub_type,
                    sub_def,
                    lowercase_normalizers,
                    custom_analyzers,
                    default_analyzer,
                )?;
                out.insert(sub_path, sub_spec);
            }
        }
    }
    Ok(())
}

fn parse_leaf_field(
    index_path: &str,
    source_path: &str,
    field_type: &str,
    def: &serde_json::Map<String, Value>,
    lowercase_normalizers: &HashSet<String>,
    custom_analyzers: &BTreeMap<String, Analyzer>,
    default_analyzer: Option<&str>,
) -> Result<FieldSpec> {
    let indexed = def.get("index").and_then(|v| v.as_bool()).unwrap_or(true);
    let ignore_above = def
        .get("ignore_above")
        .and_then(|v| v.as_u64())
        .unwrap_or(0) as usize;

    match field_type {
        "text" => {
            let raw_analyzer = def
                .get("analyzer")
                .and_then(|v| v.as_str())
                .or(default_analyzer)
                .unwrap_or("standard");
            let analyzer = resolve_analyzer_name(raw_analyzer, custom_analyzers)?;
            let positions = def
                .get("include_term_vectors")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            let fast = def
                .get("doc_values")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            Ok(FieldSpec {
                index_path: index_path.to_string(),
                source_path: source_path.to_string(),
                kind: FieldKind::Text,
                indexed,
                fast,
                positions,
                analyzer: Some(analyzer),
                lowercase_normalizer: false,
                ignore_above: 0,
            })
        }
        "keyword" => {
            let fast = def
                .get("doc_values")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            let lowercase_normalizer = def
                .get("normalizer")
                .and_then(|v| v.as_str())
                .map(|n| lowercase_normalizers.contains(n))
                .unwrap_or(false);
            Ok(FieldSpec {
                index_path: index_path.to_string(),
                source_path: source_path.to_string(),
                kind: FieldKind::Keyword,
                indexed,
                fast,
                positions: false,
                analyzer: None,
                lowercase_normalizer,
                ignore_above,
            })
        }
        "long" | "integer" | "short" | "byte" => {
            let fast = def
                .get("doc_values")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            Ok(FieldSpec {
                index_path: index_path.to_string(),
                source_path: source_path.to_string(),
                kind: FieldKind::I64,
                indexed,
                fast,
                positions: false,
                analyzer: None,
                lowercase_normalizer: false,
                ignore_above: 0,
            })
        }
        "double" | "float" | "half_float" | "scaled_float" | "numeric" | "number" => {
            let fast = def
                .get("doc_values")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            Ok(FieldSpec {
                index_path: index_path.to_string(),
                source_path: source_path.to_string(),
                kind: FieldKind::F64,
                indexed,
                fast,
                positions: false,
                analyzer: None,
                lowercase_normalizer: false,
                ignore_above: 0,
            })
        }
        "boolean" => {
            let fast = def
                .get("doc_values")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            Ok(FieldSpec {
                index_path: index_path.to_string(),
                source_path: source_path.to_string(),
                kind: FieldKind::Bool,
                indexed,
                fast,
                positions: false,
                analyzer: None,
                lowercase_normalizer: false,
                ignore_above: 0,
            })
        }
        "date" | "datetime" => {
            let fast = def
                .get("doc_values")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            Ok(FieldSpec {
                index_path: index_path.to_string(),
                source_path: source_path.to_string(),
                kind: FieldKind::Date,
                indexed,
                fast,
                positions: false,
                analyzer: None,
                lowercase_normalizer: false,
                ignore_above: 0,
            })
        }
        other => Err(AppError::Invalid(format!(
            "unsupported field type '{other}' on field '{index_path}'"
        ))),
    }
}

/// Extract and validate Elasticsearch `index.sort.field` / `index.sort.order`
/// settings into a Tantivy [`IndexSortByField`].
///
/// Accepts both nested (`settings.index.sort.{field,order}`, `settings.sort.{field,order}`)
/// and dotted (`settings.index."sort.field"`, `settings."index.sort.field"`, `settings."sort.field"`)
/// forms, with string or single-element array values.
pub fn extract_index_sort(
    settings: Option<&Value>,
    schema: &CompiledSchema,
) -> Result<Option<IndexSortByField>> {
    let Some(root) = settings.and_then(Value::as_object) else {
        return Ok(None);
    };

    let mut field_raw: Option<&Value> = None;
    let mut order_raw: Option<&Value> = None;

    fn set_opt<'a>(slot: &mut Option<&'a Value>, key: &str, val: &'a Value) -> Result<()> {
        if slot.is_some() {
            return Err(AppError::Invalid(format!(
                "duplicate index.sort.{key} setting"
            )));
        }
        *slot = Some(val);
        Ok(())
    }

    fn visit_sort_obj<'a>(
        obj: &'a serde_json::Map<String, Value>,
        field_raw: &mut Option<&'a Value>,
        order_raw: &mut Option<&'a Value>,
    ) -> Result<()> {
        for (k, v) in obj {
            match k.as_str() {
                "field" => set_opt(field_raw, "field", v)?,
                "order" => set_opt(order_raw, "order", v)?,
                other => {
                    return Err(AppError::Invalid(format!(
                        "unsupported index.sort option '{other}'"
                    )));
                }
            }
        }
        Ok(())
    }

    for (k, v) in root {
        match k.as_str() {
            "index.sort.field" | "sort.field" => set_opt(&mut field_raw, "field", v)?,
            "index.sort.order" | "sort.order" => set_opt(&mut order_raw, "order", v)?,
            "index.sort" | "sort" => {
                let obj = v.as_object().ok_or_else(|| {
                    AppError::Invalid("index.sort setting must be an object".into())
                })?;
                visit_sort_obj(obj, &mut field_raw, &mut order_raw)?;
            }
            other if other.starts_with("index.sort.") || other.starts_with("sort.") => {
                let opt = other
                    .strip_prefix("index.sort.")
                    .or_else(|| other.strip_prefix("sort."))
                    .unwrap_or(other);
                return Err(AppError::Invalid(format!(
                    "unsupported index.sort option '{opt}'"
                )));
            }
            "index" => {
                if let Some(idx_obj) = v.as_object() {
                    for (ik, iv) in idx_obj {
                        match ik.as_str() {
                            "sort.field" => set_opt(&mut field_raw, "field", iv)?,
                            "sort.order" => set_opt(&mut order_raw, "order", iv)?,
                            "sort" => {
                                let obj = iv.as_object().ok_or_else(|| {
                                    AppError::Invalid("index.sort setting must be an object".into())
                                })?;
                                visit_sort_obj(obj, &mut field_raw, &mut order_raw)?;
                            }
                            other if other.starts_with("sort.") => {
                                let opt = other.strip_prefix("sort.").unwrap_or(other);
                                return Err(AppError::Invalid(format!(
                                    "unsupported index.sort option '{opt}'"
                                )));
                            }
                            _ => {}
                        }
                    }
                }
            }
            _ => {}
        }
    }

    let parse_single_str = |raw: &Value, key: &str| -> Result<String> {
        match raw {
            Value::String(s) if !s.trim().is_empty() => Ok(s.trim().to_owned()),
            Value::Array(items) if items.len() == 1 => match &items[0] {
                Value::String(s) if !s.trim().is_empty() => Ok(s.trim().to_owned()),
                _ => Err(AppError::Invalid(format!(
                    "index.sort.{key} must be a non-empty string"
                ))),
            },
            Value::Array(items) if items.len() > 1 => Err(AppError::Invalid(
                "index.sort supports only a single sort field".into(),
            )),
            _ => Err(AppError::Invalid(format!(
                "index.sort.{key} must be a non-empty string"
            ))),
        }
    };

    let Some(raw_field) = field_raw else {
        if order_raw.is_some() {
            return Err(AppError::Invalid(
                "index.sort.order requires index.sort.field".into(),
            ));
        }
        return Ok(None);
    };

    let field = parse_single_str(raw_field, "field")?;
    let order = match order_raw {
        None => Order::Asc,
        Some(raw_order) => {
            let s = parse_single_str(raw_order, "order")?;
            if s.eq_ignore_ascii_case("asc") {
                Order::Asc
            } else if s.eq_ignore_ascii_case("desc") {
                Order::Desc
            } else {
                return Err(AppError::Invalid(format!(
                    "invalid index.sort.order '{s}'; expected 'asc' or 'desc'"
                )));
            }
        }
    };

    let spec = schema.field_spec(&field).ok_or_else(|| {
        AppError::Invalid(format!(
            "index.sort.field '{field}' must be an explicitly mapped field"
        ))
    })?;
    if !spec.fast {
        return Err(AppError::Invalid(format!(
            "index.sort.field '{field}' must have doc_values enabled"
        )));
    }
    match spec.kind {
        FieldKind::I64 | FieldKind::F64 | FieldKind::Date | FieldKind::Keyword => {}
        FieldKind::Text | FieldKind::Bool => {
            return Err(AppError::Invalid(format!(
                "index.sort.field '{field}' of type {:?} is not supported for index sorting",
                spec.kind
            )));
        }
    }

    Ok(Some(IndexSortByField { field, order }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn extract_index_sort_parses_es_forms_and_rejects_invalid_options() -> Result<()> {
        let mappings = json!({
            "properties": {
                "timestamp": { "type": "date" },
                "company_id": { "type": "long" },
                "no_dv": { "type": "long", "doc_values": false },
                "flag": { "type": "boolean" },
                "body": { "type": "text" },
                "severity": { "type": "keyword" }
            }
        });
        let schema = CompiledSchema::from_es_definition(None, Some(&mappings))?;

        // All accepted ES shapes.
        for (settings, expected_field, expected_order) in [
            (
                json!({ "index": { "sort": { "field": "timestamp", "order": "desc" } } }),
                "timestamp",
                Order::Desc,
            ),
            (
                json!({ "index": { "sort.field": "timestamp", "sort.order": "DESC" } }),
                "timestamp",
                Order::Desc,
            ),
            (
                json!({ "index.sort.field": "company_id", "index.sort.order": "asc" }),
                "company_id",
                Order::Asc,
            ),
            (
                json!({ "sort": { "field": ["severity"], "order": ["desc"] } }),
                "severity",
                Order::Desc,
            ),
            (
                json!({ "index.sort.field": "timestamp" }),
                "timestamp",
                Order::Asc,
            ),
        ] {
            let parsed = extract_index_sort(Some(&settings), &schema)?
                .expect("expected index sort to be parsed");
            assert_eq!(parsed.field, expected_field);
            assert_eq!(parsed.order, expected_order);
        }

        // Absent sort returns None.
        assert!(extract_index_sort(Some(&json!({ "number_of_shards": 1 })), &schema)?.is_none());

        // Invalid / unsupported inputs must fail loudly.
        for bad in [
            json!({ "index.sort.field": ["timestamp", "company_id"] }),
            json!({ "index.sort.order": "desc" }),
            json!({ "index.sort.field": "timestamp", "index.sort.order": "sideways" }),
            json!({ "index.sort.field": "timestamp", "index.sort.missing": "_last" }),
            json!({ "index": { "sort": { "field": "timestamp", "mode": "min" } } }),
            json!({ "index.sort.field": "timestamp", "index": { "sort.field": "timestamp" } }),
            json!({ "index.sort.field": "unmapped_field" }),
            json!({ "index.sort.field": "no_dv" }),
            json!({ "index.sort.field": "flag" }),
            json!({ "index.sort.field": "body" }),
        ] {
            assert!(
                extract_index_sort(Some(&bad), &schema).is_err(),
                "expected error for {bad}"
            );
        }
        Ok(())
    }
}
