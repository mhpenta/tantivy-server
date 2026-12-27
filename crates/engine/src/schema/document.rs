//! Build documents from JSON values and track the field paths present in each document.

#[cfg(any(test, feature = "server-support"))]
mod stream;

use std::borrow::Cow;
use std::collections::HashSet;

use bytes::Bytes;
use serde::Deserialize;
use serde_json::Value;
use tantivy::collector::TopDocs;
use tantivy::query::TermQuery;
use tantivy::schema::{Field, OwnedValue};
use tantivy::schema::{IndexRecordOption, Value as TantivyValue};
use tantivy::{Searcher, TantivyDocument, Term};

use super::{
    parse_date_leaf, CompiledSchema, DateValue, DayBoundary, FieldKind, FieldSpec, SourcePath,
};
use crate::error::{AppError, Result};
use crate::source_extract::JsonLeaf;

#[cfg(feature = "server-support")]
pub(crate) use stream::validate_document_json;

impl CompiledSchema {
    /// Read the committed source by ID. Both point lookups and the writer's
    /// pending-document overlay fall back to this same stored representation.
    pub(crate) fn read_document<T: serde::de::DeserializeOwned>(
        &self,
        searcher: &Searcher,
        id: &str,
    ) -> Result<Option<T>> {
        let term = Term::from_field_text(self.id_field, id);
        let q = TermQuery::new(term, IndexRecordOption::Basic);
        let top = searcher.search(&q, &TopDocs::with_limit(1).order_by_score())?;
        let Some((_, addr)) = top.first() else {
            return Ok(None);
        };
        let doc: TantivyDocument = searcher.doc(*addr)?;
        let raw = doc
            .get_first(self.source_field)
            .and_then(|v| v.as_str())
            .ok_or_else(|| AppError::Internal("missing stored source".into()))?;
        let parsed = serde_json::from_str(raw).map_err(AppError::StoredJson)?;
        Ok(Some(parsed))
    }

    /// Convert a JSON document + ID into a `TantivyDocument` ready for indexing.
    #[cfg(test)]
    pub(crate) fn build_document(&self, id: &str, source: &Value) -> Result<TantivyDocument> {
        self.build_document_with_source(id, source)
            .map(|(doc, _)| doc)
    }

    pub(crate) fn build_document_with_source(
        &self,
        id: &str,
        source: &Value,
    ) -> Result<(TantivyDocument, Bytes)> {
        let obj = source
            .as_object()
            .ok_or_else(|| AppError::Invalid("document source must be a JSON object".into()))?;

        let raw_source = serde_json::to_string(source).map_err(AppError::SerializeJson)?;
        let mut doc = TantivyDocument::with_capacity(self.doc_capacity(raw_source.len()));
        doc.add_text(self.id_field, id);
        doc.add_text(self.source_field, &raw_source);

        if let Some(dyn_field) = self.dynamic_field {
            if let Ok(owned) = OwnedValue::deserialize(source) {
                doc.add_field_value(dyn_field, &owned);
            }
            let mut exists_paths = HashSet::with_capacity(obj.len());
            self.index_object_dynamic(obj, "", &mut doc, &mut exists_paths)?;
            for path in exists_paths {
                doc.add_text(self.exists_field, &path);
            }
            return Ok((doc, Bytes::from(raw_source)));
        }

        let mut exists = ExistsTracker::new(self.exists_path_names.len());
        self.index_object_mapped(obj, "", &mut doc, &mut exists)?;
        exists.emit(&self.exists_path_names, self.exists_field, &mut doc);

        Ok((doc, Bytes::from(raw_source)))
    }

    #[inline]
    fn doc_capacity(&self, raw_len: usize) -> usize {
        // `_source` plus extracted field values (roughly 2x raw JSON for text-heavy docs).
        raw_len.saturating_mul(2).saturating_add(128)
    }

    fn index_object_dynamic<'a>(
        &self,
        map: &'a serde_json::Map<String, Value>,
        prefix: &str,
        doc: &mut TantivyDocument,
        exists: &mut HashSet<Cow<'a, str>>,
    ) -> Result<bool> {
        let mut present = false;
        for (key, value) in map {
            if value.is_null() || matches!(value, Value::Array(items) if items.is_empty()) {
                continue;
            }
            let path = if prefix.is_empty() {
                Cow::Borrowed(key.as_str())
            } else {
                Cow::Owned(format!("{prefix}.{key}"))
            };
            if self.index_value_dynamic(&path, value, doc, exists)? {
                exists.insert(path);
                present = true;
            }
        }
        Ok(present)
    }

    fn index_value_dynamic<'a>(
        &self,
        path: &str,
        value: &'a Value,
        doc: &mut TantivyDocument,
        exists: &mut HashSet<Cow<'a, str>>,
    ) -> Result<bool> {
        match value {
            Value::Null => Ok(false),
            Value::Array(items) => {
                let mut present = false;
                for item in items {
                    present |= self.index_value_dynamic(path, item, doc, exists)?;
                }
                Ok(present)
            }
            Value::Object(map) => self.index_object_dynamic(map, path, doc, exists),
            leaf => {
                if let Some(mapping) = self.source_lookup.get(path) {
                    add_mapped_value(doc, mapping, leaf)?;
                }
                Ok(true)
            }
        }
    }

    fn index_object_mapped(
        &self,
        map: &serde_json::Map<String, Value>,
        prefix: &str,
        doc: &mut TantivyDocument,
        exists: &mut ExistsTracker,
    ) -> Result<bool> {
        let mut present = false;
        let mut path_buf = String::new();
        for (key, value) in map {
            if value.is_null() || matches!(value, Value::Array(items) if items.is_empty()) {
                continue;
            }
            let path: &str = if prefix.is_empty() {
                key.as_str()
            } else {
                path_buf.clear();
                path_buf.push_str(prefix);
                path_buf.push('.');
                path_buf.push_str(key);
                &path_buf
            };
            let Some(mapping) = self.source_lookup.get(path) else {
                continue;
            };
            if self.index_value_mapped(path, mapping, value, doc, exists)? {
                exists.mark(mapping.exists_id);
                present = true;
            }
        }
        Ok(present)
    }

    fn index_value_mapped(
        &self,
        path: &str,
        mapping: &SourcePath,
        value: &Value,
        doc: &mut TantivyDocument,
        exists: &mut ExistsTracker,
    ) -> Result<bool> {
        match value {
            Value::Null => Ok(false),
            Value::Array(items) => {
                let mut present = false;
                for item in items {
                    present |= self.index_value_mapped(path, mapping, item, doc, exists)?;
                }
                Ok(present)
            }
            Value::Object(map) => {
                if mapping.is_prefix {
                    self.index_object_mapped(map, path, doc, exists)
                } else {
                    Ok(false)
                }
            }
            leaf => add_mapped_value(doc, mapping, leaf),
        }
    }
}

/// Zero-allocation bitset for tracking deduplicated `_exists` field paths on mapped schemas.
enum ExistsTracker {
    Inline(u64),
    Large(Vec<u64>),
}

impl ExistsTracker {
    #[inline]
    fn new(num_paths: usize) -> Self {
        if num_paths <= 64 {
            Self::Inline(0)
        } else {
            Self::Large(vec![0; num_paths.div_ceil(64)])
        }
    }

    #[inline]
    fn mark(&mut self, id: usize) {
        match self {
            Self::Inline(mask) => *mask |= 1u64 << id,
            Self::Large(words) => words[id / 64] |= 1u64 << (id % 64),
        }
    }

    fn emit(&self, names: &[String], field: Field, doc: &mut TantivyDocument) {
        match self {
            Self::Inline(mut mask) => {
                while mask != 0 {
                    let idx = mask.trailing_zeros() as usize;
                    doc.add_text(field, &names[idx]);
                    mask &= mask - 1;
                }
            }
            Self::Large(words) => {
                for (word_idx, &word) in words.iter().enumerate() {
                    let mut mask = word;
                    while mask != 0 {
                        let idx = word_idx * 64 + mask.trailing_zeros() as usize;
                        doc.add_text(field, &names[idx]);
                        mask &= mask - 1;
                    }
                }
            }
        }
    }
}

#[cold]
fn format_leaf_for_error(leaf: JsonLeaf<'_>) -> String {
    match leaf {
        JsonLeaf::Str(s) => serde_json::to_string(s).unwrap_or_else(|_| format!("\"{s}\"")),
        _ => leaf_as_text(leaf).into_owned(),
    }
}

fn leaf_as_text(leaf: JsonLeaf<'_>) -> Cow<'_, str> {
    match leaf {
        JsonLeaf::Str(s) => Cow::Borrowed(s),
        JsonLeaf::Bool(b) => Cow::Borrowed(if b { "true" } else { "false" }),
        JsonLeaf::I64(n) => Cow::Owned(n.to_string()),
        JsonLeaf::U64(n) => Cow::Owned(n.to_string()),
        JsonLeaf::F64(n) => Cow::Owned(Value::from(n).to_string()),
    }
}

fn add_mapped_value(
    doc: &mut TantivyDocument,
    mapping: &SourcePath,
    value: &Value,
) -> Result<bool> {
    let Some(leaf) = JsonLeaf::from_value(value) else {
        return Ok(false);
    };
    add_mapped_leaf(doc, &mapping.targets, leaf)
}

#[inline]
fn add_mapped_leaf(
    doc: &mut TantivyDocument,
    targets: &[(FieldSpec, Field)],
    leaf: JsonLeaf<'_>,
) -> Result<bool> {
    let before = doc.len();
    for (spec, field) in targets {
        add_json_leaf(doc, *field, spec, leaf)?;
    }
    Ok(doc.len() > before)
}

fn add_json_leaf(
    doc: &mut TantivyDocument,
    field: Field,
    spec: &FieldSpec,
    leaf: JsonLeaf<'_>,
) -> Result<()> {
    match spec.kind {
        FieldKind::Text | FieldKind::Keyword => {
            // Strings are already borrowed from the JSON input. Only scalar
            // coercion and keyword normalization can require owned storage.
            let text = leaf_as_text(leaf);
            if spec.kind == FieldKind::Keyword && !spec.keyword.accepts(&text) {
                return Ok(());
            }
            let text = spec.keyword.normalize(text);
            doc.add_text(field, text.as_ref());
        }
        FieldKind::I64 => {
            let n = leaf.as_i64().ok_or_else(|| {
                AppError::Invalid(format!(
                    "field '{}' expects integer, got {}",
                    spec.index_path,
                    format_leaf_for_error(leaf)
                ))
            })?;
            doc.add_i64(field, n);
        }
        FieldKind::F64 => {
            let n = leaf.as_f64().ok_or_else(|| {
                AppError::Invalid(format!(
                    "field '{}' expects number, got {}",
                    spec.index_path,
                    format_leaf_for_error(leaf)
                ))
            })?;
            doc.add_f64(field, n);
        }
        FieldKind::Bool => {
            let b = match leaf {
                JsonLeaf::Bool(b) => b,
                JsonLeaf::Str(s) if s.eq_ignore_ascii_case("true") => true,
                JsonLeaf::Str(s) if s.eq_ignore_ascii_case("false") => false,
                _ => {
                    return Err(AppError::Invalid(format!(
                        "field '{}' expects boolean, got {}",
                        spec.index_path,
                        format_leaf_for_error(leaf)
                    )))
                }
            };
            doc.add_bool(field, b);
        }
        FieldKind::Date => {
            if let JsonLeaf::Str(s) = leaf {
                if s.trim().is_empty() {
                    return Ok(());
                }
            }
            let dt = parse_date_leaf(leaf, DayBoundary::Start)
                .map(DateValue::resolve)
                .ok_or_else(|| {
                    AppError::Invalid(format!(
                        "field '{}' invalid date value {}",
                        spec.index_path,
                        format_leaf_for_error(leaf)
                    ))
                })?;
            doc.add_date(field, dt);
        }
    }
    Ok(())
}

pub(crate) fn value_as_text(val: &Value) -> Option<Cow<'_, str>> {
    JsonLeaf::from_value(val).map(leaf_as_text)
}

pub(crate) fn value_as_i64(val: &Value) -> Option<i64> {
    JsonLeaf::from_value(val)?.as_i64()
}

pub(crate) fn value_as_f64(val: &Value) -> Option<f64> {
    JsonLeaf::from_value(val)?.as_f64()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    type TestResult = std::result::Result<(), Box<dyn std::error::Error>>;

    #[test]
    fn scalar_text_borrows_existing_strings() {
        let value = json!("Annual Report");
        assert!(matches!(value_as_text(&value), Some(Cow::Borrowed(_))));
        assert_eq!(value_as_text(&value).as_deref(), Some("Annual Report"));
        assert!(value_as_text(&Value::Null).is_none());
    }

    #[test]
    fn exists_paths_are_unique_without_dropping_array_values() -> Result<()> {
        let mappings = json!({"properties": {
            "reports": {"properties": {"form": {"type": "keyword"}}}
        }});
        let schema = CompiledSchema::from_es_definition(None, Some(&mappings))?;
        let source = json!({
            "reports": [{"form": ["10-X", null, "10-Y"]}, {"form": "10-X"}],
            "reports.form": "8-X",
            "missing": null,
            "empty_array": [],
            "empty_object": {},
            "only_nulls": [null]
        });
        let doc = schema.build_document("1", &source)?;
        let mut paths = doc
            .get_all(schema.exists_field)
            .map(|v| v.as_str().unwrap())
            .collect::<Vec<_>>();
        paths.sort_unstable();
        assert_eq!(paths, ["reports", "reports.form"]);

        let forms = doc
            .get_all(schema.field_handle("reports.form").unwrap())
            .map(|v| v.as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(forms, ["10-X", "10-Y", "10-X", "8-X"]);
        Ok(())
    }

    #[test]
    fn mapped_paths_share_prefixes_across_multiple_exists_words() -> TestResult {
        let properties: serde_json::Map<_, _> = (0..70)
            .map(|i| (format!("field{i:02}"), json!({"type":"long"})))
            .collect();
        let mappings = json!({"properties":{"outer":{"properties":properties}}});
        let schema = CompiledSchema::from_es_definition(None, Some(&mappings))?;
        let source =
            json!({"outer":[{"field00":1}, {"field69":2}, {"ignored":true}], "outer.field69":3});
        let decoded = schema.build_document("1", &source)?;
        let streamed = schema.build_document_from_json_str("1", &source.to_string())??;
        for doc in [&decoded, &streamed] {
            let mut paths = doc
                .get_all(schema.exists_field)
                .map(|v| v.as_str().unwrap())
                .collect::<Vec<_>>();
            paths.sort_unstable();
            assert_eq!(paths, ["outer", "outer.field00", "outer.field69"]);
            assert_eq!(
                doc.get_all(schema.field_handle("outer.field69").unwrap())
                    .count(),
                2
            );
        }
        Ok(())
    }

    #[test]
    fn text_and_keyword_fields_preserve_scalar_values_and_normalization() -> Result<()> {
        let mappings = json!({"properties": {"name": {
            "type": "text",
            "fields": {
                "raw": {"type": "keyword"},
                "short": {"type": "keyword", "normalizer": "lowercase", "ignore_above": 5}
            }
        }}});
        let schema = CompiledSchema::from_es_definition(None, Some(&mappings))?;
        let source = json!({"name": ["CAFÉ", "MÉTAL", 3.5, true, false, null]});
        let doc = schema.build_document("1", &source)?;
        let values = |path: &str| {
            doc.get_all(schema.field_handle(path).unwrap())
                .map(|v| v.as_str().unwrap())
                .collect::<Vec<_>>()
        };

        let expected = ["CAFÉ", "MÉTAL", "3.5", "true", "false"];
        assert_eq!(values("name"), expected);
        assert_eq!(values("name.raw"), expected);
        assert_eq!(values("name.short"), ["café", "3.5", "true", "false"]);
        Ok(())
    }

    #[test]
    fn streaming_json_builder_matches_value_builder_for_mapped_and_dynamic() -> TestResult {
        let mappings = json!({"properties": {
            "title": {"type": "text", "fields": {"raw": {"type": "keyword"}}},
            "count": {"type": "long"},
            "ratio": {"type": "double"},
            "active": {"type": "boolean"},
            "filed": {"type": "date"},
            "ts": {"type": "date"},
            "reports": {"properties": {"form": {"type": "keyword"}}}
        }});
        let mapped = CompiledSchema::from_es_definition(None, Some(&mappings))?;
        let raw = r#"{"title":"Annual Report","count":42,"ratio":3.5,"active":true,"filed":"2020-10-22","ts":"2026-11-14T12:37:33.759825-07:00","reports":[{"form":["10-K",null,"10-Q"]}],"reports.form":"8-K","unmapped":{"huge":[1,2,3]}}"#;
        let val: Value = serde_json::from_str(raw)?;
        let (doc_val, _) = mapped.build_document_with_source("id1", &val)?;
        let doc_stream = mapped.build_document_from_json_str("id1", raw).unwrap()?;

        let mut e1: Vec<_> = doc_val
            .get_all(mapped.exists_field)
            .map(|v| v.as_str().unwrap())
            .collect();
        let mut e2: Vec<_> = doc_stream
            .get_all(mapped.exists_field)
            .map(|v| v.as_str().unwrap())
            .collect();
        e1.sort_unstable();
        e2.sort_unstable();
        assert_eq!(e1, e2);

        for name in [
            "title",
            "title.raw",
            "count",
            "ratio",
            "active",
            "filed",
            "ts",
            "reports.form",
        ] {
            let f = mapped.field_handle(name).unwrap();
            let v1: Vec<_> = doc_val.get_all(f).collect();
            let v2: Vec<_> = doc_stream.get_all(f).collect();
            assert_eq!(v1, v2, "field mismatch on {name}");
        }

        // Both paths must report the same field and offending scalar.
        for source in [
            json!({"count": "oops"}),
            json!({"active": 3.0}),
            json!({"filed": "not a date"}),
            json!({"ratio": false}),
        ] {
            let decoded = mapped.build_document("id2", &source).unwrap_err();
            let streamed = mapped
                .build_document_from_json_str("id2", &source.to_string())?
                .unwrap_err();
            assert_eq!(decoded.to_string(), streamed.to_string());
        }

        // Syntax errors take priority over schema errors.
        assert!(mapped
            .build_document_from_json_str("id3", r#"{"count":"oops", invalid}"#)
            .is_err());
        assert!(mapped
            .build_document_from_json_str("id4", "[1,2,3]")
            .unwrap()
            .is_err());

        // Dynamic (schemaless) parity.
        let dynamic = CompiledSchema::from_es_definition(None, None)?;
        let (d_val, _) = dynamic.build_document_with_source("id1", &val)?;
        let d_stream = dynamic.build_document_from_json_str("id1", raw).unwrap()?;
        let mut de1: Vec<_> = d_val
            .get_all(dynamic.exists_field)
            .map(|v| v.as_str().unwrap())
            .collect();
        let mut de2: Vec<_> = d_stream
            .get_all(dynamic.exists_field)
            .map(|v| v.as_str().unwrap())
            .collect();
        de1.sort_unstable();
        de2.sort_unstable();
        assert_eq!(de1, de2);
        assert!(dynamic
            .build_document_from_json_str("id5", "42")
            .unwrap()
            .is_err());
        Ok(())
    }
}
