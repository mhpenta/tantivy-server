//! Validate and index raw bulk sources without building a second JSON tree.

use std::borrow::Cow;
use std::collections::HashSet;

use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde::Deserialize;
use tantivy::schema::{Field, OwnedValue};
use tantivy::TantivyDocument;

use super::{add_json_leaf, CompiledSchema, ExistsTracker, FieldSpec};
use crate::engine::source_extract::JsonLeaf;
use crate::error::{AppError, Result};

impl CompiledSchema {
    /// Stream-parse a raw JSON document line directly into a `TantivyDocument`
    /// without allocating an intermediate `serde_json::Value` tree or re-serializing `_source`.
    ///
    /// Returns `Err(serde_json::Error)` on JSON syntax errors (which reject the entire
    /// bulk payload) and `Ok(Err(AppError))` on per-document mapping/type errors.
    pub(crate) fn build_document_from_json_str(
        &self,
        id: &str,
        trimmed: &str,
    ) -> std::result::Result<Result<TantivyDocument>, serde_json::Error> {
        if let Some(dyn_field) = self.dynamic_field {
            return self.build_dynamic_from_json_str(id, trimmed, dyn_field);
        }

        let mut doc = TantivyDocument::with_capacity(self.doc_capacity(trimmed.len()));
        doc.add_text(self.id_field, id);
        doc.add_text(self.source_field, trimmed);

        let mut state = StreamDocState {
            schema: self,
            doc: &mut doc,
            exists: ExistsTracker::new(self.exists_path_names.len()),
            err: None,
        };
        let mut de = serde_json::Deserializer::from_str(trimmed);
        RootDocSeed { state: &mut state }.deserialize(&mut de)?;
        de.end()?;

        if let Some(err) = state.err {
            return Ok(Err(err));
        }
        state
            .exists
            .emit(&self.exists_path_names, self.exists_field, &mut doc);
        Ok(Ok(doc))
    }

    fn build_dynamic_from_json_str(
        &self,
        id: &str,
        trimmed: &str,
        dyn_field: Field,
    ) -> std::result::Result<Result<TantivyDocument>, serde_json::Error> {
        let owned: OwnedValue = serde_json::from_str(trimmed)?;
        let OwnedValue::Object(ref entries) = owned else {
            return Ok(Err(AppError::Invalid(
                "document source must be a JSON object".into(),
            )));
        };

        let mut doc = TantivyDocument::with_capacity(self.doc_capacity(trimmed.len()));
        doc.add_text(self.id_field, id);
        doc.add_text(self.source_field, trimmed);

        check_owned_keys(entries)?;
        // Flat objects can emit each unique key directly.
        let flat = entries
            .iter()
            .all(|(_, v)| !matches!(v, OwnedValue::Object(_) | OwnedValue::Array(_)));
        if flat {
            for (key, value) in entries {
                if !matches!(value, OwnedValue::Null) {
                    doc.add_text(self.exists_field, key);
                }
            }
        } else {
            let mut exists_paths = HashSet::with_capacity(entries.len());
            collect_owned_entries_exists(entries, "", &mut exists_paths)?;
            for path in exists_paths {
                doc.add_text(self.exists_field, &path);
            }
        }

        doc.add_field_value(dyn_field, &owned);
        Ok(Ok(doc))
    }
}

// Most objects have few keys. Keep their decoded names inline and switch
// to a hash set once a linear scan would become expensive.
struct DocumentKeys<'a> {
    inline: [Cow<'a, str>; 16],
    len: usize,
    large: Option<HashSet<Cow<'a, str>>>,
}

impl<'a> DocumentKeys<'a> {
    fn new() -> Self {
        Self {
            inline: [const { Cow::Borrowed("") }; 16],
            len: 0,
            large: None,
        }
    }

    fn check<E: de::Error>(&mut self, key: Cow<'a, str>) -> std::result::Result<(), E> {
        if self.len < self.inline.len() {
            if self.inline[..self.len].contains(&key) {
                return Err(E::custom(format!("duplicate document key '{key}'")));
            }
            self.inline[self.len] = key;
            self.len += 1;
        } else {
            let keys = self.large.get_or_insert_with(|| {
                let mut keys = HashSet::with_capacity(self.inline.len() * 2);
                keys.extend(self.inline.iter_mut().map(std::mem::take));
                keys
            });
            if let Some(duplicate) = keys.replace(key) {
                return Err(E::custom(format!("duplicate document key '{duplicate}'")));
            }
        }
        Ok(())
    }
}

// OwnedValue retains duplicate keys, while a reader decoding _source as
// serde_json::Value would only see the last occurrence.
fn check_owned_keys(entries: &[(String, OwnedValue)]) -> serde_json::Result<()> {
    let mut keys = DocumentKeys::new();
    for (key, _) in entries {
        keys.check::<serde_json::Error>(Cow::Borrowed(key))?;
    }
    Ok(())
}

fn collect_owned_entries_exists<'a>(
    entries: &'a [(String, OwnedValue)],
    prefix: &str,
    exists: &mut HashSet<Cow<'a, str>>,
) -> serde_json::Result<bool> {
    let mut present = false;
    for (key, value) in entries {
        let path = if prefix.is_empty() {
            Cow::Borrowed(key.as_str())
        } else {
            Cow::Owned(format!("{prefix}.{key}"))
        };
        if collect_owned_value_exists(&path, value, exists)? {
            exists.insert(path);
            present = true;
        }
    }
    Ok(present)
}

fn collect_owned_value_exists<'a>(
    path: &str,
    value: &'a OwnedValue,
    exists: &mut HashSet<Cow<'a, str>>,
) -> serde_json::Result<bool> {
    match value {
        OwnedValue::Null => Ok(false),
        OwnedValue::Array(items) => {
            let mut present = false;
            for item in items {
                present |= collect_owned_value_exists(path, item, exists)?;
            }
            Ok(present)
        }
        OwnedValue::Object(entries) => {
            check_owned_keys(entries)?;
            collect_owned_entries_exists(entries, path, exists)
        }
        _ => Ok(true),
    }
}

struct StreamDocState<'a> {
    schema: &'a CompiledSchema,
    doc: &'a mut TantivyDocument,
    exists: ExistsTracker,
    err: Option<AppError>,
}

struct RootDocSeed<'a, 'b> {
    state: &'b mut StreamDocState<'a>,
}

impl<'de> DeserializeSeed<'de> for RootDocSeed<'_, '_> {
    type Value = ();

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for RootDocSeed<'_, '_> {
    type Value = ();

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> std::result::Result<(), A::Error> {
        visit_mapped_object(Some(self.state), "", map)?;
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<(), A::Error> {
        while seq
            .next_element_seed(MappedValueSeed::validate_only())?
            .is_some()
        {}
        self.state.err = Some(AppError::Invalid(
            "document source must be a JSON object".into(),
        ));
        Ok(())
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> std::result::Result<(), E> {
        self.state.err = Some(AppError::Invalid(
            "document source must be a JSON object".into(),
        ));
        Ok(())
    }

    fn visit_i64<E: de::Error>(self, _: i64) -> std::result::Result<(), E> {
        self.state.err = Some(AppError::Invalid(
            "document source must be a JSON object".into(),
        ));
        Ok(())
    }

    fn visit_u64<E: de::Error>(self, _: u64) -> std::result::Result<(), E> {
        self.state.err = Some(AppError::Invalid(
            "document source must be a JSON object".into(),
        ));
        Ok(())
    }

    fn visit_f64<E: de::Error>(self, _: f64) -> std::result::Result<(), E> {
        self.state.err = Some(AppError::Invalid(
            "document source must be a JSON object".into(),
        ));
        Ok(())
    }

    fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<(), E> {
        self.state.err = Some(AppError::Invalid(
            "document source must be a JSON object".into(),
        ));
        Ok(())
    }

    fn visit_unit<E: de::Error>(self) -> std::result::Result<(), E> {
        self.state.err = Some(AppError::Invalid(
            "document source must be a JSON object".into(),
        ));
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(transparent)]
struct SourceKey<'a>(#[serde(borrow)] Cow<'a, str>);

/// Validate a bulk source even if there is no index to build a document for.
pub(crate) fn validate_document_json(raw: &str) -> serde_json::Result<()> {
    let mut de = serde_json::Deserializer::from_str(raw);
    MappedValueSeed::validate_only().deserialize(&mut de)?;
    de.end()
}

// With no indexing state, validate only. Even unmapped subtrees are stored
// verbatim, so they must respect the source reader's number and depth limits.
fn visit_mapped_object<'de, A: MapAccess<'de>>(
    mut state: Option<&mut StreamDocState<'_>>,
    prefix: &str,
    mut map: A,
) -> std::result::Result<bool, A::Error> {
    let mut present = false;
    let mut path_buf = String::new();
    let mut keys = DocumentKeys::new();
    while let Some(SourceKey(key)) = map.next_key()? {
        if let Some(state) = state.as_deref_mut().filter(|s| s.err.is_none()) {
            let path: &str = if prefix.is_empty() {
                &key
            } else {
                path_buf.clear();
                path_buf.push_str(prefix);
                path_buf.push('.');
                path_buf.push_str(&key);
                &path_buf
            };
            let targets = state.schema.source_lookup.get(path).map(Vec::as_slice);
            let is_prefix = state.schema.nested_prefixes.contains(path);
            if map.next_value_seed(MappedValueSeed {
                state: Some(state),
                path,
                targets,
                is_prefix,
            })? {
                if let Some(&id) = state.schema.exists_path_ids.get(path) {
                    state.exists.mark(id);
                }
                present = true;
            }
        } else {
            map.next_value_seed(MappedValueSeed::validate_only())?;
        }
        keys.check::<A::Error>(key)?;
    }
    Ok(present)
}

struct MappedValueSeed<'a, 'b, 'p> {
    state: Option<&'b mut StreamDocState<'a>>,
    path: &'p str,
    targets: Option<&'a [(FieldSpec, Field)]>,
    is_prefix: bool,
}

impl<'de> DeserializeSeed<'de> for MappedValueSeed<'_, '_, '_> {
    type Value = bool;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<bool, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl MappedValueSeed<'_, '_, '_> {
    fn validate_only() -> Self {
        Self {
            state: None,
            path: "",
            targets: None,
            is_prefix: false,
        }
    }

    #[inline]
    fn apply_leaf(self, leaf: JsonLeaf<'_>) -> bool {
        let (Some(state), Some(targets)) = (self.state, self.targets) else {
            return false;
        };
        if state.err.is_some() {
            return false;
        }
        let before = state.doc.len();
        for (fs, handle) in targets {
            if let Err(err) = add_json_leaf(state.doc, *handle, fs, leaf) {
                state.err = Some(err);
                return false;
            }
        }
        state.doc.len() > before
    }
}

impl<'de> Visitor<'de> for MappedValueSeed<'_, '_, '_> {
    type Value = bool;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a JSON field value")
    }

    fn visit_unit<E: de::Error>(self) -> std::result::Result<bool, E> {
        Ok(false)
    }

    fn visit_bool<E: de::Error>(self, v: bool) -> std::result::Result<bool, E> {
        Ok(self.apply_leaf(JsonLeaf::Bool(v)))
    }

    fn visit_i64<E: de::Error>(self, v: i64) -> std::result::Result<bool, E> {
        Ok(self.apply_leaf(JsonLeaf::I64(v)))
    }

    fn visit_u64<E: de::Error>(self, v: u64) -> std::result::Result<bool, E> {
        Ok(self.apply_leaf(JsonLeaf::U64(v)))
    }

    fn visit_f64<E: de::Error>(self, v: f64) -> std::result::Result<bool, E> {
        Ok(self.apply_leaf(JsonLeaf::F64(v)))
    }

    fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<bool, E> {
        Ok(self.apply_leaf(JsonLeaf::Str(v)))
    }

    fn visit_seq<A: SeqAccess<'de>>(mut self, mut seq: A) -> std::result::Result<bool, A::Error> {
        let mut present = false;
        while let Some(item_present) = seq.next_element_seed(MappedValueSeed {
            state: self.state.as_deref_mut(),
            path: self.path,
            targets: self.targets,
            is_prefix: self.is_prefix,
        })? {
            present |= item_present;
        }
        Ok(present)
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> std::result::Result<bool, A::Error> {
        visit_mapped_object(self.state.filter(|_| self.is_prefix), self.path, map)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn duplicate_detection_tracks_keys_across_the_inline_limit(
    ) -> std::result::Result<(), Box<dyn std::error::Error>> {
        let mut keys = DocumentKeys::new();
        for i in 0..16 {
            keys.check::<serde_json::Error>(Cow::Owned(format!("field{i}")))?;
        }
        assert!(keys.large.is_none());
        keys.check::<serde_json::Error>(Cow::Borrowed("field16"))?;
        assert_eq!(keys.large.as_ref().unwrap().len(), 17);

        let mapped = CompiledSchema::from_es_definition(
            None,
            Some(&json!({
                "properties":{"field0":{"type":"long"}}
            })),
        )?;
        let dynamic = CompiledSchema::from_es_definition(None, None)?;
        let fields = (0..32)
            .map(|i| format!(r#""field{i}":{i}"#))
            .collect::<Vec<_>>()
            .join(",");
        for schema in [mapped, dynamic] {
            schema.build_document_from_json_str("ok", &format!("{{{fields}}}"))??;
            for duplicate in [r#"\u0066ield0"#, "field15", "field16", "field31"] {
                let raw = format!(r#"{{{fields},"{duplicate}":42}}"#);
                assert!(
                    schema.build_document_from_json_str("dup", &raw).is_err(),
                    "{raw}"
                );
            }
        }
        Ok(())
    }
}
