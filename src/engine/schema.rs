use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};

use bytes::Bytes;
use chrono::{DateTime as ChronoDateTime, NaiveDate, NaiveDateTime, TimeZone, Utc};
use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tantivy::index::{IndexSortByField, Order};
use tantivy::schema::{
    DateOptions, DateTimePrecision, Field, IndexRecordOption, JsonObjectOptions, NumericOptions,
    OwnedValue, Schema, TextFieldIndexing, TextOptions, FAST, STORED, STRING,
};
use tantivy::tokenizer::{
    Language, LowerCaser, RawTokenizer, Stemmer, StopWordFilter, TextAnalyzer,
};
use tantivy::{DateTime, Index, TantivyDocument};

use crate::engine::source_extract::JsonLeaf;
use crate::engine::tokenizer::{Uax29StandardTokenizer, Uax29Tokenizer};
use crate::error::{AppError, Result};

pub const FIELD_ID: &str = "_id";
pub const FIELD_SOURCE: &str = "_source";
pub const FIELD_EXISTS: &str = "_exists";
pub const FIELD_DYNAMIC: &str = "_dynamic";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FieldKind {
    Text,
    Keyword,
    I64,
    F64,
    Bool,
    Date,
}

/// The concrete tokenizer stored in the schema after resolving mapping aliases.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Analyzer {
    #[default]
    Standard,
    Verbatim,
    English,
    Raw,
    KeywordLowercase,
}

impl Analyzer {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::Verbatim => "verbatim",
            Self::English => "english",
            Self::Raw => "raw",
            Self::KeywordLowercase => "keyword_lowercase",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FieldSpec {
    /// Tantivy field name (e.g. "text_content", "category.keyword", "tickers.ticker").
    pub index_path: String,
    /// Source JSON dotted path (e.g. "category" for both "category" and "category.keyword").
    pub source_path: String,
    pub kind: FieldKind,
    pub indexed: bool,
    pub fast: bool,
    pub positions: bool,
    #[serde(default)]
    pub analyzer: Option<Analyzer>,
    #[serde(default)]
    pub lowercase_normalizer: bool,
    #[serde(default)]
    pub ignore_above: usize,
}

impl FieldSpec {
    // Multi-term patterns use character normalization only. Raw text (the
    // keyword analyzer) has no lowercase filter, unlike keyword_lowercase.
    pub(super) fn lowercases_terms(&self) -> bool {
        self.lowercase_normalizer
            || (self.kind == FieldKind::Text && self.analyzer != Some(Analyzer::Raw))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexSchemaSpec {
    pub fields: BTreeMap<String, FieldSpec>,
    pub dynamic_json: bool,
}

#[derive(Debug, Clone)]
pub struct CompiledSchema {
    pub spec: IndexSchemaSpec,
    pub tantivy_schema: Schema,
    pub id_field: Field,
    pub source_field: Field,
    pub exists_field: Field,
    pub dynamic_field: Option<Field>,
    pub field_handles: BTreeMap<String, Field>,
    /// Maps source JSON dotted path -> list of FieldSpecs populated from that source value.
    pub source_to_specs: BTreeMap<String, Vec<(FieldSpec, Field)>>,
    /// O(1) lookup table mirroring `source_to_specs` for document indexing.
    source_lookup: HashMap<String, Vec<(FieldSpec, Field)>>,
    /// Proper dotted prefixes of mapped source paths (e.g. "a" and "a.b" for "a.b.c").
    nested_prefixes: HashSet<String>,
    /// Pre-assigned IDs for all possible `_exists` paths in mapped schemas.
    exists_path_ids: HashMap<String, usize>,
    exists_path_names: Vec<String>,
}

impl CompiledSchema {
    pub fn from_es_definition(settings: Option<&Value>, mappings: Option<&Value>) -> Result<Self> {
        let lowercase_normalizers = extract_lowercase_normalizers(settings)?;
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
        Self::from_spec(spec)
    }

    pub fn from_spec(spec: IndexSchemaSpec) -> Result<Self> {
        let mut builder = Schema::builder();
        let id_field = builder.add_text_field(FIELD_ID, STRING | FAST | STORED);
        let source_field = builder.add_text_field(FIELD_SOURCE, STORED);
        let exists_field = builder.add_text_field(FIELD_EXISTS, STRING);

        let dynamic_field = if spec.dynamic_json {
            let opts = JsonObjectOptions::default()
                .set_indexing_options(
                    TextFieldIndexing::default()
                        .set_tokenizer("standard")
                        .set_index_option(IndexRecordOption::WithFreqsAndPositions),
                )
                .set_fast("raw");
            Some(builder.add_json_field(FIELD_DYNAMIC, opts))
        } else {
            None
        };

        let mut field_handles = BTreeMap::new();
        let mut source_to_specs: BTreeMap<String, Vec<(FieldSpec, Field)>> = BTreeMap::new();

        for (name, fs) in &spec.fields {
            if !fs.indexed && !fs.fast {
                // Display-only field (e.g. title / end_idx with index=false, doc_values=false):
                // retained in _source without creating a Tantivy column.
                continue;
            }
            let handle = match fs.kind {
                FieldKind::Text => {
                    let analyzer = fs.analyzer.unwrap_or_default().as_str();
                    let record_opt = if fs.positions {
                        IndexRecordOption::WithFreqsAndPositions
                    } else {
                        IndexRecordOption::WithFreqs
                    };
                    let mut opts = TextOptions::default();
                    if fs.indexed {
                        opts = opts.set_indexing_options(
                            TextFieldIndexing::default()
                                .set_tokenizer(analyzer)
                                .set_index_option(record_opt),
                        );
                    }
                    if fs.fast {
                        opts = opts.set_fast("raw");
                    }
                    builder.add_text_field(name, opts)
                }
                FieldKind::Keyword => {
                    let mut opts = TextOptions::default();
                    if fs.indexed {
                        opts = opts.set_indexing_options(
                            TextFieldIndexing::default()
                                .set_tokenizer("raw")
                                .set_index_option(IndexRecordOption::Basic),
                        );
                    }
                    // Always enable Tantivy's dictionary-encoded columnar fast field for indexed
                    // keywords so `terms` / `cardinality` aggregations work even when a caller
                    // specifies `doc_values: false` (e.g. lean keyword mappings such as
                    // `report_type.keyword`). `fs.fast` still preserves the mapping's `doc_values`
                    // setting for explicit sort validation.
                    if fs.fast || fs.indexed {
                        opts = opts.set_fast("raw");
                    }
                    builder.add_text_field(name, opts)
                }
                FieldKind::I64 => {
                    let mut opts = NumericOptions::default();
                    if fs.indexed {
                        opts = opts.set_indexed();
                    }
                    if fs.fast {
                        opts = opts.set_fast();
                    }
                    builder.add_i64_field(name, opts)
                }
                FieldKind::F64 => {
                    let mut opts = NumericOptions::default();
                    if fs.indexed {
                        opts = opts.set_indexed();
                    }
                    if fs.fast {
                        opts = opts.set_fast();
                    }
                    builder.add_f64_field(name, opts)
                }
                FieldKind::Bool => {
                    let mut opts = NumericOptions::default();
                    if fs.indexed {
                        opts = opts.set_indexed();
                    }
                    if fs.fast {
                        opts = opts.set_fast();
                    }
                    builder.add_bool_field(name, opts)
                }
                FieldKind::Date => {
                    let mut opts =
                        DateOptions::default().set_precision(DateTimePrecision::Milliseconds);
                    if fs.indexed {
                        opts = opts.set_indexed();
                    }
                    if fs.fast {
                        opts = opts.set_fast();
                    }
                    builder.add_date_field(name, opts)
                }
            };

            field_handles.insert(name.clone(), handle);
            source_to_specs
                .entry(fs.source_path.clone())
                .or_default()
                .push((fs.clone(), handle));
        }

        let mut source_lookup: HashMap<String, Vec<(FieldSpec, Field)>> =
            HashMap::with_capacity(source_to_specs.len());
        let mut nested_prefixes = HashSet::new();
        let mut exists_path_ids = HashMap::new();
        let mut exists_path_names = Vec::new();
        let mut intern_exists_path = |path: &str| {
            if !exists_path_ids.contains_key(path) {
                let id = exists_path_names.len();
                exists_path_names.push(path.to_owned());
                exists_path_ids.insert(path.to_owned(), id);
            }
        };
        for (source_path, specs) in &source_to_specs {
            source_lookup.insert(source_path.clone(), specs.clone());
            intern_exists_path(source_path);
            let mut prefix_end = source_path.len();
            while let Some(dot) = source_path[..prefix_end].rfind('.') {
                let prefix = &source_path[..dot];
                nested_prefixes.insert(prefix.to_owned());
                intern_exists_path(prefix);
                prefix_end = dot;
            }
        }

        let tantivy_schema = builder.build();
        Ok(Self {
            spec,
            tantivy_schema,
            id_field,
            source_field,
            exists_field,
            dynamic_field,
            field_handles,
            source_to_specs,
            source_lookup,
            nested_prefixes,
            exists_path_ids,
            exists_path_names,
        })
    }

    pub fn field_spec(&self, name: &str) -> Option<&FieldSpec> {
        self.spec.fields.get(name)
    }

    pub fn field_handle(&self, name: &str) -> Option<Field> {
        if name == FIELD_ID {
            return Some(self.id_field);
        }
        self.field_handles.get(name).copied()
    }

    /// Convert a JSON document + ID into a `TantivyDocument` ready for indexing.
    pub fn build_document(&self, id: &str, source: &Value) -> Result<TantivyDocument> {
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
                let before = doc.len();
                if let Some(targets) = self.source_lookup.get(path) {
                    for (fs, handle) in targets {
                        add_leaf_value(doc, *handle, fs, leaf)?;
                    }
                }
                Ok(doc.len() > before || self.dynamic_field.is_some())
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
            let targets = self.source_lookup.get(path);
            let is_prefix = self.nested_prefixes.contains(path);
            if targets.is_none() && !is_prefix {
                continue;
            }
            if self.index_value_mapped(
                path,
                targets.map(Vec::as_slice),
                is_prefix,
                value,
                doc,
                exists,
            )? {
                if let Some(&id) = self.exists_path_ids.get(path) {
                    exists.mark(id);
                }
                present = true;
            }
        }
        Ok(present)
    }

    fn index_value_mapped(
        &self,
        path: &str,
        targets: Option<&[(FieldSpec, Field)]>,
        is_prefix: bool,
        value: &Value,
        doc: &mut TantivyDocument,
        exists: &mut ExistsTracker,
    ) -> Result<bool> {
        match value {
            Value::Null => Ok(false),
            Value::Array(items) => {
                let mut present = false;
                for item in items {
                    present |=
                        self.index_value_mapped(path, targets, is_prefix, item, doc, exists)?;
                }
                Ok(present)
            }
            Value::Object(map) => {
                if is_prefix {
                    self.index_object_mapped(map, path, doc, exists)
                } else {
                    Ok(false)
                }
            }
            leaf => {
                let before = doc.len();
                if let Some(targets) = targets {
                    for (fs, handle) in targets {
                        add_leaf_value(doc, *handle, fs, leaf)?;
                    }
                }
                Ok(doc.len() > before)
            }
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

fn format_leaf_for_error(leaf: JsonLeaf<'_>) -> String {
    match leaf {
        JsonLeaf::Bool(b) => b.to_string(),
        JsonLeaf::I64(n) => n.to_string(),
        JsonLeaf::U64(n) => n.to_string(),
        JsonLeaf::F64(n) => n.to_string(),
        JsonLeaf::Str(s) => serde_json::to_string(s).unwrap_or_else(|_| format!("\"{s}\"")),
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

fn add_json_leaf(
    doc: &mut TantivyDocument,
    field: Field,
    spec: &FieldSpec,
    leaf: JsonLeaf<'_>,
) -> Result<()> {
    match spec.kind {
        FieldKind::Text => {
            doc.add_text(field, leaf_as_text(leaf));
        }
        FieldKind::Keyword => {
            let mut text = leaf_as_text(leaf);
            if spec.ignore_above > 0 && text.len() > spec.ignore_above {
                return Ok(());
            }
            if spec.lowercase_normalizer {
                text = Cow::Owned(text.to_lowercase());
            }
            doc.add_text(field, text);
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

fn add_leaf_value(
    doc: &mut TantivyDocument,
    field: Field,
    spec: &FieldSpec,
    val: &Value,
) -> Result<()> {
    match spec.kind {
        FieldKind::Text => {
            if let Some(text) = value_as_text(val) {
                doc.add_text(field, text);
            }
        }
        FieldKind::Keyword => {
            if let Some(mut text) = value_as_text(val) {
                if spec.ignore_above > 0 && text.len() > spec.ignore_above {
                    return Ok(());
                }
                if spec.lowercase_normalizer {
                    text = Cow::Owned(text.to_lowercase());
                }
                doc.add_text(field, text);
            }
        }
        FieldKind::I64 => {
            let n = value_as_i64(val).ok_or_else(|| {
                AppError::Invalid(format!(
                    "field '{}' expects integer, got {}",
                    spec.index_path, val
                ))
            })?;
            doc.add_i64(field, n);
        }
        FieldKind::F64 => {
            let n = value_as_f64(val).ok_or_else(|| {
                AppError::Invalid(format!(
                    "field '{}' expects number, got {}",
                    spec.index_path, val
                ))
            })?;
            doc.add_f64(field, n);
        }
        FieldKind::Bool => {
            let b = match val {
                Value::Bool(b) => *b,
                Value::String(s) if s.eq_ignore_ascii_case("true") => true,
                Value::String(s) if s.eq_ignore_ascii_case("false") => false,
                _ => {
                    return Err(AppError::Invalid(format!(
                        "field '{}' expects boolean, got {}",
                        spec.index_path, val
                    )))
                }
            };
            doc.add_bool(field, b);
        }
        FieldKind::Date => {
            if let Value::String(s) = val {
                if s.trim().is_empty() {
                    return Ok(());
                }
            }
            let dt = parse_date_at(val, DayBoundary::Start).ok_or_else(|| {
                AppError::Invalid(format!(
                    "field '{}' invalid date value {}",
                    spec.index_path, val
                ))
            })?;
            doc.add_date(field, dt);
        }
    }
    Ok(())
}

pub fn value_as_string(val: &Value) -> Option<String> {
    value_as_text(val).map(Cow::into_owned)
}

fn value_as_text(val: &Value) -> Option<Cow<'_, str>> {
    JsonLeaf::from_value(val).map(leaf_as_text)
}

pub fn value_as_i64(val: &Value) -> Option<i64> {
    JsonLeaf::from_value(val)?.as_i64()
}

pub fn value_as_f64(val: &Value) -> Option<f64> {
    JsonLeaf::from_value(val)?.as_f64()
}

/// Safely convert epoch milliseconds into a Tantivy `DateTime` without i64 nanosecond wraparound.
/// Dates outside the representable range (1677-09-21..2262-04-11), including the zero
/// timestamp sent by some clients (`0001-01-01T00:00:00Z`), saturate at the nearest limit.
pub fn datetime_from_millis_clamped(ms: i64) -> DateTime {
    const MIN_MS: i64 = i64::MIN / 1_000_000;
    const MAX_MS: i64 = i64::MAX / 1_000_000;
    if ms <= MIN_MS {
        DateTime::MIN
    } else if ms >= MAX_MS {
        DateTime::MAX
    } else {
        DateTime::from_timestamp_millis(ms)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DayBoundary {
    Start,
    End,
}

impl DayBoundary {
    fn from_end_of_day(end_of_day: bool) -> Self {
        if end_of_day {
            Self::End
        } else {
            Self::Start
        }
    }

    fn at(self, date: NaiveDate) -> Option<DateTime> {
        let dt = match self {
            Self::Start => date.and_hms_opt(0, 0, 0)?,
            Self::End => date.and_hms_milli_opt(23, 59, 59, 999)?,
        };
        Some(datetime_from_millis_clamped(
            dt.and_utc().timestamp_millis(),
        ))
    }
}

/// Parse an ES date string or epoch millis into a Tantivy `DateTime`.
/// When `end_of_day` is true and input is a bare `YYYY-MM-DD`, returns `23:59:59.999Z`
/// so `lte: "2026-11-04"` includes the entire UTC day (matching Elasticsearch).
pub fn parse_date_value(val: &Value, end_of_day: bool) -> Option<DateTime> {
    parse_date_at(val, DayBoundary::from_end_of_day(end_of_day))
}

pub fn parse_date_str(raw: &str, end_of_day: bool) -> Option<DateTime> {
    parse_date_leaf(JsonLeaf::Str(raw), DayBoundary::from_end_of_day(end_of_day))
        .map(DateValue::resolve)
}

pub(super) fn parse_date_at(val: &Value, boundary: DayBoundary) -> Option<DateTime> {
    parse_date_leaf(JsonLeaf::from_value(val)?, boundary).map(DateValue::resolve)
}

/// Resolving `now` is valid at ingestion or when parsing a query bound.
/// A stored source containing it cannot reconstruct the indexed instant.
pub(super) enum DateValue {
    Fixed(DateTime),
    Now,
}

impl DateValue {
    fn resolve(self) -> DateTime {
        match self {
            Self::Fixed(dt) => dt,
            Self::Now => datetime_from_millis_clamped(Utc::now().timestamp_millis()),
        }
    }
}

pub(super) fn parse_date_leaf(leaf: JsonLeaf<'_>, boundary: DayBoundary) -> Option<DateValue> {
    let ms = match leaf {
        JsonLeaf::I64(ms) => ms,
        JsonLeaf::U64(ms) => ms.min(i64::MAX as u64) as i64,
        JsonLeaf::F64(ms) if ms.is_finite() => ms as i64,
        JsonLeaf::Str(s) => {
            let s = s.trim();
            if s.eq_ignore_ascii_case("now") {
                return Some(DateValue::Now);
            }
            return parse_fixed_date(s, boundary).map(DateValue::Fixed);
        }
        _ => return None,
    };
    Some(DateValue::Fixed(datetime_from_millis_clamped(ms)))
}

#[inline]
fn parse_2_digits(bytes: &[u8], off: usize) -> Option<u32> {
    let a = bytes[off].wrapping_sub(b'0');
    let b = bytes[off + 1].wrapping_sub(b'0');
    if a <= 9 && b <= 9 {
        Some((a as u32) * 10 + (b as u32))
    } else {
        None
    }
}

#[inline]
fn parse_4_digits(bytes: &[u8], off: usize) -> Option<i32> {
    let hi = parse_2_digits(bytes, off)?;
    let lo = parse_2_digits(bytes, off + 2)?;
    Some((hi * 100 + lo) as i32)
}

/// Fast ASCII parser for `YYYY-MM-DD[T|t]HH:MM:SS(.frac)?(Z|z|[+-]HH:MM)`.
/// Returns `None` on any unusual input so the caller falls back to `chrono`.
fn parse_rfc3339_fast(s: &str) -> Option<DateTime> {
    let b = s.as_bytes();
    if b.len() < 20
        || b[4] != b'-'
        || b[7] != b'-'
        || !matches!(b[10], b'T' | b't')
        || b[13] != b':'
        || b[16] != b':'
    {
        return None;
    }
    let year = parse_4_digits(b, 0)?;
    let month = parse_2_digits(b, 5)?;
    let day = parse_2_digits(b, 8)?;
    let hour = parse_2_digits(b, 11)?;
    let min = parse_2_digits(b, 14)?;
    let sec = parse_2_digits(b, 17)?;
    // Reject leap seconds here so chrono handles them consistently.
    if sec >= 60 {
        return None;
    }

    let mut pos = 19;
    let mut millis = 0u32;
    if pos < b.len() && b[pos] == b'.' {
        pos += 1;
        let frac_start = pos;
        let mut scale = 100u32;
        while pos < b.len() && b[pos].is_ascii_digit() {
            if scale > 0 {
                millis += ((b[pos] - b'0') as u32) * scale;
                scale /= 10;
            }
            pos += 1;
        }
        if pos == frac_start {
            return None;
        }
    }

    let offset_ms: i64 = match *b.get(pos)? {
        b'Z' | b'z' if pos + 1 == b.len() => 0,
        sign @ (b'+' | b'-') if pos + 6 == b.len() && b[pos + 3] == b':' => {
            let oh = parse_2_digits(b, pos + 1)? as i64;
            let om = parse_2_digits(b, pos + 4)? as i64;
            if oh > 23 || om > 59 {
                return None;
            }
            let total = (oh * 3600 + om * 60) * 1000;
            if sign == b'+' {
                total
            } else {
                -total
            }
        }
        _ => return None,
    };

    let date = NaiveDate::from_ymd_opt(year, month, day)?;
    let dt = date.and_hms_milli_opt(hour, min, sec, millis)?;
    let ms = dt.and_utc().timestamp_millis().checked_sub(offset_ms)?;
    Some(datetime_from_millis_clamped(ms))
}

fn parse_fixed_date(s: &str, boundary: DayBoundary) -> Option<DateTime> {
    let b = s.as_bytes();
    // Fast path for bare ISO date `YYYY-MM-DD` (avoids 6 failing chrono format parses).
    if b.len() == 10 && b[4] == b'-' && b[7] == b'-' {
        if let (Some(y), Some(m), Some(d)) = (
            parse_4_digits(b, 0),
            parse_2_digits(b, 5),
            parse_2_digits(b, 8),
        ) {
            return NaiveDate::from_ymd_opt(y, m, d).and_then(|date| boundary.at(date));
        }
    }
    // Fast path for standard RFC 3339 timestamps (`YYYY-MM-DDTHH:MM:SS(.frac)?(Z|±HH:MM)`).
    if let Some(dt) = parse_rfc3339_fast(s) {
        return Some(dt);
    }
    if let Ok(dt) = ChronoDateTime::parse_from_rfc3339(s) {
        return Some(datetime_from_millis_clamped(dt.timestamp_millis()));
    }
    for fmt in [
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y/%m/%d %H:%M:%S",
    ] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(s, fmt) {
            let utc = Utc.from_utc_datetime(&ndt);
            return Some(datetime_from_millis_clamped(utc.timestamp_millis()));
        }
    }
    for fmt in ["%Y-%m-%d", "%Y/%m/%d"] {
        if let Ok(d) = NaiveDate::parse_from_str(s, fmt) {
            return boundary.at(d);
        }
    }
    // YYYY-MM
    if s.len() == 7 && s.as_bytes()[4] == b'-' {
        if let (Ok(y), Ok(m)) = (s[0..4].parse::<i32>(), s[5..7].parse::<u32>()) {
            let first = NaiveDate::from_ymd_opt(y, m, 1)?;
            let date = match boundary {
                DayBoundary::Start => first,
                DayBoundary::End => first
                    .checked_add_months(chrono::Months::new(1))?
                    .pred_opt()?,
            };
            return boundary.at(date);
        }
    }
    // YYYY (4-digit year)
    if s.len() == 4 && s.bytes().all(|b| b.is_ascii_digit()) {
        let year = s.parse().ok()?;
        let date = match boundary {
            DayBoundary::Start => NaiveDate::from_ymd_opt(year, 1, 1)?,
            DayBoundary::End => NaiveDate::from_ymd_opt(year, 12, 31)?,
        };
        return boundary.at(date);
    }
    if let Ok(ms) = s.parse::<i64>() {
        return Some(datetime_from_millis_clamped(ms));
    }
    None
}

/// Parse an Elasticsearch duration string (e.g. `5s`, `30m`, `7d`, `2w`, `100ms`, `500micros`, `1000nanos`)
/// or numeric milliseconds into a `std::time::Duration`.
pub fn parse_es_duration(raw: &str) -> Result<std::time::Duration> {
    let s = raw.trim();
    if s.is_empty() {
        return Err(AppError::Invalid("duration must not be empty".into()));
    }
    if let Ok(ms) = s.parse::<u64>() {
        return Ok(std::time::Duration::from_millis(ms));
    }
    let split_idx = s
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .ok_or_else(|| AppError::Invalid(format!("invalid duration '{raw}'")))?;
    let num: f64 = s[..split_idx]
        .parse()
        .map_err(|_| AppError::Invalid(format!("invalid duration '{raw}'")))?;
    if !num.is_finite() || num < 0.0 {
        return Err(AppError::Invalid(format!("invalid duration '{raw}'")));
    }
    let unit = s[split_idx..].trim();
    let nanos_f = match unit {
        "nanos" | "ns" => num,
        "micros" | "us" => num * 1_000.0,
        "ms" => num * 1_000_000.0,
        "s" => num * 1_000_000_000.0,
        "m" => num * 60.0 * 1_000_000_000.0,
        "h" => num * 3_600.0 * 1_000_000_000.0,
        "d" => num * 86_400.0 * 1_000_000_000.0,
        "w" => num * 7.0 * 86_400.0 * 1_000_000_000.0,
        _ => {
            return Err(AppError::Invalid(format!(
                "unsupported duration unit '{unit}' in '{raw}'"
            )))
        }
    };
    Ok(std::time::Duration::from_nanos(nanos_f.round() as u64))
}

fn analysis_section(settings: Option<&Value>) -> Option<&Value> {
    let s = settings?;
    s.get("analysis")
        .or_else(|| s.get("index").and_then(|idx| idx.get("analysis")))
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

pub(super) fn extract_lowercase_normalizers(settings: Option<&Value>) -> Result<HashSet<String>> {
    let mut names = HashSet::new();
    names.insert("lowercase".to_string());

    let Some(normalizers) = analysis_section(settings)
        .and_then(|a| a.get("normalizer"))
        .and_then(|n| n.as_object())
    else {
        return Ok(names);
    };

    for (name, def) in normalizers {
        let filters = def
            .get("filter")
            .and_then(|f| f.as_array())
            .map(|arr| arr.iter().filter_map(|v| v.as_str()).collect::<Vec<&str>>())
            .unwrap_or_default();
        if filters.iter().any(|f| f.eq_ignore_ascii_case("lowercase")) {
            names.insert(name.clone());
        }
    }
    Ok(names)
}

pub(super) fn extract_custom_analyzers(settings: Option<&Value>) -> BTreeMap<String, Analyzer> {
    let mut map = BTreeMap::new();
    let Some(analyzers) = analysis_section(settings)
        .and_then(|a| a.get("analyzer"))
        .and_then(|a| a.as_object())
    else {
        return map;
    };

    for (name, def) in analyzers {
        let filters: Vec<String> = def
            .get("filter")
            .and_then(|f| f.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(|s| s.to_ascii_lowercase()))
                    .collect()
            })
            .unwrap_or_default();
        let tokenizer = def
            .get("tokenizer")
            .and_then(|v| v.as_str())
            .unwrap_or("standard")
            .to_ascii_lowercase();

        let target = if tokenizer == "keyword" {
            if filters.iter().any(|f| f == "lowercase") {
                Analyzer::KeywordLowercase
            } else {
                Analyzer::Raw
            }
        } else if filters.iter().any(|f| {
            f.contains("stem")
                || f.contains("snowball")
                || f.contains("porter")
                || f.contains("stop")
        }) {
            Analyzer::English
        } else {
            Analyzer::Standard
        };
        map.insert(name.to_ascii_lowercase(), target);
    }
    map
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

pub fn resolve_analyzer_name(
    name: &str,
    custom_analyzers: &BTreeMap<String, Analyzer>,
) -> Result<Analyzer> {
    let lower = name.trim().to_ascii_lowercase();
    if let Some(mapped) = custom_analyzers.get(&lower) {
        return Ok(*mapped);
    }
    normalize_analyzer_name(&lower)
}

pub fn normalize_analyzer_name(name: &str) -> Result<Analyzer> {
    match name.trim().to_ascii_lowercase().as_str() {
        "" | "standard" | "default" => Ok(Analyzer::Standard),
        "verbatim" | "simple" => Ok(Analyzer::Verbatim),
        "en" | "english" => Ok(Analyzer::English),
        "keyword" | "raw" => Ok(Analyzer::Raw),
        other => Err(AppError::Invalid(format!("unsupported analyzer '{other}'"))),
    }
}

/// Register all supported built-in analyzers on a Tantivy `Index`.
pub fn register_analyzers(index: &Index) {
    for kind in [
        Analyzer::Verbatim,
        Analyzer::Standard,
        Analyzer::English,
        Analyzer::KeywordLowercase,
    ] {
        index.tokenizers().register(kind.as_str(), kind.build());
    }
}

impl Analyzer {
    pub(super) fn build(self) -> TextAnalyzer {
        match self {
            Self::Standard | Self::Verbatim => {
                TextAnalyzer::builder(Uax29StandardTokenizer).build()
            }
            Self::English => TextAnalyzer::builder(Uax29StandardTokenizer)
                .filter(StopWordFilter::new(Language::English).expect("english stop words"))
                .filter(Stemmer::new(Language::English))
                .build(),
            Self::Raw => TextAnalyzer::builder(RawTokenizer::default()).build(),
            Self::KeywordLowercase => TextAnalyzer::builder(RawTokenizer::default())
                .filter(LowerCaser)
                .build(),
        }
    }
}

/// Tokenize input text using the specified named analyzer on `index`.
pub fn analyze_terms(index: &Index, analyzer_name: &str, text: &str) -> Vec<(usize, String)> {
    let mut analyzer = index.tokenizers().get(analyzer_name).unwrap_or_else(|| {
        TextAnalyzer::builder(Uax29Tokenizer)
            .filter(LowerCaser)
            .build()
    });
    let mut stream = analyzer.token_stream(text);
    let mut out = Vec::new();
    while stream.advance() {
        let tok = stream.token();
        out.push((tok.position, tok.text.clone()));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tantivy::schema::Value as _;

    type TestResult = std::result::Result<(), Box<dyn std::error::Error>>;

    #[test]
    fn partial_dates_include_the_complete_utc_period() {
        for (partial, first, last) in [
            ("2024", "2024-01-01", "2024-12-31"),
            ("2024-02", "2024-02-01", "2024-02-29"),
            ("2024-12", "2024-12-01", "2024-12-31"),
            ("2024-02-29", "2024-02-29", "2024-02-29"),
        ] {
            let start = parse_date_str(&format!("{first}T00:00:00Z"), false).unwrap();
            let end = parse_date_str(&format!("{last}T23:59:59.999Z"), false).unwrap();
            assert_eq!(
                parse_date_at(&json!(partial), DayBoundary::Start),
                Some(start)
            );
            assert_eq!(parse_date_at(&json!(partial), DayBoundary::End), Some(end));
        }
    }

    #[test]
    fn scalar_text_borrows_existing_strings() {
        let value = json!("Annual Report");
        assert!(matches!(value_as_text(&value), Some(Cow::Borrowed(_))));
        assert_eq!(value_as_string(&value).as_deref(), Some("Annual Report"));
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
    fn duplicate_detection_tracks_keys_across_the_inline_limit() -> TestResult {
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

        // Per-document schema error vs syntax error.
        assert!(mapped
            .build_document_from_json_str("id2", r#"{"count":"oops"}"#)
            .unwrap()
            .is_err());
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

    #[test]
    fn fast_rfc3339_date_parser_matches_chrono() {
        for raw in [
            "2026-11-14T12:37:33.759825-07:00",
            "2026-02-03T17:00:00-07:00",
            "2026-02-04T00:00:00Z",
            "2020-02-29T23:59:59.999Z",
            "1969-12-31T23:59:59.500Z",
            "2020-10-22T05:06:07.1+05:30",
        ] {
            let expected = datetime_from_millis_clamped(
                ChronoDateTime::parse_from_rfc3339(raw)
                    .unwrap()
                    .timestamp_millis(),
            );
            assert_eq!(parse_rfc3339_fast(raw), Some(expected), "mismatch on {raw}");
        }
    }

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
