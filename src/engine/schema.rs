//! Compile mapping definitions into a Tantivy schema and field lookup tables.

mod analyzers;
mod dates;
mod document;
mod mapping;

use std::collections::{BTreeMap, HashMap, HashSet};

use serde::{Deserialize, Serialize};
use tantivy::schema::{
    DateOptions, DateTimePrecision, Field, IndexRecordOption, JsonObjectOptions, NumericOptions,
    Schema, TextFieldIndexing, TextOptions, FAST, STORED, STRING,
};

use crate::error::Result;

pub(super) use analyzers::{
    analyze_terms, extract_custom_analyzers, extract_lowercase_normalizers,
    normalize_analyzer_name, register_analyzers, resolve_analyzer_name, Analyzer,
};
pub(crate) use dates::parse_es_duration;
pub(super) use dates::{
    datetime_from_millis_clamped, parse_date_at, parse_date_leaf, DateValue, DayBoundary,
};
pub(crate) use document::validate_document_json;
pub(super) use document::{value_as_f64, value_as_i64, value_as_string};
pub(super) use mapping::extract_index_sort;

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
    /// Fields populated from each dotted path in the source document.
    source_lookup: HashMap<String, Vec<(FieldSpec, Field)>>,
    /// Proper dotted prefixes of mapped source paths (e.g. "a" and "a.b" for "a.b.c").
    nested_prefixes: HashSet<String>,
    /// Pre-assigned IDs for all possible `_exists` paths in mapped schemas.
    exists_path_ids: HashMap<String, usize>,
    exists_path_names: Vec<String>,
}

impl CompiledSchema {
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
        // Assign IDs in deterministic path order before moving the entries into the lookup.
        for source_path in source_to_specs.keys() {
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
            source_lookup: source_to_specs.into_iter().collect(),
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
}
