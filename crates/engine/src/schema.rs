//! Compile mapping definitions into a Tantivy schema and field lookup tables.

mod analyzers;
mod dates;
mod document;
mod mapping;

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};
use tantivy::schema::{
    DateOptions, DateTimePrecision, Field, IndexRecordOption, JsonObjectOptions, NumericOptions,
    Schema, TextFieldIndexing, TextOptions, FAST, STORED, STRING,
};

pub(super) use analyzers::{
    analyze_terms, extract_custom_analyzers, extract_lowercase_normalizers,
    normalize_analyzer_name, register_analyzers, resolve_analyzer_name, Analyzer,
};
pub use dates::parse_es_duration;
pub(super) use dates::{
    datetime_from_millis_clamped, parse_date_at, parse_date_leaf, DateValue, DayBoundary,
};
#[cfg(feature = "server-support")]
pub(super) use document::validate_document_json;
pub(super) use document::{value_as_f64, value_as_i64, value_as_text};
pub(super) use mapping::extract_index_sort;

pub(super) const FIELD_ID: &str = "_id";
pub(super) const FIELD_SOURCE: &str = "_source";
pub(super) const FIELD_EXISTS: &str = "_exists";
pub(super) const FIELD_DYNAMIC: &str = "_dynamic";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum FieldKind {
    Text,
    Keyword,
    I64,
    F64,
    Bool,
    Date,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct FieldSpec {
    /// Tantivy field name (e.g. "text_content", "category.keyword", "tickers.ticker").
    pub(super) index_path: String,
    /// Source JSON dotted path (e.g. "category" for both "category" and "category.keyword").
    pub(super) source_path: String,
    pub(super) kind: FieldKind,
    pub(super) indexed: bool,
    pub(super) fast: bool,
    pub(super) positions: bool,
    #[serde(default)]
    pub(super) analyzer: Option<Analyzer>,
    // Keep the persisted schema compatible with existing index metadata.
    #[serde(flatten)]
    pub(super) keyword: KeywordOptions,
}

/// Indexing and highlighting must accept and normalize the same whole values.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub(super) struct KeywordOptions {
    lowercase_normalizer: bool,
    ignore_above: usize,
}

impl KeywordOptions {
    pub(super) fn accepts(self, text: &str) -> bool {
        self.ignore_above == 0 || text.len() <= self.ignore_above
    }

    pub(super) fn normalize(self, mut text: Cow<'_, str>) -> Cow<'_, str> {
        if !self.lowercase_normalizer {
            return text;
        }
        if !text.is_ascii() {
            return Cow::Owned(text.to_lowercase());
        }
        if text.bytes().any(|b| b.is_ascii_uppercase()) {
            text.to_mut().make_ascii_lowercase();
        }
        text
    }
}

impl FieldSpec {
    // Multi-term patterns use character normalization only. Raw text (the
    // keyword analyzer) has no lowercase filter, unlike keyword_lowercase.
    pub(super) fn lowercases_terms(&self) -> bool {
        self.keyword.lowercase_normalizer
            || (self.kind == FieldKind::Text && self.analyzer != Some(Analyzer::Raw))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct IndexSchemaSpec {
    pub(super) fields: BTreeMap<String, FieldSpec>,
    pub(super) dynamic_json: bool,
}

#[derive(Debug, Clone)]
pub(super) struct CompiledSchema {
    pub(super) spec: IndexSchemaSpec,
    pub(super) tantivy_schema: Schema,
    pub(super) id_field: Field,
    pub(super) source_field: Field,
    pub(super) exists_field: Field,
    pub(super) dynamic_field: Option<Field>,
    pub(super) field_handles: BTreeMap<String, Field>,
    source_lookup: HashMap<String, SourcePath>,
    exists_path_names: Vec<String>,
}

/// Both document builders need these decisions for each source key. A path
/// may populate multiple fields and may also be a prefix of a nested path.
#[derive(Debug, Clone)]
struct SourcePath {
    targets: Vec<(FieldSpec, Field)>,
    is_prefix: bool,
    exists_id: usize,
}

impl CompiledSchema {
    pub(super) fn from_spec(spec: IndexSchemaSpec) -> Self {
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

        let mut source_lookup = HashMap::with_capacity(source_to_specs.len());
        let mut exists_path_names = Vec::new();
        let mut new_path = |path: &str| {
            let exists_id = exists_path_names.len();
            exists_path_names.push(path.to_owned());
            SourcePath {
                targets: Vec::new(),
                is_prefix: false,
                exists_id,
            }
        };
        // Preserve deterministic _exists IDs by visiting each sorted path
        // before its prefixes, starting with its immediate parent.
        for (path, targets) in source_to_specs {
            source_lookup
                .entry(path.clone())
                .or_insert_with(|| new_path(&path))
                .targets = targets;
            for (dot, _) in path.rmatch_indices('.') {
                let prefix = &path[..dot];
                source_lookup
                    .entry(prefix.to_owned())
                    .or_insert_with(|| new_path(prefix))
                    .is_prefix = true;
            }
        }

        let tantivy_schema = builder.build();
        Self {
            spec,
            tantivy_schema,
            id_field,
            source_field,
            exists_field,
            dynamic_field,
            field_handles,
            source_lookup,
            exists_path_names,
        }
    }

    pub(super) fn field_spec(&self, name: &str) -> Option<&FieldSpec> {
        self.spec.fields.get(name)
    }

    pub(super) fn field_handle(&self, name: &str) -> Option<Field> {
        if name == FIELD_ID {
            return Some(self.id_field);
        }
        self.field_handles.get(name).copied()
    }
}
