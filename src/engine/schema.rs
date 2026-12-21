use std::collections::{BTreeMap, HashSet};

use chrono::{DateTime as ChronoDateTime, NaiveDate, NaiveDateTime, TimeZone, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tantivy::schema::{
    DateOptions, DateTimePrecision, Field, IndexRecordOption, JsonObjectOptions, NumericOptions,
    Schema, TextFieldIndexing, TextOptions, FAST, STORED, STRING,
};
use tantivy::tokenizer::{
    Language, LowerCaser, RawTokenizer, RemoveLongFilter, Stemmer, StopWordFilter, TextAnalyzer,
};
use tantivy::{DateTime, Index, TantivyDocument};

use crate::engine::tokenizer::Uax29Tokenizer;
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
}

impl CompiledSchema {
    pub fn from_es_definition(
        settings: Option<&Value>,
        mappings: Option<&Value>,
    ) -> Result<Self> {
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
                    // `filing_type.keyword`). `fs.fast` still preserves the mapping's `doc_values`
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

    pub(super) fn build_document_with_source(
        &self,
        id: &str,
        source: &Value,
    ) -> Result<(TantivyDocument, String)> {
        let obj = source
            .as_object()
            .ok_or_else(|| AppError::Invalid("document source must be a JSON object".into()))?;

        let mut doc = TantivyDocument::new();
        doc.add_text(self.id_field, id);
        let raw_source = serde_json::to_string(source)?;
        doc.add_text(self.source_field, &raw_source);

        if let Some(dyn_field) = self.dynamic_field {
            if let Ok(json_map) = serde_json::from_value::<
                BTreeMap<String, tantivy::schema::OwnedValue>,
            >(source.clone())
            {
                doc.add_object(dyn_field, json_map);
            }
        }

        let mut exists_paths = HashSet::new();
        self.index_object(obj, "", &mut doc, &mut exists_paths)?;

        for path in exists_paths {
            doc.add_text(self.exists_field, &path);
        }

        Ok((doc, raw_source))
    }

    fn index_object(
        &self,
        map: &serde_json::Map<String, Value>,
        prefix: &str,
        doc: &mut TantivyDocument,
        exists: &mut HashSet<String>,
    ) -> Result<()> {
        for (k, v) in map {
            let path = if prefix.is_empty() {
                k.clone()
            } else {
                format!("{prefix}.{k}")
            };
            self.index_value(&path, v, doc, exists)?;
        }
        Ok(())
    }

    fn index_value(
        &self,
        path: &str,
        value: &Value,
        doc: &mut TantivyDocument,
        exists: &mut HashSet<String>,
    ) -> Result<()> {
        match value {
            Value::Null => Ok(()),
            Value::Array(items) => {
                if !items.is_empty() {
                    exists.insert(path.to_string());
                }
                for item in items {
                    self.index_value(path, item, doc, exists)?;
                }
                Ok(())
            }
            Value::Object(map) => {
                exists.insert(path.to_string());
                self.index_object(map, path, doc, exists)
            }
            leaf => {
                exists.insert(path.to_string());
                if let Some(targets) = self.source_to_specs.get(path) {
                    for (fs, handle) in targets {
                        add_leaf_value(doc, *handle, fs, leaf)?;
                    }
                }
                Ok(())
            }
        }
    }
}

fn add_leaf_value(
    doc: &mut TantivyDocument,
    field: Field,
    spec: &FieldSpec,
    val: &Value,
) -> Result<()> {
    match spec.kind {
        FieldKind::Text => {
            if let Some(s) = value_as_string(val) {
                doc.add_text(field, &s);
            }
        }
        FieldKind::Keyword => {
            if let Some(mut s) = value_as_string(val) {
                if spec.ignore_above > 0 && s.len() > spec.ignore_above {
                    return Ok(());
                }
                if spec.lowercase_normalizer {
                    s = s.to_lowercase();
                }
                doc.add_text(field, &s);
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
            let dt = parse_date_value(val, false).ok_or_else(|| {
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
    match val {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

pub fn value_as_i64(val: &Value) -> Option<i64> {
    match val {
        Value::Number(n) => n
            .as_i64()
            .or_else(|| n.as_f64().filter(|f| f.is_finite() && f.fract() == 0.0).map(|f| f as i64)),
        Value::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

pub fn value_as_f64(val: &Value) -> Option<f64> {
    match val {
        Value::Number(n) => n.as_f64().filter(|f| f.is_finite()),
        Value::String(s) => s.trim().parse::<f64>().ok().filter(|f| f.is_finite()),
        _ => None,
    }
}

/// Safely convert epoch milliseconds into a Tantivy `DateTime` without i64 nanosecond wraparound.
/// Dates outside Tantivy's nanosecond i64 range (1677-09-21..2262-04-11), such as Go's zero
/// `time.Time` (`0001-01-01T00:00:00Z`), saturate to `DateTime::MIN` / `DateTime::MAX`.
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

/// Parse an ES date string or epoch millis into a Tantivy `DateTime`.
/// When `end_of_day` is true and input is a bare `YYYY-MM-DD`, returns `23:59:59.999Z`
/// so `lte: "2026-11-04"` includes the entire UTC day (matching Elasticsearch).
pub fn parse_date_value(val: &Value, end_of_day: bool) -> Option<DateTime> {
    match val {
        Value::Number(n) => {
            let ms = n
                .as_i64()
                .or_else(|| n.as_f64().filter(|f| f.is_finite()).map(|f| f as i64))?;
            Some(datetime_from_millis_clamped(ms))
        }
        Value::String(s) => parse_date_str(s, end_of_day),
        _ => None,
    }
}

pub fn parse_date_str(raw: &str, end_of_day: bool) -> Option<DateTime> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    if s.eq_ignore_ascii_case("now") {
        return Some(datetime_from_millis_clamped(Utc::now().timestamp_millis()));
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
            let dt = if end_of_day {
                d.and_hms_milli_opt(23, 59, 59, 999)?
            } else {
                d.and_hms_opt(0, 0, 0)?
            };
            let utc = Utc.from_utc_datetime(&dt);
            return Some(datetime_from_millis_clamped(utc.timestamp_millis()));
        }
    }
    // YYYY-MM
    if s.len() == 7 && s.as_bytes()[4] == b'-' {
        if let (Ok(y), Ok(m)) = (s[0..4].parse::<i32>(), s[5..7].parse::<u32>()) {
            if (1..=12).contains(&m) {
                let d = if end_of_day {
                    let (ny, nm) = if m == 12 { (y + 1, 1) } else { (y, m + 1) };
                    NaiveDate::from_ymd_opt(ny, nm, 1)?.pred_opt()?
                } else {
                    NaiveDate::from_ymd_opt(y, m, 1)?
                };
                let dt = if end_of_day {
                    d.and_hms_milli_opt(23, 59, 59, 999)?
                } else {
                    d.and_hms_opt(0, 0, 0)?
                };
                return Some(datetime_from_millis_clamped(
                    Utc.from_utc_datetime(&dt).timestamp_millis(),
                ));
            }
        }
    }
    // YYYY (4-digit year)
    if s.len() == 4 && s.bytes().all(|b| b.is_ascii_digit()) {
        if let Ok(y) = s.parse::<i32>() {
            let d = if end_of_day {
                NaiveDate::from_ymd_opt(y, 12, 31)?
            } else {
                NaiveDate::from_ymd_opt(y, 1, 1)?
            };
            let dt = if end_of_day {
                d.and_hms_milli_opt(23, 59, 59, 999)?
            } else {
                d.and_hms_opt(0, 0, 0)?
            };
            return Some(datetime_from_millis_clamped(
                Utc.from_utc_datetime(&dt).timestamp_millis(),
            ));
        }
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
        _ => return Err(AppError::Invalid(format!("unsupported duration unit '{unit}' in '{raw}'"))),
    };
    Ok(std::time::Duration::from_nanos(nanos_f.round() as u64))
}

fn analysis_section(settings: Option<&Value>) -> Option<&Value> {
    let s = settings?;
    s.get("analysis")
        .or_else(|| s.get("index").and_then(|idx| idx.get("analysis")))
}

fn extract_lowercase_normalizers(settings: Option<&Value>) -> Result<HashSet<String>> {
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
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str())
                    .collect::<Vec<&str>>()
            })
            .unwrap_or_default();
        if filters.iter().any(|f| f.eq_ignore_ascii_case("lowercase")) {
            names.insert(name.clone());
        }
    }
    Ok(names)
}

fn extract_custom_analyzers(settings: Option<&Value>) -> BTreeMap<String, Analyzer> {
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
            f.contains("stem") || f.contains("snowball") || f.contains("porter") || f.contains("stop")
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
                let sub_type = sub_def.get("type").and_then(|v| v.as_str()).ok_or_else(|| {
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
    let reg = index.tokenizers();

    // `verbatim`: UAX #29 word segmentation + lowercase (preserves stop words & inflections).
    let verbatim = TextAnalyzer::builder(Uax29Tokenizer)
        .filter(RemoveLongFilter::limit(256))
        .filter(LowerCaser)
        .build();
    reg.register(Analyzer::Verbatim.as_str(), verbatim);

    // `standard`: matches Elasticsearch standard analyzer (UAX #29 + lowercase).
    let standard = TextAnalyzer::builder(Uax29Tokenizer)
        .filter(RemoveLongFilter::limit(256))
        .filter(LowerCaser)
        .build();
    reg.register(Analyzer::Standard.as_str(), standard);

    // `english`: UAX #29 + lowercase + English stop words + Snowball stemmer.
    let english = TextAnalyzer::builder(Uax29Tokenizer)
        .filter(RemoveLongFilter::limit(256))
        .filter(LowerCaser)
        .filter(StopWordFilter::new(Language::English).expect("english stop words"))
        .filter(Stemmer::new(Language::English))
        .build();
    reg.register(Analyzer::English.as_str(), english);

    // `keyword_lowercase`: full string preserved as one lowercased token.
    let kw_lower = TextAnalyzer::builder(RawTokenizer::default())
        .filter(LowerCaser)
        .build();
    reg.register(Analyzer::KeywordLowercase.as_str(), kw_lower);
}

/// Tokenize input text using the specified named analyzer on `index`.
pub fn analyze_terms(index: &Index, analyzer_name: &str, text: &str) -> Vec<(usize, String)> {
    let mut analyzer = index
        .tokenizers()
        .get(analyzer_name)
        .unwrap_or_else(|| {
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
