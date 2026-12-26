//! Construct index mappings using the same defaults as the Elasticsearch decoder.

use crate::CreateIndexRequest;
use serde_json::{Map, Value};

/// Field definitions for a new index. Repeating a name replaces its definition.
///
/// ```
/// use tantivy_server_engine::{CreateIndexRequest, FieldMapping, Mapping};
///
/// let mapping = Mapping::new()
///     .field("title", FieldMapping::text().with_subfield("raw", FieldMapping::keyword()))
///     .field("price", FieldMapping::double())
///     .object("author", Mapping::new().field("name", FieldMapping::text()));
/// let request = CreateIndexRequest::default().with_mapping(mapping);
/// ```
#[derive(Debug, Default, Clone)]
#[must_use]
pub struct Mapping {
    properties: Map<String, Value>,
    dynamic: Option<bool>,
    analyzer: Option<String>,
}

impl Mapping {
    /// Start with an empty mapping. By default an empty index uses dynamic JSON indexing.
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a scalar field. Array values use the same definition as a single value.
    pub fn field(mut self, name: impl Into<String>, field: FieldMapping) -> Self {
        self.properties.insert(name.into(), field.into_value());
        self
    }

    /// Add an object whose fields are searchable by dotted path, such as `author.name`.
    pub fn object(mut self, name: impl Into<String>, mapping: Mapping) -> Self {
        self.properties.insert(name.into(), mapping.into());
        self
    }

    /// Choose the default analyzer inherited by text fields in this mapping.
    pub fn with_analyzer(mut self, name: impl Into<String>) -> Self {
        self.analyzer = Some(name.into());
        self
    }

    /// Control catch-all indexing for an empty root mapping.
    /// Explicit fields always disable the catch-all.
    pub fn with_dynamic(mut self, enabled: bool) -> Self {
        self.dynamic = Some(enabled);
        self
    }
}

impl From<Mapping> for Value {
    fn from(mapping: Mapping) -> Self {
        let mut root = Map::new();
        root.insert("properties".into(), Value::Object(mapping.properties));
        if let Some(enabled) = mapping.dynamic {
            root.insert("dynamic".into(), enabled.into());
        }
        if let Some(analyzer) = mapping.analyzer {
            root.insert("analyzer".into(), analyzer.into());
        }
        Self::Object(root)
    }
}

impl CreateIndexRequest {
    /// Replace the field definitions without disturbing index settings or aliases.
    #[must_use]
    pub fn with_mapping(mut self, mapping: Mapping) -> Self {
        self.mappings = Some(mapping.into());
        self
    }
}

/// A scalar field in a [`Mapping`]. Field names and analyzer references are
/// resolved when the engine creates the index.
#[derive(Debug, Clone)]
#[must_use]
pub struct FieldMapping {
    options: Map<String, Value>,
    fields: Map<String, Value>,
}

impl FieldMapping {
    fn of_type(kind: &str) -> Self {
        Self {
            options: Map::from_iter([("type".into(), kind.into())]),
            fields: Map::new(),
        }
    }

    fn option(mut self, key: &str, value: impl Into<Value>) -> Self {
        self.options.insert(key.into(), value.into());
        self
    }

    /// Full-text search using the inherited analyzer, normally `standard`.
    pub fn text() -> Self {
        Self::of_type("text")
    }

    /// Text with a named built-in or configured analyzer, such as `english`.
    pub fn analyzed_text(analyzer: impl Into<String>) -> Self {
        Self::text().option("analyzer", analyzer.into())
    }

    /// Exact string matching, sorting and grouping.
    pub fn keyword() -> Self {
        Self::of_type("keyword")
    }

    /// A keyword with a named normalizer, such as `lowercase`.
    pub fn normalized_keyword(normalizer: impl Into<String>) -> Self {
        Self::keyword().option("normalizer", normalizer.into())
    }

    /// Signed 64-bit integer.
    pub fn long() -> Self {
        Self::of_type("long")
    }

    /// Double-precision floating-point number.
    pub fn double() -> Self {
        Self::of_type("double")
    }

    /// Boolean value.
    pub fn boolean() -> Self {
        Self::of_type("boolean")
    }

    /// Date or timestamp, including epoch milliseconds.
    pub fn date() -> Self {
        Self::of_type("date")
    }

    /// Enable or disable the inverted index for this field.
    pub fn with_indexing(self, enabled: bool) -> Self {
        self.option("index", enabled)
    }

    /// Control columnar storage for sorting and aggregation. Defaults to on except for text.
    pub fn with_doc_values(self, enabled: bool) -> Self {
        self.option("doc_values", enabled)
    }

    /// Index the same source value under a second name, for example `title.raw`.
    /// Only one level of multi-fields is supported.
    pub fn with_subfield(mut self, name: impl Into<String>, field: Self) -> Self {
        self.fields.insert(name.into(), field.into_value());
        self
    }

    fn into_value(mut self) -> Value {
        if !self.fields.is_empty() {
            self.options
                .insert("fields".into(), Value::Object(self.fields));
        }
        Value::Object(self.options)
    }
}
