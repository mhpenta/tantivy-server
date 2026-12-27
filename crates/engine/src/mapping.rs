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
    // Collect into the final JSON map once, preserving order and letting the
    // last definition of a name win. Subfields follow the same rule.
    properties: Vec<(String, Property)>,
    dynamic: Option<bool>,
    analyzer: Option<String>,
}

#[derive(Debug, Clone)]
enum Property {
    Field(MultiFieldMapping),
    Object(Mapping),
}

impl Mapping {
    /// Start with an empty mapping. By default an empty index uses dynamic JSON indexing.
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a scalar field with optional subfields. Arrays use the same definition as a single value.
    pub fn field(mut self, name: impl Into<String>, field: impl Into<MultiFieldMapping>) -> Self {
        self.properties
            .push((name.into(), Property::Field(field.into())));
        self
    }

    /// Add an object whose fields are searchable by dotted path, such as `author.name`.
    pub fn object(mut self, name: impl Into<String>, mapping: Mapping) -> Self {
        self.properties
            .push((name.into(), Property::Object(mapping)));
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
        let properties = mapping
            .properties
            .into_iter()
            .map(|(name, property)| {
                let value = match property {
                    Property::Field(field) => field.into_value(),
                    Property::Object(object) => object.into(),
                };
                (name, value)
            })
            .collect();
        root.insert("properties".into(), Value::Object(properties));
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
    kind: FieldType,
    indexed: Option<bool>,
    doc_values: Option<bool>,
}

#[derive(Debug, Clone)]
enum FieldType {
    Text { analyzer: Option<String> },
    Keyword { normalizer: Option<String> },
    Long,
    Double,
    Boolean,
    Date,
}

impl FieldMapping {
    fn new(kind: FieldType) -> Self {
        Self {
            kind,
            indexed: None,
            doc_values: None,
        }
    }

    /// Full-text search using the inherited analyzer, normally `standard`.
    pub fn text() -> Self {
        Self::new(FieldType::Text { analyzer: None })
    }

    /// Text with a named built-in or configured analyzer, such as `english`.
    pub fn analyzed_text(analyzer: impl Into<String>) -> Self {
        Self::new(FieldType::Text {
            analyzer: Some(analyzer.into()),
        })
    }

    /// Exact string matching, sorting and grouping.
    pub fn keyword() -> Self {
        Self::new(FieldType::Keyword { normalizer: None })
    }

    /// A keyword with a named normalizer, such as `lowercase`.
    pub fn normalized_keyword(normalizer: impl Into<String>) -> Self {
        Self::new(FieldType::Keyword {
            normalizer: Some(normalizer.into()),
        })
    }

    /// Signed 64-bit integer.
    pub fn long() -> Self {
        Self::new(FieldType::Long)
    }

    /// Double-precision floating-point number.
    pub fn double() -> Self {
        Self::new(FieldType::Double)
    }

    /// Boolean value.
    pub fn boolean() -> Self {
        Self::new(FieldType::Boolean)
    }

    /// Date or timestamp, including epoch milliseconds.
    pub fn date() -> Self {
        Self::new(FieldType::Date)
    }

    /// Enable or disable the inverted index for this field.
    pub fn with_indexing(mut self, enabled: bool) -> Self {
        self.indexed = Some(enabled);
        self
    }

    /// Control columnar storage for sorting and aggregation. Defaults to on except for text.
    pub fn with_doc_values(mut self, enabled: bool) -> Self {
        self.doc_values = Some(enabled);
        self
    }

    /// Index the same source value under a second name, for example `title.raw`.
    /// Subfields must themselves be scalar.
    ///
    /// ```compile_fail,E0308
    /// use tantivy_server_engine::FieldMapping;
    /// let nested = FieldMapping::text().with_subfield("raw", FieldMapping::keyword());
    /// FieldMapping::text().with_subfield("other", nested);
    /// ```
    pub fn with_subfield(self, name: impl Into<String>, field: Self) -> MultiFieldMapping {
        MultiFieldMapping::from(self).with_subfield(name, field)
    }

    fn into_options(self) -> Map<String, Value> {
        let (kind, analysis) = match self.kind {
            FieldType::Text { analyzer } => ("text", analyzer.map(|name| ("analyzer", name))),
            FieldType::Keyword { normalizer } => {
                ("keyword", normalizer.map(|name| ("normalizer", name)))
            }
            FieldType::Long => ("long", None),
            FieldType::Double => ("double", None),
            FieldType::Boolean => ("boolean", None),
            FieldType::Date => ("date", None),
        };
        let mut options = Map::new();
        options.insert("type".into(), kind.into());
        if let Some((key, name)) = analysis {
            options.insert(key.into(), name.into());
        }
        if let Some(indexed) = self.indexed {
            options.insert("index".into(), indexed.into());
        }
        if let Some(enabled) = self.doc_values {
            options.insert("doc_values".into(), enabled.into());
        }
        options
    }
}

/// A primary field with optional scalar subfields. Use [`Mapping::object`] for
/// nested source objects and [`FieldMapping::with_subfield`] for alternate
/// indexes of a single value.
#[derive(Debug, Clone)]
#[must_use]
pub struct MultiFieldMapping {
    primary: FieldMapping,
    fields: Vec<(String, FieldMapping)>,
}

impl From<FieldMapping> for MultiFieldMapping {
    fn from(primary: FieldMapping) -> Self {
        Self {
            primary,
            fields: Vec::new(),
        }
    }
}

impl MultiFieldMapping {
    /// Add or replace a sibling subfield without changing the primary field.
    pub fn with_subfield(mut self, name: impl Into<String>, field: FieldMapping) -> Self {
        self.fields.push((name.into(), field));
        self
    }

    /// Enable or disable the inverted index for the primary field.
    pub fn with_indexing(mut self, enabled: bool) -> Self {
        self.primary = self.primary.with_indexing(enabled);
        self
    }

    /// Control columnar storage for the primary field.
    pub fn with_doc_values(mut self, enabled: bool) -> Self {
        self.primary = self.primary.with_doc_values(enabled);
        self
    }

    fn into_value(self) -> Value {
        let mut options = self.primary.into_options();
        if !self.fields.is_empty() {
            let fields = self
                .fields
                .into_iter()
                .map(|(name, field)| (name, Value::Object(field.into_options())))
                .collect();
            options.insert("fields".into(), Value::Object(fields));
        }
        Value::Object(options)
    }
}
