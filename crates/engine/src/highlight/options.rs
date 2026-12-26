//! Public options and Elasticsearch request decoding.

use super::BoundaryScanner;
use crate::error::{AppError, Result};
use crate::OneOrMany;
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;

const DEFAULT_PRE_TAG: &str = "<em>";
const DEFAULT_POST_TAG: &str = "</em>";
const DEFAULT_FRAGMENT_SIZE: usize = 150;
const DEFAULT_NUMBER_OF_FRAGMENTS: usize = 5;
const DEFAULT_SCANNER: BoundaryScanner = BoundaryScanner::Word;
const DEFAULT_MAX_SCAN: usize = 20;
const DEFAULT_BOUNDARY_CHARS: &str = ".,!? \t\n";
const DEFAULT_MAX_ANALYZED_OFFSET: usize = 1_000_000;

/// Options for one highlighted field. Defaults match an empty field object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HighlightFieldConfig {
    /// Markup inserted before each match. Defaults to `<em>`.
    pub pre_tag: String,
    /// Markup inserted after each match. Defaults to `</em>`.
    pub post_tag: String,
    /// Target window in bytes before adjusting boundaries.
    pub fragment_size: usize,
    /// Maximum fragments to return, clamped to 1 through 20.
    pub number_of_fragments: usize,
    /// Strategy for adjusting fragment edges.
    pub boundary_scanner: BoundaryScanner,
    /// Limit on scanning for nearby delimiters.
    pub boundary_max_scan: usize,
    /// Delimiters for [`BoundaryScanner::Chars`].
    pub boundary_chars: String,
    /// Escape source text as HTML while preserving the supplied tags.
    pub html_escape: bool,
    /// Maximum number of source bytes analyzed for this field.
    pub max_analyzed_offset: usize,
}

impl Default for HighlightFieldConfig {
    fn default() -> Self {
        Self {
            pre_tag: DEFAULT_PRE_TAG.into(),
            post_tag: DEFAULT_POST_TAG.into(),
            fragment_size: DEFAULT_FRAGMENT_SIZE,
            number_of_fragments: DEFAULT_NUMBER_OF_FRAGMENTS,
            boundary_scanner: DEFAULT_SCANNER,
            boundary_max_scan: DEFAULT_MAX_SCAN,
            boundary_chars: DEFAULT_BOUNDARY_CHARS.into(),
            html_escape: false,
            max_analyzed_offset: DEFAULT_MAX_ANALYZED_OFFSET,
        }
    }
}

/// Per-field highlighting instructions for a search or an inner hit.
#[derive(Debug, Clone, Default)]
pub struct HighlightRequest {
    /// Options keyed by mapped field name.
    pub fields: BTreeMap<String, HighlightFieldConfig>,
}

// Both the request and each field accept the same fragment and boundary options.
#[derive(Default, Deserialize)]
struct HighlightOptions<'a> {
    #[serde(borrow)]
    pre_tags: Option<OneOrMany<&'a str>>,
    #[serde(borrow)]
    post_tags: Option<OneOrMany<&'a str>>,
    fragment_size: Option<usize>,
    number_of_fragments: Option<usize>,
    boundary_scanner: Option<&'a str>,
    boundary_max_scan: Option<usize>,
    boundary_chars: Option<&'a str>,
    max_analyzed_offset: Option<i64>,
    style: Option<&'a str>,
    encoder: Option<&'a str>,
    #[serde(rename = "type")]
    highlighter: Option<&'a str>,
}

impl HighlightOptions<'_> {
    fn offset(&self) -> Option<usize> {
        self.max_analyzed_offset.and_then(|n| n.try_into().ok())
    }
}

impl HighlightRequest {
    /// Highlight a single field with the default tags and fragment settings.
    pub fn new(field: impl Into<String>) -> Self {
        Self::default().with_field(field, HighlightFieldConfig::default())
    }

    /// Add a field or replace the settings of an existing field.
    #[must_use]
    pub fn with_field(mut self, field: impl Into<String>, config: HighlightFieldConfig) -> Self {
        self.fields.insert(field.into(), config);
        self
    }

    // The embedded API accepts struct literals and the JSON API accepts field
    // overrides. Resolve both at the request boundary, before planning hits.
    pub(crate) fn normalize(&mut self) {
        for field in self.fields.values_mut() {
            field.fragment_size = field.fragment_size.clamp(1, 4000);
            field.number_of_fragments = field.number_of_fragments.clamp(1, 20);
        }
    }

    /// Decode an Elasticsearch highlight clause, inheriting global options for each field.
    ///
    /// # Errors
    ///
    /// Returns an error for malformed field definitions or unsupported highlighting options.
    pub fn from_es_value(raw: &Value) -> Result<Self> {
        let obj = raw
            .as_object()
            .ok_or_else(|| AppError::Invalid("highlight must be an object".into()))?;
        let fields_obj = obj
            .get("fields")
            .and_then(Value::as_object)
            .ok_or_else(|| AppError::Invalid("highlight requires 'fields' object".into()))?;
        let defaults = HighlightOptions::deserialize(raw).map_err(AppError::invalid_json)?;
        let plain = defaults
            .style
            .is_some_and(|s| s.eq_ignore_ascii_case("plain"));
        let pre = defaults
            .pre_tags
            .as_ref()
            .and_then(OneOrMany::first)
            .copied()
            .unwrap_or(if plain { "" } else { DEFAULT_PRE_TAG });
        let post = defaults
            .post_tags
            .as_ref()
            .and_then(OneOrMany::first)
            .copied()
            .unwrap_or(if plain { "" } else { DEFAULT_POST_TAG });
        let html_escape = defaults
            .encoder
            .is_some_and(|s| s.eq_ignore_ascii_case("html"));
        let hl_type = defaults.highlighter.unwrap_or_default();
        let scanner = match defaults.boundary_scanner {
            Some(raw) => raw.parse()?,
            None if hl_type.eq_ignore_ascii_case("unified") => BoundaryScanner::Sentence,
            None => DEFAULT_SCANNER,
        };
        let size = defaults
            .fragment_size
            .unwrap_or(DEFAULT_FRAGMENT_SIZE)
            .clamp(1, 4000);
        let max_scan =
            defaults
                .boundary_max_scan
                .unwrap_or(if scanner == BoundaryScanner::Sentence {
                    size
                } else {
                    DEFAULT_MAX_SCAN
                });

        let mut fields = BTreeMap::new();
        for (name, value) in fields_obj {
            let opts = if value.is_object() {
                HighlightOptions::deserialize(value).map_err(AppError::invalid_json)?
            } else {
                HighlightOptions::default()
            };
            fields.insert(
                name.clone(),
                HighlightFieldConfig {
                    pre_tag: opts
                        .pre_tags
                        .as_ref()
                        .and_then(OneOrMany::first)
                        .copied()
                        .unwrap_or(pre)
                        .to_owned(),
                    post_tag: opts
                        .post_tags
                        .as_ref()
                        .and_then(OneOrMany::first)
                        .copied()
                        .unwrap_or(post)
                        .to_owned(),
                    fragment_size: opts.fragment_size.unwrap_or(size),
                    number_of_fragments: opts
                        .number_of_fragments
                        .or(defaults.number_of_fragments)
                        .unwrap_or(DEFAULT_NUMBER_OF_FRAGMENTS),
                    boundary_scanner: match opts.boundary_scanner {
                        Some(s) => s.parse()?,
                        None => scanner,
                    },
                    boundary_max_scan: opts.boundary_max_scan.unwrap_or(max_scan),
                    boundary_chars: opts
                        .boundary_chars
                        .or(defaults.boundary_chars)
                        .unwrap_or(DEFAULT_BOUNDARY_CHARS)
                        .to_owned(),
                    html_escape: opts
                        .encoder
                        .map_or(html_escape, |s| s.eq_ignore_ascii_case("html")),
                    max_analyzed_offset: opts
                        .offset()
                        .or_else(|| defaults.offset())
                        .unwrap_or(DEFAULT_MAX_ANALYZED_OFFSET),
                },
            );
        }
        let mut request = Self { fields };
        request.normalize();
        Ok(request)
    }
}
