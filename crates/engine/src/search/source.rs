//! Shared source projection for stored JSON and already decoded, highlighted hits.
use serde::Deserialize;
use serde_json::{Map, Value};

use crate::error::{AppError, Result};
use crate::OneOrMany;

/// Projection of stored JSON into a search hit.
#[derive(Debug, Clone)]
pub enum SourceFilter {
    /// Return the entire stored document.
    All,
    /// Omit stored source from hits.
    None,
    /// Select fields by path or wildcard pattern.
    Filter {
        /// Paths to retain. An empty list selects all fields.
        includes: Vec<String>,
        /// Paths to remove from the selection.
        excludes: Vec<String>,
    },
}

impl SourceFilter {
    /// Decode the Elasticsearch `_source` option. An absent option selects all fields.
    ///
    /// # Errors
    ///
    /// Returns an error for unsupported shapes or non-string patterns.
    pub fn from_es(raw: Option<&Value>) -> Result<Self> {
        let Some(v) = raw else {
            return Ok(SourceFilter::All);
        };
        match v {
            Value::Bool(true) => Ok(SourceFilter::All),
            Value::Bool(false) => Ok(SourceFilter::None),
            Value::String(s) => Ok(SourceFilter::Filter {
                includes: vec![s.clone()],
                excludes: Vec::new(),
            }),
            Value::Array(_) => Ok(SourceFilter::Filter {
                includes: Vec::deserialize(v).map_err(AppError::invalid_json)?,
                excludes: Vec::new(),
            }),
            Value::Object(_) => {
                #[derive(Deserialize)]
                struct Patterns {
                    #[serde(alias = "include")]
                    includes: Option<OneOrMany<String>>,
                    #[serde(alias = "exclude")]
                    excludes: Option<OneOrMany<String>>,
                }
                let Patterns { includes, excludes } =
                    Patterns::deserialize(v).map_err(AppError::invalid_json)?;
                Ok(SourceFilter::Filter {
                    includes: includes.map(OneOrMany::into_vec).unwrap_or_default(),
                    excludes: excludes.map(OneOrMany::into_vec).unwrap_or_default(),
                })
            }
            _ => Err(AppError::Invalid("invalid _source parameter".into())),
        }
    }

    /// Project an owned document in place, returning `None` when source is disabled.
    pub fn apply(&self, mut source: Value) -> Option<Value> {
        match self {
            Self::None => return None,
            Self::Filter { includes, excludes } => {
                let filter = Projection::new(includes, excludes);
                if let Some(obj) = source.as_object_mut() {
                    obj.retain(|key, value| filter.retain(key, value, filter.select(key)));
                }
            }
            Self::All => {}
        }
        Some(source)
    }

    // Without highlighting, skip excluded values while reading the stored JSON.
    pub(super) fn read_source(&self, raw: &str) -> serde_json::Result<Option<Value>> {
        match self {
            Self::None => Ok(None),
            Self::All => serde_json::from_str(raw).map(Some),
            Self::Filter { includes, excludes } => {
                let mut de = serde_json::Deserializer::from_str(raw);
                let filtered = serde::Deserializer::deserialize_map(
                    &mut de,
                    Projection::new(includes, excludes),
                )?;
                de.end()?;
                Ok(Some(filtered))
            }
        }
    }
}

// A field can be selected as a whole, skipped without decoding its value,
// or inspected for a more specific include or exclude below it.
#[derive(Clone, Copy)]
enum Selection {
    Skip,
    Keep,
    Children { included: bool },
}

struct Projection<'a> {
    includes: &'a [String],
    excludes: &'a [String],
    flat: bool,
}

impl<'a> Projection<'a> {
    fn new(includes: &'a [String], excludes: &'a [String]) -> Self {
        let flat = !includes
            .iter()
            .chain(excludes)
            .any(|p| p.bytes().any(|b| matches!(b, b'.' | b'*')));
        Self {
            includes,
            excludes,
            flat,
        }
    }

    #[inline]
    fn select(&self, path: &str) -> Selection {
        // Plain field lists can accept or skip whole values, including objects.
        if self.flat {
            let matches = |p: &String| matches_literal(p, path);
            return if (self.includes.is_empty() || self.includes.iter().any(matches))
                && !self.excludes.iter().any(matches)
            {
                Selection::Keep
            } else {
                Selection::Skip
            };
        }
        self.select_nested(path)
    }

    fn select_nested(&self, path: &str) -> Selection {
        let included =
            self.includes.is_empty() || self.includes.iter().any(|p| matches_path(p, path));
        if !included && !self.includes.iter().any(|p| may_match_child(p, path)) {
            return Selection::Skip;
        }
        if self.excludes.iter().any(|p| matches_path(p, path)) {
            return Selection::Skip;
        }
        if included && !self.excludes.iter().any(|p| may_match_child(p, path)) {
            return Selection::Keep;
        }
        Selection::Children { included }
    }

    fn retain(&self, key: &str, value: &mut Value, selection: Selection) -> bool {
        match selection {
            Selection::Keep => true,
            Selection::Skip => false,
            Selection::Children { included } if !value.is_object() && !value.is_array() => included,
            Selection::Children { included } => {
                self.retain_children(&mut key.to_owned(), value, included) || included
            }
        }
    }

    // Explicitly selected fields may be empty. Drop array entries that have
    // no matching children, without inserting array offsets into field paths.
    fn retain_children(&self, path: &mut String, value: &mut Value, included: bool) -> bool {
        match value {
            Value::Object(obj) => {
                let len = path.len();
                obj.retain(|key, child| {
                    path.push('.');
                    path.push_str(key);
                    let keep = match self.select_nested(path) {
                        Selection::Keep => true,
                        Selection::Skip => false,
                        Selection::Children { included } => {
                            self.retain_children(path, child, included) || included
                        }
                    };
                    path.truncate(len);
                    keep
                });
                !obj.is_empty()
            }
            Value::Array(items) => {
                items.retain_mut(|item| self.retain_children(path, item, included));
                !items.is_empty()
            }
            _ => included,
        }
    }
}

// Dots inside a stored key have the same meaning as nested object boundaries.
fn matches_literal(pattern: &str, path: &str) -> bool {
    path.strip_prefix(pattern)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
}

fn matches_path(pattern: &str, path: &str) -> bool {
    let Some((prefix, mut suffix)) = pattern.split_once('*') else {
        return matches_literal(pattern, path);
    };
    let Some(mut rest) = path.strip_prefix(prefix) else {
        return false;
    };
    // Only '*' is special in source patterns. Match interior literals in
    // order, then anchor the last literal at the field or an ancestor.
    while let Some((part, tail)) = suffix.split_once('*') {
        let Some((_, next)) = rest.split_once(part) else {
            return false;
        };
        rest = next;
        suffix = tail;
    }
    rest.ends_with(suffix)
        || rest
            .match_indices('.')
            .any(|(i, _)| rest[..i].ends_with(suffix))
}

fn may_match_child(pattern: &str, path: &str) -> bool {
    let prefix = pattern
        .split_once('*')
        .map_or(pattern, |(prefix, _)| prefix);
    prefix
        .strip_prefix(path)
        .is_some_and(|rest| rest.starts_with('.'))
        || (prefix.len() < pattern.len() && path.starts_with(prefix))
}

impl<'de> serde::de::Visitor<'de> for Projection<'_> {
    type Value = Value;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a stored JSON document")
    }

    fn visit_map<M: serde::de::MapAccess<'de>>(
        self,
        mut map: M,
    ) -> std::result::Result<Value, M::Error> {
        let mut out = Map::new();
        while let Some(key) = map.next_key::<String>()? {
            let selection = self.select(&key);
            if matches!(selection, Selection::Skip) {
                map.next_value::<serde::de::IgnoredAny>()?;
                continue;
            }
            let mut value = map.next_value()?;
            if self.retain(&key, &mut value, selection) {
                out.insert(key, value);
            }
        }
        Ok(Value::Object(out))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn projected_paths_handle_nested_arrays_dotted_keys_and_unmatched_children() {
        let source = json!({
            "reports":[[{"company":{"name":"東京","id":1}},{"other":true}],null,[]],
            "reports.summary":"summary",
            "report":"other",
            "company.name":"literal"
        });
        for (patterns, expected) in [
            (
                json!("reports.company.name"),
                json!({"reports":[[{"company":{"name":"東京"}}]]}),
            ),
            (
                json!("rep*.*pan*.na*"),
                json!({"reports":[[{"company":{"name":"東京"}}]]}),
            ),
            (json!("company"), json!({"company.name":"literal"})),
            (json!("reports.missing"), json!({})),
            (
                json!({"include":"reports.*","exclude":"reports.company"}),
                json!({"reports":[[{"other":true}]],"reports.summary":"summary"}),
            ),
            (
                json!({"includes":"company.name","excludes":"company"}),
                json!({}),
            ),
        ] {
            let filter = SourceFilter::from_es(Some(&patterns)).unwrap();
            let decoded = filter.read_source(&source.to_string()).unwrap();
            assert_eq!(decoded, filter.apply(source.clone()), "{patterns}");
            assert_eq!(decoded, Some(expected), "{patterns}");
        }
        assert!(SourceFilter::from_es(Some(&json!([42]))).is_err());
    }
}
