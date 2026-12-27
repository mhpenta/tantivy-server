//! Shared source projection for stored JSON and already decoded hits.

mod read;

use serde::Deserialize;
use serde_json::Value;

use crate::error::{AppError, Result};
use crate::source_extract::is_path_prefix;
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
            let matches = |p: &String| is_path_prefix(p, path);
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

fn matches_path(pattern: &str, path: &str) -> bool {
    let Some((prefix, mut suffix)) = pattern.split_once('*') else {
        return is_path_prefix(pattern, path);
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn streamed_projection_preserves_explicit_empties_and_scalar_types() {
        let source = json!({
            "records":[{},[],[{}],false,null,-42,18446744073709551615_u64,2.5,"a\nb",
                {"tags":[],"other":true}, {"tags":[1,null,{"secret":1}]}, {"hidden":true}],
            "records.tags":{}, "empty":[]
        });
        let raw = source.to_string();
        for patterns in [
            json!({"exclude":"records.hidden"}),
            json!({"include":"records.tags", "exclude":"*.secret"}),
            json!({"include":["records","empty"],"exclude":"records.tags.secret"}),
            json!({"include":"*","exclude":"*.hidden"}),
            json!("records.*"),
        ] {
            let filter = SourceFilter::from_es(Some(&patterns)).unwrap();
            assert_eq!(
                filter.read_source(&raw).unwrap(),
                filter.apply(source.clone()),
                "{patterns}"
            );
        }
    }

    #[test]
    fn streamed_projection_rejects_truncated_and_trailing_json() {
        let filter = SourceFilter::from_es(Some(&json!("a.b"))).unwrap();
        for raw in [r#"{"a":{"b":1,"drop":[}"#, r#"{"a":{}} []"#] {
            assert!(filter.read_source(raw).is_err(), "{raw}");
        }
    }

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
