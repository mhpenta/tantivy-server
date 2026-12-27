//! Project stored JSON and collect highlight input in one pass. A field
//! excluded from the response may still supply text for one or more snippets.

use super::{Projection, Selection, SourceFilter};
use crate::highlight::{Highlights, SourceText};
use crate::source_extract::KeyStr;
use serde::de::{DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::{Map, Value};

impl SourceFilter {
    pub(in crate::search) fn read_source(&self, raw: &str) -> serde_json::Result<Option<Value>> {
        match self {
            Self::None => Ok(None),
            Self::All => serde_json::from_str(raw).map(Some),
            Self::Filter { .. } => self.read_selected(raw, &mut Highlights::default()),
        }
    }

    pub(in crate::search) fn read_selected<'de>(
        &self,
        raw: &'de str,
        highlights: &mut Highlights<'_, 'de>,
    ) -> serde_json::Result<Option<Value>> {
        let (projection, selection) = match self {
            Self::All => (Projection::new(&[], &[]), Selection::Keep),
            Self::None => (Projection::new(&[], &[]), Selection::Skip),
            Self::Filter { includes, excludes } => (
                Projection::new(includes, excludes),
                Selection::Children { included: true },
            ),
        };
        let mut de = serde_json::Deserializer::from_str(raw);
        let selected = de.deserialize_map(SelectedFields {
            projection: &projection,
            selection,
            highlights,
            path: None,
        })?;
        de.end()?;
        Ok(selected)
    }
}

impl Selection {
    fn included(self) -> bool {
        matches!(self, Self::Keep | Self::Children { included: true })
    }
}

struct SelectedFields<'a, 'cfg, 'de> {
    projection: &'a Projection<'a>,
    selection: Selection,
    highlights: &'a mut Highlights<'cfg, 'de>,
    path: Option<&'a str>,
}

impl<'de> DeserializeSeed<'de> for SelectedFields<'_, '_, 'de> {
    type Value = Option<Value>;

    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<Self::Value, D::Error> {
        if !self.path.is_some_and(|path| self.highlights.needs(path)) {
            match self.selection {
                Selection::Skip => return IgnoredAny::deserialize(de).map(|_| None),
                Selection::Keep => return Value::deserialize(de).map(Some),
                Selection::Children { .. } => {}
            }
        }
        de.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for SelectedFields<'_, '_, 'de> {
    type Value = Option<Value>;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a stored JSON document")
    }

    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
        let mut out = Map::new();
        // Borrow root keys directly. Reuse one path buffer for nested siblings.
        let mut nested = String::new();
        while let Some(KeyStr(key)) = map.next_key()? {
            let path = if let Some(parent) = self.path {
                nested.clear();
                nested.push_str(parent);
                nested.push('.');
                nested.push_str(&key);
                nested.as_str()
            } else {
                key.as_ref()
            };
            let selection = match self.selection {
                Selection::Children { .. } => self.projection.select(path),
                other => other,
            };
            let child = SelectedFields {
                path: Some(path),
                selection,
                highlights: self.highlights,
                ..self
            };
            if let Some(value) = map.next_value_seed(child)? {
                out.insert(key.into_owned(), value);
            }
        }
        Ok((self.selection.included() || !out.is_empty()).then_some(Value::Object(out)))
    }

    fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<Self::Value, S::Error> {
        let mut out = Vec::new();
        // Array indices never become part of a field path. Projected arrays
        // omit elements whose children were all filtered out.
        while let Some(item) = seq.next_element_seed(SelectedFields {
            highlights: self.highlights,
            ..self
        })? {
            if let Some(value) = item {
                if matches!(self.selection, Selection::Children { .. })
                    && (value.as_object().is_some_and(Map::is_empty)
                        || value.as_array().is_some_and(Vec::is_empty))
                {
                    continue;
                }
                out.push(value);
            }
        }
        Ok((self.selection.included() || !out.is_empty()).then_some(Value::Array(out)))
    }

    fn visit_borrowed_str<E>(self, text: &'de str) -> Result<Self::Value, E> {
        if let Some(path) = self.path {
            self.highlights.record(path, SourceText::Borrowed(text));
        }
        Ok(self.selection.included().then(|| Value::from(text)))
    }

    fn visit_str<E>(self, text: &str) -> Result<Self::Value, E> {
        if let Some(path) = self.path {
            self.highlights.record(path, SourceText::Escaped(text));
        }
        Ok(self.selection.included().then(|| Value::from(text)))
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(self.selection.included().then_some(Value::Null))
    }

    fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> {
        Ok(self.selection.included().then_some(Value::Bool(v)))
    }

    fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> {
        Ok(self.selection.included().then(|| v.into()))
    }

    fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
        Ok(self.selection.included().then(|| v.into()))
    }

    fn visit_f64<E>(self, v: f64) -> Result<Self::Value, E> {
        Ok(self.selection.included().then(|| v.into()))
    }
}
