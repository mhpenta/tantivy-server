//! Zero-allocation streaming JSON leaf extractor for stored `_source` documents.
//!
//! Traverses dotted `source_path` targets (including literal dotted keys like
//! `"attr.fid": 61`, nested objects like `{"attr": {"fid": 61}}`, hybrid paths,
//! and arbitrarily nested JSON arrays) with the exact same flattening semantics
//! as [`crate::engine::schema::CompiledSchema`], while skipping unrelated fields
//! such as multi-kilobyte `text_content` via `serde::de::IgnoredAny`.

use std::borrow::Cow;
use std::fmt;

use serde::de::{self, DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};

/// Borrowed scalar JSON leaf visited during streaming deserialization.
#[derive(Debug, Clone, Copy)]
pub(crate) enum JsonLeaf<'a> {
    Bool(bool),
    I64(i64),
    U64(u64),
    F64(f64),
    Str(&'a str),
}

impl<'a> JsonLeaf<'a> {
    /// Use the same scalar coercions for indexing a parsed document and
    /// streaming its stored source during candidate checks.
    pub(crate) fn from_value(value: &'a serde_json::Value) -> Option<Self> {
        use serde_json::Value;
        match value {
            Value::Bool(b) => Some(Self::Bool(*b)),
            Value::String(s) => Some(Self::Str(s)),
            Value::Number(n) => n
                .as_i64()
                .map(Self::I64)
                .or_else(|| n.as_u64().map(Self::U64))
                .or_else(|| n.as_f64().map(Self::F64)),
            _ => None,
        }
    }

    #[inline]
    pub(crate) fn as_i64(self) -> Option<i64> {
        // i64::MAX rounds up to 2^63 as an f64, so the upper bound is exclusive.
        const I64_RANGE: std::ops::Range<f64> = i64::MIN as f64..-(i64::MIN as f64);
        match self {
            Self::I64(n) => Some(n),
            Self::U64(n) => i64::try_from(n).ok(),
            Self::F64(f) if I64_RANGE.contains(&f) && f.fract() == 0.0 => Some(f as i64),
            Self::Str(s) => s.trim().parse::<i64>().ok(),
            Self::F64(_) | Self::Bool(_) => None,
        }
    }

    #[inline]
    pub(crate) fn as_f64(self) -> Option<f64> {
        match self {
            Self::I64(n) => Some(n as f64),
            Self::U64(n) => Some(n as f64),
            Self::F64(f) => f.is_finite().then_some(f),
            Self::Str(s) => s.trim().parse::<f64>().ok().filter(|f| f.is_finite()),
            Self::Bool(_) => None,
        }
    }
}

/// Matches a JSON object `key` against the remaining dotted `target` path using
/// the same flattening rule as `CompiledSchema::index_object`:
/// - `key == target` -> `Some(None)` (reached the target leaf)
/// - `target` starts with `"{key}."` -> `Some(Some(rest))` (descend into nested object)
/// - otherwise -> `None` (unrelated key; skip with `IgnoredAny`)
#[inline]
fn step_dotted_key<'a>(target: &'a str, key: &str) -> Option<Option<&'a str>> {
    if key == target {
        Some(None)
    } else {
        target
            .strip_prefix(key)
            .and_then(|suffix| suffix.strip_prefix('.'))
            .map(Some)
    }
}

/// Visits every scalar leaf matching dotted `path` (handling literal dotted keys,
/// nested objects, hybrid keys, and arrays at any level) in `raw_json` without
/// allocating a `serde_json::Value` DOM for unrelated fields.
pub(crate) fn visit_source_path<F>(
    raw_json: &str,
    path: &str,
    visit: &mut F,
) -> std::result::Result<(), serde_json::Error>
where
    F: FnMut(JsonLeaf<'_>),
{
    let mut de = serde_json::Deserializer::from_str(raw_json);
    SinglePathSeed {
        remaining: Some(path),
        visit,
    }
    .deserialize(&mut de)?;
    de.end()
}

/// Visits scalar leaves for multiple dotted `paths` in a single streaming pass
/// over `raw_json`. Calls `visit(path_index, leaf)` for every matching leaf.
pub(crate) fn visit_source_paths<F>(
    raw_json: &str,
    paths: &[&str],
    visit: &mut F,
) -> std::result::Result<(), serde_json::Error>
where
    F: FnMut(usize, JsonLeaf<'_>),
{
    let mut de = serde_json::Deserializer::from_str(raw_json);
    let active: Vec<(usize, Option<&str>)> = paths
        .iter()
        .enumerate()
        .map(|(i, &p)| (i, Some(p)))
        .collect();
    MultiPathSeed {
        active: &active,
        visit,
    }
    .deserialize(&mut de)?;
    de.end()
}

/// Deserializes a JSON object key with zero allocation when unescaped.
struct KeyStr<'de>(Cow<'de, str>);

impl<'de> de::Deserialize<'de> for KeyStr<'de> {
    #[inline]
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct KeyVisitor;
        impl<'de> Visitor<'de> for KeyVisitor {
            type Value = KeyStr<'de>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON key string")
            }

            #[inline]
            fn visit_borrowed_str<E: de::Error>(self, v: &'de str) -> Result<Self::Value, E> {
                Ok(KeyStr(Cow::Borrowed(v)))
            }

            #[inline]
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(KeyStr(Cow::Owned(v.to_owned())))
            }

            #[inline]
            fn visit_string<E: de::Error>(self, v: String) -> Result<Self::Value, E> {
                Ok(KeyStr(Cow::Owned(v)))
            }
        }
        deserializer.deserialize_str(KeyVisitor)
    }
}

struct SinglePathSeed<'a, F> {
    /// `None` means the target path has been matched and we are at leaf position.
    remaining: Option<&'a str>,
    visit: &'a mut F,
}

impl<'de, 'a, F: FnMut(JsonLeaf<'_>)> DeserializeSeed<'de> for SinglePathSeed<'a, F> {
    type Value = ();

    #[inline]
    fn deserialize<D: de::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de, 'a, F: FnMut(JsonLeaf<'_>)> Visitor<'de> for SinglePathSeed<'a, F> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON value")
    }

    #[inline]
    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        Ok(())
    }

    #[inline]
    fn visit_none<E: de::Error>(self) -> Result<(), E> {
        Ok(())
    }

    #[inline]
    fn visit_bool<E: de::Error>(self, v: bool) -> Result<(), E> {
        if self.remaining.is_none() {
            (self.visit)(JsonLeaf::Bool(v));
        }
        Ok(())
    }

    #[inline]
    fn visit_i64<E: de::Error>(self, v: i64) -> Result<(), E> {
        if self.remaining.is_none() {
            (self.visit)(JsonLeaf::I64(v));
        }
        Ok(())
    }

    #[inline]
    fn visit_u64<E: de::Error>(self, v: u64) -> Result<(), E> {
        if self.remaining.is_none() {
            (self.visit)(JsonLeaf::U64(v));
        }
        Ok(())
    }

    #[inline]
    fn visit_f64<E: de::Error>(self, v: f64) -> Result<(), E> {
        if self.remaining.is_none() {
            (self.visit)(JsonLeaf::F64(v));
        }
        Ok(())
    }

    #[inline]
    fn visit_str<E: de::Error>(self, v: &str) -> Result<(), E> {
        if self.remaining.is_none() {
            (self.visit)(JsonLeaf::Str(v));
        }
        Ok(())
    }

    #[inline]
    fn visit_borrowed_str<E: de::Error>(self, v: &'de str) -> Result<(), E> {
        if self.remaining.is_none() {
            (self.visit)(JsonLeaf::Str(v));
        }
        Ok(())
    }

    #[inline]
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        while seq
            .next_element_seed(SinglePathSeed {
                remaining: self.remaining,
                visit: self.visit,
            })?
            .is_some()
        {}
        Ok(())
    }

    #[inline]
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let Some(target) = self.remaining else {
            while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
            return Ok(());
        };
        while let Some(KeyStr(key)) = map.next_key::<KeyStr<'de>>()? {
            if let Some(next_rem) = step_dotted_key(target, key.as_ref()) {
                map.next_value_seed(SinglePathSeed {
                    remaining: next_rem,
                    visit: self.visit,
                })?;
            } else {
                let _ = map.next_value::<IgnoredAny>()?;
            }
        }
        Ok(())
    }
}

struct MultiPathSeed<'a, F> {
    active: &'a [(usize, Option<&'a str>)],
    visit: &'a mut F,
}

impl<'de, 'a, F: FnMut(usize, JsonLeaf<'_>)> DeserializeSeed<'de> for MultiPathSeed<'a, F> {
    type Value = ();

    #[inline]
    fn deserialize<D: de::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de, 'a, F: FnMut(usize, JsonLeaf<'_>)> Visitor<'de> for MultiPathSeed<'a, F> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON value")
    }

    #[inline]
    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        Ok(())
    }

    #[inline]
    fn visit_none<E: de::Error>(self) -> Result<(), E> {
        Ok(())
    }

    #[inline]
    fn visit_bool<E: de::Error>(self, v: bool) -> Result<(), E> {
        self.emit_leaf(JsonLeaf::Bool(v));
        Ok(())
    }

    #[inline]
    fn visit_i64<E: de::Error>(self, v: i64) -> Result<(), E> {
        self.emit_leaf(JsonLeaf::I64(v));
        Ok(())
    }

    #[inline]
    fn visit_u64<E: de::Error>(self, v: u64) -> Result<(), E> {
        self.emit_leaf(JsonLeaf::U64(v));
        Ok(())
    }

    #[inline]
    fn visit_f64<E: de::Error>(self, v: f64) -> Result<(), E> {
        self.emit_leaf(JsonLeaf::F64(v));
        Ok(())
    }

    #[inline]
    fn visit_str<E: de::Error>(self, v: &str) -> Result<(), E> {
        self.emit_leaf(JsonLeaf::Str(v));
        Ok(())
    }

    #[inline]
    fn visit_borrowed_str<E: de::Error>(self, v: &'de str) -> Result<(), E> {
        self.emit_leaf(JsonLeaf::Str(v));
        Ok(())
    }

    #[inline]
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        while seq
            .next_element_seed(MultiPathSeed {
                active: self.active,
                visit: self.visit,
            })?
            .is_some()
        {}
        Ok(())
    }

    #[inline]
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let mut child_active = Vec::new();
        while let Some(KeyStr(key)) = map.next_key::<KeyStr<'de>>()? {
            child_active.clear();
            for &(idx, rem_opt) in self.active {
                let Some(rem) = rem_opt else { continue };
                if let Some(next_rem) = step_dotted_key(rem, key.as_ref()) {
                    child_active.push((idx, next_rem));
                }
            }
            if child_active.is_empty() {
                let _ = map.next_value::<IgnoredAny>()?;
            } else {
                map.next_value_seed(MultiPathSeed {
                    active: &child_active,
                    visit: self.visit,
                })?;
            }
        }
        Ok(())
    }
}

impl<F: FnMut(usize, JsonLeaf<'_>)> MultiPathSeed<'_, F> {
    #[inline]
    fn emit_leaf(self, leaf: JsonLeaf<'_>) {
        for &(idx, rem) in self.active {
            if rem.is_none() {
                (self.visit)(idx, leaf);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn visits_nested_arrays_literal_dotted_keys_and_hybrid_paths() {
        let raw = r#"{"text_content":"huge body","a":[{"b":[1,null,[2,"3"]]},{"b":4}],"a.b":5,"fid":42,"x.y":{"z":9},"x":{"y.z":10},"x.y.z":11}"#;
        let mut vals = Vec::new();
        visit_source_path(raw, "a.b", &mut |leaf| {
            if let Some(n) = leaf.as_i64() {
                vals.push(n);
            }
        })
        .unwrap();
        assert_eq!(vals, vec![1, 2, 3, 4, 5]);

        let mut xyz = Vec::new();
        visit_source_path(raw, "x.y.z", &mut |leaf| {
            if let Some(n) = leaf.as_i64() {
                xyz.push(n);
            }
        })
        .unwrap();
        assert_eq!(xyz, vec![9, 10, 11]);

        let paths = ["fid", "a.b", "x.y.z"];
        let mut multi = [Vec::new(), Vec::new(), Vec::new()];
        visit_source_paths(raw, &paths, &mut |idx, leaf| {
            if let Some(n) = leaf.as_i64() {
                multi[idx].push(n);
            }
        })
        .unwrap();
        assert_eq!(multi[0], vec![42]);
        assert_eq!(multi[1], vec![1, 2, 3, 4, 5]);
        assert_eq!(multi[2], vec![9, 10, 11]);
    }
}
