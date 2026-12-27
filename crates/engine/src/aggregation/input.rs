//! Keep JSON requests in their original maps. Only a caller adding a typed
//! clause to a raw request needs to move the entries into a mixed collection.

use super::{Aggregation, TypedAggregation};
use indexmap::IndexMap;
use serde_json::{Map, Value};

#[derive(Debug, Clone, Copy)]
pub(crate) enum Input<T, R> {
    Typed(T),
    Raw(R),
}

impl<T, R> Input<T, R> {
    pub(crate) fn as_ref(&self) -> Input<&T, &R> {
        match self {
            Self::Typed(value) => Input::Typed(value),
            Self::Raw(value) => Input::Raw(value),
        }
    }
}

pub(crate) type Named = IndexMap<String, Aggregation>;
pub(crate) type Aggregations = Input<Named, Map<String, Value>>;
pub(crate) type Definitions<'a> = Input<&'a Named, &'a Map<String, Value>>;
pub(crate) type Definition<'a> = Input<&'a TypedAggregation, &'a Value>;

impl Aggregations {
    pub(crate) fn is_empty(&self) -> bool {
        self.as_ref().len() == 0
    }

    pub(crate) fn insert(&mut self, name: String, aggregation: Aggregation) {
        match self {
            Self::Typed(aggs) => {
                aggs.insert(name, aggregation);
            }
            Self::Raw(raw) => {
                let mut aggs: Named = std::mem::take(raw)
                    .into_iter()
                    .map(|(key, value)| (key, Aggregation::raw(value)))
                    .collect();
                aggs.insert(name, aggregation);
                *self = Self::Typed(aggs);
            }
        }
    }
}

impl<'a> Definitions<'a> {
    pub(crate) fn len(self) -> usize {
        match self {
            Self::Typed(aggs) => aggs.len(),
            Self::Raw(aggs) => aggs.len(),
        }
    }

    pub(crate) fn contains_key(self, key: &str) -> bool {
        match self {
            Self::Typed(aggs) => aggs.contains_key(key),
            Self::Raw(aggs) => aggs.contains_key(key),
        }
    }

    pub(crate) fn iter(self) -> impl Iterator<Item = (&'a str, Definition<'a>)> {
        let (typed, raw) = match self {
            Self::Typed(aggs) => (Some(aggs), None),
            Self::Raw(aggs) => (None, Some(aggs)),
        };
        typed
            .into_iter()
            .flatten()
            .map(|(name, agg)| (name.as_str(), agg.0.as_ref()))
            .chain(
                raw.into_iter()
                    .flatten()
                    .map(|(name, value)| (name.as_str(), Input::Raw(value))),
            )
    }
}
