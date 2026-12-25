use axum::body::Bytes;
use serde::de::{self, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::ser::SerializeSeq;
use serde::{Deserialize, Serialize, Serializer};
use uuid::Uuid;

use super::document::UpdateRequest;
use super::json::AppJson;
use crate::engine::{
    compat::BulkDetailRef,
    routing::{BulkResolver, PreparedBulkBuilder, PreparedBulkPlan},
    writer::PreparedAction,
    BulkItem, Operation,
};
use crate::error::{AppError, Result};
use crate::metrics::Metrics;

fn bulk_metric_label(operation: Operation) -> &'static str {
    match operation {
        Operation::Index => "bulk_index",
        Operation::Create => "bulk_create",
        Operation::Update => "bulk_update",
        Operation::Delete => "bulk_delete",
    }
}

pub(super) fn record_bulk_operations(metrics: &Metrics, items: &[BulkItem]) {
    let mut first_index: Option<&str> = None;
    let mut single_counts = [0u64; 4];
    let mut multi: Option<std::collections::HashMap<(&str, &'static str), u64>> = None;

    for item in items {
        if item.outcome.is_err() {
            continue;
        }
        let idx = item.index.as_ref();
        if let Some(map) = &mut multi {
            *map.entry((idx, bulk_metric_label(item.action)))
                .or_default() += 1;
            continue;
        }
        match first_index {
            None => {
                first_index = Some(idx);
                single_counts[op_slot(item.action)] += 1;
            }
            Some(prev) if prev == idx => {
                single_counts[op_slot(item.action)] += 1;
            }
            Some(prev) => {
                let mut map = std::collections::HashMap::with_capacity(8);
                for (op, count) in [
                    (Operation::Index, single_counts[0]),
                    (Operation::Create, single_counts[1]),
                    (Operation::Update, single_counts[2]),
                    (Operation::Delete, single_counts[3]),
                ] {
                    if count > 0 {
                        map.insert((prev, bulk_metric_label(op)), count);
                    }
                }
                *map.entry((idx, bulk_metric_label(item.action)))
                    .or_default() += 1;
                multi = Some(map);
            }
        }
    }

    if let Some(map) = multi {
        metrics.record_index_operation_batch(map.into_iter().map(|((idx, op), c)| (idx, op, c)));
    } else if let Some(idx) = first_index {
        metrics.record_index_operation_batch([
            (idx, "bulk_index", single_counts[0]),
            (idx, "bulk_create", single_counts[1]),
            (idx, "bulk_update", single_counts[2]),
            (idx, "bulk_delete", single_counts[3]),
        ]);
    }
}

#[inline]
fn op_slot(op: Operation) -> usize {
    match op {
        Operation::Index => 0,
        Operation::Create => 1,
        Operation::Update => 2,
        Operation::Delete => 3,
    }
}

#[derive(Serialize)]
pub(super) struct EsBulkResponse {
    pub(super) took: u64,
    pub(super) errors: bool,
    pub(super) items: EsBulkItems,
}

/// Serializes `Vec<BulkItem>` directly into the ES bulk response shape without
/// allocating an intermediate `Vec<EsBulkItem>`.
pub(super) struct EsBulkItems(pub(super) Vec<BulkItem>);

impl Serialize for EsBulkItems {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(self.0.len()))?;
        for item in &self.0 {
            seq.serialize_element(&EsBulkItemRef(item))?;
        }
        seq.end()
    }
}

struct EsBulkItemRef<'a>(&'a BulkItem);

impl Serialize for EsBulkItemRef<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(Some(1))?;
        map.serialize_entry(self.0.action.label(), &BulkDetailRef::from(self.0))?;
        map.end()
    }
}

/// Generates visitor methods that drain non-matching JSON types without allocating.
macro_rules! ignore_json_values {
    ($val:expr, $($kind:ident),+ $(,)?) => {
        $(ignore_json_values!(@one $val, $kind);)+
    };
    (@one $val:expr, bool) => {
        fn visit_bool<E: de::Error>(self, _: bool) -> std::result::Result<Self::Value, E> {
            Ok($val)
        }
    };
    (@one $val:expr, i64) => {
        fn visit_i64<E: de::Error>(self, _: i64) -> std::result::Result<Self::Value, E> {
            Ok($val)
        }
    };
    (@one $val:expr, u64) => {
        fn visit_u64<E: de::Error>(self, _: u64) -> std::result::Result<Self::Value, E> {
            Ok($val)
        }
    };
    (@one $val:expr, f64) => {
        fn visit_f64<E: de::Error>(self, _: f64) -> std::result::Result<Self::Value, E> {
            Ok($val)
        }
    };
    (@one $val:expr, str) => {
        fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<Self::Value, E> {
            Ok($val)
        }
    };
    (@one $val:expr, unit) => {
        fn visit_unit<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
            Ok($val)
        }
    };
    (@one $val:expr, seq) => {
        fn visit_seq<A: SeqAccess<'de>>(
            self,
            mut seq: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            while seq.next_element::<IgnoredAny>()?.is_some() {}
            Ok($val)
        }
    };
    (@one $val:expr, map) => {
        fn visit_map<A: MapAccess<'de>>(
            self,
            mut map: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
            Ok($val)
        }
    };
}

enum ParsedId {
    Valid(String),
    Invalid,
}

struct ParsedMetaSpec {
    index: Option<String>,
    id: Option<ParsedId>,
}

// Match keys directly in the deserializer, including escaped spellings.
#[derive(Deserialize)]
#[serde(field_identifier)]
enum MetaKey {
    #[serde(rename = "_index")]
    Index,
    #[serde(rename = "_id")]
    Id,
    #[serde(other)]
    Other,
}

struct ParsedMetaLine {
    action: Operation,
    spec: ParsedMetaSpec,
}

impl<'de> Deserialize<'de> for ParsedMetaSpec {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct SpecVisitor;
        impl<'de> Visitor<'de> for SpecVisitor {
            type Value = ParsedMetaSpec;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("bulk action metadata object")
            }

            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut index = None;
                let mut id = None;
                while let Some(key) = map.next_key()? {
                    match key {
                        MetaKey::Index => index = map.next_value::<OptionString>()?.0,
                        MetaKey::Id => id = Some(map.next_value::<BulkIdValue>()?.0),
                        MetaKey::Other => {
                            map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok(ParsedMetaSpec { index, id })
            }
        }
        deserializer.deserialize_map(SpecVisitor)
    }
}

struct OptionString(Option<String>);

impl<'de> Deserialize<'de> for OptionString {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = OptionString;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("any JSON value")
            }
            fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
                Ok(OptionString(Some(v.to_owned())))
            }
            fn visit_string<E: de::Error>(self, v: String) -> std::result::Result<Self::Value, E> {
                Ok(OptionString(Some(v)))
            }
            ignore_json_values!(OptionString(None), bool, i64, u64, f64, unit, seq, map);
        }
        deserializer.deserialize_any(V)
    }
}

struct BulkIdValue(ParsedId);

impl<'de> Deserialize<'de> for BulkIdValue {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = BulkIdValue;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a nonempty string or integer _id")
            }
            fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
                Ok(BulkIdValue(if v.is_empty() {
                    ParsedId::Invalid
                } else {
                    ParsedId::Valid(v.to_owned())
                }))
            }
            fn visit_string<E: de::Error>(self, v: String) -> std::result::Result<Self::Value, E> {
                Ok(BulkIdValue(if v.is_empty() {
                    ParsedId::Invalid
                } else {
                    ParsedId::Valid(v)
                }))
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> std::result::Result<Self::Value, E> {
                Ok(BulkIdValue(ParsedId::Valid(v.to_string())))
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> std::result::Result<Self::Value, E> {
                Ok(BulkIdValue(ParsedId::Valid(v.to_string())))
            }
            ignore_json_values!(BulkIdValue(ParsedId::Invalid), f64, bool, unit, seq, map);
        }
        deserializer.deserialize_any(V)
    }
}

// Keep the typed operation on the normal path and retain the original
// spelling of unknown actions for the Elasticsearch-compatible error.
#[derive(Deserialize)]
#[serde(untagged)]
enum ActionKey {
    Known(Operation),
    Unsupported(String),
}

enum MetaLineOutcome {
    Ok(ParsedMetaLine),
    Unsupported(String),
    NotObject,
    WrongKeyCount,
    SpecNotObject,
}

impl<'de> Deserialize<'de> for MetaLineOutcome {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = MetaLineOutcome;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object with one bulk action")
            }
            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let Some(action) = map.next_key()? else {
                    return Ok(MetaLineOutcome::WrongKeyCount);
                };
                let spec_opt: SpecOrOther = map.next_value()?;
                if map.next_key::<IgnoredAny>()?.is_some() {
                    map.next_value::<IgnoredAny>()?;
                    while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
                    return Ok(MetaLineOutcome::WrongKeyCount);
                }
                match (action, spec_opt.0) {
                    (ActionKey::Known(action), Some(spec)) => {
                        Ok(MetaLineOutcome::Ok(ParsedMetaLine { action, spec }))
                    }
                    (ActionKey::Unsupported(name), Some(_)) => {
                        Ok(MetaLineOutcome::Unsupported(name))
                    }
                    (_, None) => Ok(MetaLineOutcome::SpecNotObject),
                }
            }
            ignore_json_values!(
                MetaLineOutcome::NotObject,
                bool,
                i64,
                u64,
                f64,
                str,
                unit,
                seq
            );
        }
        deserializer.deserialize_any(V)
    }
}

struct SpecOrOther(Option<ParsedMetaSpec>);

impl<'de> Deserialize<'de> for SpecOrOther {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = SpecOrOther;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("bulk action metadata object")
            }
            fn visit_map<A: MapAccess<'de>>(
                self,
                map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let spec = ParsedMetaSpec::deserialize(de::value::MapAccessDeserializer::new(map))?;
                Ok(SpecOrOther(Some(spec)))
            }
            ignore_json_values!(SpecOrOther(None), bool, i64, u64, f64, str, unit, seq);
        }
        deserializer.deserialize_any(V)
    }
}

pub(super) fn parse_bulk_prepared(
    body: Bytes,
    default_index: Option<String>,
    resolver: BulkResolver,
) -> Result<PreparedBulkPlan> {
    let text = std::str::from_utf8(&body)
        .map_err(|_| AppError::Invalid("bulk payload must be valid UTF-8".into()))?;
    let mut lines = text
        .lines()
        .filter(|l| !l.trim().is_empty())
        .enumerate()
        .peekable();
    if lines.peek().is_none() {
        return Err(AppError::Invalid("bulk payload is empty".into()));
    }

    let mut builder = PreparedBulkBuilder::new(resolver);
    while let Some((i, line)) = lines.next() {
        let meta = match serde_json::from_str::<MetaLineOutcome>(line)
            .map_err(|e| AppError::Invalid(format!("bulk action line {}: {e}", i + 1)))?
        {
            MetaLineOutcome::Ok(meta) => meta,
            MetaLineOutcome::Unsupported(name) => {
                return Err(AppError::Invalid(format!(
                    "unsupported bulk action '{name}'"
                )));
            }
            MetaLineOutcome::NotObject => {
                return Err(AppError::Invalid(format!(
                    "bulk action line {} must be an object",
                    i + 1
                )));
            }
            MetaLineOutcome::WrongKeyCount => {
                return Err(AppError::Invalid(format!(
                    "bulk action line {} must have exactly one action key",
                    i + 1
                )));
            }
            MetaLineOutcome::SpecNotObject => {
                return Err(AppError::Invalid(format!(
                    "bulk action metadata on line {} must be object",
                    i + 1
                )));
            }
        };

        let op = meta.action;
        let (id, auto_id) = match meta.spec.id {
            Some(ParsedId::Valid(id)) => (id, false),
            Some(ParsedId::Invalid) => {
                return Err(AppError::Invalid(format!(
                    "bulk action line {}: _id must be a nonempty string or integer",
                    i + 1
                )));
            }
            None if matches!(op, Operation::Update | Operation::Delete) => {
                return Err(AppError::Invalid(format!(
                    "bulk action line {}: {} requires _id",
                    i + 1,
                    op.label()
                )));
            }
            None => (Uuid::new_v4().to_string(), true),
        };

        let idx_name = meta
            .spec
            .index
            .as_deref()
            .or(default_index.as_deref())
            .ok_or_else(|| {
                AppError::Invalid(format!("bulk action line {} missing _index", i + 1))
            })?;

        match op {
            Operation::Delete => match builder.resolve_target(idx_name) {
                Ok(target) => builder.push_open(idx_name, target, PreparedAction::Delete { id }),
                Err(err) => builder.push_unresolved(idx_name, err, Operation::Delete, id),
            },
            Operation::Index | Operation::Create => {
                let Some((doc_i, doc_line)) = lines.next() else {
                    return Err(AppError::Invalid(format!(
                        "bulk {} missing document body",
                        op.label()
                    )));
                };
                let trimmed = doc_line.trim();
                match builder.resolve_target(idx_name) {
                    Ok(target) => {
                        let built = target
                            .schema
                            .build_document_from_json_str(&id, trimmed)
                            .map_err(|e| {
                                AppError::Invalid(format!("bulk doc line {}: {e}", doc_i + 1))
                            })?
                            .map(|doc| (doc, body.slice_ref(trimmed.as_bytes())));
                        let prepared = if op == Operation::Create {
                            PreparedAction::Create { id, auto_id, built }
                        } else {
                            PreparedAction::Index { id, auto_id, built }
                        };
                        builder.push_open(idx_name, target, prepared);
                    }
                    Err(err) => {
                        crate::engine::schema::validate_document_json(trimmed).map_err(|e| {
                            AppError::Invalid(format!("bulk doc line {}: {e}", doc_i + 1))
                        })?;
                        builder.push_unresolved(idx_name, err, op, id);
                    }
                }
            }
            Operation::Update => {
                let Some((doc_i, doc_line)) = lines.next() else {
                    return Err(AppError::Invalid(
                        "bulk update missing document body".into(),
                    ));
                };
                let AppJson(UpdateRequest {
                    doc,
                    doc_as_upsert: upsert,
                }) = serde_json::from_str(doc_line).map_err(|e| {
                    AppError::Invalid(format!("bulk update line {}: {e}", doc_i + 1))
                })?;
                match builder.resolve_target(idx_name) {
                    Ok(target) => builder.push_open(
                        idx_name,
                        target,
                        PreparedAction::Update { id, doc, upsert },
                    ),
                    Err(err) => builder.push_unresolved(idx_name, err, Operation::Update, id),
                }
            }
        }
    }
    Ok(builder.finish())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::engine::BulkItemResult;
    use serde_json::json;

    #[test]
    fn bulk_errors_preserve_mapping_failures_and_redact_internal_details() {
        for (error, status, kind, reason) in [
            (
                AppError::Invalid("bad date".into()),
                400,
                "mapper_parsing_exception",
                "bad date",
            ),
            (
                AppError::Internal("private details".into()),
                500,
                "internal_server_error",
                "internal server error",
            ),
        ] {
            let error = Arc::new(error);
            let item = || BulkItem {
                action: Operation::Index,
                index: Arc::from("docs"),
                id: "x".into(),
                outcome: Err(Arc::clone(&error)),
            };
            let expected = json!({"type": kind, "reason": reason});
            assert_eq!(
                serde_json::to_value(EsBulkItemRef(&item())).unwrap(),
                json!({"index": {"_index":"docs", "_id":"x", "status":status, "error":expected}})
            );
            let flat = BulkItemResult::from(item());
            assert_eq!(flat.status, status);
            assert_eq!(flat.error, Some(expected));
            assert_eq!(flat.result, None);
        }
    }
}
