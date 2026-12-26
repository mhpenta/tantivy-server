use super::CollapseKey;
use crate::error::{AppError, Result};
use crate::fast_field_cache::{decode_ordinal, FastFieldCache};
use crate::schema::FieldKind;
use tantivy::{DocId, SegmentReader};

pub(super) enum SegmentCollapseReader {
    I64(Option<tantivy::columnar::Column<i64>>),
    F64(Option<tantivy::columnar::Column<f64>>),
    Date(Option<tantivy::columnar::Column<tantivy::DateTime>>),
    Str(Option<tantivy::columnar::StrColumn>),
}

impl SegmentCollapseReader {
    pub(super) fn open_cached(
        seg: &SegmentReader,
        field: &str,
        kind: FieldKind,
        cache: Option<&FastFieldCache>,
    ) -> Result<Self> {
        let ff = seg.fast_fields();
        Ok(match kind {
            FieldKind::I64 => Self::I64(match cache {
                Some(c) => c.get_i64(seg, field)?,
                None => ff.column_opt(field)?,
            }),
            FieldKind::F64 => Self::F64(match cache {
                Some(c) => c.get_f64(seg, field)?,
                None => ff.column_opt(field)?,
            }),
            FieldKind::Date => Self::Date(match cache {
                Some(c) => c.get_date(seg, field)?,
                None => ff.column_opt(field)?,
            }),
            FieldKind::Keyword | FieldKind::Text => Self::Str(match cache {
                Some(c) => c.get_str(seg, field)?,
                None => ff.str(field)?,
            }),
            FieldKind::Bool => Self::I64(None),
        })
    }

    pub(super) fn extract_key(&self, doc: DocId, field: &str) -> Result<CollapseKey> {
        fn single<T>(mut values: impl Iterator<Item = T>, field: &str) -> Result<Option<T>> {
            let first = values.next();
            if values.next().is_some() {
                return Err(AppError::IllegalArgument(format!(
                    "collapse field '{field}' must be single-valued"
                )));
            }
            Ok(first)
        }
        let key = match self {
            Self::I64(Some(c)) => single(c.values_for_doc(doc), field)?.map(CollapseKey::I64),
            Self::F64(Some(c)) => {
                single(c.values_for_doc(doc), field)?.map(|v| CollapseKey::F64Bits(v.to_bits()))
            }
            Self::Date(Some(c)) => single(c.values_for_doc(doc), field)?
                .map(|dt| CollapseKey::DateNs(dt.into_timestamp_nanos())),
            Self::Str(Some(c)) => single(c.term_ords(doc), field)?
                .map(|ord| decode_ordinal(c, ord))
                .transpose()?
                .map(CollapseKey::Str),
            _ => None,
        };
        Ok(key.unwrap_or(CollapseKey::Missing))
    }
}
