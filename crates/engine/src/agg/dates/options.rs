//! Validate dates before collecting any documents, even when no buckets match.

use std::sync::Arc;

use serde::Deserialize;
use serde_json::{Map, Value};

use super::{AggContext, BucketOrder, CalendarInterval};
use crate::agg::options::or_default;
use crate::aggregation::BucketAggregation;
use crate::date_math::aggregation_date;
use crate::error::{AppError, Result};
use crate::schema::FieldKind;
use crate::tz::{format_es_date, TimeZone};

const MAX_DATE_RANGES: usize = 100;

#[derive(Deserialize)]
struct DateInput<'a> {
    field: &'a str,
    #[serde(default, borrow, deserialize_with = "or_default")]
    time_zone: Option<&'a str>,
    #[serde(default, borrow, deserialize_with = "or_default")]
    format: Option<&'a str>,
    #[serde(default, borrow, deserialize_with = "or_default")]
    calendar_interval: Option<&'a str>,
    #[serde(default, deserialize_with = "or_default")]
    min_doc_count: Option<u64>,
}

impl<'a> DateInput<'a> {
    fn parse(raw: &'a Map<String, Value>, name: &str, shards: &[AggContext<'_>]) -> Result<Self> {
        let input = Self::deserialize(raw)
            .map_err(|_| AppError::Invalid(format!("{name} requires 'field'")))?;
        validate_date_field(input.field, name, shards)?;
        Ok(input)
    }

    fn date_options(&self) -> Result<DateOptions<'a>> {
        let tz = TimeZone::parse(self.time_zone)?;
        format_es_date(0, &tz, self.format)?;
        Ok(DateOptions {
            field: self.field,
            tz,
            format: self.format,
        })
    }
}

fn validate_date_field(field: &str, name: &str, shards: &[AggContext<'_>]) -> Result<()> {
    if shards
        .iter()
        .find_map(|ctx| ctx.schema.field_spec(field))
        .is_some_and(|spec| spec.kind != FieldKind::Date)
    {
        return Err(AppError::Invalid(format!(
            "{name} field '{field}' must be mapped as date"
        )));
    }
    Ok(())
}

pub(super) struct DateOptions<'a> {
    pub(super) field: &'a str,
    pub(super) tz: Arc<TimeZone>,
    pub(super) format: Option<&'a str>,
}

pub(super) struct HistogramOptions<'a> {
    pub(super) date: DateOptions<'a>,
    pub(super) interval: CalendarInterval,
    pub(super) min_doc_count: u64,
    pub(super) order: BucketOrder,
    pub(super) extended_bounds: Option<ExtendedBounds>,
}

impl<'a> HistogramOptions<'a> {
    pub(super) fn calendar(
        bucket: &'a BucketAggregation,
        interval: CalendarInterval,
        shards: &[AggContext<'_>],
    ) -> Result<Self> {
        validate_date_field(&bucket.field, "date_histogram", shards)?;
        Ok(Self {
            date: DateOptions {
                field: &bucket.field,
                tz: TimeZone::parse(None)?,
                format: None,
            },
            interval,
            min_doc_count: bucket.min_doc_count.unwrap_or(0),
            order: bucket.order.unwrap_or(BucketOrder::KeyAsc),
            extended_bounds: None,
        })
    }

    pub(super) fn parse(raw: &'a Map<String, Value>, shards: &[AggContext<'_>]) -> Result<Self> {
        let input = DateInput::parse(raw, "date_histogram", shards)?;
        let interval = input
            .calendar_interval
            .ok_or_else(|| AppError::Invalid("date_histogram requires 'calendar_interval'".into()))?
            .parse()?;
        let date = input.date_options()?;
        let extended_bounds = raw
            .get("extended_bounds")
            .and_then(Value::as_object)
            .map(|bounds| ExtendedBounds::parse(bounds, &date.tz, shards[0].now_ms()))
            .transpose()?;
        Ok(Self {
            date,
            interval,
            min_doc_count: input.min_doc_count.unwrap_or(0),
            order: BucketOrder::for_histogram(raw.get("order")),
            extended_bounds,
        })
    }
}

pub(super) struct ExtendedBounds {
    min_ms: i64,
    max_ms: i64,
}

impl ExtendedBounds {
    fn parse(raw: &Map<String, Value>, tz: &TimeZone, now_ms: i64) -> Result<Self> {
        let bound = |key: &str| {
            raw.get(key)
                .and_then(|v| aggregation_date(v, tz, now_ms))
                .ok_or_else(|| {
                    AppError::Invalid(format!("extended_bounds.{key} must be a valid date"))
                })
        };
        let min_ms = bound("min")?;
        let max_ms = bound("max")?;
        if min_ms > max_ms {
            return Err(AppError::Invalid(
                "extended_bounds.min cannot be after extended_bounds.max".into(),
            ));
        }
        Ok(Self { min_ms, max_ms })
    }

    pub(super) fn bucket_limits(&self, interval: CalendarInterval, tz: &TimeZone) -> (i64, i64) {
        let start = |ms| interval.bucket_start_ms(ms, tz).unwrap_or(ms);
        (start(self.min_ms), start(self.max_ms))
    }
}

pub(super) struct DateRangeOptions<'a> {
    pub(super) date: DateOptions<'a>,
    pub(super) ranges: Vec<DateRangeBound>,
}

impl<'a> DateRangeOptions<'a> {
    pub(super) fn parse(raw: &'a Map<String, Value>, shards: &[AggContext<'_>]) -> Result<Self> {
        let date = DateInput::parse(raw, "date_range", shards)?.date_options()?;
        let entries = raw
            .get("ranges")
            .and_then(Value::as_array)
            .ok_or_else(|| AppError::Invalid("date_range requires 'ranges' array".into()))?;
        if !(1..=MAX_DATE_RANGES).contains(&entries.len()) {
            return Err(AppError::Invalid(format!(
                "date_range ranges must contain 1-{MAX_DATE_RANGES} entries"
            )));
        }
        let mut ranges = Vec::with_capacity(entries.len());
        for (i, entry) in entries.iter().enumerate() {
            ranges.push(DateRangeBound::parse(entry, i, &date, shards[0].now_ms())?);
        }
        // Unbounded starts come first and unbounded ends last.
        ranges.sort_by_key(|r| (r.from_ms, r.to_ms.is_none(), r.to_ms));
        Ok(Self { date, ranges })
    }
}

#[derive(Clone)]
pub(super) struct DateRangeBound {
    pub(super) key: String,
    pub(super) from_ms: Option<i64>,
    pub(super) to_ms: Option<i64>,
}

impl DateRangeBound {
    fn parse(raw: &Value, i: usize, date: &DateOptions<'_>, now_ms: i64) -> Result<Self> {
        let obj = raw.as_object().ok_or_else(|| {
            AppError::Invalid(format!("date_range ranges[{i}] must be an object"))
        })?;
        let bound = |key: &str| {
            obj.get(key)
                .filter(|v| !v.is_null())
                .map(|v| {
                    aggregation_date(v, &date.tz, now_ms).ok_or_else(|| {
                        AppError::Invalid(format!("date_range ranges[{i}].{key} invalid date"))
                    })
                })
                .transpose()
        };
        let from_ms = bound("from")?;
        let to_ms = bound("to")?;
        if from_ms.is_none() && to_ms.is_none() {
            return Err(AppError::Invalid(format!(
                "date_range ranges[{i}] requires from or to"
            )));
        }
        let key = match obj
            .get("key")
            .and_then(Value::as_str)
            .filter(|k| !k.is_empty())
        {
            Some(key) => key.to_owned(),
            None => {
                let label = |ms| match ms {
                    Some(ms) => format_es_date(ms, &date.tz, date.format),
                    None => Ok("*".into()),
                };
                format!("{}-{}", label(from_ms)?, label(to_ms)?)
            }
        };
        Ok(Self {
            key,
            from_ms,
            to_ms,
        })
    }
}
