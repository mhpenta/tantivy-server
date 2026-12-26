use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Datelike, Timelike, Utc};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::backup::{BackupManager, SnapshotRequest};
use crate::config::BackupConfig;
use crate::error::{AppError, Result};

/// Parsed standard 5-field UTC cron schedule (`minute hour dom month dow`).
#[derive(Debug, Clone)]
pub struct CronSchedule {
    minutes: Vec<bool>,
    hours: Vec<bool>,
    days_of_month: Vec<bool>,
    months: Vec<bool>,
    days_of_week: Vec<bool>,
    dom_wildcard: bool,
    dow_wildcard: bool,
}

impl CronSchedule {
    /// Parse a five-field UTC schedule or a supported shorthand such as `@daily`.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid syntax, steps or out-of-range field values.
    pub fn parse(expr: &str) -> Result<Self> {
        let expanded = match expr.trim() {
            "@yearly" | "@annually" => "0 0 1 1 *",
            "@monthly" => "0 0 1 * *",
            "@weekly" => "0 0 * * 0",
            "@daily" | "@midnight" => "0 0 * * *",
            "@hourly" => "0 * * * *",
            other => other,
        };
        let fields: Vec<&str> = expanded.split_whitespace().collect();
        if fields.len() != 5 {
            return Err(AppError::Invalid(format!(
                "invalid cron schedule '{expr}': expected 5 fields (minute hour dom month dow)"
            )));
        }

        let minutes = parse_field(fields[0], 0, 59, false)?;
        let hours = parse_field(fields[1], 0, 23, false)?;
        let days_of_month = parse_field(fields[2], 1, 31, false)?;
        let months = parse_field(fields[3], 1, 12, false)?;
        let days_of_week = parse_field(fields[4], 0, 7, true)?;

        Ok(Self {
            minutes,
            hours,
            days_of_month,
            months,
            days_of_week,
            dom_wildcard: fields[2] == "*",
            dow_wildcard: fields[4] == "*",
        })
    }

    /// Check whether the supplied UTC minute satisfies this schedule.
    pub fn matches(&self, dt: DateTime<Utc>) -> bool {
        let min = dt.minute() as usize;
        let hr = dt.hour() as usize;
        let dom = dt.day() as usize;
        let mon = dt.month() as usize;
        let dow = dt.weekday().num_days_from_sunday() as usize;

        if !self.minutes[min] || !self.hours[hr] || !self.months[mon] {
            return false;
        }
        match (self.dom_wildcard, self.dow_wildcard) {
            (true, true) => true,
            (false, true) => self.days_of_month[dom],
            (true, false) => self.days_of_week[dow],
            (false, false) => self.days_of_month[dom] || self.days_of_week[dow],
        }
    }
}

fn parse_field(raw: &str, min: usize, max: usize, wrap_seven_to_zero: bool) -> Result<Vec<bool>> {
    let size = if wrap_seven_to_zero { 7 } else { max + 1 };
    let mut table = vec![false; size];

    for part in raw.split(',') {
        let (range_part, step) = match part.split_once('/') {
            Some((r, s)) => {
                let st: usize = s.parse().map_err(|_| {
                    AppError::Invalid(format!("invalid cron step '{s}' in '{raw}'"))
                })?;
                if st == 0 {
                    return Err(AppError::Invalid(format!(
                        "cron step cannot be 0 in '{raw}'"
                    )));
                }
                (r, st)
            }
            None => (part, 1),
        };

        let (start, end) = if range_part == "*" {
            (min, if wrap_seven_to_zero { 6 } else { max })
        } else if let Some((a, b)) = range_part.split_once('-') {
            let sa: usize = a.parse().map_err(|_| {
                AppError::Invalid(format!("invalid cron range start '{a}' in '{raw}'"))
            })?;
            let sb: usize = b.parse().map_err(|_| {
                AppError::Invalid(format!("invalid cron range end '{b}' in '{raw}'"))
            })?;
            if sa < min || sb > max || sa > sb {
                return Err(AppError::Invalid(format!(
                    "cron range '{range_part}' out of bounds [{min},{max}]"
                )));
            }
            (sa, sb)
        } else {
            let v: usize = range_part.parse().map_err(|_| {
                AppError::Invalid(format!("invalid cron value '{range_part}' in '{raw}'"))
            })?;
            if v < min || v > max {
                return Err(AppError::Invalid(format!(
                    "cron value {v} out of bounds [{min},{max}]"
                )));
            }
            // A stepped 7 starts at the last day of the input range.
            // Only fold Sunday to slot zero when filling the lookup table.
            if part.contains('/') && v < max {
                (v, if wrap_seven_to_zero { 6 } else { max })
            } else {
                (v, v)
            }
        };

        for v in (start..=end).step_by(step) {
            let idx = if wrap_seven_to_zero && v == 7 { 0 } else { v };
            table[idx] = true;
        }
    }

    Ok(table)
}

/// Background UTC cron scheduler triggering periodic snapshots.
#[derive(Debug)]
pub struct BackupScheduler {
    stop_tx: watch::Sender<bool>,
    handle: JoinHandle<()>,
}

impl BackupScheduler {
    /// Start periodic backups on the current Tokio runtime, returning `None` if scheduling is disabled.
    ///
    /// # Errors
    ///
    /// Returns an error if the configured schedule cannot be parsed.
    pub fn start(cfg: &BackupConfig, manager: Arc<BackupManager>) -> Result<Option<Self>> {
        if cfg.schedule.trim().is_empty() || !cfg.enabled() {
            return Ok(None);
        }
        let schedule = CronSchedule::parse(&cfg.schedule)?;
        let (stop_tx, mut stop_rx) = watch::channel(false);

        let handle = tokio::spawn(async move {
            let mut last_fired_minute: Option<i64> = None;
            loop {
                tokio::select! {
                    result = stop_rx.changed() => {
                        if result.is_err() || *stop_rx.borrow_and_update() {
                            break;
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {
                        let now = Utc::now();
                        let minute_bucket = now.timestamp() / 60;
                        if last_fired_minute == Some(minute_bucket) {
                            continue;
                        }
                        if schedule.matches(now) {
                            last_fired_minute = Some(minute_bucket);
                            let name = format!("scheduled-{}", now.format("%Y%m%d-%H%M%S"));
                            if let Err(e) = manager.start_snapshot(&name, SnapshotRequest::default()).await {
                                tracing::error!(snapshot = %name, error = %e, "scheduled snapshot failed to start");
                            }
                        }
                    }
                }
            }
        });

        Ok(Some(Self { stop_tx, handle }))
    }

    /// Signal the scheduler once and surface any failure of its worker task.
    ///
    /// # Errors
    ///
    /// Returns an error if the scheduler task panicked or was cancelled.
    pub async fn stop(self) -> Result<()> {
        // A closed receiver means the task already exited. Join it either way.
        let _ = self.stop_tx.send(true);
        self.handle.await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn cron_schedule_matching() {
        let sched = CronSchedule::parse("0 2 * * *").unwrap();
        let hit = Utc.with_ymd_and_hms(2026, 6, 15, 2, 0, 0).unwrap();
        let miss = Utc.with_ymd_and_hms(2026, 6, 15, 3, 0, 0).unwrap();
        assert!(sched.matches(hit));
        assert!(!sched.matches(miss));

        let step = CronSchedule::parse("*/15 * * * *").unwrap();
        assert!(step.matches(Utc.with_ymd_and_hms(2026, 6, 15, 10, 30, 0).unwrap()));
        assert!(!step.matches(Utc.with_ymd_and_hms(2026, 6, 15, 10, 31, 0).unwrap()));

        let daily = CronSchedule::parse("@daily").unwrap();
        assert!(daily.matches(Utc.with_ymd_and_hms(2026, 6, 15, 0, 0, 0).unwrap()));
        assert!(CronSchedule::parse("invalid").is_err());
    }

    #[test]
    fn stepped_sunday_and_large_steps_stay_in_range() {
        let sunday = Utc.with_ymd_and_hms(2024, 3, 31, 0, 0, 0).unwrap();
        let schedule = CronSchedule::parse("0 0 * * 7/2").unwrap();
        assert!(schedule.matches(sunday));
        assert!(!schedule.matches(sunday + chrono::Duration::days(1)));
        let field = parse_field(&format!("1/{}", usize::MAX), 0, 59, false).unwrap();
        assert!(field[1]);
        assert_eq!(field.iter().filter(|&&v| v).count(), 1);
    }

    #[tokio::test]
    async fn stop_reports_a_panicked_scheduler() {
        let (stop_tx, _rx) = watch::channel(false);
        let handle = tokio::spawn(async { panic!("scheduler failed") });
        let error = BackupScheduler { stop_tx, handle }
            .stop()
            .await
            .unwrap_err();
        assert!(matches!(error, AppError::Worker(err) if err.is_panic()));
    }

    #[tokio::test]
    async fn scheduler_exits_when_dropped_without_stop() {
        let tmp = tempfile::tempdir().unwrap();
        let cfg = BackupConfig {
            schedule: "@yearly".into(),
            store: tmp.path().join("backup").display().to_string(),
            ..Default::default()
        };
        let data = crate::config::DataConfig {
            dir: tmp.path().join("data"),
            ..Default::default()
        };
        let engine = crate::engine::Engine::open(data, Default::default()).unwrap();
        let mgr = BackupManager::from_config(cfg.clone(), engine, Default::default())
            .unwrap()
            .unwrap();
        let scheduler = BackupScheduler::start(&cfg, Arc::new(mgr))
            .unwrap()
            .unwrap();
        let BackupScheduler {
            stop_tx,
            handle: worker,
        } = scheduler;
        drop(stop_tx);
        tokio::time::timeout(Duration::from_secs(2), worker)
            .await
            .unwrap()
            .unwrap();
    }
}
