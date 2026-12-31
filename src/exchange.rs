//! Exchange schedule: is "trading inactive" the scheduled Thursday 03:00–05:00 ET pause
//! (shown as EXCHANGE PAUSED) or something unscheduled? Kalshi publishes the schedule in
//! US Eastern wall-clock time; DST follows the US rule (2nd Sunday of March 02:00 →
//! 1st Sunday of November 02:00).

use serde_json::Value;

use crate::units::{civil_from_days, days_from_civil, parse_rfc3339_ms};

#[derive(Debug, Clone, Default)]
pub struct ExchangeState {
    /// `trading_active` for the crypto shard (exchange_index 2), else the global flag.
    pub trading_active: Option<bool>,
    /// The published schedule says the exchange is closed right now.
    pub scheduled_closed: Option<bool>,
    pub error: Option<String>,
}

impl ExchangeState {
    pub fn label(&self) -> String {
        match (self.trading_active, self.scheduled_closed) {
            (Some(true), _) => "OPEN".into(),
            (Some(false), Some(true)) => "EXCHANGE PAUSED — scheduled (Thursday 03:00–05:00 ET)".into(),
            (Some(false), _) => "TRADING INACTIVE — not in the published schedule".into(),
            (None, _) => match &self.error {
                Some(error) => format!("UNKNOWN — {error}"),
                None => "UNKNOWN — not read yet".into(),
            },
        }
    }
}

/// `trading_active` for `shard` from `GET /exchange/status`.
pub fn trading_active(status: &Value, shard: i64) -> Option<bool> {
    status["exchange_index_statuses"]
        .as_array()
        .and_then(|shards| shards.iter().find(|entry| entry["exchange_index"].as_i64() == Some(shard)))
        .and_then(|entry| entry["trading_active"].as_bool())
        .or_else(|| status["trading_active"].as_bool())
}

/// US Eastern offset from UTC in hours at `utc_ms` (−4 in DST, −5 otherwise).
pub fn eastern_offset_hours(utc_ms: i64) -> i64 {
    let seconds = utc_ms.div_euclid(1000);
    let (year, ..) = civil_from_days(seconds.div_euclid(86_400));
    let nth_sunday = |month: i64, nth: i64| {
        let first = days_from_civil(year, month, 1);
        let weekday = (first + 4).rem_euclid(7); // 1970-01-01 was a Thursday; 0 = Sunday
        first + (7 - weekday) % 7 + 7 * (nth - 1)
    };
    let dst_start = nth_sunday(3, 2) * 86_400 + 7 * 3600; // 02:00 EST = 07:00 UTC
    let dst_end = nth_sunday(11, 1) * 86_400 + 6 * 3600; // 02:00 EDT = 06:00 UTC
    if seconds >= dst_start && seconds < dst_end {
        -4
    } else {
        -5
    }
}

/// Whether `GET /exchange/schedule` says the exchange is closed at `utc_ms`.
pub fn scheduled_closed(schedule: &Value, utc_ms: i64) -> Option<bool> {
    let schedule = &schedule["schedule"];
    for window in schedule["maintenance_windows"].as_array().into_iter().flatten() {
        let start = window["start_datetime"].as_str().and_then(parse_rfc3339_ms);
        let end = window["end_datetime"].as_str().and_then(parse_rfc3339_ms);
        if let (Some(start), Some(end)) = (start, end) {
            if utc_ms >= start && utc_ms < end {
                return Some(true);
            }
        }
    }
    let local = utc_ms.div_euclid(1000) + eastern_offset_hours(utc_ms) * 3600;
    let days = local.div_euclid(86_400);
    let minute = local.rem_euclid(86_400) / 60;
    let weekday = ["thursday", "friday", "saturday", "sunday", "monday", "tuesday", "wednesday"][days.rem_euclid(7) as usize];
    let hours = schedule["standard_hours"].as_array()?.iter().find(|block| {
        let start = block["start_time"].as_str().and_then(parse_rfc3339_ms).unwrap_or(i64::MIN);
        let end = block["end_time"].as_str().and_then(parse_rfc3339_ms).unwrap_or(i64::MAX);
        utc_ms >= start && utc_ms < end
    })?;
    let parse = |text: &str| -> Option<i64> {
        let (hour, min) = text.split_once(':')?;
        Some(hour.parse::<i64>().ok()? * 60 + min.parse::<i64>().ok()?)
    };
    let open = hours[weekday].as_array()?.iter().any(|session| {
        let (Some(open), Some(close)) = (
            session["open_time"].as_str().and_then(parse),
            session["close_time"].as_str().and_then(parse),
        ) else {
            return false;
        };
        let close = if close == 0 { 24 * 60 } else { close }; // "00:00" close = end of day
        minute >= open && minute < close
    });
    Some(!open)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn thursday_pause_is_scheduled_closed_in_eastern_time() {
        // The relevant part of Kalshi's published schedule.
        let day = r#"[{"open_time":"00:00","close_time":"00:00"}]"#;
        let schedule: Value = serde_json::from_str(&format!(
            r#"{{"schedule":{{"maintenance_windows":[],"standard_hours":[{{"start_time":"2024-12-01T00:00:00Z","end_time":"2200-12-01T00:00:00Z",
            "monday":{day},"tuesday":{day},"wednesday":{day},"friday":{day},"saturday":{day},"sunday":{day},
            "thursday":[{{"open_time":"00:00","close_time":"03:00"}},{{"open_time":"05:00","close_time":"00:00"}}]}}]}}}}"#
        ))
        .unwrap();
        // Thu 2026-10-08 07:30 UTC = 03:30 EDT → closed; 09:30 UTC = 05:30 EDT → open.
        let thursday = days_from_civil(2026, 10, 8) * 86_400 * 1000;
        assert_eq!(scheduled_closed(&schedule, thursday + 7 * 3_600_000 + 1_800_000), Some(true));
        assert_eq!(scheduled_closed(&schedule, thursday + 9 * 3_600_000 + 1_800_000), Some(false));
        // Thu 2026-12-03 08:30 UTC = 03:30 EST → closed (winter offset).
        let winter = days_from_civil(2026, 12, 3) * 86_400 * 1000;
        assert_eq!(scheduled_closed(&schedule, winter + 8 * 3_600_000 + 1_800_000), Some(true));
        assert_eq!(scheduled_closed(&schedule, winter + 7 * 3_600_000 + 1_800_000), Some(false));
    }
}
