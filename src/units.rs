//! Exact fixed-point units. No `f64` touches a price, a quantity or money.
//!
//! - Prices are integer pips of $0.0001 (Kalshi prices are 4-decimal dollar strings).
//! - Quantities are integer hundredths of a contract (Kalshi `_fp` strings have 2 decimals).

use std::str::FromStr;

use rust_decimal::Decimal;

/// Pips per dollar ($0.0001 per pip).
pub const PIPS: i64 = 10_000;

/// Parses a decimal string into an integer scaled by 10^`scale`. Fails if the text is not
/// a decimal or carries non-zero digits beyond `scale` (it never rounds silently).
pub fn parse_scaled(text: &str, scale: u32) -> Option<i64> {
    let value = Decimal::from_str(text.trim()).ok()?;
    let scaled = value.checked_mul(Decimal::from(10_i64.pow(scale)))?;
    if scaled.fract() != Decimal::ZERO {
        return None;
    }
    i64::try_from(scaled.trunc()).ok()
}

pub fn parse_px(text: &str) -> Option<i64> {
    parse_scaled(text, 4)
}

pub fn parse_qty(text: &str) -> Option<i64> {
    parse_scaled(text, 2)
}

/// Pips → decimal dollars.
pub fn px_decimal(pips: i64) -> Decimal {
    Decimal::new(pips, 4)
}

/// Centi-contracts → decimal contracts.
pub fn qty_decimal(centi: i64) -> Decimal {
    Decimal::new(centi, 2)
}

/// Price for display: "0.46", "0.995", "0.0015" (2–4 decimals, no trailing noise).
pub fn fmt_px(pips: i64) -> String {
    let mut value = px_decimal(pips).normalize();
    if value.scale() < 2 {
        value.rescale(2);
    }
    value.to_string()
}

/// Contracts for display: "12", "0.37", "9028.13".
pub fn fmt_qty(centi: i64) -> String {
    qty_decimal(centi).normalize().to_string()
}

/// Dollars with at least two decimals and no trailing-zero noise beyond that.
pub fn usd(value: Decimal) -> String {
    let mut value = value.normalize();
    if value.scale() < 2 {
        value.rescale(2);
    }
    if value.is_sign_negative() {
        format!("-${}", value.abs())
    } else {
        format!("${value}")
    }
}

/// Unix milliseconds now.
pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| i64::try_from(duration.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or_default()
}

/// Days since 1970-01-01 → (year, month, day) (civil-from-days).
pub fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(month <= 2), month, day)
}

/// (year, month, day) → days since 1970-01-01 (days-from-civil).
pub fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let yoe = year.rem_euclid(400);
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Unix seconds → "YYYY-MM-DD HH:MM:SS UTC".
pub fn utc(seconds: i64) -> String {
    let (year, month, day) = civil_from_days(seconds.div_euclid(86_400));
    let secs = seconds.rem_euclid(86_400);
    format!("{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02} UTC", secs / 3600, secs % 3600 / 60, secs % 60)
}

/// Unix milliseconds → "HH:MM:SS" UTC.
pub fn hms(ms: i64) -> String {
    let secs = ms.div_euclid(1000).rem_euclid(86_400);
    format!("{:02}:{:02}:{:02}", secs / 3600, secs % 3600 / 60, secs % 60)
}

/// Parses RFC 3339 timestamps ("2026-10-09T08:15:00Z", optional fractional seconds, `Z`
/// or a `±HH:MM` offset) into Unix milliseconds.
pub fn parse_rfc3339_ms(text: &str) -> Option<i64> {
    let text = text.trim();
    let (text, offset_minutes) = match text.strip_suffix('Z').or_else(|| text.strip_suffix('z')) {
        Some(rest) => (rest, 0),
        None => {
            let split = text.len().checked_sub(6)?;
            // `get` (not `split_at`): a non-ASCII byte there is a parse error, never a panic.
            let (rest, offset) = (text.get(..split)?, text.get(split..)?);
            let sign = match offset.as_bytes().first()? {
                b'+' => 1,
                b'-' => -1,
                _ => return None,
            };
            let (hours, minutes) = offset[1..].split_once(':')?;
            (rest, sign * (hours.parse::<i64>().ok()? * 60 + minutes.parse::<i64>().ok()?))
        }
    };
    let (date, time) = text.split_once('T')?;
    let mut date = date.split('-');
    let year: i64 = date.next()?.parse().ok()?;
    let month: i64 = date.next()?.parse().ok()?;
    let day: i64 = date.next()?.parse().ok()?;
    let (hms, fraction) = time.split_once('.').unwrap_or((time, ""));
    let mut hms = hms.split(':');
    let hour: i64 = hms.next()?.parse().ok()?;
    let minute: i64 = hms.next()?.parse().ok()?;
    let second: i64 = hms.next()?.parse().ok()?;
    let millis: i64 = if fraction.is_empty() {
        0
    } else {
        format!("{:0<3}", &fraction[..fraction.len().min(3)]).parse().ok()?
    };
    let local = (days_from_civil(year, month, day) * 86_400 + hour * 3600 + minute * 60 + second) * 1000 + millis;
    Some(local - offset_minutes * 60_000)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_parsing_never_rounds() {
        assert_eq!(parse_px("0.4600"), Some(4600));
        assert_eq!(parse_px("0.0015"), Some(15));
        assert_eq!(parse_qty("9028.13"), Some(902_813));
        assert_eq!(parse_qty("-54.00"), Some(-5400));
        assert_eq!(parse_qty("0.375"), None);
        assert_eq!(fmt_px(9950), "0.995");
        assert_eq!(fmt_px(4600), "0.46");
    }

    #[test]
    fn time_helpers_match_known_instants() {
        assert_eq!(utc(0), "1970-01-01 00:00:00 UTC");
        assert_eq!(utc(1_787_553_722), "2026-08-24 06:42:02 UTC");
        assert_eq!(parse_rfc3339_ms("2026-08-24T06:42:02Z"), Some(1_787_553_722_000));
        assert_eq!(parse_rfc3339_ms("2026-10-08T20:01:57.74174Z").map(|ms| ms % 1000), Some(741));
        assert_eq!(parse_rfc3339_ms("2026-08-24T02:42:02-04:00"), Some(1_787_553_722_000));
        assert_eq!(parse_rfc3339_ms("2026-08-24T02:42:02\u{2212}04:00"), None, "a Unicode minus is refused, not a panic");
    }
}
