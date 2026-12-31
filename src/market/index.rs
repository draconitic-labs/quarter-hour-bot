//! Settlement index prints keyed by SOURCE time (`data.time`)
//!
//! Crypto 15m markets settle on the simple average of 60 one-second CF Benchmarks
//! prints before close. Two conventions are possible, and the bot measures which one Kalshi
//! uses: the HYPE recordings matched `[T−60 s, T)` 687/687, while Kalshi's relay field
//! `last_60s_windowed_average_15min` uses `(T−60 s, T]`.

use std::collections::BTreeMap;

use rust_decimal::{Decimal, RoundingStrategy};

/// How long prints are kept (enough for the final minute of any window plus margin).
const KEEP_MS: i64 = 30 * 60 * 1000;
/// In-order print history kept for the empirical tail and volatility (2 hours).
const HISTORY: usize = 7_200;
/// EWMA half-lives of the per-second variance, in prints (≈ seconds).
const FAST_HALF_LIFE: f64 = 60.0;
const SLOW_HALF_LIFE: f64 = 900.0;
/// Prints before σ is trusted (5 minutes; 30 was dominated by the first change).
const MIN_SIGMA_PRINTS: u32 = 300;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Convention {
    /// Prints with time in [T−60 s, T).
    StartInclusive,
    /// Prints with time in (T−60 s, T].
    EndInclusive,
}

impl Convention {
    pub fn label(self) -> &'static str {
        match self {
            Convention::StartInclusive => "[T−60s, T)",
            Convention::EndInclusive => "(T−60s, T]",
        }
    }

    fn contains(self, close_ms: i64, at_ms: i64) -> bool {
        let start = close_ms - 60_000;
        match self {
            Convention::StartInclusive => at_ms >= start && at_ms < close_ms,
            Convention::EndInclusive => at_ms > start && at_ms <= close_ms,
        }
    }
}

/// Kalshi's relayed quarter-hour final-minute average carried on a print.
#[derive(Debug, Clone, PartialEq)]
pub struct RelayAvg {
    pub value: Decimal,
    pub window_size: u32,
}

#[derive(Debug, Clone)]
pub struct IndexPrint {
    pub index_id: String,
    /// `data.time`: the CF Benchmarks source time, Unix ms.
    pub source_ms: i64,
    pub value: Decimal,
    /// Kalshi's `received_at` relay time, Unix ms.
    pub relay_ms: Option<i64>,
    pub quarter: Option<RelayAvg>,
}

#[derive(Debug, Default)]
pub struct IndexFeed {
    prints: BTreeMap<i64, (Decimal, Option<RelayAvg>)>,
    /// (source ms, value, local receive ms, relay ms) of the newest print.
    pub last: Option<(i64, Decimal, i64, Option<i64>)>,
    pub total: u64,
    pub duplicates: u64,
    pub out_of_order: u64,
    /// Prints stamped more than 5 s after they were received (rejected).
    pub future: u64,
    /// In-order prints (source ms, value), oldest first; trimmed to `HISTORY`.
    history: Vec<(i64, f64)>,
    fast_var: f64,
    slow_var: f64,
    sigma_prints: u32,
}

/// A print whose source time is this far ahead of its receive time is refused.
const FUTURE_MS: i64 = 5_000;

impl IndexFeed {
    /// Stores a print. Returns false for a duplicate or a future-stamped print (dropped).
    pub fn insert(&mut self, print: &IndexPrint, recv_ms: i64) -> bool {
        if print.source_ms > recv_ms + FUTURE_MS {
            self.future += 1;
            return false;
        }
        if self.prints.contains_key(&print.source_ms) {
            self.duplicates += 1;
            return false;
        }
        let newest = self.last;
        if newest.is_some_and(|(newest, ..)| print.source_ms < newest) {
            self.out_of_order += 1;
        } else {
            self.observe(print, newest.map(|(at, value, ..)| (at, value)));
            self.last = Some((print.source_ms, print.value, recv_ms, print.relay_ms));
        }
        self.total += 1;
        self.prints.insert(print.source_ms, (print.value, print.quarter.clone()));
        // Prune by receive time, so one odd source time can never evict the window.
        let cutoff = recv_ms - KEEP_MS;
        while self.prints.first_key_value().is_some_and(|(at, _)| *at < cutoff) {
            self.prints.pop_first();
        }
        true
    }

    /// Volatility and history from an in-order print.
    fn observe(&mut self, print: &IndexPrint, previous: Option<(i64, Decimal)>) {
        use rust_decimal::prelude::ToPrimitive;
        let Some(value) = print.value.to_f64() else { return };
        if let Some((at, previous)) = previous.and_then(|(at, value)| Some((at, value.to_f64()?))) {
            let seconds = ((print.source_ms - at) as f64 / 1000.0).max(1.0);
            if seconds <= 10.0 {
                let observed = (value - previous).powi(2) / seconds;
                // EWMAs start at 0 and are bias-corrected when read, so early on they are
                // the plain mean of the changes seen — never dominated by the first one.
                let blend = |var: f64, half_life: f64| var + (1.0 - 0.5_f64.powf(1.0 / half_life)) * (observed - var);
                self.fast_var = blend(self.fast_var, FAST_HALF_LIFE);
                self.slow_var = blend(self.slow_var, SLOW_HALF_LIFE);
                self.sigma_prints = self.sigma_prints.saturating_add(1);
            }
        }
        self.history.push((print.source_ms, value));
        if self.history.len() > 2 * HISTORY {
            self.history.drain(..self.history.len() - HISTORY);
        }
    }

    /// σ per √second: the larger of the fast and slow estimates (conservative), each
    /// corrected for having started at zero.
    pub fn sigma(&self) -> Option<f64> {
        if self.sigma_prints < MIN_SIGMA_PRINTS {
            return None;
        }
        let corrected = |var: f64, half_life: f64| var / (1.0 - 0.5_f64.powf(f64::from(self.sigma_prints) / half_life));
        Some(corrected(self.fast_var, FAST_HALF_LIFE).max(corrected(self.slow_var, SLOW_HALF_LIFE)).sqrt())
    }

    /// Prints seen toward σ (shown while it warms up).
    pub fn sigma_prints(&self) -> u32 {
        self.sigma_prints
    }

    /// Up to two hours of in-order prints, oldest first.
    pub fn history(&self) -> &[(i64, f64)] {
        &self.history[self.history.len().saturating_sub(HISTORY)..]
    }

    /// Prints of the window ending at `close_ms` under `convention` seen so far:
    /// (count, unrounded average).
    pub fn window(&self, close_ms: i64, convention: Convention) -> (u32, Option<Decimal>) {
        let mut count = 0_u32;
        let mut sum = Decimal::ZERO;
        for (at, (value, _)) in self.prints.range(close_ms - 60_000..=close_ms) {
            if convention.contains(close_ms, *at) {
                count += 1;
                sum += *value;
            }
        }
        (count, (count > 0).then(|| sum / Decimal::from(count)))
    }

    /// Like `window`, but the exact (count, sum) — the lock math needs the sum.
    pub fn window_sum(&self, close_ms: i64, convention: Convention) -> (u32, Decimal) {
        let mut count = 0_u32;
        let mut sum = Decimal::ZERO;
        for (at, (value, _)) in self.prints.range(close_ms - 60_000..=close_ms) {
            if convention.contains(close_ms, *at) {
                count += 1;
                sum += *value;
            }
        }
        (count, sum)
    }

    /// The strike as the rules define it — the average of the 60 prints in
    /// [open − 60 s, open) — rounded half-up like the settlement value. `None` unless all
    /// 60 are here. It equalled every strike Kalshi posted late in the 2026-10-09 outage.
    pub fn open_strike(&self, open_ms: i64, decimals: u32) -> Option<Decimal> {
        let (count, sum) = self.window_sum(open_ms, Convention::StartInclusive);
        (count == 60).then(|| round_half_up(sum / Decimal::from(60), decimals))
    }

    /// The relayed quarter-hour average carried by the print stamped exactly `at_ms`.
    pub fn relay_at(&self, at_ms: i64) -> Option<&RelayAvg> {
        self.prints.get(&at_ms).and_then(|(_, relay)| relay.as_ref())
    }

    /// The newest relayed quarter-hour average at or before `at_ms` (for the live row).
    pub fn relay_latest(&self, after_ms: i64, at_ms: i64) -> Option<&RelayAvg> {
        self.prints.range(after_ms..=at_ms).rev().find_map(|(_, (_, relay))| relay.as_ref())
    }

    /// Whether a print with source time ≥ `at_ms` has arrived.
    pub fn has_print_at_or_after(&self, at_ms: i64) -> bool {
        self.last.is_some_and(|(source_ms, ..)| source_ms >= at_ms)
    }
}

/// "Rounded to the nearest N decimal places", half-up (what matched 687/687).
pub fn round_half_up(value: Decimal, decimals: u32) -> Decimal {
    value.round_dp_with_strategy(decimals, RoundingStrategy::MidpointAwayFromZero)
}

pub fn round_half_even(value: Decimal, decimals: u32) -> Decimal {
    value.round_dp_with_strategy(decimals, RoundingStrategy::MidpointNearestEven)
}

/// Settlement decimals from `rules_secondary` ("… rounded to the nearest 4 decimal places.").
pub fn parse_rounding_decimals(rules_secondary: &str) -> Option<u32> {
    let after = rules_secondary.split("rounded to the nearest ").nth(1)?;
    let digits: String = after.chars().take_while(char::is_ascii_digit).collect();
    let decimals: u32 = digits.parse().ok()?;
    after[digits.len()..].trim_start().starts_with("decimal place").then_some(decimals)
}

/// The index named after the first "CF Benchmarks' " in `text`.
fn cf_index_name(text: &str) -> Option<String> {
    let after = text.split("CF Benchmarks' ").nth(1)?;
    let name: String = after.chars().take_while(|c| c.is_ascii_alphanumeric() || *c == '_').collect();
    (!name.is_empty()).then_some(name)
}

/// Whether `rules_primary` defines the strike as the same index's 60-second average
/// before the open, with YES on value ≥ strike ("If the simple average of the sixty
/// seconds of CF Benchmarks' DOGEUSDRTI before 12:00 AM EDT … is at least the simple
/// average of the sixty seconds of CF Benchmarks' DOGEUSDRTI before 11:45 PM EDT …"),
/// and the time it names is `open_ms` (Eastern). Unopened markets carry this text but no
/// `strike_type` yet.
pub fn strike_is_open_average(rules_primary: &str, open_ms: i64) -> bool {
    let Some((settles, strike)) = rules_primary.split_once(" is at least the simple average of the sixty seconds of ") else {
        return false;
    };
    let same_index = cf_index_name(settles).is_some_and(|name| cf_index_name(strike) == Some(name));
    let local = open_ms.div_euclid(1000) + crate::exchange::eastern_offset_hours(open_ms) * 3600;
    let open_minute = local.rem_euclid(86_400) / 60;
    same_index && open_ms % 60_000 == 0 && eastern_minute_of_day(strike) == Some(open_minute)
}

/// "… before 11:45 PM EDT …" → minutes after midnight (23·60 + 45); "before 3 PM" works too.
fn eastern_minute_of_day(clause: &str) -> Option<i64> {
    let after = clause.split(" before ").nth(1)?;
    let (clock, rest) = after.split_once(' ')?;
    let pm = match rest.split(' ').next()? {
        "AM" => false,
        "PM" => true,
        _ => return None,
    };
    let (hour, minute) = clock.split_once(':').unwrap_or((clock, "0"));
    let (hour, minute): (i64, i64) = (hour.parse().ok()?, minute.parse().ok()?);
    ((1..=12).contains(&hour) && (0..60).contains(&minute)).then(|| (hour % 12 + if pm { 12 } else { 0 }) * 60 + minute)
}

/// CF index id from `rules_primary` ("… CF Benchmarks' ETHUSDRTI before …" → `ETHUSD_RTI`;
/// "BRTI" stays). Kalshi's websocket ids put an underscore before `RTI`.
pub fn parse_index_id(rules_primary: &str) -> Option<String> {
    let name = cf_index_name(rules_primary)?;
    match name.strip_suffix("USDRTI") {
        Some(coin) if !coin.is_empty() => Some(format!("{coin}USD_RTI")),
        _ => Some(name),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn print(at: i64, value: &str) -> IndexPrint {
        IndexPrint { index_id: "BRTI".into(), source_ms: at, value: Decimal::from_str(value).unwrap(), relay_ms: None, quarter: None }
    }

    #[test]
    fn conventions_differ_by_one_print_at_each_end() {
        let close = 1_800_000_000_000;
        let mut feed = IndexFeed::default();
        for second in 0..=61 {
            // Prints from T−61 s through T: value = second index, so the window sums differ.
            feed.insert(&print(close - 61_000 + second * 1000, &second.to_string()), close);
        }
        let (count_a, avg_a) = feed.window(close, Convention::StartInclusive);
        let (count_b, avg_b) = feed.window(close, Convention::EndInclusive);
        assert_eq!((count_a, count_b), (60, 60));
        // [T−60, T) holds seconds 1..=60 → mean 30.5; (T−60, T] holds 2..=61 → mean 31.5.
        assert_eq!(avg_a.unwrap(), Decimal::from_str("30.5").unwrap());
        assert_eq!(avg_b.unwrap(), Decimal::from_str("31.5").unwrap());
        assert!(!feed.insert(&print(close, "9"), close), "duplicate source time is dropped");
        // One print stamped an hour ahead must not wipe the window.
        assert!(!feed.insert(&print(close + 3_600_000, "1"), close + 1_000));
        assert_eq!(feed.window(close, Convention::StartInclusive).0, 60);
        assert_eq!(feed.future, 1);
    }

    /// Σ must not be dominated by the first change (bias-corrected EWMA).
    #[test]
    fn sigma_warm_up_is_the_plain_average() {
        let mut feed = IndexFeed::default();
        // First change 0, then ±10 every second: σ² ≈ 100, never ≈ 50.
        let mut value = 1000.0;
        feed.insert(&print(0, "1000"), 0);
        feed.insert(&print(1_000, "1000"), 1_000);
        for second in 2..=MIN_SIGMA_PRINTS as i64 + 1 {
            value += if second % 2 == 0 { 10.0 } else { -10.0 };
            feed.insert(&print(second * 1_000, &value.to_string()), second * 1_000);
        }
        let sigma = feed.sigma().unwrap();
        assert!((sigma - 10.0).abs() < 0.2, "sigma {sigma}");
    }

    /// §10: the average of 60 recorded prints, rounded half-up to the market's stated
    /// decimals, equals Kalshi's posted `expiration_value` — on real windows the bot
    /// captured (2-, 4- and 7-decimal series). `(T−60s, T]` is computed too, and these
    /// windows show it does not settle.
    #[test]
    fn real_windows_settle_on_start_inclusive_half_up() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!("../../fixtures/settlement-windows.json")).unwrap();
        let windows = fixture["windows"].as_array().unwrap();
        let mut decimals_seen = std::collections::BTreeSet::new();
        let mut end_inclusive_misses = 0;
        for window in windows {
            let close = window["close_ms"].as_i64().unwrap();
            let decimals = u32::try_from(window["decimals"].as_u64().unwrap()).unwrap();
            let posted = Decimal::from_str(window["expiration_value"].as_str().unwrap()).unwrap();
            let mut feed = IndexFeed::default();
            for print in window["prints"].as_array().unwrap() {
                feed.insert(&self::print(print[0].as_i64().unwrap(), print[1].as_str().unwrap()), close);
            }
            let (count, average) = feed.window(close, Convention::StartInclusive);
            assert_eq!(count, 60, "{}", window["ticker"]);
            assert_eq!(round_half_up(average.unwrap(), decimals), posted, "{}", window["ticker"]);
            let (count, average) = feed.window(close, Convention::EndInclusive);
            assert_eq!(count, 60);
            if round_half_up(average.unwrap(), decimals) != posted {
                end_inclusive_misses += 1;
            }
            decimals_seen.insert(decimals);
        }
        assert_eq!(decimals_seen.into_iter().collect::<Vec<_>>(), vec![2, 4, 7]);
        assert!(end_inclusive_misses > 0, "the fixtures must tell the two conventions apart");
    }

    /// The 2026-10-09 outage: Kalshi left the 17:15 strikes as "TBD" until after close.
    /// Our prints from 17:14:00–17:14:59, still kept at close, give every strike it later
    /// posted; with one print missing there is no strike.
    #[test]
    fn open_strike_equals_the_strikes_kalshi_posted_late() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!("../../fixtures/strike-outage-2026-10-09.json")).unwrap();
        let open = fixture["open_ms"].as_i64().unwrap();
        let close = open + 900_000;
        let indices = fixture["indices"].as_array().unwrap();
        assert_eq!(indices.len(), 9);
        for index in indices {
            let decimals = u32::try_from(index["decimals"].as_u64().unwrap()).unwrap();
            let posted = Decimal::from_str(index["kalshi_strike"].as_str().unwrap()).unwrap();
            let prints: Vec<(i64, &str)> = index["prints"].as_array().unwrap().iter().map(|p| (p[0].as_i64().unwrap(), p[1].as_str().unwrap())).collect();
            // The fixture has prints on both sides of the window, so the edges are tested.
            assert!(prints.iter().any(|(at, _)| *at < open - 60_000) && prints.iter().any(|(at, _)| *at >= open));
            let mut feed = IndexFeed::default();
            for (at, value) in &prints {
                feed.insert(&print(*at, value), close);
            }
            assert_eq!(feed.open_strike(open, decimals), Some(posted), "{}", index["series"]);
            let mut gappy = IndexFeed::default();
            for (at, value) in prints.iter().filter(|(at, _)| *at != open - 30_000) {
                gappy.insert(&print(*at, value), close);
            }
            assert_eq!(gappy.open_strike(open, decimals), None, "{}", index["series"]);
        }
    }

    #[test]
    fn rules_text_defines_the_strike_as_the_average_before_open() {
        let doge = "If the simple average of the sixty seconds of CF Benchmarks' DOGEUSDRTI before 12:00 AM EDT on Oct 10, 2026 is at least the simple average of the sixty seconds of CF Benchmarks' DOGEUSDRTI before 11:45 PM EDT on October 9, 2026, then the market resolves to Yes.";
        let open = 1_791_603_900_000; // 2026-10-10 03:45 UTC = 11:45 PM EDT on Oct 9
        assert!(strike_is_open_average(doge, open));
        assert!(!strike_is_open_average(doge, open + 900_000), "the rules name another minute than the open");
        assert!(!strike_is_open_average(&doge.replacen("DOGEUSDRTI", "BRTI", 1), open), "another index");
        assert!(!strike_is_open_average(&doge.replace("is at least", "is below"), open), "another rule");
        assert!(!strike_is_open_average("If the simple average of the sixty seconds of CF Benchmarks' BRTI before 12:00 AM EDT is above 82,000.00, then the market resolves to Yes.", open));
        // The outage market: open 17:15 UTC = 1:15 PM EDT; in winter the same clock is 18:15 UTC.
        let btc = "If the simple average of the sixty seconds of CF Benchmarks' BRTI before 1:30 PM EDT on Oct 9, 2026 is at least the simple average of the sixty seconds of CF Benchmarks' BRTI before 1:15 PM EDT on October 9, 2026, then the market resolves to Yes.";
        assert!(strike_is_open_average(btc, 1_791_566_100_000));
        let winter = btc.replace("Oct 9", "Dec 9").replace("October 9", "December 9").replace("EDT", "EST");
        assert!(strike_is_open_average(&winter, 1_796_840_100_000), "2026-12-09 18:15 UTC");
        assert_eq!(eastern_minute_of_day("x before 12:00 AM EDT"), Some(0));
        assert_eq!(eastern_minute_of_day("x before 12:15 PM EDT"), Some(12 * 60 + 15));
        assert_eq!(eastern_minute_of_day("x before 3 PM EDT"), Some(15 * 60));
    }

    #[test]
    fn rules_text_gives_decimals_and_index_id() {
        let secondary = "At the last minute before expiration, 60 RTI prices are collected. The official and final value is the average of these prices, rounded to the nearest 7 decimal places.";
        assert_eq!(parse_rounding_decimals(secondary), Some(7));
        assert_eq!(parse_index_id("If the simple average of the sixty seconds of CF Benchmarks' BRTI before 12:00 AM"), Some("BRTI".into()));
        assert_eq!(parse_index_id("of CF Benchmarks' ETHUSDRTI before 12:00 AM"), Some("ETHUSD_RTI".into()));
        assert_eq!(round_half_up(Decimal::from_str("1.005").unwrap(), 2), Decimal::from_str("1.01").unwrap());
        assert_eq!(round_half_even(Decimal::from_str("1.005").unwrap(), 2), Decimal::from_str("1.00").unwrap());
    }
}
