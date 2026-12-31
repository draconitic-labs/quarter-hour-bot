//! Market discovery and exchange state over REST, off the engine task (REST
//! never runs on the engine task, so a slow call cannot age a book).
//!
//! - Series records once at start (frequency, fee type, shard).
//! - Markets near now, per series: every 5 s; every 1 s only while that series waits
//!   for its successor, or for a strike in the first 60 s after open; every 60 s for
//!   series that list no markets; and an exponential back-off after a 429.
//! - Hourly ladders (the box): every strike of each ladder's event closing at the next
//!   hour, from 20 s after the 15-minute window closing then opens (its strikes are
//!   polled first), re-read every 2 minutes (status), 10 s after a failure or an empty
//!   list. Pauses also come by websocket.
//! - Exchange status every 15 s, the schedule every hour.
//! - Settlement watch: after a close, the market is re-read every 5 s until Kalshi posts
//!   `expiration_value` (gives up after 30 minutes).

use std::{
    collections::BTreeMap,
    time::Duration,
};

use tokio::sync::mpsc;

use crate::engine::Input;
use crate::exchange::{scheduled_closed, trading_active, ExchangeState};
use crate::journal::Journal;
use crate::market::identity::MarketMeta;
use crate::venue::{
    auth::Signer,
    rest::{CallInfo, Rest, API_PREFIX},
};
use crate::units::now_ms;

const CRYPTO_SHARD: i64 = 2;
const SETTLE_POLL_MS: i64 = 5_000;
const SETTLE_GIVE_UP_MS: i64 = 30 * 60 * 1000;
const STRIKE_FAST_POLL_MS: i64 = 60_000;
const HOUR_MS: i64 = 3_600_000;
/// Ladders are read from this long before the hourly close: 20 s after the 15-minute
/// window closing then opens.
const LADDER_LEAD_MS: i64 = 880_000;
const LADDER_REFRESH_MS: i64 = 120_000;

/// Key paths: discovery signs its requests when the key loads (Kalshi's authenticated
/// rate limits are higher than the public ones) and falls back to public requests.
pub struct Credentials {
    pub key_id_path: std::path::PathBuf,
    pub private_key_path: std::path::PathBuf,
}

fn rest_signer(credentials: &Credentials) -> Option<Signer> {
    Signer::load(&credentials.key_id_path, &credentials.private_key_path).ok()
}

/// How long until a series is polled again, from its own markets:
/// - no markets listed → 60 s;
/// - a live market still without its strike in its first 60 s (Kalshi posts it a few
///   seconds after open), no live market at all, or a close within 30 s with no
///   successor listed → 1 s;
/// - otherwise 5 s. A strike still missing after 60 s means Kalshi is late (the 17:15
///   UTC 2026-10-09 outage); polling it every second then only drew 429s, and Mode L
///   uses our own strike meanwhile.
fn next_poll_after(markets: &[MarketMeta], now: i64) -> i64 {
    if markets.is_empty() {
        return 60_000;
    }
    let live: Vec<&MarketMeta> = markets.iter().filter(|m| m.open_ms <= now && now < m.close_ms).collect();
    let successor = markets.iter().any(|m| m.open_ms > now);
    let waiting = live.is_empty()
        || live.iter().any(|m| m.floor_strike.is_none() && now - m.open_ms < STRIKE_FAST_POLL_MS)
        || (live.iter().any(|m| m.close_ms - now < 30_000) && !successor);
    if waiting {
        1_000
    } else {
        5_000
    }
}

/// The hourly series discovery reads for the coming close.
pub struct Hourly {
    /// The box's ladders: all in one go, as always.
    pub ladders: Vec<String>,
    /// SCAN's other hourly series (its range ladders, and any ladder the box does not
    /// read): one a tick, after the box's.
    pub paced: Vec<String>,
}

pub async fn run(
    rest: Rest,
    series: Vec<String>,
    hourly: Hourly,
    credentials: Credentials,
    tx: mpsc::Sender<Input>,
    mut settle_rx: mpsc::Receiver<String>,
    journal: Journal,
) {
    let Hourly { ladders, paced } = hourly;
    for ticker in &series {
        let (info, result) = rest.series(ticker).await;
        report(&tx, "series", &info, result.as_ref().err()).await;
        if tx.send(Input::Series { ticker: ticker.clone(), result }).await.is_err() {
            return;
        }
    }

    // Each series keeps its own schedule (see `next_poll`).
    let mut next_poll: BTreeMap<String, i64> = series.iter().map(|ticker| (ticker.clone(), 0)).collect();
    let mut pace = Pace::default();
    let mut signer: Option<Signer> = None;
    let mut signer_retry_ms = 0_i64;
    let mut next_status_ms = 0_i64;
    let mut next_schedule_ms = 0_i64;
    let mut schedule: Option<serde_json::Value> = None;
    // ticker → (watch started, next poll)
    let mut settle: BTreeMap<String, (i64, i64)> = BTreeMap::new();
    // ladder series → (hourly close it was read for, next read)
    let mut ladder_next: BTreeMap<String, (i64, i64)> = BTreeMap::new();
    // Hourly series whose record (the fee terms) is still to be read: from 10 s after
    // the start, one every 2 s (the start is busy with the 15-minute series, and SCAN
    // needs these only by its first hourly close); a failed read again 30 s later.
    let started = now_ms();
    let mut hourly_records: Vec<(String, i64)> = ladders.iter().chain(&paced).enumerate().map(|(at, ladder)| (ladder.clone(), started + 10_000 + 2_000 * at as i64)).collect();
    let mut tick = tokio::time::interval(Duration::from_millis(250));
    loop {
        tick.tick().await;
        while let Ok(ticker) = settle_rx.try_recv() {
            let now = now_ms();
            settle.entry(ticker).or_insert((now, now + SETTLE_POLL_MS));
        }
        let now = now_ms();
        // Load the key once; retry every 30 s while it is missing.
        if signer.is_none() && now >= signer_retry_ms {
            signer = rest_signer(&credentials);
            signer_retry_ms = now + 30_000;
        }

        if !pace.ready(now) {
            continue; // a 429 pauses every discovery request
        }
        let due: Vec<String> = next_poll.iter().filter(|(_, at)| now >= **at).map(|(ticker, _)| ticker.clone()).collect();
        for ticker in due {
            let (info, result) = rest.markets_near(&ticker, now_ms(), signer.as_ref()).await;
            report(&tx, "markets", &info, result.as_ref().err()).await;
            let now = now_ms();
            pace.record(info.status, now);
            let wait = match &result {
                Ok(markets) => next_poll_after(markets, now),
                Err(_) => 5_000,
            };
            next_poll.insert(ticker.clone(), now + wait);
            if tx.send(Input::Markets { series: ticker, result }).await.is_err() {
                return;
            }
            if !pace.ready(now) {
                break;
            }
        }
        if !pace.ready(now_ms()) {
            continue;
        }

        if let Some(at) = hourly_records.iter().position(|(_, next)| now >= *next) {
            let ticker = hourly_records[at].0.clone();
            let (info, result) = rest.series(&ticker).await;
            report(&tx, "series", &info, result.as_ref().err()).await;
            pace.record(info.status, now_ms());
            match result {
                Ok(_) => {
                    hourly_records.remove(at);
                }
                Err(_) => hourly_records[at].1 = now_ms() + 30_000,
            }
            if tx.send(Input::Series { ticker, result }).await.is_err() {
                return;
            }
        }
        if !pace.ready(now_ms()) {
            continue;
        }

        let close = (now / HOUR_MS + 1) * HOUR_MS;
        if now >= close - LADDER_LEAD_MS {
            // The box's ladders, all in one go as always: its strikes are then chosen on
            // one clock tick and the books resubscribe once.
            for ladder in &ladders {
                let due = ladder_next.get(ladder).is_none_or(|(read_for, next)| *read_for != close || now >= *next);
                if !due || !pace.ready(now_ms()) {
                    continue;
                }
                let (info, result) = rest.markets_closing(ladder, close, signer.as_ref()).await;
                report(&tx, "ladders", &info, result.as_ref().err()).await;
                pace.record(info.status, now_ms());
                let next = now_ms() + if result.as_ref().is_ok_and(|markets| !markets.is_empty()) { LADDER_REFRESH_MS } else { 10_000 };
                ladder_next.insert(ladder.clone(), (close, next));
                if tx.send(Input::Ladders { series: ladder.clone(), close_ms: close, result }).await.is_err() {
                    return;
                }
            }
            // SCAN's own series, one a tick (four a second): seven more reads in the same
            // go would hold up the 15-minute polls. SCAN chooses 15 s after the first.
            let due = paced.iter().find(|ladder| ladder_next.get(*ladder).is_none_or(|(read_for, next)| *read_for != close || now >= *next));
            if let Some(ladder) = due.filter(|_| pace.ready(now_ms())) {
                let (info, result) = rest.markets_closing(ladder, close, signer.as_ref()).await;
                report(&tx, "ladders", &info, result.as_ref().err()).await;
                pace.record(info.status, now_ms());
                let next = now_ms() + if result.as_ref().is_ok_and(|markets| !markets.is_empty()) { LADDER_REFRESH_MS } else { 10_000 };
                ladder_next.insert(ladder.clone(), (close, next));
                if tx.send(Input::Ladders { series: ladder.clone(), close_ms: close, result }).await.is_err() {
                    return;
                }
            }
        }
        if !pace.ready(now_ms()) {
            continue;
        }

        if now >= next_schedule_ms {
            let (info, result) = rest.get_json(&format!("{API_PREFIX}/exchange/schedule")).await;
            report(&tx, "schedule", &info, result.as_ref().err()).await;
            pace.record(info.status, now_ms());
            if let Ok(value) = result {
                schedule = Some(value);
            }
            next_schedule_ms = now + if schedule.is_some() { 3_600_000 } else { 60_000 };
        }
        if now >= next_status_ms {
            let (info, result) = rest.get_json(&format!("{API_PREFIX}/exchange/status")).await;
            report(&tx, "status", &info, result.as_ref().err()).await;
            pace.record(info.status, now_ms());
            let state = ExchangeState {
                trading_active: result.as_ref().ok().and_then(|status| trading_active(status, CRYPTO_SHARD)),
                scheduled_closed: schedule.as_ref().and_then(|schedule| scheduled_closed(schedule, now)),
                error: result.err(),
            };
            if tx.send(Input::Exchange(state)).await.is_err() {
                return;
            }
            next_status_ms = now + 15_000;
        }

        let due: Vec<String> = settle.iter().filter(|(_, (_, next))| now >= *next).map(|(ticker, _)| ticker.clone()).collect();
        for ticker in due {
            if !pace.ready(now_ms()) {
                break;
            }
            let (info, result) = rest.market(&ticker, signer.as_ref()).await;
            report(&tx, "settlement", &info, result.as_ref().err()).await;
            pace.record(info.status, now_ms());
            let started = settle.get(&ticker).map_or(now, |(started, _)| *started);
            let posted = result.as_ref().ok().and_then(|market| market.expiration_value.map(|value| (value, market.result.clone())));
            let floor_strike = result.as_ref().ok().and_then(|market| market.floor_strike);
            let gave_up = now - started > SETTLE_GIVE_UP_MS;
            if posted.is_some() || gave_up {
                settle.remove(&ticker);
                if let Some((value, result)) = &posted {
                    journal.note("settled", serde_json::json!({"ticker": ticker, "expiration_value": value.to_string(), "result": result}));
                }
                let (expiration_value, result) = posted.map_or((None, None), |(value, result)| (Some(value), result));
                if tx.send(Input::Settled { ticker, expiration_value, result, floor_strike }).await.is_err() {
                    return;
                }
            } else if let Some(entry) = settle.get_mut(&ticker) {
                entry.1 = now + SETTLE_POLL_MS;
            }
        }
    }
}

/// Shared back-off for every discovery request: a 429 (no Retry-After header) pauses
/// them all for 2 s, doubling to 30 s on repeats; successes halve it again.
#[derive(Default)]
struct Pace {
    backoff_ms: i64,
    pause_until_ms: i64,
}

impl Pace {
    fn ready(&self, now: i64) -> bool {
        now >= self.pause_until_ms
    }

    fn record(&mut self, status: Option<u16>, now: i64) {
        if status == Some(429) {
            self.backoff_ms = (self.backoff_ms * 2).clamp(2_000, 30_000);
            self.pause_until_ms = now + self.backoff_ms;
        } else if status.is_some_and(|status| status < 400) {
            self.backoff_ms /= 2;
        }
    }
}

async fn report(tx: &mpsc::Sender<Input>, what: &'static str, info: &CallInfo, error: Option<&String>) {
    let _ = tx
        .send(Input::RestCall { what, status: info.status, latency_ms: info.latency_ms, error: error.cloned() })
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::market::identity::tests::meta;

    /// A strike missing past the first minute drops to the 5-s poll (the outage's 429s).
    #[test]
    fn a_late_strike_is_polled_every_second_only_in_the_first_minute() {
        let open = 900_000;
        let markets = [meta("A", open, None), meta("B", open + 900_000, None)];
        assert_eq!(next_poll_after(&markets, open + 2_000), 1_000);
        assert_eq!(next_poll_after(&markets, open + 59_999), 1_000);
        assert_eq!(next_poll_after(&markets, open + 60_000), 5_000);
        let posted = [meta("A", open, Some("100.00")), meta("B", open + 900_000, None)];
        assert_eq!(next_poll_after(&posted, open + 2_000), 5_000);
        // No successor near the close still polls every second.
        assert_eq!(next_poll_after(&markets[..1], open + 880_000), 1_000);
    }
}
