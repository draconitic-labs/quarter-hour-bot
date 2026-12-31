//! Market identity and rollover.
//!
//! - A window expires at its exact close, even when discovery is late.
//! - Nothing window-scoped survives rollover: strike, book and pause state live inside
//!   the `Window`, which is dropped at close.
//! - The successor is staged before open and installed at open with a new generation.
//!   Its book stays dark until a sequence-valid snapshot arrives after open.
//! - A late discovery response can never revive a closed window: expired tickers are
//!   remembered, the clock runs before listings are applied, and a REST refresh never
//!   undoes what the websocket already said (strike, close edit).

use rust_decimal::Decimal;

use super::book::Book;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PriceRange {
    pub start: i64,
    pub end: i64,
    pub step: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MarketMeta {
    pub ticker: String,
    pub series: String,
    pub open_ms: i64,
    pub close_ms: i64,
    pub status: String,
    pub floor_strike: Option<Decimal>,
    /// The upper strike of a range ("between") or "less" market (SCAN's range ladder).
    pub cap_strike: Option<Decimal>,
    pub strike_type: Option<String>,
    /// `rules_primary` defines the strike as the index's 60-second average before the
    /// open, YES on ≥ (our fallback when Kalshi hasn't posted the strike).
    pub open_average_strike: bool,
    /// Settlement rounding decimals parsed from `rules_secondary`.
    pub decimals: Option<u32>,
    /// CF index id parsed from `rules_primary`.
    pub index_id: Option<String>,
    pub exchange_index: Option<i64>,
    pub price_ranges: Vec<PriceRange>,
    pub expiration_value: Option<Decimal>,
    pub result: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SeriesMeta {
    pub ticker: String,
    pub frequency: String,
    pub fee_type: String,
    pub fee_multiplier: Decimal,
    pub exchange_index: Option<i64>,
}

#[derive(Debug)]
pub struct Window {
    pub meta: MarketMeta,
    pub generation: u64,
    /// `None` = dark (no sequence-valid snapshot since open / since the last gap).
    pub book: Option<Book>,
    pub dark_reason: String,
    /// Local receive time and Kalshi source time of the last applied book frame.
    pub book_recv_ms: Option<i64>,
    pub book_source_ms: Option<i64>,
    /// Trading paused on an open market: lifecycle `is_deactivated`, corrected by the
    /// REST `status` (`inactive`) on every discovery refresh.
    pub paused: bool,
    /// A close time moved by lifecycle `close_date_updated`, and when: REST refreshes keep
    /// it for `WS_WINS_MS`, after which REST is the authority again.
    pub close_override: Option<(i64, i64)>,
    /// When lifecycle last changed `paused` (REST can't undo it for `WS_WINS_MS`).
    pub paused_by_ws_at: Option<i64>,
}

/// How long a websocket lifecycle change outranks REST records (which may predate it).
pub const WS_WINS_MS: i64 = 30_000;

impl Window {
    fn new(meta: MarketMeta, generation: u64) -> Self {
        let paused = is_paused_status(&meta.status);
        Self {
            meta,
            generation,
            book: None,
            dark_reason: "waiting for the first snapshot after open".into(),
            book_recv_ms: None,
            book_source_ms: None,
            paused,
            close_override: None,
            paused_by_ws_at: None,
        }
    }

    pub fn go_dark(&mut self, reason: &str) {
        self.book = None;
        self.dark_reason = reason.to_owned();
    }
}

#[derive(Debug, PartialEq)]
pub enum Rollover {
    /// The window closed; its identity goes to the settlement check.
    Expired(Box<MarketMeta>),
    Installed { ticker: String, generation: u64 },
    /// Discovery listed a second open market while one is live (never replaces it).
    Conflict { live: String, offered: String },
}

fn is_paused_status(status: &str) -> bool {
    matches!(status, "inactive" | "paused")
}

const KEEP_EXPIRED: usize = 16;

#[derive(Debug)]
pub struct Lane {
    pub series: String,
    pub series_meta: Option<SeriesMeta>,
    pub current: Option<Window>,
    pub staged: Option<MarketMeta>,
    /// Markets in the last discovery response for this series, and when it arrived.
    pub listed: Option<(usize, i64)>,
    /// Tickers that already expired here; never installed again.
    expired: std::collections::VecDeque<String>,
}

impl Lane {
    pub fn new(series: &str) -> Self {
        Self {
            series: series.to_owned(),
            series_meta: None,
            current: None,
            staged: None,
            listed: None,
            expired: std::collections::VecDeque::new(),
        }
    }

    /// Clock step: expire at close, install the staged successor at open.
    pub fn tick(&mut self, now_ms: i64, generation: &mut u64) -> Vec<Rollover> {
        let mut out = Vec::new();
        if self.current.as_ref().is_some_and(|window| now_ms >= window.meta.close_ms) {
            let window = self.current.take().expect("checked above");
            self.expired.push_back(window.meta.ticker.clone());
            while self.expired.len() > KEEP_EXPIRED {
                self.expired.pop_front();
            }
            out.push(Rollover::Expired(Box::new(window.meta)));
        }
        if self.staged.as_ref().is_some_and(|meta| now_ms >= meta.close_ms) {
            self.staged = None;
        }
        if self.staged.as_ref().is_some_and(|meta| self.expired.contains(&meta.ticker)) {
            self.staged = None;
        }
        if self.current.is_none() && self.staged.as_ref().is_some_and(|meta| now_ms >= meta.open_ms) {
            let meta = self.staged.take().expect("checked above");
            out.push(self.install(meta, generation));
        }
        out
    }

    /// A discovery response for this series (any statuses, closes near now).
    pub fn on_markets(&mut self, metas: Vec<MarketMeta>, now_ms: i64, generation: &mut u64) -> Vec<Rollover> {
        self.listed = Some((metas.len(), now_ms));
        // The clock first: a response landing just after a close must not see the
        // closed window as live (and call its successor a conflict).
        let mut out = self.tick(now_ms, generation);
        let mut next: Option<MarketMeta> = None;
        for mut meta in metas {
            if now_ms >= meta.close_ms || self.expired.contains(&meta.ticker) {
                continue; // closed: never revived
            }
            if let Some(window) = self.current.as_mut() {
                if window.meta.ticker == meta.ticker {
                    // Same identity: refresh metadata (the strike arrives after open), but
                    // never undo a websocket strike or close edit with an older REST record.
                    if meta.floor_strike.is_none() {
                        meta.floor_strike = window.meta.floor_strike;
                    }
                    match window.close_override {
                        Some((close, at)) if now_ms - at < WS_WINS_MS => meta.close_ms = close,
                        _ => window.close_override = None,
                    }
                    if window.paused_by_ws_at.is_none_or(|at| now_ms - at >= WS_WINS_MS) {
                        window.paused = is_paused_status(&meta.status);
                    }
                    window.meta = meta;
                    continue;
                }
            }
            if meta.open_ms <= now_ms {
                match &self.current {
                    None => out.push(self.install(meta, generation)),
                    Some(window) => out.push(Rollover::Conflict { live: window.meta.ticker.clone(), offered: meta.ticker }),
                }
            } else if next.as_ref().is_none_or(|staged| meta.open_ms < staged.open_ms) {
                next = Some(meta);
            }
        }
        if next.is_some() {
            self.staged = next;
        }
        out.extend(self.tick(now_ms, generation));
        out
    }

    fn install(&mut self, meta: MarketMeta, generation: &mut u64) -> Rollover {
        *generation += 1;
        let ticker = meta.ticker.clone();
        self.current = Some(Window::new(meta, *generation));
        Rollover::Installed { ticker, generation: *generation }
    }

    /// The live window for `ticker`, if it is this lane's current identity and still open.
    pub fn window_for(&mut self, ticker: &str, now_ms: i64) -> Option<&mut Window> {
        self.current.as_mut().filter(|window| window.meta.ticker == ticker && now_ms < window.meta.close_ms)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::str::FromStr;

    pub fn meta(ticker: &str, open_ms: i64, strike: Option<&str>) -> MarketMeta {
        MarketMeta {
            ticker: ticker.into(),
            series: "KXBTC15M".into(),
            open_ms,
            close_ms: open_ms + 900_000,
            status: "active".into(),
            floor_strike: strike.map(|text| Decimal::from_str(text).unwrap()),
            cap_strike: None,
            strike_type: Some("greater_or_equal".into()),
            open_average_strike: true,
            decimals: Some(2),
            index_id: Some("BRTI".into()),
            exchange_index: Some(2),
            price_ranges: Vec::new(),
            expiration_value: None,
            result: None,
        }
    }

    /// §10: a strike (or book) from window A is never used in window B, and a late
    /// response for A cannot revive it.
    #[test]
    fn nothing_from_window_a_reaches_window_b() {
        let mut lane = Lane::new("KXBTC15M");
        let mut generation = 0;
        let a = meta("A", 0, Some("100.00"));
        let mut b = meta("B", 900_000, None);
        lane.on_markets(vec![a.clone(), b.clone()], 10, &mut generation);
        let window = lane.current.as_mut().unwrap();
        window.book = Some(Book::from_snapshot(&[(4000, 100)], &[(6000, 100)]).unwrap());
        assert_eq!(window.meta.floor_strike, a.floor_strike);
        assert_eq!(lane.staged.as_ref().unwrap().ticker, "B");

        // At A's exact close, A expires and B installs with no strike and a dark book.
        let events = lane.tick(900_000, &mut generation);
        assert!(matches!(&events[0], Rollover::Expired(meta) if meta.ticker == "A"));
        let window = lane.current.as_ref().unwrap();
        assert_eq!(window.meta.ticker, "B");
        assert_eq!(window.meta.floor_strike, None, "A's strike must not carry over");
        assert!(window.book.is_none(), "B starts dark");
        assert_eq!(window.generation, 2);

        // A late response still listing A as open cannot revive it; B's strike arrives.
        b.floor_strike = Some(Decimal::from_str("101.00").unwrap());
        lane.on_markets(vec![a, b], 900_500, &mut generation);
        let window = lane.current.as_ref().unwrap();
        assert_eq!(window.meta.ticker, "B");
        assert_eq!(window.meta.floor_strike, Some(Decimal::from_str("101.00").unwrap()));
        assert!(lane.window_for("A", 900_500).is_none(), "frames for A are refused");
    }

    /// An early close (lifecycle) followed by a stale REST response
    /// listing the old close must not revive the window; a REST record without the strike
    /// must not wipe the one the websocket delivered; a response landing just after a
    /// close must install the successor, not call it a conflict.
    #[test]
    fn stale_responses_cannot_revive_or_undo() {
        let mut lane = Lane::new("KXBTC15M");
        let mut generation = 0;
        let a = meta("A", 0, None);
        lane.on_markets(vec![a.clone()], 10, &mut generation);
        let window = lane.current.as_mut().unwrap();
        window.meta.floor_strike = Some(Decimal::from_str("100.00").unwrap()); // via websocket
        lane.on_markets(vec![a.clone()], 20, &mut generation);
        assert_eq!(lane.current.as_ref().unwrap().meta.floor_strike, Some(Decimal::from_str("100.00").unwrap()));

        // Lifecycle moves the close to 600 s; the window expires there.
        let window = lane.current.as_mut().unwrap();
        window.meta.close_ms = 600_000;
        window.close_override = Some((600_000, 499_000));
        lane.on_markets(vec![a.clone()], 500_000, &mut generation);
        assert_eq!(lane.current.as_ref().unwrap().meta.close_ms, 600_000, "REST must not undo the close edit");
        let events = lane.tick(600_000, &mut generation);
        assert!(matches!(&events[0], Rollover::Expired(meta) if meta.ticker == "A"));
        // A stale response still says A closes at 900 s: never installed again.
        let events = lane.on_markets(vec![a], 600_100, &mut generation);
        assert!(events.is_empty() && lane.current.is_none(), "{events:?}");

        // A websocket pause or close edit outranks REST for 30 s only.
        let mut lane = Lane::new("KXBTC15M");
        lane.on_markets(vec![meta("C", 0, None)], 10, &mut generation);
        let window = lane.current.as_mut().unwrap();
        window.paused = true;
        window.paused_by_ws_at = Some(1_000);
        window.close_override = Some((800_000, 1_000));
        lane.on_markets(vec![meta("C", 0, None)], 5_000, &mut generation);
        let window = lane.current.as_ref().unwrap();
        assert!(window.paused, "an older REST record can't undo a fresh pause");
        assert_eq!(window.meta.close_ms, 800_000);
        let mut later = meta("C", 0, None);
        later.close_ms = 850_000;
        lane.on_markets(vec![later], 40_000, &mut generation);
        let window = lane.current.as_ref().unwrap();
        assert!(!window.paused, "after 30 s REST is the authority again");
        assert_eq!(window.meta.close_ms, 850_000);

        // Late response at a close: B (opening at A's close) arrives before the clock tick.
        let mut lane = Lane::new("KXBTC15M");
        lane.on_markets(vec![meta("A", 0, None)], 10, &mut generation);
        let events = lane.on_markets(vec![meta("A", 0, None), meta("B", 900_000, None)], 900_100, &mut generation);
        assert!(events.iter().any(|event| matches!(event, Rollover::Installed { ticker, .. } if ticker == "B")), "{events:?}");
        assert!(!events.iter().any(|event| matches!(event, Rollover::Conflict { .. })));
    }
}
