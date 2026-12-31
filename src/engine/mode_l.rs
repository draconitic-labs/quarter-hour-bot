//! Mode L — the settlement lock, taker v1.
//!
//! From T−120 s to T−3 s, on every index print, book change and clock tick, each market
//! is evaluated in this order (the first failing gate is shown and counted):
//! 1. the market's rule and strike are known (`greater_or_equal`, decimals parsed); when
//!    Kalshi hasn't posted the strike, the one its rules define (our 60 prints before
//!    the open) stands in;
//! 2. trading not paused; index fresh (≤ 1.5 s by source time); book live and its stream
//!    alive (≤ 3 s); every print of the window so far present; ≥ 3 prints still to come;
//! 3. our running average agrees with Kalshi's relayed one;
//! 4. locked: the favored side wins with probability ≥ 0.99 by the fat-tailed bound;
//! 5. a two-sided book with an ask on the favored side;
//! 6. edge = w·p_lock + (1−w)·mid_f − ask_f − fee(ask_f) − buffer > 0.
//!
//! A market that passes would fire. Live (ON, Mode L on, market on) it sends an IOC limit
//! at the evaluated ask, sized to FUNDS and the ask's depth, through the same `place()`
//! as manual orders. Otherwise the shadow book records the same entry at that ask and
//! depth. Both are scored when Kalshi posts the result. Positions are held to settlement.

use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

use rust_decimal::{prelude::ToPrimitive, Decimal};
use serde::Serialize;

use super::{
    books::{day_books, BookCtx, BookRead, Resolved},
    settle::{apply_spot_lead, lock_math, LockInputs, LockMath},
    trading::ManualOrder,
    Engine,
};
use crate::config::ModeLConfig;
use crate::exec::orders::{State, MODE_L_PREFIX};
use crate::exec::sizing::{max_count, max_count_movable};
use crate::market::index::Convention;
use crate::units::{civil_from_days, fmt_px, fmt_qty, hms, px_decimal, qty_decimal, usd, PIPS};
use crate::exec::ledger::revenue;
use crate::venue::{
    fees::fill_money,
    orders::{Action, Outcome, VenueFill, VenueSettlement},
};

const KEEP_DECISIONS: usize = 300;
/// Highest side price a maker entry rests at (with no bid and no ask the target
/// was the top of the grid, 0.999, held back only by the buffer).
const MAKER_MAX_PRICE: i64 = 9_900;
/// Maker placements per window: a pulled order may be re-placed, but an edge flickering
/// around zero can't churn orders all band long.
const MAX_MAKER_PLACES: u32 = 3;
const KEEP_WINDOWS: usize = 200;
/// Buffers (dollars per contract) the EVIDENCE tab counts would-fire windows for.
pub const BUFFER_LEVELS: [&str; 4] = ["0.00", "0.01", "0.02", "0.04"];

#[derive(Debug, Default)]
struct WindowLog {
    close_ms: i64,
    /// The side of this window's entries (repeats stay on it).
    live_side: Option<bool>,
    shadow_side: Option<bool>,
    live_entries: u32,
    live_last_price: Option<i64>,
    live_last_ms: i64,
    in_flight: Option<String>,
    shadow_entries: u32,
    shadow_last_price: Option<i64>,
    shadow_last_ms: i64,
    /// Best edge before the buffer seen while every other gate passed.
    max_pre_edge: Option<f64>,
    /// A live maker order resting for this window.
    resting: Option<Resting>,
    /// Live maker orders placed this window (capped at MAX_MAKER_PLACES).
    live_placed: u32,
    /// The shadow book's hypothetical resting maker order: (side price, count).
    shadow_resting: Option<(i64, i64)>,
    /// Said once in the log: Mode L is using our strike (Kalshi hasn't posted one).
    own_strike_logged: bool,
}

#[derive(Debug, Clone)]
struct Resting {
    /// Every client id the order has carried (an amend gives it a new one).
    client_ids: Vec<String>,
    price: i64,
    updated_ms: i64,
    /// When our last cancel went out (re-sent if the order is still open 2 s later).
    cancel_sent_ms: Option<i64>,
}

/// A cancel still unanswered (or failed: 429/5xx/network, or a full exec queue) after
/// this long is sent again.
const CANCEL_RETRY_MS: i64 = 2_000;

#[derive(Debug, Clone)]
pub struct Decision {
    at_ms: i64,
    ticker: String,
    yes: bool,
    p_lock: f64,
    p_use: f64,
    ask: i64,
    edge: f64,
    count: i64,
    live: bool,
    maker: bool,
    client_ids: Vec<String>,
    /// Shadow only: what the hypothetical fill would have cost (price + fee, rounded).
    shadow_cost: Decimal,
    result: Option<String>,
    pnl: Option<Decimal>,
    /// The market's close.
    close_ms: i64,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct LockRow {
    pub series: String,
    pub ticker: String,
    pub closes_in: String,
    pub state: String,
    pub side: String,
    pub p_lock: String,
    pub p_use: String,
    pub market: String,
    pub ask: String,
    pub fee: String,
    pub edge: String,
    pub maker: String,
    pub prints: String,
    pub required: String,
    pub index: String,
    pub distance: String,
    pub sigma: String,
    pub sd: String,
    pub z: String,
    pub flip_t3: String,
    pub flip_empirical: String,
    pub tone: String,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct DecisionRow {
    pub time: String,
    pub ticker: String,
    pub side: String,
    pub mode: String,
    pub p_lock: String,
    pub p_use: String,
    pub ask: String,
    pub edge: String,
    pub size: String,
    pub fill: String,
    pub result: String,
    pub pnl: String,
    pub tone: String,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct GateRow {
    pub gate: String,
    pub count: String,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct ModeLView {
    pub locks: Vec<LockRow>,
    pub decisions: Vec<DecisionRow>,
    pub gates: Vec<GateRow>,
    pub buffers: Vec<GateRow>,
    pub live_summary: String,
    pub shadow_summary: String,
    pub day: String,
    pub settings: String,
}

/// Live entries sent today (UTC), persisted so the daily cap survives restarts.
#[derive(serde::Serialize, serde::Deserialize, Default)]
struct DayFile {
    date: String,
    entries: u32,
}

pub struct ModeL {
    pub(super) cfg: ModeLConfig,
    rows: BTreeMap<String, LockRow>,
    windows: BTreeMap<String, WindowLog>,
    decisions: VecDeque<Decision>,
    gates: BTreeMap<String, u64>,
    /// Windows that reached the band, and how many would have fired at each buffer.
    windows_seen: u64,
    buffer_windows: [u64; 4],
    /// Last whole second counted per ticker (gates and the journal count once a second).
    counted_second: BTreeMap<String, i64>,
    /// Last evaluation time per ticker (book frames are throttled to 10/s per market).
    evaluated_ms: BTreeMap<String, i64>,
    /// Lock math per ticker, reused until a new print or a new second before the
    /// window (book changes don't move it).
    math_cache: BTreeMap<String, (MathKey, Option<LockMath>)>,
    day_date: String,
    /// Today's realized P&L on these markets, from Kalshi's own fills and settlement
    /// records (survives restarts; the loss stop uses it).
    day_realized: Decimal,
    day_markets: u32,
    /// Settled markets whose result a daily read has counted in `day_realized` (kept
    /// across reads and days: a market counted once stays seen).
    counted_settled: HashSet<String>,
    day_checked: Option<Result<i64, String>>,
    next_day_check_ms: i64,
    day_entries: u32,
    day_file: PathBuf,
    /// Set when the daily loss stop is reached while ON; the window turns OFF.
    pub tripped: Arc<AtomicBool>,
}

fn utc_date(ms: i64) -> String {
    let (year, month, day) = civil_from_days(ms.div_euclid(86_400_000));
    format!("{year:04}-{month:02}-{day:02}")
}

impl ModeL {
    pub fn new(cfg: ModeLConfig, data_dir: &std::path::Path, now: i64) -> Self {
        let day_file = data_dir.join("mode_l_day.json");
        let today = utc_date(now);
        let saved = std::fs::read_to_string(&day_file)
            .ok()
            .and_then(|text| serde_json::from_str::<DayFile>(&text).ok())
            .filter(|file| file.date == today);
        Self {
            cfg,
            rows: BTreeMap::new(),
            windows: BTreeMap::new(),
            decisions: VecDeque::new(),
            gates: BTreeMap::new(),
            windows_seen: 0,
            buffer_windows: [0; 4],
            counted_second: BTreeMap::new(),
            evaluated_ms: BTreeMap::new(),
            math_cache: BTreeMap::new(),
            day_realized: Decimal::ZERO,
            day_markets: 0,
            counted_settled: HashSet::new(),
            day_checked: None,
            next_day_check_ms: 0,
            day_entries: saved.as_ref().map_or(0, |file| file.entries),
            day_date: today,
            day_file,
            tripped: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Asks for Kalshi's records again within 5 s (a market one of the books traded just
    /// settled; its settlement record exists a moment later).
    pub(super) fn read_day_soon(&mut self, now: i64) {
        self.next_day_check_ms = self.next_day_check_ms.min(now + 5_000);
    }

    /// Asks for Kalshi's records on the next clock tick.
    pub(super) fn read_day_now(&mut self, now: i64) {
        self.next_day_check_ms = self.next_day_check_ms.min(now);
    }

    fn roll_day(&mut self, now: i64) {
        let today = utc_date(now);
        if today != self.day_date {
            self.day_date = today;
            self.day_realized = Decimal::ZERO;
            self.day_markets = 0;
            self.day_entries = 0;
            self.next_day_check_ms = 0;
            self.tripped.store(false, Ordering::Relaxed);
        }
    }

    fn save_day(&self) {
        let file = DayFile { date: self.day_date.clone(), entries: self.day_entries };
        if let Ok(body) = serde_json::to_string_pretty(&file) {
            let tmp = self.day_file.with_extension("json.tmp");
            let _ = std::fs::write(&tmp, body + "\n").and_then(|()| std::fs::rename(&tmp, &self.day_file));
        }
    }
}

/// (latest print time, whole seconds until the window, prints in the window, strike).
pub(super) type MathKey = (i64, i64, u32, Decimal);

/// What one evaluation found.
pub(super) struct Found {
    /// The strike used, and whether it is ours (Kalshi hasn't posted one).
    pub(super) strike: Option<(Decimal, bool)>,
    /// The lock math in force (after the spot guard).
    pub(super) math: Option<LockMath>,
    /// The math from the CF print alone, cached until the next print or second.
    pub(super) base: Option<LockMath>,
    pub(super) cache_key: Option<MathKey>,
    pub(super) gate: Option<String>,
    pub(super) yes: bool,
    pub(super) ask: Option<(i64, i64)>,
    pub(super) market: Option<f64>,
    pub(super) fee: Option<f64>,
    pub(super) p_use: Option<f64>,
    pub(super) pre_edge: Option<f64>,
    pub(super) edge: Option<f64>,
    /// Maker entry: (side price to rest at, edge there after buffer).
    pub(super) maker: Option<(i64, f64)>,
    /// Coinbase's move since the latest CF print arrived (the spot guard's input).
    pub(super) lead: Option<f64>,
    pub(super) prints: String,
}

/// A taker entry's arithmetic at the favored side's ask and bid (a two-sided book):
/// the market's view is the mid, p_use = w·p_lock + (1 − w)·mid, and the edge is
/// p_use − ask − fee(ask) − buffer. Mode L and PICKUP both use exactly this.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct TakerTerms {
    pub(super) market: f64,
    pub(super) p_use: f64,
    pub(super) fee: f64,
    pub(super) pre_edge: f64,
    pub(super) edge: f64,
}

pub(super) fn taker_terms(model: &crate::venue::fees::FeeModel, w: f64, buffer: f64, p_lock: f64, ask_f: i64, bid_f: i64) -> TakerTerms {
    let market = (ask_f + bid_f) as f64 / 2.0 / PIPS as f64;
    let p_use = w * p_lock + (1.0 - w) * market;
    let fee = model.model_fee(true, Decimal::ONE, px_decimal(ask_f)).to_f64().unwrap_or(1.0);
    let pre_edge = p_use - ask_f as f64 / PIPS as f64 - fee;
    TakerTerms { market, p_use, fee, pre_edge, edge: pre_edge - buffer }
}

impl Found {
    /// Records the first failing gate (later ones don't overwrite it).
    fn gate_if(&mut self, failed: bool, text: String) {
        if failed && self.gate.is_none() {
            self.gate = Some(text);
        }
    }
}

impl Engine {
    /// Evaluates every market in the band (clock tick).
    pub(super) fn mode_l_clock(&mut self, now: i64) {
        self.mode_l.roll_day(now);
        if now >= self.mode_l.next_day_check_ms {
            self.mode_l.next_day_check_ms = now + 60_000;
            self.trading_day_pnl(now - now.rem_euclid(86_400_000), now);
        }
        for index in 0..self.lanes.len() {
            self.mode_l_evaluate(index, now);
        }
    }

    /// A new print for `index_id`: re-evaluate the markets that settle on it.
    pub(super) fn mode_l_on_print(&mut self, index_id: &str, now: i64) {
        for index in 0..self.lanes.len() {
            let settles_on = self.lanes[index].current.as_ref().and_then(|window| window.meta.index_id.as_deref()) == Some(index_id);
            if settles_on {
                self.mode_l_evaluate(index, now);
            }
        }
    }

    /// A book change: re-evaluate that market, at most 10 times a second.
    pub(super) fn mode_l_on_book(&mut self, ticker: &str, now: i64) {
        if self.mode_l.evaluated_ms.get(ticker).is_some_and(|at| now - at < 100) {
            return;
        }
        if let Some(index) = self.lanes.iter().position(|lane| lane.current.as_ref().is_some_and(|window| window.meta.ticker == ticker)) {
            self.mode_l_evaluate(index, now);
        }
    }

    /// Every gate up to and including the lock bar (`min_lock`), in order: none of it
    /// reads the book's prices. Returns the evaluation so far and, when the lock math
    /// exists and the Coinbase guard did not turn it, the math the pricing goes on with.
    /// Mode L and PICKUP share it, so the stale-index gate and the spot guard are one
    /// piece of code.
    pub(super) fn lock_part(&self, lane: usize, now: i64, min_lock: f64) -> Option<(Found, Option<LockMath>)> {
        let cfg = &self.mode_l.cfg;
        let window = self.lanes[lane].current.as_ref()?;
        let meta = &window.meta;
        let close = meta.close_ms;
        let mut found = Found { strike: self.strike_of(meta), math: None, base: None, cache_key: None, gate: None, yes: true, ask: None, market: None, fee: None, p_use: None, pre_edge: None, edge: None, maker: None, lead: None, prints: String::new() };

        // The rule: Kalshi's `strike_type`, or the rules text until it comes (a strike that
        // arrived by websocket, which doesn't carry it to the window; the outage).
        let rule = meta.strike_type.as_deref().map_or(meta.open_average_strike, |kind| kind == "greater_or_equal");
        let rule_known = rule && found.strike.is_some() && meta.decimals.is_some();
        found.gate_if(!rule_known, "rule or strike not known yet".into());
        let strike = found.strike.map(|(strike, _)| strike);
        // Kalshi's strike is the one used; ours disagreeing means a parsing or feed fault.
        if let (Some((kalshi, false)), Some(ours)) = (found.strike, self.own_strike(meta)) {
            found.gate_if(kalshi != ours, format!("strikes disagree (Kalshi {kalshi}, ours {ours})"));
        }
        // Mode L's maker order could meet the box's IOC on this market (Kalshi cancels a
        // self-crossing taker): stay out while a box is hedging here.
        found.gate_if(self.boxes.busy_on(&meta.ticker) || self.scan.busy_on(&meta.ticker), "a box is hedging on this market".into());
        let strike_fits = strike.zip(meta.decimals).is_none_or(|(strike, decimals)| strike.normalize().scale() <= decimals);
        found.gate_if(!strike_fits, "strike has more decimals than the settlement rounding".into());
        found.gate_if(now > close - cfg.stop_seconds * 1000, format!("inside the last {} s", cfg.stop_seconds));
        found.gate_if(window.paused || self.exchange.trading_active == Some(false), "trading paused".into());
        let feed = meta.index_id.as_ref().and_then(|id| self.indices.get(id));
        let latest = feed.and_then(|feed| feed.last);
        let index_age = latest.map(|(source_ms, ..)| now - source_ms);
        found.gate_if(index_age.is_none_or(|age| age > cfg.index_fresh_ms), format!("index stale ({})", index_age.map_or("no prints".into(), |age| format!("{:.1} s", age as f64 / 1000.0))));
        found.gate_if(window.book.is_none(), "book dark".into());
        found.gate_if(now - self.last_book_frame_ms > cfg.book_fresh_ms, "book stream silent".into());

        // Every print of the window so far must be here (prints land on whole seconds).
        let (m, sum) = feed.map_or((0, Decimal::ZERO), |feed| feed.window_sum(close, Convention::StartInclusive));
        let window_start = close - 60_000;
        let expected = latest.map_or(0, |(source_ms, ..)| {
            if source_ms >= window_start { ((source_ms.min(close - 1_000) - window_start) / 1_000 + 1) as u32 } else { 0 }
        });
        found.prints = format!("{m}/60 in · {} to go", 60 - m.min(60));
        found.gate_if(m < expected, format!("missing prints in the window ({m} of {expected})"));
        found.gate_if(60 - m.min(60) < 3, "fewer than 3 prints left".into());

        // Our running (T−60 s, T] average must match Kalshi's relayed one when counts match.
        if let (Some(feed), true) = (feed, now >= window_start) {
            if let Some(relay) = feed.relay_latest(window_start, now) {
                let (count, ours) = feed.window(close, Convention::EndInclusive);
                if count == relay.window_size && count > 0 {
                    let diff = ours.map(|ours| (ours - relay.value).abs()).unwrap_or(Decimal::ONE);
                    found.gate_if(diff > Decimal::new(1, 7), format!("Kalshi's relayed average disagrees by {diff}"));
                }
            }
        }

        let sigma = feed.and_then(|feed| feed.sigma());
        found.gate_if(sigma.is_none(), format!("volatility warming up ({} of 300 prints)", feed.map_or(0, |feed| feed.sigma_prints())));
        if let (true, Some(feed), Some(sigma), Some((source_ms, value)), Some(strike), Some(decimals)) =
            (rule_known, feed, sigma, latest.map(|(at, value, ..)| (at, value)), strike, meta.decimals)
        {
            let key = (source_ms, ((window_start - now).max(0)) / 1000, m, strike);
            found.math = match self.mode_l.math_cache.get(&meta.ticker) {
                Some((cached, math)) if *cached == key => math.clone(),
                _ => lock_math(&LockInputs {
                    now_ms: now,
                    close_ms: close,
                    strike,
                    decimals,
                    in_window: (m, sum),
                    latest: (source_ms, value),
                    sigma,
                    history: feed.history(),
                }),
            };
            found.cache_key = Some(key);
        }
        found.base = found.math.clone();
        let Some(mut math) = found.math.clone() else {
            found.gate_if(true, "lock math unavailable".into());
            return Some((found, None));
        };
        // Spot guard: the CF relay trails Coinbase (live: +1.0 on ZEC 0.5 s before the
        // relay showed it, with Kalshi's book following in 50 ms). Re-run the math with the
        // latest print moved by Coinbase's move since it arrived; it can only lower p_lock.
        let lead = meta.index_id.as_ref().and_then(|id| Some(self.fresh_spot(id, now)? - self.spot_at_print.get(id)?)).filter(|lead| *lead != 0.0);
        if let (Some(lead), Some(feed), Some(sigma), Some((source_ms, value)), Some(strike), Some(decimals)) =
            (lead, feed, sigma, latest.map(|(at, value, ..)| (at, value)), strike, meta.decimals)
        {
            let shifted = Decimal::from_f64_retain(value.to_f64().unwrap_or(0.0) + lead).and_then(|moved| {
                lock_math(&LockInputs {
                    now_ms: now,
                    close_ms: close,
                    strike,
                    decimals,
                    in_window: (m, sum),
                    latest: (source_ms, moved),
                    sigma,
                    history: feed.history(),
                })
            });
            found.lead = Some(lead);
            match apply_spot_lead(math, shifted) {
                Ok(guarded) => {
                    found.math = Some(guarded.clone());
                    math = guarded;
                }
                Err(reason) => {
                    found.gate_if(true, format!("not locked — {reason}"));
                    return Some((found, None));
                }
            }
        }
        found.yes = math.yes_favored;
        found.gate_if(math.p_lock < min_lock, format!("not locked (p_lock {:.4} < {})", math.p_lock, min_lock));
        Some((found, Some(math)))
    }

    /// The favored side's own (ask, bid), each (side price, size), with Mode L's resting
    /// maker orders taken out: Kalshi's book includes them, and we never price against
    /// ourselves (the no-ask target climbed one tick above our own bid). NO's ask
    /// is 1 − the best YES bid.
    #[allow(clippy::type_complexity)]
    pub(super) fn side_quotes(&self, window: &crate::market::identity::Window, yes_favored: bool) -> (Option<(i64, i64)>, Option<(i64, i64)>) {
        let (mut own_bids, mut own_asks) = (Vec::new(), Vec::new());
        for order in self.trading.orders.list.iter().filter(|order| order.ticker == window.meta.ticker && order.state == State::Resting && order.client_id.starts_with(MODE_L_PREFIX)) {
            let own = (order.yes_price, (order.count - order.filled).max(0));
            if order.bid { own_bids.push(own) } else { own_asks.push(own) }
        }
        let book = window.book.as_ref();
        let (bid, ask) = (book.and_then(|book| book.best_bid_without(&own_bids)), book.and_then(|book| book.best_ask_without(&own_asks)));
        if yes_favored {
            (ask, bid)
        } else {
            (bid.map(|(price, size)| (PIPS - price, size)), ask.map(|(price, size)| (PIPS - price, size)))
        }
    }

    pub(super) fn mode_l_find(&self, lane: usize, now: i64) -> Option<Found> {
        let cfg = &self.mode_l.cfg;
        let (mut found, math) = self.lock_part(lane, now, cfg.min_lock)?;
        let Some(math) = math else { return Some(found) };
        let window = self.lanes[lane].current.as_ref()?;
        let meta = &window.meta;
        let (ask_f, bid_f) = self.side_quotes(window, math.yes_favored);
        found.ask = ask_f;
        // The market's view of the favored side: the mid when two-sided, otherwise the
        // one side there is, never above our own number (conservative).
        found.market = match (found.ask, bid_f) {
            (Some((ask_f, _)), Some((bid_f, _))) => Some((ask_f + bid_f) as f64 / 2.0 / PIPS as f64),
            (Some((price, _)), None) | (None, Some((price, _))) => Some((price as f64 / PIPS as f64).min(math.p_lock)),
            (None, None) => Some(math.p_lock),
        };
        let model = self.fee_model(&meta.ticker);
        let w = cfg.shrink_weight;
        let p_use = w * math.p_lock + (1.0 - w) * found.market.unwrap_or(math.p_lock);
        found.p_use = Some(p_use);
        // A taker entry needs a two-sided book (the one-sided market view is
        // only an upper bound).
        if let (Some((ask_f, _)), Some((bid_f, _))) = (found.ask, bid_f) {
            let terms = taker_terms(&model, w, cfg.buffer.to_f64().unwrap_or(0.0), math.p_lock, ask_f, bid_f);
            found.fee = Some(terms.fee);
            found.pre_edge = Some(terms.pre_edge);
            found.edge = Some(terms.edge);
        }
        if cfg.maker {
            // One tick inside the favored ask; with no ask, one tick above the best bid
            // (or the top of the grid when the side has no bid either).
            let target = match (found.ask, bid_f) {
                (Some((ask_f, _)), bid) => {
                    let inside = ask_f - tick_below(&meta.price_ranges, ask_f);
                    Some(bid.map_or(inside, |(bid_f, _)| inside.max(bid_f)))
                }
                (None, Some((bid_f, _))) => Some(bid_f + tick_above(&meta.price_ranges, bid_f)),
                (None, None) => Some(PIPS - tick_below(&meta.price_ranges, PIPS)),
            }
            .filter(|target| (1..=MAKER_MAX_PRICE).contains(target));
            if let Some(target) = target {
                let fee = model.model_fee(false, Decimal::ONE, px_decimal(target)).to_f64().unwrap_or(1.0);
                let edge = p_use - target as f64 / PIPS as f64 - fee - cfg.maker_buffer.to_f64().unwrap_or(0.0);
                found.maker = Some((target, edge));
            }
        }
        let taker_ok = found.edge.is_some_and(|edge| edge > 0.0);
        let maker_ok = found.maker.is_some_and(|(_, edge)| edge > 0.0);
        found.gate_if(
            !taker_ok && !maker_ok,
            format!(
                "edge ≤ 0 (taker {}, maker {})",
                found.edge.map_or("no two-sided book".into(), |edge| format!("{edge:+.4}")),
                found.maker.map_or(if cfg.maker { "none ≤ 0.99".into() } else { "off".into() }, |(price, edge)| format!("{edge:+.4} @ {}", fmt_px(price)))
            ),
        );
        Some(found)
    }

    fn mode_l_evaluate(&mut self, lane: usize, now: i64) {
        let Some(window) = self.lanes[lane].current.as_ref() else { return };
        let series = self.lanes[lane].series.clone();
        let ticker = window.meta.ticker.clone();
        let close = window.meta.close_ms;
        let band_start = close - self.mode_l.cfg.band_start_seconds * 1000;
        if now < band_start || now >= close {
            self.mode_l.rows.remove(&series);
            return;
        }
        self.mode_l.evaluated_ms.insert(ticker.clone(), now);
        let Some(found) = self.mode_l_find(lane, now) else { return };
        if let Some(key) = found.cache_key {
            self.mode_l.math_cache.insert(ticker.clone(), (key, found.base.clone()));
        }

        // Once per market-second: count the gate and journal the arithmetic.
        let second = now / 1000;
        let counted = self.mode_l.counted_second.get(&ticker) != Some(&second);
        if counted {
            self.mode_l.counted_second.insert(ticker.clone(), second);
        }
        let log = self.mode_l.windows.entry(ticker.clone()).or_insert_with(|| WindowLog { close_ms: close, ..WindowLog::default() });
        if let (Some((strike, true)), false) = (found.strike, log.own_strike_logged) {
            log.own_strike_logged = true;
            self.log.push(format!("{ticker}: Kalshi has not posted the strike; Mode L uses ours, {strike} (the average of our 60 prints before the open)."));
        }
        if found.gate.as_deref().is_none_or(|gate| gate.starts_with("edge")) {
            if let Some(pre) = found.pre_edge {
                log.max_pre_edge = Some(log.max_pre_edge.map_or(pre, |best| best.max(pre)));
            }
        }
        if let Some(cid) = &log.in_flight {
            let open = self.trading.orders.list.iter().any(|order| &order.client_id == cid && order.state.is_open());
            if !open {
                log.in_flight = None;
            }
        }

        let live = self.mode_l_live(&series);
        if !live {
            // OFF, Mode L off or this series off: a live maker order must not keep resting
            //.
            self.mode_l_cancel_resting(&ticker, "Mode L is not live (OFF, Mode L off or this series off)", now);
        } else if let Some(log) = self.mode_l.windows.get_mut(&ticker) {
            log.shadow_resting = None; // a shadow order from before ON doesn't block live entries
        }
        let resting = self.mode_l.windows.get(&ticker).is_some_and(|log| if live { log.resting.is_some() } else { log.shadow_resting.is_some() });
        let taker_ok = found.gate.is_none() && found.edge.is_some_and(|edge| edge > 0.0);
        let state = match (&found.gate, taker_ok, resting) {
            (None, true, false) => self.mode_l_fire(&series, &ticker, close, &found, now),
            (None, _, _) => self.mode_l_maker(&series, &ticker, close, &found, now),
            (Some(gate), _, true) => {
                let gate = gate.clone();
                self.mode_l_pull(&ticker, &gate, now);
                format!("{gate} — maker order pulled")
            }
            (Some(gate), _, false) => gate.clone(),
        };
        if counted {
            let label = gate_label(&state);
            *self.mode_l.gates.entry(label).or_default() += 1;
            self.journal.note(
                "mode_l_eval",
                serde_json::json!({
                    "ticker": ticker, "state": state, "prints": found.prints,
                    "strike": found.strike.map(|(strike, ours)| if ours { format!("{strike} (ours)") } else { strike.to_string() }),
                    "math": found.math, "ask": found.ask.map(|(price, size)| (fmt_px(price), fmt_qty(size))),
                    "market": found.market, "fee": found.fee, "p_use": found.p_use, "edge": found.edge, "coinbase_lead": found.lead,
                }),
            );
        }
        let row = self.lock_row(&series, &ticker, close, &found, &state, now);
        self.mode_l.rows.insert(series, row);
    }

    /// Every live/shadow limit for one more entry on `ticker` at side price `price`.
    /// Returns the size (centi-contracts) or why not.
    #[allow(clippy::too_many_arguments)]
    fn mode_l_rails(&self, live: bool, ticker: &str, close: i64, yes: bool, price: i64, depth: Option<i64>, taker: bool, now: i64) -> Result<i64, String> {
        let cfg = &self.mode_l.cfg;
        let controls = &self.trading.controls;
        let log = self.mode_l.windows.get(ticker);
        let (entries, last_price, last_ms, side) = match (live, log) {
            (true, Some(log)) => (log.live_entries, log.live_last_price, log.live_last_ms, log.live_side),
            (false, Some(log)) => (log.shadow_entries, log.shadow_last_price, log.shadow_last_ms, log.shadow_side),
            (_, None) => (0, None, 0, None),
        };
        if side.is_some_and(|side| side != yes) {
            return Err("locked — favored side flipped since this window's entry".into());
        }
        // Live: a position or an open Mode L order on the market counts even when this run
        // didn't make it (an earlier run, before a restart).
        // The box's contracts on a 15-minute market are hedged elsewhere, and PICKUP's and
        // SCAN's are their own books': not Mode L's.
        let held = |market: &str| {
            self.trading.ledger.positions.get(market).is_some_and(|position| position.contracts - self.other_desk_contracts(market) != 0)
                || self.trading.orders.list.iter().any(|order| order.ticker == market && order.state.is_open() && order.client_id.starts_with(MODE_L_PREFIX))
        };
        let entries = if live && held(ticker) { entries.max(1) } else { entries };
        if live && self.mode_l.day_entries >= cfg.max_entries_per_day {
            return Err(format!("locked — daily entry cap ({}) reached", cfg.max_entries_per_day));
        }
        if entries >= cfg.repeats_per_market {
            return Err(format!("locked — {entries} entries this window (max)"));
        }
        if last_price.is_some_and(|last| price > last) {
            return Err("locked — price above the last entry".into());
        }
        if now - last_ms < cfg.entry_spacing_ms {
            return Err("locked — spacing between entries".into());
        }
        let busy = self
            .lanes
            .iter()
            .filter_map(|lane| lane.current.as_ref())
            .map(|window| window.meta.ticker.as_str())
            .filter(|other| *other != ticker)
            .filter(|other| {
                let log = self.mode_l.windows.get(*other).filter(|log| log.close_ms == close);
                if live { log.is_some_and(|log| log.live_entries > 0) || held(other) } else { log.is_some_and(|log| log.shadow_entries > 0) }
            })
            .count() as u32;
        if busy >= cfg.concurrent_markets {
            return Err(format!("locked — {busy} markets already held this quarter-hour (cap)"));
        }
        let model = self.fee_model(ticker);
        let step = self.trading.ledger.step.step;
        let price_d = px_decimal(price);
        // A maker order may follow the ask down: size it to fit FUNDS at any lower price.
        let size = |funds: Decimal| if taker { max_count(funds, price_d, &model, true, step) } else { max_count_movable(funds, price_d, &model, step) };
        let funds_count = size(controls.funds);
        let mut count = (funds_count * Decimal::from(100)).trunc().to_i64().unwrap_or(0);
        if let Some(depth) = depth {
            count = count.min(depth);
        }
        if live {
            if controls.kill {
                return Err("locked — KILL".into());
            }
            if self.mode_l_loss_stopped() {
                return Err("locked — daily loss stop reached (or today's P&L unknown)".into());
            }
            // A filled entry on a market that has closed is in the loss stop's number only
            // once Kalshi's settlement is in today's P&L read; until then the stop can't see
            // a loss (Kalshi settled 17.8 min late on 10-09 17:30 UTC, past the next band):
            // no new entry meanwhile.
            // Only an order known to have ended with nothing filled doesn't count.
            let filled = |decision: &Decision| self.mode_l_order(&decision.client_ids).is_none_or(|order| order.filled > 0 || order.state.is_open());
            if let Some(decision) = awaiting_settlement(&self.mode_l.decisions, &self.mode_l.counted_settled, filled, now) {
                return Err(format!("locked — an earlier entry isn't settled in today's P&L yet: {}", decision.ticker));
            }
            let open = self.trading.orders.list.iter().any(|order| order.ticker == ticker && order.state.is_open() && order.client_id.starts_with(MODE_L_PREFIX));
            if open || log.is_some_and(|log| log.in_flight.is_some() || log.resting.is_some()) {
                return Err("locked — previous order in flight".into());
            }
            if let Some(shard) = &self.trading.shards {
                let exchange_index = self
                    .lanes
                    .iter()
                    .filter_map(|lane| lane.current.as_ref())
                    .find(|window| window.meta.ticker == ticker)
                    .and_then(|window| window.meta.exchange_index)
                    .unwrap_or(2);
                let cash = size(shard.for_shard(exchange_index));
                count = count.min((cash * Decimal::from(100)).trunc().to_i64().unwrap_or(0));
            }
        }
        if count < 1 {
            return Err("locked — size rounds to 0 (FUNDS, depth or cash)".into());
        }
        Ok(count)
    }

    fn mode_l_record(&mut self, mut decision: Decision) {
        let live = decision.live;
        self.log.push(format!(
            "Mode L {}{}: {} {} {} @ {} · p_lock {:.4} · p_use {:.4} · edge {:+.4}",
            if live { "FIRED" } else { "would fire (shadow)" },
            if decision.maker { " maker" } else { "" },
            decision.ticker,
            if decision.yes { "YES" } else { "NO" },
            fmt_qty(decision.count),
            fmt_px(decision.ask),
            decision.p_lock,
            decision.p_use,
            decision.edge
        ));
        self.journal.note(
            "mode_l_decision",
            serde_json::json!({"ticker": decision.ticker, "live": live, "maker": decision.maker, "side": if decision.yes { "yes" } else { "no" },
                "price": fmt_px(decision.ask), "count": fmt_qty(decision.count), "p_lock": decision.p_lock, "p_use": decision.p_use,
                "edge": decision.edge, "client_ids": decision.client_ids}),
        );
        if !live {
            let model = self.fee_model(&decision.ticker);
            let price = px_decimal(decision.ask);
            let mut accumulator = Decimal::ZERO;
            let money = fill_money(-(qty_decimal(decision.count) * price), model.model_fee(!decision.maker, qty_decimal(decision.count), price), self.trading.ledger.step.step, &mut accumulator);
            decision.shadow_cost = -money.balance_change;
        }
        self.mode_l.decisions.push_back(decision);
        while self.mode_l.decisions.len() > KEEP_DECISIONS {
            self.mode_l.decisions.pop_front();
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn mode_l_decision(&self, ticker: &str, close: i64, found: &Found, price: i64, edge: f64, count: i64, live: bool, maker: bool, now: i64) -> Decision {
        Decision {
            at_ms: now,
            ticker: ticker.to_owned(),
            yes: found.yes,
            p_lock: found.math.as_ref().map_or(0.0, |math| math.p_lock),
            p_use: found.p_use.unwrap_or(0.0),
            ask: price,
            edge,
            count,
            live,
            maker,
            client_ids: Vec::new(),
            shadow_cost: Decimal::ZERO,
            result: None,
            pnl: None,
            close_ms: close,
        }
    }

    fn mode_l_live(&self, series: &str) -> bool {
        let controls = &self.trading.controls;
        controls.on && controls.mode_l && !controls.disabled_series.iter().any(|off| off == series)
    }

    /// Taker entry: every gate passed and buying at the ask clears the bar.
    fn mode_l_fire(&mut self, series: &str, ticker: &str, close: i64, found: &Found, now: i64) -> String {
        let Some((ask, depth)) = found.ask else { return "no ask".into() };
        let live = self.mode_l_live(series);
        let count = match self.mode_l_rails(live, ticker, close, found.yes, ask, Some(depth), true, now) {
            Ok(count) => count,
            Err(reason) => return reason,
        };
        let mut decision = self.mode_l_decision(ticker, close, found, ask, found.edge.unwrap_or(0.0), count, live, false, now);
        let log = self.mode_l.windows.entry(ticker.to_owned()).or_default();
        if !live {
            log.shadow_side = Some(found.yes);
            log.shadow_entries += 1;
            log.shadow_last_price = Some(ask);
            log.shadow_last_ms = now;
            self.mode_l_record(decision);
            return "WOULD FIRE (shadow)".into();
        }
        let request = ManualOrder {
            ticker: ticker.to_owned(),
            action: Action::Buy,
            outcome: if found.yes { Outcome::Yes } else { Outcome::No },
            price: fmt_px(ask),
            count: fmt_qty(count),
            taker: true,
            expires_ms: None,
        };
        match self.place(request, "mode L", false, now) {
            Ok((_, client_id)) => {
                decision.client_ids = client_id.iter().cloned().collect();
                self.mode_l.day_entries += 1;
                self.mode_l.save_day();
                let log = self.mode_l.windows.entry(ticker.to_owned()).or_default();
                log.live_side = Some(found.yes);
                log.live_entries += 1;
                log.live_last_price = Some(ask);
                log.live_last_ms = now;
                log.in_flight = client_id;
                self.mode_l_record(decision);
                "FIRED".into()
            }
            Err(reason) => format!("locked — order refused: {reason}"),
        }
    }

    /// The live order behind a set of client ids (amends change the id).
    fn mode_l_order(&self, client_ids: &[String]) -> Option<&crate::exec::orders::OrderRec> {
        self.trading.orders.list.iter().find(|order| client_ids.iter().any(|id| id == &order.client_id))
    }

    /// Maker entry: rest a post-only buy of the favored side at the maker target, keep it
    /// there as the book moves, pull it the moment the edge goes.
    fn mode_l_maker(&mut self, series: &str, ticker: &str, close: i64, found: &Found, now: i64) -> String {
        let Some((target, edge)) = found.maker else { return "no maker price".into() };
        let live = self.mode_l_live(series);
        if !live {
            return self.mode_l_shadow_maker(ticker, close, found, target, edge, now);
        }
        let resting = self.mode_l.windows.get(ticker).and_then(|log| log.resting.clone());
        let Some(rest) = resting else {
            if edge <= 0.0 {
                return format!("maker edge ≤ 0 ({edge:+.4})");
            }
            if self.mode_l.windows.get(ticker).is_some_and(|log| log.live_placed >= MAX_MAKER_PLACES) {
                return format!("locked — {MAX_MAKER_PLACES} maker placements this window (churn cap)");
            }
            let count = match self.mode_l_rails(true, ticker, close, found.yes, target, None, false, now) {
                Ok(count) => count,
                Err(reason) => return reason,
            };
            let request = ManualOrder {
                ticker: ticker.to_owned(),
                action: Action::Buy,
                outcome: if found.yes { Outcome::Yes } else { Outcome::No },
                price: fmt_px(target),
                count: fmt_qty(count),
                taker: false,
                expires_ms: Some(close),
            };
            return match self.place(request, "mode L maker", false, now) {
                Ok((_, Some(client_id))) => {
                    let mut decision = self.mode_l_decision(ticker, close, found, target, edge, count, true, true, now);
                    decision.client_ids = vec![client_id.clone()];
                    self.mode_l.day_entries += 1;
                    self.mode_l.save_day();
                    let log = self.mode_l.windows.entry(ticker.to_owned()).or_default();
                    log.live_side = Some(found.yes);
                    log.live_entries += 1;
                    log.live_placed += 1;
                    log.live_last_price = Some(target);
                    log.live_last_ms = now;
                    log.resting = Some(Resting { client_ids: vec![client_id], price: target, updated_ms: now, cancel_sent_ms: None });
                    self.mode_l_record(decision);
                    format!("MAKER resting @ {}", fmt_px(target))
                }
                Ok((_, None)) => "maker order not sent".into(),
                Err(reason) => format!("locked — maker order refused: {reason}"),
            };
        };
        let order = self.mode_l_order(&rest.client_ids).cloned();
        match order {
            Some(order) if order.state.is_open() => {
                if order.cancel_requested {
                    self.mode_l_cancel_resting(ticker, "cancel not confirmed — sent again", now);
                    return format!("MAKER cancel pending @ {}", fmt_px(if found.yes { order.yes_price } else { PIPS - order.yes_price }));
                }
                if edge <= 0.0 {
                    self.mode_l_pull(ticker, "maker edge gone", now);
                    return format!("MAKER pulled — edge {edge:+.4}");
                }
                let side_price = if found.yes { order.yes_price } else { PIPS - order.yes_price };
                let due = now - rest.updated_ms >= self.mode_l.cfg.maker_min_life_ms;
                if side_price != target && due && order.state == crate::exec::orders::State::Resting {
                    match self.amend(&order.client_id, &fmt_px(target), now) {
                        Ok((_, new_id)) => {
                            if let Some(log) = self.mode_l.windows.get_mut(ticker) {
                                if let Some(rest) = log.resting.as_mut() {
                                    rest.client_ids.push(new_id.clone());
                                    rest.price = target;
                                    rest.updated_ms = now;
                                }
                            }
                            if let Some(decision) = self.mode_l.decisions.iter_mut().rev().find(|decision| decision.client_ids.contains(&order.client_id)) {
                                decision.client_ids.push(new_id);
                            }
                            format!("MAKER amended {} → {}", fmt_px(side_price), fmt_px(target))
                        }
                        Err(reason) => format!("MAKER resting @ {} (amend refused: {reason})", fmt_px(side_price)),
                    }
                } else {
                    format!("MAKER resting @ {}{}", fmt_px(side_price), if order.filled > 0 { format!(" · {} filled", fmt_qty(order.filled)) } else { String::new() })
                }
            }
            ended => {
                let filled = ended.as_ref().map_or(0, |order| order.filled);
                self.mode_l_resting_ended(ticker, filled);
                format!("MAKER order ended ({})", if filled > 0 { format!("{} filled", fmt_qty(filled)) } else { "not filled".into() })
            }
        }
    }

    /// The shadow book's maker: it "fills" only if the favored ask later reaches its bid.
    fn mode_l_shadow_maker(&mut self, ticker: &str, close: i64, found: &Found, target: i64, edge: f64, now: i64) -> String {
        let resting = self.mode_l.windows.get(ticker).and_then(|log| log.shadow_resting);
        match resting {
            Some((price, count)) if found.ask.is_some_and(|(ask, _)| ask <= price) => {
                let decision = self.mode_l_decision(ticker, close, found, price, edge, count, false, true, now);
                let log = self.mode_l.windows.entry(ticker.to_owned()).or_default();
                log.shadow_resting = None;
                log.shadow_side = Some(found.yes);
                log.shadow_entries += 1;
                log.shadow_last_price = Some(price);
                log.shadow_last_ms = now;
                self.mode_l_record(decision);
                format!("WOULD FILL (shadow maker) @ {}", fmt_px(price))
            }
            Some(_) if edge <= 0.0 => {
                self.mode_l_pull(ticker, "maker edge gone", now);
                format!("maker edge ≤ 0 ({edge:+.4}) — shadow bid pulled")
            }
            Some((_, count)) => {
                if let Some(log) = self.mode_l.windows.get_mut(ticker) {
                    log.shadow_resting = Some((target, count));
                }
                format!("WOULD REST (shadow maker) @ {}", fmt_px(target))
            }
            None if edge <= 0.0 => format!("maker edge ≤ 0 ({edge:+.4})"),
            None => match self.mode_l_rails(false, ticker, close, found.yes, target, None, false, now) {
                Ok(count) => {
                    self.mode_l.windows.entry(ticker.to_owned()).or_default().shadow_resting = Some((target, count));
                    format!("WOULD REST (shadow maker) @ {}", fmt_px(target))
                }
                Err(reason) => reason,
            },
        }
    }

    /// Pulls this window's resting maker order (live: cancel at Kalshi; shadow: drop).
    fn mode_l_pull(&mut self, ticker: &str, reason: &str, now: i64) {
        if let Some(log) = self.mode_l.windows.get_mut(ticker) {
            log.shadow_resting = None;
        }
        self.mode_l_cancel_resting(ticker, reason, now);
    }

    /// Cancels the live resting maker order: once per pull (a cancel went out on
    /// every evaluation until the first reply landed), again if it is still open
    /// CANCEL_RETRY_MS later. Settles the bookkeeping once the order ended.
    fn mode_l_cancel_resting(&mut self, ticker: &str, reason: &str, now: i64) {
        let Some(rest) = self.mode_l.windows.get(ticker).and_then(|log| log.resting.clone()) else { return };
        let order = self.mode_l_order(&rest.client_ids).map(|order| (order.client_id.clone(), order.state.is_open(), order.filled));
        match order {
            Some((client_id, true, _)) => {
                if rest.cancel_sent_ms.is_some_and(|sent| now - sent < CANCEL_RETRY_MS) {
                    return; // cancel sent, answer pending
                }
                if self.cancel(&client_id).is_ok() {
                    let again = rest.cancel_sent_ms.is_some();
                    self.log.push(format!("Mode L maker order on {ticker} {}: {reason}.", if again { "cancel re-sent" } else { "pulled" }));
                }
                if let Some(rest) = self.mode_l.windows.get_mut(ticker).and_then(|log| log.resting.as_mut()) {
                    rest.cancel_sent_ms = Some(now);
                }
                if let Some(log) = self.mode_l.windows.get_mut(ticker) {
                    log.live_last_ms = now; // spacing runs from the pull
                }
            }
            ended => self.mode_l_resting_ended(ticker, ended.map_or(0, |(.., filled)| filled)),
        }
    }

    /// The live maker order ended: an unfilled one gives its window entry back. The daily
    /// cap counts submissions and the window's placement cap still
    /// counts it.
    fn mode_l_resting_ended(&mut self, ticker: &str, filled: i64) {
        let Some(log) = self.mode_l.windows.get_mut(ticker) else { return };
        if log.resting.take().is_some() && filled == 0 {
            log.live_entries = log.live_entries.saturating_sub(1);
        }
    }

    pub(super) fn mode_l_loss_stopped(&self) -> bool {
        let Some(stop) = self.trading.controls.loss_stop else { return false };
        !matches!(self.mode_l.day_checked, Some(Ok(_))) || self.mode_l.day_realized <= -stop
    }

    /// The window closed: count it for the buffer table.
    pub(super) fn mode_l_window_closed(&mut self, ticker: &str) {
        // Kalshi expires a resting maker order at close; its fills (if any) are held.
        if let Some(log) = self.mode_l.windows.get_mut(ticker) {
            log.resting = None;
            log.shadow_resting = None;
        }
        self.mode_l.counted_second.remove(ticker);
        self.mode_l.evaluated_ms.remove(ticker);
        self.mode_l.math_cache.remove(ticker);
        let Some(log) = self.mode_l.windows.get(ticker) else { return };
        self.mode_l.windows_seen += 1;
        if let Some(best) = log.max_pre_edge {
            for (slot, level) in self.mode_l.buffer_windows.iter_mut().zip(BUFFER_LEVELS) {
                if best > level.parse::<f64>().unwrap_or(f64::MAX) {
                    *slot += 1;
                }
            }
        }
        while self.mode_l.windows.len() > KEEP_WINDOWS {
            let oldest = self.mode_l.windows.iter().min_by_key(|(_, log)| log.close_ms).map(|(ticker, _)| ticker.clone());
            if let Some(oldest) = oldest {
                self.mode_l.windows.remove(&oldest);
            }
        }
    }

    /// Kalshi posted the result: score every decision on this market.
    pub(super) fn mode_l_settle(&mut self, ticker: &str, result: &str, now: i64) {
        self.mode_l.roll_day(now);
        let mut realized = Decimal::ZERO;
        let mut scored = 0;
        for decision in self.mode_l.decisions.iter_mut().filter(|decision| decision.ticker == ticker && decision.result.is_none()) {
            let won = (result == "yes") == decision.yes;
            let payout = if won { Decimal::ONE } else { Decimal::ZERO };
            let mut filled_any = true;
            let pnl = if decision.live {
                // (field-level borrow: the decisions are borrowed mutably here)
                let order = self.trading.orders.list.iter().find(|order| decision.client_ids.iter().any(|id| id == &order.client_id));
                let (filled, spent) = order.map_or((0, Decimal::ZERO), |order| (order.filled, order.spent));
                filled_any = filled > 0;
                qty_decimal(filled) * payout - spent
            } else {
                qty_decimal(decision.count) * payout - decision.shadow_cost
            };
            decision.result = Some(result.to_owned());
            decision.pnl = Some(pnl);
            // An IOC that filled nothing is not a trade.
            if decision.live && filled_any {
                realized += pnl;
                scored += 1;
            }
            self.journal.note(
                "mode_l_outcome",
                serde_json::json!({"ticker": ticker, "live": decision.live, "side": if decision.yes { "yes" } else { "no" }, "result": result, "pnl": pnl.to_string()}),
            );
        }
        if scored > 0 {
            self.log.push(format!("Mode L settled {ticker} ({result}): {} on this market.", usd(realized)));
            // Today's total (and the loss stop) comes from Kalshi's records; re-read soon,
            // once the settlement record exists.
            self.mode_l.next_day_check_ms = self.mode_l.next_day_check_ms.min(now + 5_000);
        }
    }

    /// Kalshi's fills and settlements → today's realized P&L of the main book (Mode L's
    /// loss stop), and PICKUP's and SCAN's own books.
    pub(super) fn mode_l_day_result(&mut self, day_start_ms: i64, result: Result<BookRead, String>, now: i64) {
        if day_start_ms != now - now.rem_euclid(86_400_000) {
            return; // a read for yesterday that landed after midnight
        }
        // Whose fill: this run's own order records say it first (they are the engine's
        // own; Kalshi's list is the source for earlier runs and for orders placed outside
        // the bot). A fill on a series a book counts that still has no owner:
        // - Kalshi's order list was read: its order is not in it, so it is not an
        //   option's — an option's order is an IOC, created the moment it fills, inside
        //   the list's window — and it counts in the main book, as every fill always did.
        //   It is still a fault in the records: PICKUP and SCAN stop while one is in the
        //   read and show UNATTRIBUTED (Mode L and the box go on, as they always have);
        // - the list could not be read: it could be anybody's, an option's loss counted
        //   in the main book or the reverse, so no book is taken from this read and every
        //   loss stop reads "P&L unknown" until a read is whole (the next is a minute on).
        let result = result.and_then(|mut read| {
            if !read.attributed {
                return Ok((read, Vec::new()));
            }
            let series = self.book_series();
            let counted = |ticker: &str| series.iter().any(|series| ticker.strip_prefix(series.as_str()).is_some_and(|rest| rest.starts_with('-')));
            let mut unknown: Vec<&VenueFill> = Vec::new();
            for fill in read.fills.iter_mut() {
                let mine = self.trading.orders.list.iter().find(|order| order.intent.is_some() && order.order_id.as_deref() == Some(fill.order_id.as_str()));
                match mine {
                    Some(order) => fill.client_order_id = Some(order.client_id.clone()),
                    None if fill.client_order_id.is_none() && counted(&fill.ticker) => unknown.push(fill),
                    None => {}
                }
            }
            let count = unknown.len() as u32;
            if let Some(error) = read.orders_error.as_ref().filter(|_| count > 0) {
                return Err(format!("{count} fill(s) could not be tied to an order: Kalshi's order list could not be read ({error})"));
            }
            // Each one is named once, in the log and the journal: which fill, and how the
            // stop it puts on PICKUP and SCAN lifts.
            for fill in unknown.iter().filter(|fill| !self.unattributed_seen.contains(&fill.trade_id)) {
                self.log.push(format!(
                    "UNATTRIBUTED fill: {} {} at {} UTC, order {} — Kalshi's order list does not hold that order. Counted in the main book; PICKUP and SCAN stop while it is in the daily read. It leaves at the next UTC midnight (a fill after 23:40 UTC: the midnight after that); while an option's ALLOCATED predates it, it stays until that number is changed more than 2 h 20 min after the fill.",
                    fill.ticker,
                    fill.describe(),
                    hms(fill.ts_ms),
                    fill.order_id
                ));
                self.journal.note(
                    "unattributed_fill",
                    serde_json::json!({"trade_id": fill.trade_id, "order_id": fill.order_id, "ticker": fill.ticker, "fill": fill.describe(), "ts_ms": fill.ts_ms, "fee_cost": fill.fee_cost.to_string()}),
                );
            }
            let seen: Vec<String> = unknown.iter().map(|fill| fill.trade_id.clone()).collect();
            read.unattributed = count;
            Ok((read, seen))
        });
        let result = result.map(|(read, seen)| {
            if read.attributed {
                self.unattributed_seen = seen.into_iter().collect();
            }
            read
        });
        match result {
            Ok(read) => {
                let books = {
                    let series = self.series_names();
                    let controls = &self.trading.controls;
                    let known = |ticker: &str| self.results.get(ticker).map(|(yes, at)| Resolved { yes: *yes, at_ms: Some(*at) });
                    let group = |ticker: &str| self.scan.group_of(ticker);
                    day_books(
                        &read,
                        &BookCtx {
                            day_start_ms,
                            main_series: &series,
                            ladders: &self.boxes.cfg.ladders,
                            since_ms: [controls.pickup.since_ms, controls.scan.since_ms],
                            known: &known,
                            scan_group: &group,
                        },
                    )
                };
                self.pickup.ledger.set(books.pickup, read.from_ms, read.unattributed, now);
                self.scan.ledger.set(books.scan, read.from_ms, read.unattributed, now);
                let (realized, markets, counted) = books.main;
                self.mode_l.counted_settled.extend(counted);
                self.mode_l.day_realized = realized;
                self.mode_l.day_markets = markets;
                self.mode_l.day_checked = Some(Ok(now));
                if self.trading.controls.on && self.mode_l_loss_stopped() && !self.mode_l.tripped.load(Ordering::Relaxed) {
                    self.mode_l.tripped.store(true, Ordering::Relaxed);
                    self.log.push(format!("Daily loss stop reached ({} realized today) — SAFE STOP.", usd(realized)));
                }
            }
            Err(error) => {
                self.pickup.ledger.failed(error.clone());
                self.scan.ledger.failed(error.clone());
                self.mode_l.day_checked = Some(Err(error));
            }
        }
    }

    /// Series whose settled P&L counts toward today's total: the 15-minute series and the
    /// box's ladders.
    fn series_names(&self) -> Vec<String> {
        self.lanes.iter().map(|lane| lane.series.clone()).chain(self.boxes.cfg.ladders.iter().cloned()).collect()
    }

    fn lock_row(&self, series: &str, ticker: &str, close: i64, found: &Found, state: &str, now: i64) -> LockRow {
        let math = found.math.as_ref();
        let pct = |value: f64| format!("{:.4}", value);
        let tone = if state == "FIRED" || state.starts_with("MAKER") {
            "live"
        } else if state.starts_with("WOULD") || state.starts_with("locked") || state.starts_with("LOCKED") {
            "waiting"
        } else {
            "dark"
        };
        LockRow {
            series: series.trim_start_matches("KX").trim_end_matches("15M").to_owned(),
            ticker: ticker.to_owned(),
            closes_in: format!("{:.0} s", ((close - now).max(0) as f64 / 1000.0).ceil()),
            state: state.to_owned(),
            side: math.map(|math| if math.yes_favored { "YES" } else { "NO" }.to_owned()).unwrap_or_default(),
            p_lock: math.map(|math| pct(math.p_lock)).unwrap_or_default(),
            p_use: found.p_use.map(pct).unwrap_or_default(),
            market: found.market.map(pct).unwrap_or_default(),
            ask: found.ask.map(|(price, size)| format!("{} × {}", fmt_px(price), fmt_qty(size))).unwrap_or_default(),
            fee: found.fee.map(|fee| format!("{fee:.4}")).unwrap_or_default(),
            edge: found.edge.map(|edge| format!("{edge:+.4}")).unwrap_or_default(),
            maker: found.maker.map(|(price, edge)| format!("{} · {edge:+.4}", fmt_px(price))).unwrap_or_default(),
            prints: found.prints.clone(),
            required: math.map(|math| format!("{:.6}", math.r_required)).unwrap_or_default(),
            index: math
                .map(|math| match found.lead {
                    Some(lead) => format!("{:.6} (Coinbase {lead:+.4})", found.base.as_ref().map_or(math.x, |base| base.x)),
                    None => format!("{:.6}", math.x),
                })
                .unwrap_or_default(),
            distance: math.map(|math| format!("{:+.6}", math.distance)).unwrap_or_default(),
            sigma: math.map(|math| format!("{:.6}", math.sigma)).unwrap_or_default(),
            sd: math.map(|math| format!("{:.6}", math.sd)).unwrap_or_default(),
            z: math.map(|math| format!("{:.2}", math.z)).unwrap_or_default(),
            flip_t3: math.map(|math| format!("{:.2e}", math.flip_t3)).unwrap_or_default(),
            flip_empirical: math
                .map(|math| match math.flip_empirical {
                    Some(flip) => format!("{flip:.2e} ({} samples)", math.empirical_samples),
                    None => format!("— ({} samples, need 600)", math.empirical_samples),
                })
                .unwrap_or_default(),
            tone: tone.into(),
        }
    }

    pub(super) fn mode_l_view(&self) -> ModeLView {
        let mode_l = &self.mode_l;
        let decisions: Vec<DecisionRow> = mode_l
            .decisions
            .iter()
            .rev()
            .take(100)
            .map(|decision| {
                let order = self.mode_l_order(&decision.client_ids);
                let fill = match (decision.live, order) {
                    (false, _) => format!("hypothetical {} @ {}{}", fmt_qty(decision.count), fmt_px(decision.ask), if decision.maker { " (ask reached our bid)" } else { "" }),
                    (true, Some(order)) if order.filled > 0 => format!("{} filled · {} {}", fmt_qty(order.filled), usd(order.spent), order.state.label()),
                    (true, Some(order)) => format!("{} — {}", order.state.label(), order.note),
                    (true, None) => "order not found".into(),
                };
                DecisionRow {
                    time: hms(decision.at_ms),
                    ticker: decision.ticker.clone(),
                    side: if decision.yes { "YES".into() } else { "NO".into() },
                    mode: format!("{}{}", if decision.live { "LIVE" } else { "SHADOW" }, if decision.maker { " maker" } else { "" }),
                    p_lock: format!("{:.4}", decision.p_lock),
                    p_use: format!("{:.4}", decision.p_use),
                    ask: fmt_px(decision.ask),
                    edge: format!("{:+.4}", decision.edge),
                    size: fmt_qty(decision.count),
                    fill,
                    result: decision.result.clone().unwrap_or_else(|| "pending".into()),
                    pnl: decision.pnl.map(usd).unwrap_or_default(),
                    tone: match decision.pnl {
                        Some(pnl) if pnl > Decimal::ZERO => "live".into(),
                        Some(pnl) if pnl < Decimal::ZERO => "dark".into(),
                        _ => "waiting".into(),
                    },
                }
            })
            .collect();
        let summary = |live: bool| {
            let scored: Vec<&Decision> = mode_l.decisions.iter().filter(|decision| decision.live == live && decision.pnl.is_some()).collect();
            let wins = scored.iter().filter(|decision| decision.pnl.is_some_and(|pnl| pnl > Decimal::ZERO)).count();
            let losses = scored.iter().filter(|decision| decision.pnl.is_some_and(|pnl| pnl < Decimal::ZERO)).count();
            let total: Decimal = scored.iter().filter_map(|decision| decision.pnl).sum();
            let pending = mode_l.decisions.iter().filter(|decision| decision.live == live && decision.pnl.is_none()).count();
            format!("{} scored · {wins} won · {losses} lost · {} · {pending} pending (since start)", scored.len(), usd(total))
        };
        let mut gates: Vec<(&String, &u64)> = mode_l.gates.iter().collect();
        gates.sort_by(|a, b| b.1.cmp(a.1));
        let controls = &self.trading.controls;
        let cfg = &mode_l.cfg;
        ModeLView {
            locks: mode_l.rows.values().cloned().collect(),
            decisions,
            gates: gates.into_iter().map(|(gate, count)| GateRow { gate: gate.clone(), count: count.to_string() }).collect(),
            buffers: BUFFER_LEVELS
                .iter()
                .zip(mode_l.buffer_windows)
                .map(|(level, count)| GateRow {
                    gate: format!("buffer ${level}"),
                    count: format!("{count} of {} windows in the band", mode_l.windows_seen),
                })
                .collect(),
            live_summary: summary(true),
            shadow_summary: summary(false),
            day: format!(
                "today (UTC {}, from Kalshi's fills and settlements): {} realized on {} market(s) · {} of {} Mode L entries · loss stop {}{}",
                mode_l.day_date,
                match &mode_l.day_checked {
                    Some(Ok(_)) => usd(mode_l.day_realized),
                    Some(Err(error)) => format!("unknown ({error})"),
                    None => "not read yet".into(),
                },
                mode_l.day_markets,
                mode_l.day_entries,
                mode_l.cfg.max_entries_per_day,
                controls.loss_stop.map(usd).unwrap_or_else(|| "off".into()),
                if controls.loss_stop.is_some() && self.mode_l_loss_stopped() { " — STOPPED" } else { "" }
            ),
            settings: format!(
                "band T−{} s → T−{} s · lock ≥ {} · w {} · buffer ${} · {} entries/market · {} markets/quarter-hour · index ≤ {} ms · book ≤ {} ms · {}",
                cfg.band_start_seconds,
                cfg.stop_seconds,
                cfg.min_lock,
                cfg.shrink_weight,
                cfg.buffer,
                cfg.repeats_per_market,
                cfg.concurrent_markets,
                cfg.index_fresh_ms,
                cfg.book_fresh_ms,
                match (controls.on, controls.mode_l) {
                    (true, true) => "LIVE".to_owned(),
                    (false, true) => "OFF — shadow only".to_owned(),
                    (_, false) => "Mode L switched off — shadow only".to_owned(),
                }
            ),
        }
    }
}

/// How long after its close an unsettled entry keeps blocking (a 15-minute market with a
/// box on its hourly ladder is counted only once the ladder settles too: DOGE ~30 min).
const AWAIT_SETTLEMENT_MS: i64 = 2 * 3_600_000;

/// A live entry that filled on a market closed in the last two hours whose result no
/// daily P&L read has counted yet (`counted`), so the loss stop can't see it.
fn awaiting_settlement<'a>(decisions: impl IntoIterator<Item = &'a Decision>, counted: &HashSet<String>, filled: impl Fn(&Decision) -> bool, now: i64) -> Option<&'a Decision> {
    decisions
        .into_iter()
        .find(|decision| decision.live && (now - AWAIT_SETTLEMENT_MS..=now).contains(&decision.close_ms) && !counted.contains(&decision.ticker) && filled(decision))
}

/// The grid step just below `price` (the tick to step inside an ask).
pub(super) fn tick_below(ranges: &[crate::market::identity::PriceRange], price: i64) -> i64 {
    ranges.iter().find(|range| price > range.start && price <= range.end).map_or(100, |range| range.step)
}

/// The grid step at `price` (the tick to step above a bid).
pub(super) fn tick_above(ranges: &[crate::market::identity::PriceRange], price: i64) -> i64 {
    ranges.iter().find(|range| price >= range.start && price < range.end).map_or(100, |range| range.step)
}

/// A box's markets — the ladder strikes and the 15-minute market of one coin closing on
/// one hour — share a key ("ETH 26OCT1004"): KXETHD-26OCT1004-T2489.99 and
/// KXETH15M-26OCT100400-00. None for a 15-minute market not closing on the hour.
fn box_group(ticker: &str, ladders: &[String]) -> Option<String> {
    let mut parts = ticker.split('-');
    let (series, event) = (parts.next()?, parts.next()?);
    if ladders.iter().any(|ladder| ladder == series) {
        return Some(format!("{} {event}", series.strip_suffix('D')?));
    }
    let coin = series.strip_suffix("15M")?;
    let hour = event.strip_suffix("00").filter(|_| event.len() == 11)?;
    Some(format!("{coin} {hour}"))
}

/// Realized P&L of the markets that settled in this set: per market, the cash its fills
/// moved (revenue with netting, minus Kalshi's fee) plus the settlement payout. Only
/// configured series count. A box's markets count only once all of them that have fills
/// settled (DOGE's ladder settles 30 minutes after its 15-minute market, and one
/// leg alone shows a false loss or gain). Returns (realized, markets with fills).
pub fn realized_today(settlements: &[VenueSettlement], fills: &[VenueFill], series: &[String], ladders: &[String]) -> (Decimal, u32, Vec<String>) {
    let ours = |ticker: &str| series.iter().any(|series| ticker.strip_prefix(series.as_str()).is_some_and(|rest| rest.starts_with('-')));
    let settled = |ticker: &str| settlements.iter().any(|settlement| settlement.ticker == ticker);
    let boxed: std::collections::BTreeSet<String> = fills
        .iter()
        .filter(|fill| ladders.iter().any(|ladder| fill.ticker.strip_prefix(ladder.as_str()).is_some_and(|rest| rest.starts_with('-'))))
        .filter_map(|fill| box_group(&fill.ticker, ladders))
        .collect();
    let complete = |ticker: &str| match box_group(ticker, ladders).filter(|group| boxed.contains(group)) {
        Some(group) => fills.iter().filter(|fill| box_group(&fill.ticker, ladders).as_ref() == Some(&group)).all(|fill| settled(&fill.ticker)),
        None => true,
    };
    let mut realized = Decimal::ZERO;
    let mut markets = 0;
    let mut counted = Vec::new();
    for settlement in settlements.iter().filter(|settlement| ours(&settlement.ticker) && complete(&settlement.ticker)) {
        counted.push(settlement.ticker.clone());
        let mut mine: Vec<&VenueFill> = fills.iter().filter(|fill| fill.ticker == settlement.ticker).collect();
        mine.sort_by_key(|fill| fill.ts_ms);
        let mut position = 0_i64;
        let mut cash = Decimal::ZERO;
        for fill in &mine {
            cash += revenue(fill, position) - fill.fee_cost;
            position += if fill.outcome_yes { fill.count } else { -fill.count };
        }
        realized += cash + settlement.revenue;
        if !mine.is_empty() {
            markets += 1;
        }
    }
    (realized, markets, counted)
}

/// Groups row states into stable gate labels for the counts ("not locked (p_lock 0.97…)"
/// → "not locked").
fn gate_label(state: &str) -> String {
    let base = state.split(" (").next().unwrap_or(state);
    let base = base.split(" — ").next().unwrap_or(base);
    match base {
        "locked" | "LOCKED" | "LOCKED (shadow)" => {
            let reason = state.split(" — ").nth(1).unwrap_or("");
            format!("locked, not sent: {}", reason.split(':').next().unwrap_or(reason))
        }
        other => other.chars().take(60).collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    /// A filled entry blocks new ones from its close until a daily read has counted its
    /// settlement; shadow, unfilled, still-open and long-past entries never block.
    #[test]
    fn a_filled_entry_blocks_until_its_settlement_is_read() {
        let day = 1_791_590_400_000; // 2026-10-10 00:00 UTC
        let now = day + 17 * 3_600_000;
        let entry = |ticker: &str, close_ms: i64, live: bool| Decision {
            at_ms: close_ms - 30_000,
            ticker: ticker.into(),
            yes: true,
            p_lock: 0.99,
            p_use: 0.99,
            ask: 9_900,
            edge: 0.01,
            count: 2_000,
            live,
            maker: true,
            client_ids: vec![ticker.into()],
            shadow_cost: Decimal::ZERO,
            result: None,
            pnl: None,
            close_ms,
        };
        let closed = entry("KXBTC15M-26OCT101245-45", now - 60_000, true);
        let unfilled = entry("KXETH15M-26OCT101245-45", now - 60_000, true);
        let shadow = entry("KXSOL15M-26OCT101245-45", now - 60_000, false);
        let open = entry("KXXRP15M-26OCT101300-00", now + 60_000, true);
        let long_past = entry("KXBTC15M-26OCT101045-45", now - 3 * 3_600_000, true);
        let decisions = [unfilled, shadow, open, long_past, closed];
        let filled = |decision: &Decision| decision.ticker != "KXETH15M-26OCT101245-45";
        let mut settled = HashSet::new();
        let waiting = awaiting_settlement(&decisions, &settled, filled, now).map(|decision| decision.ticker.clone());
        assert_eq!(waiting.as_deref(), Some("KXBTC15M-26OCT101245-45"));
        settled.insert("KXBTC15M-26OCT101245-45".to_owned());
        assert!(awaiting_settlement(&decisions, &settled, filled, now).is_none());
        // An entry that closed before midnight still blocks after it until counted.
        let late = [entry("KXBTC15M-26OCT091945-45", day - 900_000, true)];
        assert!(awaiting_settlement(&late, &HashSet::new(), |_| true, day + 13 * 60_000).is_some());
    }

    /// Maker targets step one tick inside the ask on the market's tapered grid.
    #[test]
    fn ticks_follow_the_tapered_grid() {
        use crate::market::identity::PriceRange;
        let grid = vec![
            PriceRange { start: 0, end: 1_000, step: 10 },
            PriceRange { start: 1_000, end: 9_000, step: 100 },
            PriceRange { start: 9_000, end: 10_000, step: 10 },
        ];
        assert_eq!(9_960 - tick_below(&grid, 9_960), 9_950, "0.996 → 0.995 near the top");
        assert_eq!(9_000 - tick_below(&grid, 9_000), 8_900, "0.90 → 0.89 across the boundary");
        assert_eq!(9_010 - tick_below(&grid, 9_010), 9_000, "0.901 → 0.90");
        assert_eq!(5_000 + tick_above(&grid, 5_000), 5_100, "0.50 → 0.51 mid-grid");
        assert_eq!(9_990 + tick_above(&grid, 9_990), 10_000, "0.999 → 1.00 is off the grid (filtered by the caller)");
        assert_eq!(10_000 - tick_below(&grid, 10_000), 9_990, "no bid or ask: top of the grid, 0.999");
    }

    /// Today's P&L from Kalshi's records: a won NO at 0.97 and a lost YES at 0.98.
    #[test]
    fn realized_today_from_fills_and_settlements() {
        let fill = |ticker: &str, outcome_yes: bool, yes_price: i64, fee: &str| VenueFill {
            trade_id: format!("t-{ticker}"),
            order_id: "o".into(),
            client_order_id: None,
            ticker: ticker.into(),
            outcome_yes,
            count: 100,
            yes_price,
            is_taker: true,
            fee_cost: Decimal::from_str(fee).unwrap(),
            ts_ms: 1,
            post_position: None,
        };
        let settled = |ticker: &str, revenue: &str| VenueSettlement {
            ticker: ticker.into(),
            result: String::new(),
            revenue: Decimal::from_str(revenue).unwrap(),
            settled_ms: Some(2),
        };
        let fills = vec![fill("KXBTC15M-A", false, 300, "0.0021"), fill("KXETH15M-B", true, 9800, "0.0014"), fill("KXGOLD-C", true, 5000, "0.01")];
        let settlements = vec![settled("KXBTC15M-A", "1.00"), settled("KXETH15M-B", "0"), settled("KXGOLD-C", "1.00")];
        // (A fill from before midnight on a market settled today is in `fills` because the
        // read starts 20 minutes early; one on a market settled yesterday has no settlement
        // here and is ignored.)
        let series = vec!["KXBTC15M".to_owned(), "KXETH15M".to_owned()];
        let (realized, markets, counted) = realized_today(&settlements, &fills, &series, &[]);
        assert_eq!(counted, ["KXBTC15M-A", "KXETH15M-B"]);
        // BTC: −0.97 − 0.0021 + 1.00 = +0.0279. ETH: −0.98 − 0.0014 + 0 = −0.9814. Gold ignored.
        assert_eq!(realized, Decimal::from_str("-0.9535").unwrap());
        assert_eq!(markets, 2);
    }

    /// A DOGE box: the 15-minute leg settles at once, the ladder 30 minutes later. Until
    /// both settled neither counts; then the pair's real result does.
    #[test]
    fn a_box_counts_once_both_legs_settled() {
        let fill = |ticker: &str, outcome_yes: bool, yes_price: i64| VenueFill {
            trade_id: format!("t-{ticker}"),
            order_id: "o".into(),
            client_order_id: None,
            ticker: ticker.into(),
            outcome_yes,
            count: 100,
            yes_price,
            is_taker: true,
            fee_cost: Decimal::ZERO,
            ts_ms: 1,
            post_position: None,
        };
        let settled = |ticker: &str, revenue: &str| VenueSettlement { ticker: ticker.into(), result: String::new(), revenue: Decimal::from_str(revenue).unwrap(), settled_ms: Some(2) };
        let (ladder, fifteen) = ("KXDOGED-26OCT1004-T0.0849999", "KXDOGE15M-26OCT100400-00");
        // Ladder YES at 0.38 (pays: DOGE above 0.0849999), 15m NO at 0.28 (loses).
        let fills = vec![fill(ladder, true, 3_800), fill(fifteen, false, 7_200)];
        let series = vec!["KXDOGE15M".to_owned(), "KXDOGED".to_owned()];
        let ladders = vec!["KXDOGED".to_owned()];
        let one = vec![settled(fifteen, "0")];
        assert_eq!(realized_today(&one, &fills, &series, &ladders), (Decimal::ZERO, 0, vec![]), "the 15m leg alone would show −0.28");
        let both = vec![settled(fifteen, "0"), settled(ladder, "1.00")];
        assert_eq!(realized_today(&both, &fills, &series, &ladders), (Decimal::from_str("0.34").unwrap(), 2, vec![fifteen.to_owned(), ladder.to_owned()]));
        // A 15-minute market not on the hour is never grouped.
        assert_eq!(box_group("KXDOGE15M-26OCT100415-15", &ladders), None);
        assert_eq!(box_group(fifteen, &ladders), box_group(ladder, &ladders));
    }
}
