//! PICKUP — Mode L's taker rule with one added condition (the favored side offered at
//! 0.95 or less), checked on every book change and trade print instead of at most ten
//! times a second. Same lock math, same gates, a faster trigger, its own money. It is not
//! a new forecast.
//!
//! Each market in its band (Mode L's: T−120 s → T−3 s) is **armed**: every gate that does
//! not read the book's prices is evaluated once — on each CF print of its index, each
//! Coinbase tick of its coin, each clock tick — by `lock_part`, the code Mode L runs. The
//! arm expires when its index print would be stale or the last seconds begin. A book
//! delta, snapshot or trade print then costs only arithmetic: the favored side's ask and
//! bid, `ask ≤ max_price`, and Mode L's own edge at that ask above zero.
//!
//! When that holds it sends one IOC BUY of the favored side at the ask that triggered,
//! through the same `place()` as every order. At most `attempts_per_window` IOCs per
//! market per window, the next only after the previous one is answered, their total cost
//! within PER ORDER. Positions are held to settlement.
//!
//! Not live (OFF, switched off, a market off, or its money at $0): the same decision is
//! a shadow order, filled from the book as it stands `shadow_latency_ms` later — what an
//! IOC arriving then would have met. The book itself is not changed by a shadow fill, so
//! what one took at a price is held back from this window's later shadow orders (offers
//! really put back there since are then undercounted).

use std::{
    collections::{BTreeMap, VecDeque},
    path::PathBuf,
};

use rust_decimal::{prelude::ToPrimitive, Decimal};
use serde::Serialize;

use super::{
    mode_l::{taker_terms, tick_below, TakerTerms},
    options::{OptionState, AWAIT_SETTLEMENT_MS},
    trading::ManualOrder,
    Engine,
};
use crate::config::PickupConfig;
use crate::exec::orders::{Owner, State, MODE_L_PREFIX, PICKUP_PREFIX};
use crate::exec::sizing::max_count;
use crate::units::{civil_from_days, fmt_px, fmt_qty, hms, px_decimal, qty_decimal, usd, PIPS};
use crate::venue::fees::ceil_6dp;
use crate::venue::orders::{Action, Outcome};

const KEEP_DECISIONS: usize = 300;
const KEEP_WINDOWS: usize = 200;
/// A rail's reason is shown on the row this long after it last stopped an entry.
const BLOCKED_SHOWN_MS: i64 = 1_500;

/// One market's armed state: everything the per-frame check needs besides the book.
#[derive(Debug, Clone)]
struct Arm {
    close_ms: i64,
    yes: bool,
    p_lock: f64,
    lead: Option<f64>,
    /// The first failing gate (None: armed).
    gate: Option<String>,
    /// After this the arm is void: the index print would be stale, or the last seconds.
    expires_ms: i64,
    strike: String,
    prints: String,
}

/// One market-window's entries: [live, shadow].
#[derive(Debug, Default)]
struct PickWindow {
    close_ms: i64,
    side: [Option<bool>; 2],
    attempts: [u32; 2],
    /// The live orders' client ids.
    orders: Vec<String>,
    shadow_cost: Decimal,
    shadow_filled: i64,
    /// Side price → contracts this window's shadow fills already took there.
    shadow_taken: BTreeMap<i64, i64>,
    /// The last thing PICKUP did here ("FIRED …"), and the last rail that stopped it.
    action: Option<String>,
    blocked: Option<(String, i64)>,
}

/// A shadow order's hypothetical fill.
#[derive(Debug, Clone, Default)]
struct ShadowFill {
    due_ms: i64,
    resolved: bool,
    filled: i64,
    /// Contracts × price + fee.
    cost: Decimal,
}

#[derive(Debug, Clone)]
struct PickDecision {
    id: u64,
    at_ms: i64,
    ticker: String,
    close_ms: i64,
    yes: bool,
    p_lock: f64,
    p_use: f64,
    edge: f64,
    limit: i64,
    count: i64,
    trigger: &'static str,
    /// Live: the order's client id. Shadow: None.
    client_id: Option<String>,
    shadow: Option<ShadowFill>,
    result: Option<String>,
    pnl: Option<Decimal>,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct PickRow {
    pub series: String,
    pub ticker: String,
    pub closes_in: String,
    pub state: String,
    pub side: String,
    pub p_lock: String,
    pub lead: String,
    pub trigger: String,
    pub ask: String,
    pub bid: String,
    pub attempts: String,
    pub tone: String,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct PickDecisionRow {
    pub time: String,
    pub ticker: String,
    pub side: String,
    pub mode: String,
    pub trigger: String,
    pub p_lock: String,
    pub p_use: String,
    pub limit: String,
    pub edge: String,
    pub size: String,
    pub fill: String,
    pub result: String,
    pub pnl: String,
    pub tone: String,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct PickupView {
    pub rows: Vec<PickRow>,
    pub decisions: Vec<PickDecisionRow>,
    pub live_summary: String,
    pub shadow_summary: String,
    pub day: String,
    pub settings: String,
}

/// Live IOCs sent today (UTC), persisted so the daily cap survives restarts.
#[derive(serde::Serialize, serde::Deserialize, Default)]
struct DayFile {
    date: String,
    orders: u32,
}

pub struct Pickup {
    pub cfg: PickupConfig,
    arms: BTreeMap<String, Arm>,
    windows: BTreeMap<String, PickWindow>,
    decisions: VecDeque<PickDecision>,
    next_id: u64,
    /// Ticker → the shadow decision still waiting for its hypothetical fill.
    pending: BTreeMap<String, u64>,
    rows: BTreeMap<String, PickRow>,
    counted_second: BTreeMap<String, i64>,
    day_date: String,
    day_orders: u32,
    day_file: PathBuf,
    /// PICKUP's own book, from Kalshi's records.
    pub ledger: OptionState,
}

fn utc_date(ms: i64) -> String {
    let (year, month, day) = civil_from_days(ms.div_euclid(86_400_000));
    format!("{year:04}-{month:02}-{day:02}")
}

impl Pickup {
    pub fn new(cfg: PickupConfig, data_dir: &std::path::Path, now: i64) -> Self {
        let day_file = data_dir.join("pickup_day.json");
        let today = utc_date(now);
        let saved = std::fs::read_to_string(&day_file).ok().and_then(|text| serde_json::from_str::<DayFile>(&text).ok()).filter(|file| file.date == today);
        Self {
            cfg,
            arms: BTreeMap::new(),
            windows: BTreeMap::new(),
            decisions: VecDeque::new(),
            next_id: 1,
            pending: BTreeMap::new(),
            rows: BTreeMap::new(),
            counted_second: BTreeMap::new(),
            day_orders: saved.map_or(0, |file| file.orders),
            day_date: today,
            day_file,
            ledger: OptionState::default(),
        }
    }

    fn roll_day(&mut self, now: i64) {
        let today = utc_date(now);
        if today != self.day_date {
            self.day_date = today;
            self.day_orders = 0;
        }
    }

    fn save_day(&self) {
        let file = DayFile { date: self.day_date.clone(), orders: self.day_orders };
        if let Ok(body) = serde_json::to_string_pretty(&file) {
            let tmp = self.day_file.with_extension("json.tmp");
            let _ = std::fs::write(&tmp, body + "\n").and_then(|()| std::fs::rename(&tmp, &self.day_file));
        }
    }

    fn blocked(&mut self, ticker: &str, close_ms: i64, reason: String, now: i64) {
        let log = self.windows.entry(ticker.to_owned()).or_insert_with(|| PickWindow { close_ms, ..PickWindow::default() });
        log.blocked = Some((reason, now));
    }
}

/// The hypothetical fill of an IOC for `count` (centi-contracts) against `levels` (side
/// price, size; best first, all at or under its limit): (filled, contracts × price + fee).
pub(super) fn walk_fill(levels: &[(i64, i64)], count: i64, model: &crate::venue::fees::FeeModel) -> (i64, Decimal) {
    let (mut left, mut cost) = (count, Decimal::ZERO);
    for (price, size) in levels {
        let take = left.min(*size);
        if take <= 0 {
            break;
        }
        let (contracts, price) = (qty_decimal(take), px_decimal(*price));
        cost += contracts * price + ceil_6dp(model.model_fee(true, contracts, price));
        left -= take;
    }
    (count - left, cost)
}

/// `levels` with `taken` (side price → contracts) held back from them.
pub(super) fn less_taken(levels: Vec<(i64, i64)>, taken: &BTreeMap<i64, i64>) -> Vec<(i64, i64)> {
    levels.into_iter().map(|(price, size)| (price, (size - taken.get(&price).copied().unwrap_or(0)).max(0))).filter(|(_, size)| *size > 0).collect()
}

/// The edge clears the bar. (A NaN — lock math that went wrong — does not.)
fn clears(edge: f64) -> bool {
    edge > 0.0
}

/// The highest price on the grid at or under `max_price` where a taker entry clears the
/// bar with the favored bid at `bid` (what the SIGNALS row shows as the trigger).
fn trigger_price(model: &crate::venue::fees::FeeModel, cfg: &PickupConfig, ranges: &[crate::market::identity::PriceRange], p_lock: f64, bid: i64, max_price: i64) -> Option<i64> {
    let buffer = cfg.buffer.to_f64().unwrap_or(0.0);
    let mut price = max_price;
    while price > bid {
        if clears(taker_terms(model, cfg.shrink_weight, buffer, p_lock, price, bid).edge) {
            return Some(price);
        }
        price -= tick_below(ranges, price);
    }
    None
}

impl Engine {
    fn pickup_live(&self, series: &str) -> bool {
        let controls = &self.trading.controls;
        controls.pickup.live(controls.on, controls.kill, series)
    }

    fn pickup_max_price(&self) -> i64 {
        (self.pickup.cfg.max_price * Decimal::from(PIPS)).to_i64().unwrap_or(0)
    }

    /// Clock tick: re-arm every market in its band, settle due shadow orders, check each
    /// armed market once (an arm that just changed may clear a quote already resting),
    /// and refresh the rows.
    pub(super) fn pickup_clock(&mut self, now: i64) {
        self.pickup.roll_day(now);
        for lane in 0..self.lanes.len() {
            self.pickup_arm(lane, now);
            if let Some(ticker) = self.lanes[lane].current.as_ref().map(|window| window.meta.ticker.clone()) {
                self.pickup_resolve(&ticker, now);
                self.pickup_on_book(&ticker, "clock", None, now);
            }
            self.pickup_row(lane, now);
        }
    }

    /// A new print for `index_id`: re-arm the markets that settle on it, then check them.
    pub(super) fn pickup_on_print(&mut self, index_id: &str, now: i64) {
        for lane in 0..self.lanes.len() {
            let Some(window) = self.lanes[lane].current.as_ref() else { continue };
            if window.meta.index_id.as_deref() != Some(index_id) {
                continue;
            }
            let ticker = window.meta.ticker.clone();
            self.pickup_arm(lane, now);
            self.pickup_on_book(&ticker, "print", None, now);
        }
    }

    /// A Coinbase tick for `product`: the spot guard's input moved, so re-arm its market.
    pub(super) fn pickup_on_spot(&mut self, product: &str, now: i64) {
        if self.pickup.arms.is_empty() {
            return;
        }
        let Some(lane) = self.lanes.iter().position(|lane| super::spot_product(&lane.series) == product) else { return };
        let Some(ticker) = self.lanes[lane].current.as_ref().map(|window| window.meta.ticker.clone()) else { return };
        if self.pickup.arms.contains_key(&ticker) {
            self.pickup_arm(lane, now);
            self.pickup_on_book(&ticker, "spot", None, now);
        }
    }

    /// Something an arm's gates read changed for `ticker` outside a print, a Coinbase tick
    /// or the clock: a fresh snapshot made its book live again, or the lifecycle paused
    /// it, resumed it or moved its close.
    pub(super) fn pickup_rearm(&mut self, ticker: &str, now: i64) {
        if let Some(lane) = self.lanes.iter().position(|lane| lane.current.as_ref().is_some_and(|window| window.meta.ticker == ticker)) {
            self.pickup_arm(lane, now);
        }
    }

    /// Arms (or disarms) one lane's market: `lock_part` is every gate Mode L applies
    /// before it reads a price, the stale-index gate and the Coinbase guard included.
    fn pickup_arm(&mut self, lane: usize, now: i64) {
        let Some(window) = self.lanes[lane].current.as_ref() else { return };
        let (ticker, close) = (window.meta.ticker.clone(), window.meta.close_ms);
        let cfg = &self.mode_l.cfg;
        if now < close - cfg.band_start_seconds * 1000 || now >= close {
            self.pickup.arms.remove(&ticker);
            return;
        }
        let Some((found, math)) = self.lock_part(lane, now, self.pickup.cfg.min_lock) else { return };
        // The arm lasts until its print would be stale by Mode L's own limit, and never
        // into the last seconds.
        let latest_ms = window.meta.index_id.as_ref().and_then(|id| self.indices.get(id)).and_then(|feed| feed.last).map(|(source_ms, ..)| source_ms);
        let expires_ms = latest_ms.map_or(now, |at| at + cfg.index_fresh_ms).min(close - cfg.stop_seconds * 1000);
        let p_lock = math.as_ref().map_or(0.0, |math| math.p_lock);
        let arm = Arm {
            close_ms: close,
            yes: found.yes,
            p_lock,
            lead: found.lead,
            gate: found.gate.clone().or_else(|| (!p_lock.is_finite()).then(|| "lock math is not a number".to_owned())),
            expires_ms,
            strike: found.strike.map(|(strike, ours)| if ours { format!("{strike} (ours)") } else { strike.to_string() }).unwrap_or_default(),
            prints: found.prints.clone(),
        };
        let second = now / 1000;
        if self.pickup.counted_second.get(&ticker) != Some(&second) {
            self.pickup.counted_second.insert(ticker.clone(), second);
            let log = self.pickup.windows.get(&ticker);
            self.journal.note(
                "pickup_arm",
                serde_json::json!({
                    "ticker": ticker, "state": arm.gate.clone().unwrap_or_else(|| "armed".into()), "side": if arm.yes { "yes" } else { "no" },
                    "p_lock": arm.p_lock, "coinbase_lead": arm.lead, "strike": arm.strike, "prints": arm.prints, "expires_ms": arm.expires_ms,
                    "attempts_live": log.map_or(0, |log| log.attempts[0]), "attempts_shadow": log.map_or(0, |log| log.attempts[1]),
                    "allocated_left": self.option_left(Owner::Pickup).to_string(),
                }),
            );
        }
        self.pickup.arms.insert(ticker, arm);
    }

    /// The per-frame check: `ticker`'s book or tape changed (or its arm did). Arithmetic
    /// only — no lock math, no history scan.
    pub(super) fn pickup_on_book(&mut self, ticker: &str, trigger: &'static str, source_ms: Option<i64>, now: i64) {
        if self.pickup.arms.is_empty() {
            return;
        }
        let Some(arm) = self.pickup.arms.get(ticker) else { return };
        if arm.gate.is_some() || now > arm.expires_ms {
            return;
        }
        let max_price = self.pickup_max_price();
        let Some(lane) = self.lanes.iter().position(|lane| lane.current.as_ref().is_some_and(|window| window.meta.ticker == ticker)) else { return };
        let Some(window) = self.lanes[lane].current.as_ref() else { return };
        let Some(book) = window.book.as_ref() else { return };
        // The raw favored ask first: nothing of ours ever rests there, and it is above
        // the cap almost always.
        let raw_ask = if arm.yes { book.best_ask().map(|(price, _)| price) } else { book.best_bid().map(|(price, _)| PIPS - price) };
        if raw_ask.is_none_or(|ask| ask > max_price) || now - self.last_book_frame_ms > self.mode_l.cfg.book_fresh_ms {
            return;
        }
        let (Some((ask, depth)), Some((bid, bid_size))) = self.side_quotes(window, arm.yes) else { return };
        if ask > max_price {
            return;
        }
        let cfg = &self.pickup.cfg;
        let terms = taker_terms(&self.fee_model(ticker), cfg.shrink_weight, cfg.buffer.to_f64().unwrap_or(0.0), arm.p_lock, ask, bid);
        if !clears(terms.edge) {
            return;
        }
        let arm = arm.clone();
        self.pickup_fire(lane, &arm, (ask, depth), (bid, bid_size), terms, (trigger, source_ms), now);
    }

    /// Every limit on one more IOC on `ticker` at side price `price`: the size
    /// (centi-contracts), or why not.
    fn pickup_rails(&self, live: bool, ticker: &str, arm: &Arm, price: i64, depth: i64, now: i64) -> Result<i64, String> {
        let cfg = &self.pickup.cfg;
        let controls = &self.trading.controls;
        let slot = usize::from(!live);
        let log = self.pickup.windows.get(ticker);
        if log.and_then(|log| log.side[slot]).is_some_and(|side| side != arm.yes) {
            return Err("locked — favored side flipped since this window's entry".into());
        }
        if log.is_some_and(|log| log.attempts[slot] >= cfg.attempts_per_window) {
            return Err(format!("locked — {} IOCs this window (max)", cfg.attempts_per_window));
        }
        // The quotes were read with Mode L's RESTING orders taken out. One of its orders
        // being sent, looked up or amended may already show in the book at a price the
        // record doesn't have yet: its bid would be read as the market's and lift the edge.
        let mode_l_moving = self.trading.orders.list.iter().any(|order| {
            order.ticker == ticker && order.client_id.starts_with(MODE_L_PREFIX) && (matches!(order.state, State::Sending | State::Unknown) || order.filled_at_amend.is_some())
        });
        if mode_l_moving {
            return Err("locked — a Mode L order here is being sent or amended (its bid can't be told from the market's)".into());
        }
        // The arm's gates saw no pair hedging here; one may have started since.
        if self.boxes.busy_on(ticker) || self.scan.busy_on(ticker) {
            return Err("locked — a box or a pair is hedging on this market".into());
        }
        // An order counts as unanswered until its fills are booked: Kalshi's reply names
        // the filled count 5–10 ms before the fill records (and their cost) arrive.
        let open = |market: &str| {
            self.trading.orders.list.iter().any(|order| order.ticker == market && order.client_id.starts_with(PICKUP_PREFIX) && (order.state.is_open() || order.unbooked() > 0))
        };
        let cost = |log: &PickWindow| -> Decimal { self.trading.orders.list.iter().filter(|order| log.orders.contains(&order.client_id)).map(|order| self.order_at_risk(order)).sum() };
        if if live { open(ticker) } else { self.pickup.pending.contains_key(ticker) } {
            return Err("locked — previous order not answered (or its fills not booked) yet".into());
        }
        // One market per quarter-hour with a fill or an unanswered order.
        let busy = self
            .pickup
            .windows
            .iter()
            .filter(|(other, log)| other.as_str() != ticker && log.close_ms == arm.close_ms)
            .filter(|(other, log)| if live { open(other) || cost(log) > Decimal::ZERO } else { log.shadow_filled > 0 || self.pickup.pending.contains_key(*other) })
            .count() as u32;
        if busy >= cfg.concurrent_markets {
            return Err(format!("locked — {busy} market(s) already taken this quarter-hour (cap)"));
        }
        // Shadow without money set sizes to FUNDS, so the shadow log shows a real size.
        let per_order = if controls.pickup.per_order > Decimal::ZERO { controls.pickup.per_order } else { controls.funds };
        let mut budget = per_order - log.map_or(Decimal::ZERO, |log| if live { cost(log) } else { log.shadow_cost });
        if live {
            if self.pickup.day_orders >= cfg.max_orders_per_day {
                return Err(format!("locked — daily order cap ({}) reached", cfg.max_orders_per_day));
            }
            budget = budget.min(self.option_budget(Owner::Pickup, now)?);
            // The loss stop reads Kalshi-settled P&L: no new entry while an earlier filled
            // one on a closed market is not in a read yet (Mode L's rail, for this book).
            let waiting = self.pickup.decisions.iter().find(|decision| {
                decision.client_id.is_some()
                    && (now - AWAIT_SETTLEMENT_MS..=now).contains(&decision.close_ms)
                    && !self.pickup.ledger.book.counted.contains(&decision.ticker)
                    && self.pickup_order(decision).is_none_or(|order| order.filled > 0 || order.state.is_open())
            });
            if let Some(decision) = waiting {
                return Err(format!("locked — an earlier entry isn't in today's P&L yet: {}", decision.ticker));
            }
        }
        if budget <= Decimal::ZERO {
            return Err("locked — nothing left to spend (PER ORDER, ALLOCATED or cash above the main book's reserve)".into());
        }
        let size = max_count(budget, px_decimal(price), &self.fee_model(ticker), true, self.trading.ledger.step.step);
        let mut count = (size * Decimal::from(100)).trunc().to_i64().unwrap_or(0).min(depth);
        if live {
            count = count.min(self.fuse_room(now));
        }
        if count < 1 {
            return Err("locked — size rounds to 0 (budget, depth or fuse room)".into());
        }
        Ok(count)
    }

    fn pickup_order(&self, decision: &PickDecision) -> Option<&crate::exec::orders::OrderRec> {
        let client_id = decision.client_id.as_ref()?;
        self.trading.orders.list.iter().find(|order| &order.client_id == client_id)
    }

    /// The bar is cleared: send the IOC (live) or open a shadow order.
    #[allow(clippy::too_many_arguments)]
    fn pickup_fire(&mut self, lane: usize, arm: &Arm, ask: (i64, i64), bid: (i64, i64), terms: TakerTerms, trigger: (&'static str, Option<i64>), now: i64) {
        let series = self.lanes[lane].series.clone();
        let Some(window) = self.lanes[lane].current.as_ref() else { return };
        let ticker = window.meta.ticker.clone();
        let live = self.pickup_live(&series);
        let count = match self.pickup_rails(live, &ticker, arm, ask.0, ask.1, now) {
            Ok(count) => count,
            Err(reason) => return self.pickup.blocked(&ticker, arm.close_ms, reason, now),
        };
        let cheap = window.book.as_ref().map(|book| book.side_asks_up_to(arm.yes, self.pickup_max_price())).unwrap_or_default();
        let engine_us = self.input_recv.map(|recv| u64::try_from(recv.elapsed().as_micros()).unwrap_or(u64::MAX));
        let mut decision = PickDecision {
            id: self.pickup.next_id,
            at_ms: now,
            ticker: ticker.clone(),
            close_ms: arm.close_ms,
            yes: arm.yes,
            p_lock: arm.p_lock,
            p_use: terms.p_use,
            edge: terms.edge,
            limit: ask.0,
            count,
            trigger: trigger.0,
            client_id: None,
            shadow: None,
            result: None,
            pnl: None,
        };
        let slot = usize::from(!live);
        let what = if live {
            let request = ManualOrder {
                ticker: ticker.clone(),
                action: Action::Buy,
                outcome: if arm.yes { Outcome::Yes } else { Outcome::No },
                price: fmt_px(ask.0),
                count: fmt_qty(count),
                taker: true,
                expires_ms: None,
            };
            match self.place(request, "pickup", false, now) {
                Ok((_, Some(client_id))) => {
                    decision.client_id = Some(client_id.clone());
                    self.pickup.day_orders += 1;
                    self.pickup.save_day();
                    let log = self.pickup.windows.entry(ticker.clone()).or_insert_with(|| PickWindow { close_ms: arm.close_ms, ..PickWindow::default() });
                    log.orders.push(client_id);
                    "FIRED"
                }
                Ok((_, None)) => return self.pickup.blocked(&ticker, arm.close_ms, "locked — order not sent".into(), now),
                Err(reason) => return self.pickup.blocked(&ticker, arm.close_ms, format!("locked — order refused: {reason}"), now),
            }
        } else {
            decision.shadow = Some(ShadowFill { due_ms: now + self.pickup.cfg.shadow_latency_ms, ..ShadowFill::default() });
            self.pickup.pending.insert(ticker.clone(), decision.id);
            "WOULD FIRE (shadow)"
        };
        self.pickup.next_id += 1;
        let log = self.pickup.windows.entry(ticker.clone()).or_insert_with(|| PickWindow { close_ms: arm.close_ms, ..PickWindow::default() });
        log.side[slot] = Some(arm.yes);
        log.attempts[slot] += 1;
        log.action = Some(format!("{what} {} @ ≤ {} ({})", fmt_qty(count), fmt_px(ask.0), trigger.0));
        self.log.push(format!(
            "Pickup {}: {ticker} {} {} @ ≤ {} · p_lock {:.4} · p_use {:.4} · edge {:+.4} · on a {} frame",
            if live { "FIRED" } else { "would fire (shadow)" },
            if arm.yes { "YES" } else { "NO" },
            fmt_qty(count),
            fmt_px(ask.0),
            arm.p_lock,
            terms.p_use,
            terms.edge,
            trigger.0
        ));
        self.journal.note(
            "pickup_fire",
            serde_json::json!({
                "id": decision.id, "ticker": ticker, "live": live, "side": if arm.yes { "yes" } else { "no" },
                "trigger": trigger.0, "recv_ms": now, "source_ms": trigger.1, "engine_us": engine_us,
                "ask": (fmt_px(ask.0), fmt_qty(ask.1)), "bid": (fmt_px(bid.0), fmt_qty(bid.1)),
                "asks_at_or_under_cap": cheap.iter().take(12).map(|(price, size)| (fmt_px(*price), fmt_qty(*size))).collect::<Vec<_>>(),
                "p_lock": arm.p_lock, "coinbase_lead": arm.lead, "p_use": terms.p_use, "fee": terms.fee, "edge": terms.edge,
                "limit": fmt_px(ask.0), "count": fmt_qty(count), "client_id": decision.client_id, "strike": arm.strike, "prints": arm.prints,
                "shadow_due_ms": decision.shadow.as_ref().map(|shadow| shadow.due_ms),
            }),
        );
        self.pickup.decisions.push_back(decision);
        while self.pickup.decisions.len() > KEEP_DECISIONS {
            self.pickup.decisions.pop_front();
        }
    }

    /// A shadow order's time has come: fill it from `ticker`'s book as it stands now.
    /// Called before a book frame is applied and on the clock, so the book is the one an
    /// IOC arriving at `due_ms` would have met.
    pub(super) fn pickup_resolve(&mut self, ticker: &str, now: i64) {
        self.pickup_resolve_shadow(ticker, now, false);
    }

    /// `closing`: the window is over, so a shadow order not yet due is settled now.
    fn pickup_resolve_shadow(&mut self, ticker: &str, now: i64, closing: bool) {
        let Some(id) = self.pickup.pending.get(ticker).copied() else { return };
        let Some(index) = self.pickup.decisions.iter().position(|decision| decision.id == id) else {
            self.pickup.pending.remove(ticker);
            return;
        };
        let decision = &self.pickup.decisions[index];
        if !closing && decision.shadow.as_ref().is_some_and(|shadow| now < shadow.due_ms) {
            return;
        }
        let offered = self
            .lanes
            .iter()
            .filter_map(|lane| lane.current.as_ref())
            .find(|window| window.meta.ticker == ticker)
            .and_then(|window| window.book.as_ref())
            .map(|book| book.side_asks_up_to(decision.yes, decision.limit))
            .unwrap_or_default();
        let levels = match self.pickup.windows.get(ticker) {
            Some(log) => less_taken(offered, &log.shadow_taken),
            None => offered,
        };
        let (filled, cost) = walk_fill(&levels, decision.count, &self.fee_model(ticker));
        self.journal.note(
            "pickup_shadow_fill",
            serde_json::json!({
                "id": id, "ticker": ticker, "at_ms": now, "limit": fmt_px(decision.limit), "count": fmt_qty(decision.count),
                "filled": fmt_qty(filled), "cost": cost.to_string(),
                "levels": levels.iter().take(12).map(|(price, size)| (fmt_px(*price), fmt_qty(*size))).collect::<Vec<_>>(),
            }),
        );
        self.pickup.pending.remove(ticker);
        if let Some(shadow) = self.pickup.decisions[index].shadow.as_mut() {
            shadow.resolved = true;
            shadow.filled = filled;
            shadow.cost = cost;
        }
        if let Some(log) = self.pickup.windows.get_mut(ticker) {
            log.shadow_cost += cost;
            log.shadow_filled += filled;
            let mut left = filled;
            for (price, size) in &levels {
                let take = left.min(*size);
                if take <= 0 {
                    break;
                }
                *log.shadow_taken.entry(*price).or_default() += take;
                left -= take;
            }
        }
    }

    /// The window closed: nothing of it stays armed or pending.
    pub(super) fn pickup_window_closed(&mut self, ticker: &str, now: i64) {
        self.pickup_resolve_shadow(ticker, now, true);
        self.pickup.arms.remove(ticker);
        self.pickup.counted_second.remove(ticker);
        while self.pickup.windows.len() > KEEP_WINDOWS {
            let oldest = self.pickup.windows.iter().min_by_key(|(_, log)| log.close_ms).map(|(ticker, _)| ticker.clone());
            match oldest {
                Some(oldest) => self.pickup.windows.remove(&oldest),
                None => break,
            };
        }
    }

    /// Kalshi posted the result: score this market's decisions (the day's numbers come
    /// from Kalshi's own records; this is the decision list's column).
    pub(super) fn pickup_settle(&mut self, ticker: &str, result: &str, now: i64) {
        let mut scored = Vec::new();
        for index in 0..self.pickup.decisions.len() {
            let decision = &self.pickup.decisions[index];
            if decision.ticker != ticker || decision.result.is_some() {
                continue;
            }
            let (filled, cost) = match (&decision.shadow, self.pickup_order(decision)) {
                (Some(shadow), _) => (shadow.filled, shadow.cost),
                (None, Some(order)) => (order.filled, order.cost),
                (None, None) => (0, Decimal::ZERO),
            };
            let won = (result == "yes") == decision.yes;
            let pnl = if won { qty_decimal(filled) } else { Decimal::ZERO } - cost;
            scored.push((index, decision.client_id.is_some(), filled, cost, pnl));
        }
        let mut live_total = Decimal::ZERO;
        for (index, live, filled, cost, pnl) in &scored {
            let decision = &mut self.pickup.decisions[*index];
            decision.result = Some(result.to_owned());
            decision.pnl = Some(*pnl);
            self.journal.note(
                "pickup_outcome",
                serde_json::json!({
                    "id": decision.id, "ticker": ticker, "live": live, "side": if decision.yes { "yes" } else { "no" }, "result": result,
                    "filled": fmt_qty(*filled), "spent": cost.to_string(), "pnl": pnl.to_string(),
                }),
            );
            if *live && *filled > 0 {
                live_total += pnl;
            }
        }
        if scored.iter().any(|(_, live, filled, ..)| *live && *filled > 0) {
            self.log.push(format!("Pickup settled {ticker} ({result}): {} on this market.", usd(live_total)));
            // Its book (and loss stop) comes from Kalshi's records: read them soon.
            self.mode_l.read_day_soon(now);
        }
    }

    fn pickup_row(&mut self, lane: usize, now: i64) {
        let series = self.lanes[lane].series.clone();
        let Some(window) = self.lanes[lane].current.as_ref() else {
            self.pickup.rows.remove(&series);
            return;
        };
        let ticker = &window.meta.ticker;
        let Some(arm) = self.pickup.arms.get(ticker) else {
            self.pickup.rows.remove(&series);
            return;
        };
        let (ask, bid) = self.side_quotes(window, arm.yes);
        let log = self.pickup.windows.get(ticker);
        let live = self.pickup_live(&series);
        let trigger = match (&arm.gate, bid) {
            (None, Some((bid, _))) => trigger_price(&self.fee_model(ticker), &self.pickup.cfg, &window.meta.price_ranges, arm.p_lock, bid, self.pickup_max_price()),
            _ => None,
        };
        let blocked = log.and_then(|log| log.blocked.as_ref()).filter(|(_, at)| now - at <= BLOCKED_SHOWN_MS).map(|(reason, _)| reason.clone());
        let state = match (&arm.gate, now > arm.expires_ms, blocked, log.and_then(|log| log.action.clone())) {
            (Some(gate), ..) => gate.clone(),
            (None, true, ..) => "arm expired — waiting for a fresh index print".into(),
            (None, false, Some(reason), _) => reason,
            (None, false, None, Some(action)) => action,
            (None, false, None, None) if bid.is_none() => "armed — no bid on the favored side (a taker entry needs a two-sided book)".into(),
            (None, false, None, None) => format!("armed{} — waiting for an ask at or under the trigger", if live { "" } else { " (shadow)" }),
        };
        let tone = if state.starts_with("FIRED") {
            "live"
        } else if state.starts_with("armed") || state.starts_with("WOULD") || state.starts_with("locked") {
            "waiting"
        } else {
            "dark"
        };
        let quote = |quote: Option<(i64, i64)>| quote.map(|(price, size)| format!("{} × {}", fmt_px(price), fmt_qty(size))).unwrap_or_default();
        let row = PickRow {
            series: series.trim_start_matches("KX").trim_end_matches("15M").to_owned(),
            ticker: ticker.clone(),
            closes_in: format!("{:.0} s", ((arm.close_ms - now).max(0) as f64 / 1000.0).ceil()),
            state,
            side: if arm.p_lock > 0.0 { if arm.yes { "YES".into() } else { "NO".into() } } else { String::new() },
            p_lock: if arm.p_lock > 0.0 { format!("{:.4}", arm.p_lock) } else { String::new() },
            lead: arm.lead.map(|lead| format!("{lead:+.4}")).unwrap_or_default(),
            trigger: match (trigger, &arm.gate) {
                (Some(price), _) => format!("≤ {}", fmt_px(price)),
                (None, None) if bid.is_some() => "none under the cap".into(),
                _ => String::new(),
            },
            ask: quote(ask),
            bid: quote(bid),
            attempts: log.map(|log| format!("{} live · {} shadow", log.attempts[0], log.attempts[1])).unwrap_or_default(),
            tone: tone.into(),
        };
        self.pickup.rows.insert(series, row);
    }

    pub(super) fn pickup_view(&self, now: i64) -> PickupView {
        let pickup = &self.pickup;
        let outcome = |decision: &PickDecision| -> (bool, i64, Decimal, String) {
            match (&decision.shadow, self.pickup_order(decision)) {
                (Some(shadow), _) if !shadow.resolved => (false, 0, Decimal::ZERO, "shadow order pending".into()),
                (Some(shadow), _) if shadow.filled > 0 => (false, shadow.filled, shadow.cost, format!("hypothetical {} for {} ({} ms later)", fmt_qty(shadow.filled), usd(shadow.cost), pickup.cfg.shadow_latency_ms)),
                (Some(_), _) => (false, 0, Decimal::ZERO, format!("hypothetical: nothing at or under the limit {} ms later", pickup.cfg.shadow_latency_ms)),
                (None, Some(order)) if order.filled > 0 => (true, order.filled, order.cost, format!("{} filled · {} {}", fmt_qty(order.filled), usd(order.cost), order.state.label())),
                (None, Some(order)) => (true, 0, Decimal::ZERO, format!("{} — {}", order.state.label(), order.note)),
                (None, None) => (true, 0, Decimal::ZERO, "order not found".into()),
            }
        };
        let decisions = pickup
            .decisions
            .iter()
            .rev()
            .take(100)
            .map(|decision| {
                let (live, filled, _, fill) = outcome(decision);
                PickDecisionRow {
                    time: hms(decision.at_ms),
                    ticker: decision.ticker.clone(),
                    side: if decision.yes { "YES".into() } else { "NO".into() },
                    mode: if live { "LIVE".into() } else { "SHADOW".into() },
                    trigger: decision.trigger.into(),
                    p_lock: format!("{:.4}", decision.p_lock),
                    p_use: format!("{:.4}", decision.p_use),
                    limit: fmt_px(decision.limit),
                    edge: format!("{:+.4}", decision.edge),
                    size: fmt_qty(decision.count),
                    fill,
                    result: decision.result.clone().unwrap_or_else(|| "pending".into()),
                    pnl: decision.pnl.filter(|_| filled > 0).map(usd).unwrap_or_default(),
                    tone: match decision.pnl.filter(|_| filled > 0) {
                        Some(pnl) if pnl > Decimal::ZERO => "live".into(),
                        Some(pnl) if pnl < Decimal::ZERO => "dark".into(),
                        _ => "waiting".into(),
                    },
                }
            })
            .collect();
        let summary = |want_live: bool| {
            let mine: Vec<(&PickDecision, i64)> = pickup.decisions.iter().map(|decision| (decision, outcome(decision))).filter(|(_, (live, ..))| *live == want_live).map(|(decision, (_, filled, ..))| (decision, filled)).collect();
            let filled: Vec<&PickDecision> = mine.iter().filter(|(_, filled)| *filled > 0).map(|(decision, _)| *decision).collect();
            let scored: Vec<Decimal> = filled.iter().filter_map(|decision| decision.pnl).collect();
            format!(
                "{} sent · {} filled · {} won · {} lost · {} · {} pending (since start)",
                mine.len(),
                filled.len(),
                scored.iter().filter(|pnl| **pnl > Decimal::ZERO).count(),
                scored.iter().filter(|pnl| **pnl < Decimal::ZERO).count(),
                usd(scored.iter().copied().sum()),
                filled.len() - scored.len()
            )
        };
        let controls = &self.trading.controls;
        let cfg = &pickup.cfg;
        let mode_l = &self.mode_l.cfg;
        PickupView {
            rows: pickup.rows.values().cloned().collect(),
            decisions,
            live_summary: summary(true),
            shadow_summary: summary(false),
            day: format!("{} · {} of {} orders today", self.option_day_text(Owner::Pickup, now), pickup.day_orders, cfg.max_orders_per_day),
            settings: format!(
                "ask ≤ {} · lock ≥ {} · w {} · buffer ${} · band T−{} s → T−{} s · index ≤ {} ms · {} IOCs/market/window · {} market/quarter-hour · shadow fill {} ms later · {}",
                cfg.max_price,
                cfg.min_lock,
                cfg.shrink_weight,
                cfg.buffer,
                mode_l.band_start_seconds,
                mode_l.stop_seconds,
                mode_l.index_fresh_ms,
                cfg.attempts_per_window,
                cfg.concurrent_markets,
                cfg.shadow_latency_ms,
                match (controls.on, controls.pickup.enabled, controls.pickup.funded()) {
                    (true, true, true) => "LIVE".to_owned(),
                    (_, true, false) => format!("switched on, but {} — shadow only", controls.pickup.unfunded_text()),
                    (false, true, true) => "OFF — shadow only".to_owned(),
                    (_, false, _) => "switched off — shadow only".to_owned(),
                }
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::market::identity::PriceRange;
    use crate::venue::fees::FeeModel;
    use std::str::FromStr;

    fn grid() -> Vec<PriceRange> {
        vec![PriceRange { start: 0, end: 1_000, step: 10 }, PriceRange { start: 1_000, end: 9_000, step: 100 }, PriceRange { start: 9_000, end: 10_000, step: 10 }]
    }

    /// The XRP 16:29:21 quotes of 2026-10-10: p_lock 0.9975, NO offered at 0.907 over a
    /// 0.80 bid clears the bar by 3.6¢. With the bid collapsed to 0.30 the same ask does
    /// not: the market's own view counts, and the trigger falls to 0.85.
    #[test]
    fn the_bar_is_mode_ls_edge_at_the_ask_and_it_needs_the_bid() {
        let (model, cfg) = (FeeModel::default(), PickupConfig::default());
        let edge = |p_lock: f64, ask: i64, bid: i64| taker_terms(&model, cfg.shrink_weight, 0.005, p_lock, ask, bid).edge;
        // 0.7 × 0.9975 + 0.3 × 0.8535 − 0.907 − 0.07 × 0.907 × 0.093 − 0.005.
        assert!((edge(0.9975, 9_070, 8_000) - 0.036395).abs() < 1e-6, "{}", edge(0.9975, 9_070, 8_000));
        assert!(edge(0.9975, 9_070, 3_000) < 0.0);
        // The trigger for the bid in force: the highest grid price ≤ 0.95 that clears.
        assert_eq!(trigger_price(&model, &cfg, &grid(), 0.9975, 8_000, 9_500), Some(9_500), "a firm bid: the cap itself clears");
        assert_eq!(trigger_price(&model, &cfg, &grid(), 0.9975, 3_000, 9_500), Some(8_500));
        assert!(edge(0.9975, 8_500, 3_000) > 0.0 && edge(0.9975, 8_600, 3_000) <= 0.0);
        // A lock at the bar with a firm bid clears at the cap; a weak lock never does.
        assert_eq!(trigger_price(&model, &cfg, &grid(), 0.985, 9_400, 9_500), Some(9_500));
        assert_eq!(trigger_price(&model, &cfg, &grid(), 0.90, 9_000, 9_500), None);
    }

    /// A shadow IOC for 22 at ≤ 0.907 arriving when 0.71 × 3.41 and 0.73 × 400 are offered
    /// fills best price first; nothing at or under the limit fills nothing.
    #[test]
    fn a_shadow_ioc_fills_from_the_best_price_up() {
        let model = FeeModel::default();
        let (filled, cost) = walk_fill(&[(7_100, 341), (7_300, 40_000)], 2_200, &model);
        assert_eq!(filled, 2_200);
        // 3.41 × 0.71 = 2.4211, fee 0.07 × 3.41 × 0.71 × 0.29 = 0.0491484 → 0.049149;
        // 18.59 × 0.73 = 13.5707, fee 0.07 × 18.59 × 0.73 × 0.27 = 0.2564863 → 0.256487.
        assert_eq!(cost, Decimal::from_str("16.297436").unwrap());
        assert_eq!(walk_fill(&[], 2_200, &model), (0, Decimal::ZERO));
        assert_eq!(walk_fill(&[(7_100, 100)], 2_200, &model).0, 100, "a thin level fills only its size");
    }
}
