//! Orders, fills and the ledger on the engine task. REST runs on the exec task;
//! this file decides, records and shows.
//!
//! Every order is sent only if KILL is absent, the exchange is not paused, and the
//! exact market identity is live with at least 2 s to close (a 15-minute window, or a
//! ladder market the box watches). FUNDS caps the worst-case fee-inclusive debit of the
//! part of an order that opens exposure (a box's two legs together; its hedge leg is
//! not capped again).

use std::{collections::BTreeMap, path::PathBuf, str::FromStr};

use rust_decimal::Decimal;
use serde::Serialize;
use tokio::sync::{mpsc, oneshot};

use super::books::{BOOK_READ_MAX_MS, MAIN_LEAD_MS, SINCE_LEAD_MS};
use super::Engine;
use crate::exec::{
    ledger::{Ledger, StepKnowledge},
    orders::{new_client_id, prefix_of, Next, OrderRec, Orders, State, BOX_PREFIX, CLIENT_PREFIX, MODE_L_PREFIX, PICKUP_PREFIX, SCAN_PREFIX},
    sizing::max_count,
    ExecCmd, ExecResult, Portfolio,
};
use crate::market::{book::Book, identity::MarketMeta};
use crate::units::{fmt_px, fmt_qty, hms, parse_px, parse_qty, px_decimal, qty_decimal, usd, PIPS};
use crate::venue::{
    fees::{worst_debit, FeeModel},
    orders::{amend_body, to_yes_leg, Action, CreateOrder, Outcome, VenueFill, VenueOrder, VenuePosition},
    rest::{Balance, Reply},
};

const REFRESH_MS: i64 = 30_000;
const CLOSE_GUARD_MS: i64 = 2_000;

/// Operator state the engine needs for gating (mirrored from the window's controls).
#[derive(Debug, Clone)]
pub struct Controls {
    pub kill: bool,
    pub funds: Decimal,
    /// ON = live orders for the enabled modes.
    pub on: bool,
    pub mode_l: bool,
    /// The box (ladder ↔ 15-minute arbitrage) trades when ON.
    pub boxes: bool,
    /// Series the operator switched off (not traded; still scored in the shadow).
    pub disabled_series: Vec<String>,
    /// Daily realized loss (dollars) at which Mode L stops; None = off.
    pub loss_stop: Option<Decimal>,
    /// PICKUP: Mode L's taker rule at ≤ 0.95 on every book change, on its own money.
    pub pickup: OptionControls,
    /// SCAN: same-settlement pairs, on its own money.
    pub scan: OptionControls,
}

/// One option's operator state (PICKUP or SCAN): its switch, its per-market switches and
/// its own money. Everything defaults to off and $0; an option sends orders only when ON,
/// switched on, the market on, and all three dollar numbers above zero.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct OptionControls {
    pub enabled: bool,
    /// 15-minute series switched off for this option (SCAN: the coin of that series).
    pub disabled: Vec<String>,
    /// Dollars assigned to the option: the most it may have at risk, less its own net
    /// realized loss since `since_ms`.
    pub allocated: Decimal,
    /// The most one order (PICKUP) or one event with both legs (SCAN) may cost.
    pub per_order: Decimal,
    /// The option's own realized loss today (UTC) at which it stops for the day.
    pub loss_stop: Decimal,
    /// When ALLOCATED was last set (Unix ms): its loss count starts there.
    pub since_ms: i64,
}

impl OptionControls {
    /// All three dollar numbers above zero, ALLOCATED typed in the window (which stamps
    /// `since_ms`: a number written into operator.json by hand has no start for its loss
    /// count, and does not fund the option).
    pub fn funded(&self) -> bool {
        self.allocated > Decimal::ZERO && self.per_order > Decimal::ZERO && self.loss_stop > Decimal::ZERO && self.since_ms > 0
    }

    /// Why a switched-on option is not funded, for the window.
    pub fn unfunded_text(&self) -> &'static str {
        if self.allocated > Decimal::ZERO && self.per_order > Decimal::ZERO && self.loss_stop > Decimal::ZERO {
            "ALLOCATED was not typed in this window (press Enter on it)"
        } else {
            "its money is $0"
        }
    }

    /// Live for `series`: the window ON, no KILL, the option and the market switched on,
    /// and its money set.
    pub fn live(&self, on: bool, kill: bool, series: &str) -> bool {
        on && !kill && self.enabled && self.funded() && !self.disabled.iter().any(|off| off == series)
    }
}

#[derive(Debug, Clone, serde::Deserialize)]
pub struct ManualOrder {
    pub ticker: String,
    pub action: Action,
    pub outcome: Outcome,
    /// Price of the chosen side, dollars ("0.47").
    pub price: String,
    /// Contracts ("2", "0.37").
    pub count: String,
    /// true = IOC at the price (taker); false = post-only resting (maker).
    pub taker: bool,
    /// Maker orders only: Kalshi cancels the order at this time (Unix ms).
    #[serde(default)]
    pub expires_ms: Option<i64>,
}

pub type Reply1 = oneshot::Sender<Result<String, String>>;

pub enum TradeInput {
    Controls(Controls),
    /// A balance read and when it was requested.
    Balance(Balance, i64),
    Manual { order: ManualOrder, preview: bool, reply: Reply1 },
    Cancel { client_id: String, reply: Reply1 },
    Amend { client_id: String, price: String, reply: Reply1 },
    /// SAFE STOP (kill = false) or KILL (kill = true): cancel every open bot order.
    Stop { kill: bool },
    KillCleared,
    ResetFuse { reply: Reply1 },
    Reconcile(String),
    /// Operator: move `amount` dollars from shard 0 to the crypto shard.
    Transfer { amount: String, reply: Reply1 },
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct OrderRow {
    pub time: String,
    pub ticker: String,
    pub order: String,
    pub kind: String,
    pub filled: String,
    pub remaining: String,
    pub state: String,
    pub fees: String,
    pub origin: String,
    pub note: String,
    pub client_id: String,
    pub can_cancel: bool,
    pub can_amend: bool,
    pub tone: String,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct FillRow {
    pub time: String,
    pub ticker: String,
    pub fill: String,
    pub order: String,
    pub role: String,
    pub fee: String,
    pub cash: String,
    pub position: String,
    pub check: String,
    pub tone: String,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct PositionRow {
    pub ticker: String,
    pub ledger: String,
    pub venue: String,
    pub agree: String,
    pub cash: String,
    pub fees: String,
    pub origin: String,
    pub tone: String,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct TradeView {
    pub orders: Vec<OrderRow>,
    pub fills: Vec<FillRow>,
    pub positions: Vec<PositionRow>,
    pub ledger_cash: String,
    pub venue_balance: String,
    pub reconciliation: String,
    pub reconciliation_ok: bool,
    pub balance_step: String,
    pub fuse: String,
    pub reconcile_note: String,
    pub live_tickers: Vec<String>,
    pub last_preview: String,
    pub crypto_shard_balance: String,
    pub other_shards_balance: String,
}

pub struct Trading {
    exec: mpsc::Sender<ExecCmd>,
    pub orders: Orders,
    pub ledger: Ledger,
    pub controls: Controls,
    group: Option<String>,
    group_state: String,
    /// The group is triggered (by KILL or by the fuse) until a reset succeeds.
    group_triggered: bool,
    /// Order-group fuse: matched contracts per rolling 15 s.
    pub fuse_limit: i64,
    fee_overrides: BTreeMap<String, FeeModel>,
    started_ms: i64,
    reconciled: bool,
    reconcile_note: String,
    next_refresh_ms: i64,
    last_preview: String,
    /// Latest per-shard cash (orders draw only on their market's shard), and when that
    /// read was requested (an older read that answers late never replaces a newer one).
    pub shards: Option<Balance>,
    pub shards_ms: i64,
    /// Ledger − Kalshi as last computed from a balance read (a booking after the read
    /// leaves no current value until the next one; PICKUP's and SCAN's rail keeps this).
    pub last_difference: Option<Decimal>,
    /// The last deposit/withdrawal list error said (logged once per change).
    pub cash_moves_error: Option<String>,
    transfer_pending: bool,
    /// Request time of the last SUCCESSFUL fills re-read; the next one starts 2 min
    /// before it (a failed read never moves the window).
    fills_checked_ms: i64,
    log: crate::log::Log,
    /// `account.json` in the data dir: the balance step once a fill proved it.
    account_file: PathBuf,
    step_saved: bool,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct AccountFile {
    balance_step: String,
    proven_by: String,
}

impl Trading {
    pub fn new(exec: mpsc::Sender<ExecCmd>, controls: Controls, fuse_limit: i64, started_ms: i64, data_dir: PathBuf, log: crate::log::Log) -> Self {
        let account_file = data_dir.join("account.json");
        let mut ledger = Ledger::default();
        let saved = std::fs::read_to_string(&account_file)
            .ok()
            .and_then(|text| serde_json::from_str::<AccountFile>(&text).ok())
            .and_then(|file| Some((Decimal::from_str(&file.balance_step).ok()?, file.proven_by)))
            // Only Kalshi's two documented grids are believed; anything else is ignored.
            .filter(|(step, _)| *step == Decimal::new(1, 4) || *step == Decimal::new(1, 2));
        if let Some((step, proven_by)) = &saved {
            ledger.step = StepKnowledge { step: *step, proven: true, note: format!("{proven_by} (saved)") };
        }
        Self {
            exec,
            orders: Orders::default(),
            ledger,
            controls,
            group: None,
            group_state: "not created yet".into(),
            group_triggered: false,
            fuse_limit,
            fee_overrides: BTreeMap::new(),
            started_ms,
            reconciled: false,
            reconcile_note: "startup reconcile pending".into(),
            next_refresh_ms: 0,
            last_preview: String::new(),
            shards: None,
            shards_ms: 0,
            last_difference: None,
            cash_moves_error: None,
            transfer_pending: false,
            fills_checked_ms: started_ms,
            log,
            account_file,
            step_saved: saved.is_some(),
        }
    }

    /// Saves the balance step the first time a fill proves it.
    fn save_step(&mut self) {
        if self.step_saved || !self.ledger.step.proven {
            return;
        }
        let file = AccountFile { balance_step: self.ledger.step.step.to_string(), proven_by: self.ledger.step.note.clone() };
        if let Ok(body) = serde_json::to_string_pretty(&file) {
            let tmp = self.account_file.with_extension("json.tmp");
            if std::fs::write(&tmp, body + "\n").and_then(|()| std::fs::rename(&tmp, &self.account_file)).is_ok() {
                self.step_saved = true;
            }
        }
    }

    /// Queues a REST command; a full queue is a visible fault, never silent.
    fn send(&self, cmd: ExecCmd) -> bool {
        match self.exec.try_send(cmd) {
            Ok(()) => true,
            Err(error) => {
                self.log.push(format!("Exec queue full — command dropped: {:?}", error.into_inner()).chars().take(300).collect::<String>());
                false
            }
        }
    }

    /// The order group exists and is not triggered: Kalshi's fuse covers a new order.
    pub fn fuse_armed(&self) -> bool {
        self.group.is_some() && !self.group_triggered
    }

    pub fn fee_override(&mut self, event_ticker: String, model: FeeModel) {
        self.fee_overrides.insert(event_ticker, model);
    }

    /// Fills are re-read with 2 minutes of overlap (deduplicated by trade id) — but never
    /// from before this run started: older fills are already inside the baseline balance.
    fn fills_since(&self) -> i64 {
        if self.reconciled {
            (self.fills_checked_ms - 120_000).max(self.started_ms)
        } else {
            self.started_ms
        }
    }

    pub fn clear_fee_override(&mut self, event_ticker: &str) {
        self.fee_overrides.remove(event_ticker);
    }
}

impl Engine {
    /// Called on every engine clock tick.
    pub(super) fn trading_clock(&mut self, now: i64) {
        let trading = &mut self.trading;
        if now >= trading.next_refresh_ms {
            trading.next_refresh_ms = now + REFRESH_MS;
            let reason = (!trading.reconciled).then(|| "startup".to_owned());
            let fills_since_ms = trading.fills_since();
            trading.send(ExecCmd::Portfolio { reason, since_ms: trading.started_ms, fills_since_ms });
            if trading.group.is_none() && !trading.group_state.starts_with("creating") {
                trading.group_state = "creating…".into();
                trading.send(ExecCmd::GroupCreate { contracts_limit: trading.fuse_limit, exchange_index: 2 });
            }
        }
    }

    pub(super) fn on_trade_input(&mut self, input: TradeInput, now: i64) {
        match input {
            TradeInput::Controls(controls) => {
                // A newly typed ALLOCATED: Kalshi's records are read again at once (the
                // option waits for a read made after it).
                let stamps = |controls: &Controls| [controls.pickup.since_ms, controls.scan.since_ms];
                if stamps(&controls) != stamps(&self.trading.controls) {
                    self.mode_l.read_day_now(now);
                }
                self.trading.controls = controls;
            }
            TradeInput::Balance(balance, requested_ms) => {
                self.trading.ledger.set_venue_balance(balance.balance, requested_ms);
                if requested_ms >= self.trading.shards_ms {
                    self.trading.shards = Some(balance);
                    self.trading.shards_ms = requested_ms;
                }
            }
            TradeInput::Transfer { amount, reply } => {
                let _ = reply.send(self.transfer(&amount));
            }
            TradeInput::Manual { order, preview, reply } => {
                let result = self.place(order, "manual", preview, now).map(|(text, _)| text);
                if preview {
                    self.trading.last_preview = match &result {
                        Ok(text) | Err(text) => text.clone(),
                    };
                }
                let _ = reply.send(result);
            }
            TradeInput::Cancel { client_id, reply } => {
                let _ = reply.send(self.cancel(&client_id));
            }
            TradeInput::Amend { client_id, price, reply } => {
                let _ = reply.send(self.amend(&client_id, &price, now).map(|(text, _)| text));
            }
            TradeInput::Stop { kill } => self.stop_orders(kill),
            TradeInput::KillCleared => {
                if let Some(group) = self.trading.group.clone().filter(|_| self.trading.group_triggered) {
                    self.trading.send(ExecCmd::GroupReset { group_id: group, exchange_index: 2 });
                }
            }
            TradeInput::ResetFuse { reply } => {
                let result = match self.trading.group.clone() {
                    Some(group) if !self.trading.controls.kill => {
                        self.trading.send(ExecCmd::GroupReset { group_id: group, exchange_index: 2 });
                        Ok("Fuse reset sent.".into())
                    }
                    Some(_) => Err("Clear KILL first.".into()),
                    None => Err("No order group exists.".into()),
                };
                let _ = reply.send(result);
            }
            TradeInput::Reconcile(reason) => self.trading_catch_up(&reason, now),
        }
    }

    pub(super) fn fee_model(&self, ticker: &str) -> FeeModel {
        let event = ticker.rsplit_once('-').map(|(event, _)| event).unwrap_or(ticker);
        if let Some(model) = self.trading.fee_overrides.get(event) {
            return model.clone();
        }
        let series = ticker.split('-').next().unwrap_or_default();
        self.lanes
            .iter()
            .find(|lane| lane.series == series)
            .and_then(|lane| lane.series_meta.as_ref())
            .map(|meta| FeeModel { fee_type: meta.fee_type.clone(), multiplier: meta.fee_multiplier })
            .or_else(|| self.hourly_fees.get(series).cloned())
            .unwrap_or_default()
    }

    /// A market orders may go to: a live 15-minute window, or a ladder market the box
    /// watches — with at least CLOSE_GUARD_MS to close. SCAN's own orders (`scan`) go to
    /// the hourly markets SCAN watches, with SCAN's record and book of them; nobody
    /// else's do. Returns (identity, paused, book).
    pub(super) fn tradable(&self, ticker: &str, scan: bool, now: i64) -> Option<(&MarketMeta, bool, Option<&Book>)> {
        let window = self.lanes.iter().filter_map(|lane| lane.current.as_ref()).find(|window| window.meta.ticker == ticker);
        let found = match window {
            Some(window) => (&window.meta, window.paused, window.book.as_ref()),
            None => {
                let (meta, book) = if scan { self.scan_market(ticker)? } else { self.box_ladder(ticker)? };
                (meta, meta.status != "active", book)
            }
        };
        (now < found.0.close_ms - CLOSE_GUARD_MS).then_some(found)
    }

    /// Gate + size + send an order (or only describe it for a preview). Every order —
    /// manual, Mode L or box — goes through here. Returns (description, client id if sent).
    pub(super) fn place(&mut self, request: ManualOrder, origin: &'static str, preview: bool, now: i64) -> Result<(String, Option<String>), String> {
        if self.trading.controls.kill {
            return Err("KILL is active: every order is blocked.".into());
        }
        if !self.trading.reconciled {
            return Err("Startup reconcile hasn't finished — orders open once Kalshi's orders, positions and balance are read.".into());
        }
        if self.exchange.trading_active == Some(false) {
            return Err(format!("Exchange: {}", self.exchange.label()));
        }
        let option_order = origin.starts_with("pickup") || origin.starts_with("scan");
        let (meta, paused, book) =
            self.tradable(&request.ticker, origin.starts_with("scan"), now).ok_or_else(|| format!("{} is not a live market (closed, rolled over or unknown).", request.ticker))?;
        if paused {
            return Err(format!("{}: trading is paused.", request.ticker));
        }
        let side_price = parse_px(&request.price).filter(|price| (1..PIPS).contains(price)).ok_or("Price must be between 0 and 1 dollars, at most 4 decimals.")?;
        let count = parse_qty(&request.count).filter(|count| *count > 0).ok_or("Contracts must be positive, in steps of 0.01.")?;
        let (book_side, yes_price) = to_yes_leg(request.action, request.outcome, side_price);
        let on_grid = meta.price_ranges.is_empty()
            || meta.price_ranges.iter().any(|range| yes_price >= range.start && yes_price <= range.end && (yes_price - range.start) % range.step == 0);
        if !on_grid {
            return Err(format!("{} is not on this market's price grid.", request.price));
        }
        // A post-only order that would cross the live book is refused by Kalshi (seen live
        // as `invalid_order`); say so instead of sending it.
        if !request.taker {
            if let Some(book) = book {
                let crosses = match book_side {
                    "bid" => book.best_ask().is_some_and(|(ask, _)| yes_price >= ask),
                    _ => book.best_bid().is_some_and(|(bid, _)| yes_price <= bid),
                };
                if crosses {
                    return Err(format!(
                        "Maker (post-only) at {} would cross the book (YES bid {} / ask {}) — Kalshi refuses it. Use a price that rests, or TAKER.",
                        request.price,
                        book.best_bid().map(|(price, _)| fmt_px(price)).unwrap_or_else(|| "none".into()),
                        book.best_ask().map(|(price, _)| fmt_px(price)).unwrap_or_else(|| "none".into())
                    ));
                }
            }
        }
        let exchange_index = meta.exchange_index.unwrap_or(2);
        let ticker = meta.ticker.clone();
        // What caps this order: FUNDS, or the option's own PER ORDER / PER EVENT.
        let (cap_name, funds) = self.order_cap(origin);
        // An option's cap counts every contract it buys: its book is its own, so what
        // nets against a position of the main book (or of the other option) is no credit.
        let (debit, max_text, fee_text) = self.opening_debit(&ticker, book_side == "bid", count, yes_price, request.taker, funds, !option_order);
        let describe = format!(
            "{} {} {} @ {} · {} · {} · worst debit {} ({cap_name} {}){}",
            if request.action == Action::Buy { "BUY" } else { "SELL" },
            if request.outcome == Outcome::Yes { "YES" } else { "NO" },
            fmt_qty(count),
            fmt_px(side_price),
            if request.taker { "taker (IOC)" } else { "maker (post-only)" },
            fee_text,
            usd(debit),
            usd(funds),
            max_text
        );
        // A hedge leg (the box's or SCAN's) isn't capped again: the pair was sized within
        // its cap, and refusing the hedge would leave the first leg unhedged.
        if debit > funds && !origin.ends_with(" hedge") {
            return Err(format!("Over {cap_name}: {describe}"));
        }
        // Kalshi checks the cost at the limit price against the cash on the market's
        // shard; say so before sending.
        let cost = self.opening_cost(&ticker, book_side == "bid", count, yes_price, request.taker);
        if let (Some(balance), Some((_, read_ms))) = (&self.trading.shards, self.trading.ledger.venue_balance) {
            let available = balance.for_shard(exchange_index);
            if cost > available {
                return Err(format!(
                    "Shard {exchange_index} (crypto) holds {} (read {} s ago); this order needs {} at the limit price — Kalshi would reject it (insufficient_balance).{} {describe}",
                    usd(available),
                    (now - read_ms) / 1000,
                    usd(cost),
                    if balance.balance > available { " Move cash to the crypto shard with TRANSFER on this tab." } else { "" }
                ));
            }
        }
        if preview {
            return Ok((describe, None));
        }
        let prefix = if origin.starts_with("mode L") {
            MODE_L_PREFIX
        } else if origin.starts_with("box") {
            BOX_PREFIX
        } else if origin.starts_with("pickup") {
            PICKUP_PREFIX
        } else if origin.starts_with("scan") {
            SCAN_PREFIX
        } else {
            CLIENT_PREFIX
        };
        let client_id = new_client_id(prefix);
        let request_body = CreateOrder {
            ticker: ticker.clone(),
            client_order_id: client_id.clone(),
            book_side,
            count,
            yes_price,
            immediate_or_cancel: request.taker,
            post_only: !request.taker,
            reduce_only: false,
            exchange_index,
            order_group_id: self.trading.group.clone(),
            expiration_s: request.expires_ms.filter(|_| !request.taker).map(|ms| ms / 1000),
        };
        self.trading.orders.insert(OrderRec {
            client_id: client_id.clone(),
            order_id: None,
            ticker,
            intent: Some((request.action, request.outcome)),
            bid: book_side == "bid",
            yes_price,
            count,
            filled: 0,
            fill_sum: 0,
            remaining: count,
            ioc: request.taker,
            post_only: !request.taker,
            state: State::Sending,
            note: String::new(),
            origin,
            created_ms: now,
            updated_ms: now,
            exchange_index,
            fees: Decimal::ZERO,
            fill_fees: Decimal::ZERO,
            spent: Decimal::ZERO,
            cost: Decimal::ZERO,
            exists_at_venue: false,
            filled_at_amend: None,
            cancel_requested: false,
            resent: false,
            request: Some(request_body.clone()),
        });
        if !self.trading.send(ExecCmd::Create(request_body)) {
            if let Some(order) = self.trading.orders.by_client(&client_id) {
                order.state = State::Rejected;
                order.note = "exec queue full — not sent".into();
            }
            return Err("Exec queue full — not sent.".into());
        }
        let who = match origin {
            "manual" => "Manual",
            origin if origin.starts_with("box") => "Box",
            origin if origin.starts_with("pickup") => "Pickup",
            origin if origin.starts_with("scan") => "Scan",
            _ => "Mode L",
        };
        self.log.push(format!("{who} order sent: {describe}."));
        Ok((format!("Sent: {describe}"), Some(client_id)))
    }

    /// How much of an order on `ticker` (YES bid if `bid`) can close existing exposure:
    /// the position both the ledger and Kalshi agree on, minus what other open bot orders
    /// in the same direction would already close. Unknown Kalshi position → 0. Without
    /// this, two closing orders could both count as closing.
    fn netting_capacity(&self, ticker: &str, bid: bool, exclude_client: Option<&str>) -> i64 {
        let Some(position) = self.trading.ledger.positions.get(ticker) else { return 0 };
        let committed: i64 = self
            .trading
            .orders
            .list
            .iter()
            .filter(|order| order.state.is_open() && order.ticker == ticker && order.bid == bid)
            .filter(|order| exclude_client != Some(order.client_id.as_str()))
            .map(|order| (order.count - order.filled).max(0))
            .sum();
        closing_capacity(position.contracts, position.venue, bid, committed)
    }

    /// Worst-case debit of the part of an order that opens exposure (contracts that net
    /// against an opposite position are credits). Returns (debit, max-at-price text, fee text).
    #[allow(clippy::too_many_arguments)]
    fn opening_debit(&self, ticker: &str, bid: bool, count: i64, yes_price: i64, taker: bool, cap: Decimal, nets: bool) -> (Decimal, String, String) {
        let netted = if nets { count.min(self.netting_capacity(ticker, bid, None)) } else { 0 };
        let opening = count - netted;
        let price = px_decimal(if bid { yes_price } else { PIPS - yes_price });
        let model = self.fee_model(ticker);
        let step = self.trading.ledger.step.step;
        let fee = crate::venue::fees::ceil_6dp(model.model_fee(taker, qty_decimal(count), price));
        let debit = if opening > 0 { worst_debit(&model, taker, qty_decimal(opening), price, step) } else { Decimal::ZERO };
        let max = max_count(cap, price, &model, taker, step);
        let netted_text = if netted > 0 { format!(" · {} nets against your position", fmt_qty(netted)) } else { String::new() };
        (debit, format!(" · max {} at this price{netted_text}", max.normalize()), format!("fee {}", usd(fee)))
    }

    /// The dollar cap on one order from `origin` and its name: FUNDS for manual, Mode L
    /// and box orders; the option's own number for PICKUP and SCAN.
    fn order_cap(&self, origin: &str) -> (&'static str, Decimal) {
        let controls = &self.trading.controls;
        if origin.starts_with("pickup") {
            ("PICKUP PER ORDER", controls.pickup.per_order)
        } else if origin.starts_with("scan") {
            ("SCAN PER EVENT", controls.scan.per_order)
        } else {
            ("FUNDS", controls.funds)
        }
    }

    /// Cost at the limit price plus fee for the opening part (what Kalshi checks).
    fn opening_cost(&self, ticker: &str, bid: bool, count: i64, yes_price: i64, taker: bool) -> Decimal {
        let netted = count.min(self.netting_capacity(ticker, bid, None));
        let opening = qty_decimal(count - netted);
        let price = px_decimal(if bid { yes_price } else { PIPS - yes_price });
        opening * price + crate::venue::fees::ceil_6dp(self.fee_model(ticker).model_fee(taker, opening, price))
    }

    /// Operator-pressed transfer from shard 0 to the crypto shard (2).
    fn transfer(&mut self, amount: &str) -> Result<String, String> {
        if self.trading.controls.kill {
            return Err("KILL is active.".into());
        }
        if self.trading.transfer_pending {
            return Err("A transfer is already in flight.".into());
        }
        let amount = Decimal::from_str(amount.trim())
            .ok()
            .filter(|amount| *amount > Decimal::ZERO && amount.scale() <= 2)
            .ok_or("Amount must be positive dollars with at most 2 decimals.")?;
        let available = self.trading.shards.as_ref().map(|balance| balance.for_shard(0)).ok_or("Balance not read yet.")?;
        if amount > available {
            return Err(format!("Shard 0 holds {}; can't move {}.", usd(available), usd(amount)));
        }
        self.trading.transfer_pending = true;
        self.trading.send(ExecCmd::Transfer { amount, from_shard: 0, to_shard: 2 });
        self.log.push(format!("Transfer of {} from shard 0 to the crypto shard requested.", usd(amount)));
        Ok(format!("Transfer of {} requested.", usd(amount)))
    }

    pub(super) fn cancel(&mut self, client_id: &str) -> Result<String, String> {
        let order = self.trading.orders.by_client(client_id).ok_or("Unknown order.")?;
        if !order.state.is_open() {
            return Err(format!("Order is {}.", order.state.label()));
        }
        order.cancel_requested = true;
        match order.order_id.clone() {
            Some(order_id) => {
                let cmd = ExecCmd::Cancel { client_id: client_id.to_owned(), order_id, exchange_index: order.exchange_index };
                self.trading.send(cmd);
                Ok("Cancel sent.".into())
            }
            None => Ok("Cancel queued until Kalshi confirms the order.".into()),
        }
    }

    /// Returns (description, the client id the order will carry once amended).
    pub(super) fn amend(&mut self, client_id: &str, price: &str, now: i64) -> Result<(String, String), String> {
        if self.trading.controls.kill {
            return Err("KILL is active.".into());
        }
        let side_price = parse_px(price).filter(|price| (1..PIPS).contains(price)).ok_or("Price must be between 0 and 1.")?;
        let (ticker, intent, order_id, filled, remaining, shard, spent, post_only) = {
            let order = self.trading.orders.by_client(client_id).ok_or("Unknown order.")?;
            if order.state != State::Resting {
                return Err(format!("Only resting orders can be amended (this one is {}).", order.state.label()));
            }
            let intent = order.intent.ok_or("Amend works on orders placed from this window.")?;
            // Remaining from the order's own count and fills, never a stale update.
            let remaining = (order.count - order.filled).max(0);
            (order.ticker.clone(), intent, order.order_id.clone().ok_or("No exchange id yet.")?, order.filled, remaining, order.exchange_index, order.spent, order.post_only)
        };
        if remaining == 0 {
            return Err("Nothing left to amend.".into());
        }
        let (_, _, book) = self.tradable(&ticker, client_id.starts_with(SCAN_PREFIX), now).ok_or("Market is no longer live.")?;
        let (book_side, yes_price) = to_yes_leg(intent.0, intent.1, side_price);
        let bid = book_side == "bid";
        // A post-only order stays a maker: an amend that would cross the live book is
        // refused here, so the rest can be priced at the maker fee (pricing it as
        // a taker refused every amend of a FUNDS-sized maker order).
        if post_only {
            let crosses = book.is_some_and(|book| {
                if bid { book.best_ask().is_some_and(|(ask, _)| yes_price >= ask) } else { book.best_bid().is_some_and(|(bid, _)| yes_price <= bid) }
            });
            if crosses {
                return Err(format!("{} would cross the book — a post-only order can't move there.", fmt_px(side_price)));
            }
        }
        // FUNDS covers the whole order: what its fills already paid plus the rest at the
        // new price (taker pricing unless post-only).
        let netted = remaining.min(self.netting_capacity(&ticker, bid, Some(client_id)));
        let price = px_decimal(if bid { yes_price } else { PIPS - yes_price });
        let model = self.fee_model(&ticker);
        let rest = if remaining > netted {
            worst_debit(&model, !post_only, qty_decimal(remaining - netted), price, self.trading.ledger.step.step)
        } else {
            Decimal::ZERO
        };
        if spent + rest > self.trading.controls.funds {
            return Err(format!(
                "Over FUNDS: this order has paid {} and the rest could cost {} at the new price (FUNDS {}).",
                usd(spent),
                usd(rest),
                usd(self.trading.controls.funds)
            ));
        }
        let new_client_id = new_client_id(prefix_of(client_id));
        let body = amend_body(&ticker, book_side, yes_price, filled + remaining, client_id, &new_client_id, shard);
        if let Some(order) = self.trading.orders.by_client(client_id) {
            order.filled_at_amend = Some(filled);
        }
        self.trading.send(ExecCmd::Amend {
            client_id: client_id.to_owned(),
            new_client_id: new_client_id.clone(),
            new_price: yes_price,
            order_id,
            body,
        });
        Ok((format!("Amend to {} sent.", fmt_px(side_price)), new_client_id))
    }

    fn stop_orders(&mut self, kill: bool) {
        let mut batch = Vec::new();
        for order in self.trading.orders.list.iter_mut().filter(|order| order.state.is_open() && order.origin != "external") {
            order.cancel_requested = true;
            if let Some(order_id) = &order.order_id {
                batch.push((order.client_id.clone(), order_id.clone(), order.exchange_index));
            }
        }
        let count = batch.len();
        if kill {
            // KILL cancels everything on the account, on every shard, bot or not.
            self.trading.send(ExecCmd::CancelEverything);
            if let Some(group) = self.trading.group.clone() {
                self.trading.send(ExecCmd::GroupTrigger { group_id: group, exchange_index: 2 });
            }
        } else if !batch.is_empty() {
            self.trading.send(ExecCmd::CancelAll { orders: batch });
        }
        self.log.push(if kill {
            format!(
                "KILL: canceling every resting order on the account ({count} known bot order(s)){}.",
                if self.trading.group.is_some() { " and triggering the order group" } else { "" }
            )
        } else {
            format!("SAFE STOP: canceling {count} open bot order(s).")
        });
    }

    /// Asks for Kalshi's records for the books: from 20 minutes before UTC midnight (the
    /// main book's window, as before), or from when a funded option's ALLOCATED was last
    /// set if that is earlier (its loss count starts there) — two weeks back at most.
    pub(super) fn trading_day_pnl(&mut self, day_start_ms: i64, now: i64) {
        let controls = &self.trading.controls;
        let options = [&controls.pickup, &controls.scan];
        let holds_money = |option: &OptionControls| option.allocated > Decimal::ZERO && option.since_ms > 0;
        // (From a little before ALLOCATED was set: a position open at that moment counts
        // in "since" once it settles, on every later day too.)
        let since = options.iter().filter(|option| holds_money(option)).map(|option| option.since_ms - SINCE_LEAD_MS).min();
        let from_ms = since.map_or(day_start_ms - MAIN_LEAD_MS, |since| since.min(day_start_ms - MAIN_LEAD_MS)).max(now - BOOK_READ_MAX_MS);
        // An option's fill can lie in the read only while its ALLOCATED is above $0, or
        // was changed (to $0: its last fills came before that) inside the main book's
        // window. Otherwise the read is the original's: Kalshi's order list is not asked.
        let attribute = options.iter().any(|option| holds_money(option) || option.since_ms >= day_start_ms - MAIN_LEAD_MS).then(|| self.book_series());
        self.trading.send(ExecCmd::DayPnl { day_start_ms, from_ms, attribute });
    }

    /// The series a book counts fills on: the 15-minute series, the box's ladders, and
    /// SCAN's ladders and range ladders.
    pub(super) fn book_series(&self) -> Vec<String> {
        let mut series: Vec<String> =
            self.lanes.iter().map(|lane| lane.series.clone()).chain(self.boxes.cfg.ladders.iter().cloned()).chain(self.scan.cfg.ladders.iter().cloned()).chain(self.scan.cfg.ranges.keys().cloned()).collect();
        series.sort();
        series.dedup();
        series
    }

    /// A record that just learned its exchange id takes the fills of that id the ledger
    /// booked before it could tell whose they were (a create call that hung while the
    /// websocket was down: the catch-up read lists the fill with the order id only).
    /// Without this its reply's filled count would stay "not booked yet" for good.
    fn credit_stray_fills(&mut self, client_id: &str) {
        let Some(order) = self.trading.orders.by_client(client_id) else { return };
        let (Some(order_id), true) = (order.order_id.clone(), order.intent.is_some()) else { return };
        let described = order.describe();
        for booked in self.trading.ledger.fills.iter_mut().filter(|booked| booked.order.is_none() && booked.fill.order_id == order_id) {
            booked.order = Some(described.clone());
            order.fill_sum += booked.fill.count;
            order.filled = order.filled.max(order.fill_sum);
            order.fill_fees += booked.fill.fee_cost;
            order.fees = order.fees.max(order.fill_fees);
            order.spent += (-booked.cash).max(Decimal::ZERO);
            order.cost += qty_decimal(booked.fill.count) * px_decimal(booked.fill.side_price()) + booked.fill.fee_cost;
        }
    }

    /// Re-read everything from REST after a gap (reconnect, ON): resting orders,
    /// positions, balance, settlements and every fill since shortly before the gap.
    pub(super) fn trading_catch_up(&mut self, reason: &str, now: i64) {
        let reason = if self.trading.reconciled { reason.to_owned() } else { "startup".to_owned() };
        let fills_since_ms = self.trading.fills_since();
        self.trading.send(ExecCmd::Portfolio { reason: Some(reason), since_ms: self.trading.started_ms, fills_since_ms });
        let _ = now;
    }

    pub(super) fn on_exec(&mut self, result: ExecResult, now: i64) {
        let next = match result {
            ExecResult::Created { client_id, reply } => {
                let next = self.trading.orders.on_created(&client_id, &reply, now);
                self.credit_stray_fills(&client_id);
                if let Some(order) = self.trading.orders.by_client(&client_id) {
                    let text = format!("{} → {} {}", order.describe(), order.state.label(), order.note);
                    self.log.push(format!("Order {text}"));
                }
                next
            }
            ExecResult::Refused { client_id, reason } => {
                if let Some(order) = self.trading.orders.by_client(&client_id) {
                    order.state = State::Rejected;
                    order.note = format!("not sent: {reason}");
                }
                self.log.push(format!("Order not sent: {reason}."));
                Next::Nothing
            }
            ExecResult::Canceled { client_id, reply } => self.trading.orders.on_canceled(&client_id, &reply, now),
            ExecResult::Amended { client_id, new_client_id, new_price, reply } => {
                self.trading.orders.on_amended(&client_id, &new_client_id, Some(new_price), &reply, now);
                self.log.push(format!("Amend {}: {}", client_id, reply.reason()));
                Next::Nothing
            }
            ExecResult::CanceledAll { replies } => {
                for (client_id, reply) in replies {
                    let next = self.trading.orders.on_canceled(&client_id, &reply, now);
                    self.follow(next, now);
                }
                Next::Nothing
            }
            ExecResult::CanceledEverything(reply) => {
                let ok = matches!(reply, Reply::Ok(_));
                self.log.push(format!(
                    "Cancel-all: {}",
                    if ok {
                        "Kalshi canceled every resting order".to_owned()
                    } else {
                        format!("FAILED ({}) — canceling every known open order one by one", reply.reason())
                    }
                ));
                if !ok {
                    // Fallback: batch-cancel every order the bot knows is open, external too.
                    let batch: Vec<(String, String, i64)> = self
                        .trading
                        .orders
                        .list
                        .iter()
                        .filter(|order| order.state.is_open())
                        .filter_map(|order| Some((order.client_id.clone(), order.order_id.clone()?, order.exchange_index)))
                        .collect();
                    if !batch.is_empty() {
                        self.trading.send(ExecCmd::CancelAll { orders: batch });
                    }
                }
                // Re-read the orders so every row shows its real state.
                self.trading.next_refresh_ms = now + 1_000;
                Next::Nothing
            }
            ExecResult::Found { client_id, order, error, attempt } => {
                let resend_allowed = self.resend_allowed(&client_id, now);
                let next = self.trading.orders.on_found(&client_id, order, error, attempt, resend_allowed, now);
                self.credit_stray_fills(&client_id);
                next
            }
            ExecResult::Portfolio { reason, snapshot } => {
                self.on_portfolio(snapshot, reason.as_deref(), now);
                Next::Nothing
            }
            ExecResult::Group { what, reply } => {
                self.on_group(what, reply);
                Next::Nothing
            }
            ExecResult::DayPnl(day_start_ms, result) => {
                self.mode_l_day_result(day_start_ms, result, now);
                Next::Nothing
            }
            ExecResult::Transferred { amount, from_shard, to_shard, reply } => {
                self.trading.transfer_pending = false;
                self.log.push(format!(
                    "Transfer {} shard {from_shard} → {to_shard}: {}",
                    usd(amount),
                    match &reply {
                        Reply::Ok(_) => "accepted (Kalshi processes it asynchronously)".into(),
                        other => other.reason(),
                    }
                ));
                self.trading.next_refresh_ms = now + 2_000;
                Next::Nothing
            }
        };
        self.follow(next, now);
        self.box_after_exec(now);
    }

    fn resend_allowed(&mut self, client_id: &str, now: i64) -> bool {
        let kill = self.trading.controls.kill;
        let Some(order) = self.trading.orders.by_client(client_id) else { return false };
        let (ticker, created) = (order.ticker.clone(), order.created_ms);
        let live = self.tradable(&ticker, client_id.starts_with(SCAN_PREFIX), now).is_some();
        // 15 s: longer than the 10 s HTTP timeout, so a timed-out create can still be re-sent.
        !kill && live && now - created < 15_000
    }

    fn follow(&mut self, next: Next, now: i64) {
        match next {
            Next::Nothing => {}
            Next::Lookup { client_id, ticker, attempt } => {
                self.trading.send(ExecCmd::Lookup { client_id, ticker, attempt });
            }
            Next::Cancel { client_id, order_id, exchange_index } => {
                self.trading.send(ExecCmd::Cancel { client_id, order_id, exchange_index });
            }
            Next::Resend(request) => {
                if self.resend_allowed(&request.client_order_id, now) {
                    self.log.push(format!("Order {} not found at Kalshi — re-sent with the same client id.", request.client_order_id));
                    self.trading.send(ExecCmd::Create(*request));
                } else if let Some(order) = self.trading.orders.by_client(&request.client_order_id) {
                    // Not re-sent: keep looking for it instead of declaring it never placed.
                    order.state = State::Unknown;
                    order.note = "not listed at Kalshi; re-send no longer allowed (KILL, close or 15 s) — still checking".into();
                    let next = Next::Lookup { client_id: order.client_id.clone(), ticker: order.ticker.clone(), attempt: 1 };
                    self.follow(next, now);
                }
            }
        }
    }

    fn on_portfolio(&mut self, snapshot: Result<Portfolio, String>, reason: Option<&str>, now: i64) {
        let portfolio = match snapshot {
            Ok(portfolio) => portfolio,
            Err(error) => {
                self.trading.reconcile_note = format!("{} failed: {error}", reason.unwrap_or("refresh"));
                return;
            }
        };
        let first = reason.is_some() && !self.trading.reconciled;
        let balance = &portfolio.balance;
        let requested = portfolio.balance_requested_ms;
        self.trading.ledger.set_venue_balance(balance.balance, requested);
        if requested >= self.trading.shards_ms {
            self.trading.shards = Some(balance.clone());
            self.trading.shards_ms = requested;
        }
        self.trading.fills_checked_ms = requested;
        if first {
            // Startup: seed positions from Kalshi first; fills from before the balance read
            // are already inside both the balance and those positions, so they are only
            // marked seen. Later fills are booked on top.
            self.trading.ledger.apply_venue_positions(&portfolio.positions, true);
            for fill in portfolio.fills {
                if fill.ts_ms < requested {
                    self.trading.ledger.mark_fill_seen(&fill);
                } else if fill.ts_ms < portfolio.positions_requested_ms {
                    // After the balance read but before the positions read: the cash is new,
                    // the position change is already in the seeded position.
                    self.trading.ledger.position_included.insert(fill.key());
                    self.on_fill(fill, now);
                } else {
                    self.on_fill(fill, now);
                }
            }
            self.trading.ledger.set_baseline(balance.balance, requested);
        } else {
            // Fills the websocket missed (gap, reconnect), oldest first; the ledger dedupes
            // on trade id, which REST and the websocket share.
            for fill in portfolio.fills {
                self.on_fill(fill, now);
            }
        }
        for order in &portfolio.resting {
            self.trading.orders.on_venue_order(order, now);
        }
        {
            // An earlier run's Mode L order lost its window state with that run; cancel it
            // rather than leave an unmanaged order resting. Every reconcile
            // sweeps (and re-sends), so an order REST listed late, or a failed cancel, is
            // caught by the next one.
            let orphans: Vec<String> = self
                .trading
                .orders
                .list
                .iter()
                .filter(|order| order.origin == "earlier run" && order.client_id.starts_with(MODE_L_PREFIX) && order.state.is_open())
                .map(|order| order.client_id.clone())
                .collect();
            for client_id in orphans {
                if self.cancel(&client_id).is_ok() {
                    self.log.push(format!("Canceled Mode L order {client_id} left resting by an earlier run."));
                }
            }
        }
        // Bot orders we think are resting but Kalshi no longer lists: find their final state.
        let resting_ids: std::collections::BTreeSet<&str> = portfolio.resting.iter().map(|order| order.order_id.as_str()).collect();
        let stale: Vec<Next> = self
            .trading
            .orders
            .list
            .iter()
            .filter(|order| order.state == State::Resting && order.created_ms < portfolio.balance_requested_ms)
            .filter(|order| order.order_id.as_deref().is_some_and(|id| !resting_ids.contains(id)))
            .map(|order| Next::Lookup { client_id: order.client_id.clone(), ticker: order.ticker.clone(), attempt: 0 })
            .collect();
        for next in stale {
            self.follow(next, now);
        }
        if !first {
            self.trading.ledger.apply_venue_positions(&portfolio.positions, false);
        }
        for settlement in portfolio.settlements {
            let text = format!("{} settled {} · paid {}", settlement.ticker, settlement.result, usd(settlement.revenue));
            if first {
                self.trading.ledger.mark_settlement_seen(&settlement);
            } else if self.trading.ledger.book_settlement(settlement, now) {
                self.log.push(format!("Settlement: {text}."));
            }
        }
        // Money the operator added or took out after the baseline (else the reconciliation
        // reads the deposit as a ledger error until the next restart).
        if portfolio.cash_moves_error != self.trading.cash_moves_error {
            if let Some(error) = &portfolio.cash_moves_error {
                self.log.push(format!("Deposit/withdrawal list unreadable ({error}) — the reconciliation won't account for money moved in or out until it reads again."));
            }
            self.trading.cash_moves_error = portfolio.cash_moves_error.clone();
        }
        for cash_move in &portfolio.cash_moves {
            if self.trading.ledger.book_cash_move(cash_move, now) {
                self.log.push(format!(
                    "{} {} booked in the ledger (Kalshi record {}{}).",
                    if cash_move.kind == "deposit" { "Deposit" } else { "Withdrawal" },
                    usd(cash_move.amount.abs()),
                    short(&cash_move.id),
                    if cash_move.fee > Decimal::ZERO { format!(", Kalshi fee {}", usd(cash_move.fee)) } else { String::new() }
                ));
            }
        }
        if let Some(difference) = self.trading.ledger.reconciliation() {
            self.trading.last_difference = Some(difference);
        }
        if let Some(reason) = reason {
            self.trading.reconciled = true;
            let held: Vec<String> = portfolio
                .positions
                .iter()
                .filter(|position| position.position != 0)
                .map(|position| format!("{} {}", signed_contracts(position.position), position.ticker))
                .collect();
            self.trading.reconcile_note = format!(
                "{reason} reconcile at {} UTC: {} resting order(s), positions: {}",
                hms(now),
                portfolio.resting.len(),
                if held.is_empty() { "none".into() } else { held.join(", ") }
            );
            self.log.push(format!("Reconciled ({reason}): {} resting order(s); positions {}.", portfolio.resting.len(), if held.is_empty() { "none".into() } else { held.join(", ") }));
        }
    }

    fn on_group(&mut self, what: &'static str, reply: Reply) {
        match (what, &reply) {
            ("create", Reply::Ok(body)) => {
                let id = serde_json::from_str::<serde_json::Value>(body).ok().and_then(|value| value["order_group_id"].as_str().map(str::to_owned));
                self.trading.group_state = match &id {
                    Some(id) => format!("ARMED — {} contracts / 15 s (group {})", self.trading.fuse_limit, short(id)),
                    None => "create reply unreadable".into(),
                };
                // A new group has not been triggered (the one it replaces may have been).
                if id.is_some() {
                    self.trading.group_triggered = false;
                }
                self.trading.group = id;
            }
            ("create", reply) => self.trading.group_state = format!("create failed ({}) — retrying in 30 s", reply.reason()),
            ("trigger", Reply::Ok(_)) => {
                self.trading.group_triggered = true;
                self.trading.group_state = "TRIGGERED by KILL — orders in the group canceled, new ones blocked".into();
            }
            ("reset", Reply::Ok(_)) => {
                self.trading.group_triggered = false;
                self.trading.group_state = format!("ARMED — {} contracts / 15 s (reset)", self.trading.fuse_limit);
                self.log.push("Order group reset.");
            }
            (what, reply) => self.log.push(format!("Order group {what} failed: {}", reply.reason())),
        }
    }

    pub(super) fn on_order_group(&mut self, event: &str, group: &str) {
        if self.trading.group.as_deref() != Some(group) {
            return;
        }
        match event {
            "triggered" => {
                self.trading.group_triggered = true;
                if !self.trading.group_state.contains("KILL") {
                    self.trading.group_state = "FUSE TRIPPED — Kalshi canceled the group's orders and blocks new ones until reset".into();
                }
                self.log.push("Order group triggered (FUSE).");
            }
            "reset" => {
                self.trading.group_triggered = false;
                self.trading.group_state = format!("ARMED — {} contracts / 15 s", self.trading.fuse_limit);
            }
            "deleted" => {
                self.trading.group = None;
                self.trading.group_state = "deleted at Kalshi — will recreate".into();
            }
            _ => {}
        }
    }

    pub(super) fn on_fill(&mut self, fill: VenueFill, now: i64) {
        if self.trading.ledger.has_fill(&fill) {
            return;
        }
        let order = self.trading.orders.on_fill(&fill, now);
        let journal = serde_json::json!({
            "trade_id": fill.trade_id, "order_id": fill.order_id, "client_order_id": fill.client_order_id,
            "ticker": fill.ticker, "fill": fill.describe(), "yes_price": fmt_px(fill.yes_price),
            "is_taker": fill.is_taker, "fee_cost": fill.fee_cost.to_string(), "post_position": fill.post_position,
        });
        let model = self.fee_model(&fill.ticker);
        let order_id = fill.order_id.clone();
        // As a purchase held to settlement: contracts × the bought side's price, plus the fee.
        let bought = qty_decimal(fill.count) * px_decimal(fill.side_price()) + fill.fee_cost;
        let Some(booked) = self.trading.ledger.book_fill(fill, order, &model, now) else { return };
        let paid = (-booked.cash).max(Decimal::ZERO);
        let text = format!(
            "Fill {}: {}{} · fee {} ({}) · cash {} · position {}{}",
            booked.fill.ticker,
            booked.text,
            booked.order.as_ref().map(|order| format!(" (order {order})")).unwrap_or_else(|| " (not a bot order)".into()),
            usd(booked.fill.fee_cost),
            booked.fee_check,
            usd(booked.cash),
            signed_contracts(booked.position_after),
            booked.position_mismatch.map(|ours| format!(" — ledger had {}, Kalshi says otherwise", signed_contracts(ours))).unwrap_or_default()
        );
        self.journal.note("fill", journal);
        self.log.push(text);
        if let Some(order) = self.trading.orders.by_order_id(&order_id) {
            order.spent += paid;
            order.cost += bought;
        }
        self.trading.save_step();
        // Re-read Kalshi's balance and positions shortly after every fill.
        self.trading.next_refresh_ms = self.trading.next_refresh_ms.min(now + 1_500);
    }

    pub(super) fn on_user_order(&mut self, order: VenueOrder, now: i64) {
        self.trading.orders.on_venue_order(&order, now);
        self.credit_stray_fills(&order.client_order_id);
    }

    pub(super) fn on_venue_position(&mut self, position: VenuePosition) {
        self.trading.ledger.positions.entry(position.ticker).or_default().venue = Some(position.position);
    }

    pub(super) fn trade_view(&self, now: i64) -> TradeView {
        let ledger = &self.trading.ledger;
        let reconciliation = ledger.reconciliation();
        let orders = self
            .trading
            .orders
            .list
            .iter()
            .rev()
            .take(60)
            .map(|order| OrderRow {
                time: hms(order.created_ms),
                ticker: order.ticker.clone(),
                order: order.describe(),
                kind: if order.ioc { "taker IOC".into() } else if order.post_only { "maker post-only".into() } else { "resting".into() },
                filled: fmt_qty(order.filled),
                remaining: fmt_qty(order.remaining),
                state: order.state.label().into(),
                fees: usd(order.fees),
                origin: order.origin.into(),
                note: order.note.clone(),
                client_id: order.client_id.clone(),
                can_cancel: order.state.is_open() && order.origin != "external",
                can_amend: order.state == State::Resting && order.intent.is_some(),
                tone: match order.state {
                    State::Resting | State::Sending | State::Unknown => "live".into(),
                    State::Rejected => "dark".into(),
                    _ => "none".into(),
                },
            })
            .collect();
        let fills = ledger
            .fills
            .iter()
            .rev()
            .take(60)
            .map(|booked| FillRow {
                time: hms(booked.fill.ts_ms),
                ticker: booked.fill.ticker.clone(),
                fill: booked.text.clone(),
                order: booked.order.clone().unwrap_or_else(|| "not a bot order".into()),
                role: if booked.fill.is_taker { "taker".into() } else { "maker".into() },
                fee: format!("{} · {}", usd(booked.fill.fee_cost), booked.fee_check),
                cash: usd(booked.cash),
                position: signed_contracts(booked.position_after),
                check: match booked.position_mismatch {
                    Some(ours) => format!("ledger had {} before", signed_contracts(ours)),
                    None => "position agrees".into(),
                },
                tone: if booked.position_mismatch.is_some() { "dark".into() } else { "live".into() },
            })
            .collect();
        let positions = ledger
            .positions
            .iter()
            .filter(|(_, position)| position.contracts != 0 || position.venue.is_some_and(|venue| venue != 0) || position.cash != Decimal::ZERO)
            .map(|(ticker, position)| {
                let agree = position.venue.map(|venue| venue == position.contracts);
                PositionRow {
                    ticker: ticker.clone(),
                    ledger: signed_contracts(position.contracts),
                    venue: position.venue.map(signed_contracts).unwrap_or_else(|| "not read yet".into()),
                    agree: match agree {
                        Some(true) => "yes".into(),
                        Some(false) => "NO — check".into(),
                        None => String::new(),
                    },
                    cash: usd(position.cash),
                    fees: usd(position.fees),
                    origin: if position.pre_existing { "held before this run".into() } else { "this run".into() },
                    tone: if agree == Some(false) { "dark".into() } else { "live".into() },
                }
            })
            .collect();
        TradeView {
            orders,
            fills,
            positions,
            ledger_cash: ledger.ledger_cash().map(usd).unwrap_or_else(|| "baseline not read yet".into()),
            venue_balance: ledger
                .venue_balance
                .map(|(balance, at)| format!("{} (read {} s ago)", usd(balance), (now - at) / 1000))
                .unwrap_or_default(),
            reconciliation: match (reconciliation, ledger.baseline) {
                (Some(diff), _) => format!("{} (ledger − Kalshi)", signed_usd(diff)),
                (None, Some(_)) => "waiting for Kalshi's balance after the last booking".into(),
                (None, None) => "baseline not read yet".into(),
            },
            reconciliation_ok: reconciliation == Some(Decimal::ZERO),
            balance_step: format!("${} — {}", ledger.step.step, ledger.step.note),
            fuse: self.trading.group_state.clone(),
            reconcile_note: self.trading.reconcile_note.clone(),
            live_tickers: self
                .lanes
                .iter()
                .filter_map(|lane| lane.current.as_ref())
                .filter(|window| now < window.meta.close_ms - CLOSE_GUARD_MS)
                .map(|window| window.meta.ticker.clone())
                .collect(),
            last_preview: self.trading.last_preview.clone(),
            crypto_shard_balance: self.trading.shards.as_ref().map(|balance| usd(balance.for_shard(2))).unwrap_or_default(),
            other_shards_balance: self
                .trading
                .shards
                .as_ref()
                .map(|balance| usd(balance.balance - balance.for_shard(2)))
                .unwrap_or_default(),
        }
    }
}

/// Contracts an order (YES bid if `bid`) may treat as closing: the position the ledger
/// and Kalshi agree on, minus contracts other open orders in that direction already
/// claim. An unknown Kalshi position allows none.
fn closing_capacity(ledger: i64, venue: Option<i64>, bid: bool, committed: i64) -> i64 {
    let Some(venue) = venue else { return 0 };
    let agreed = if ledger.signum() == venue.signum() { ledger.signum() * ledger.abs().min(venue.abs()) } else { 0 };
    let closable = if bid { (-agreed).max(0) } else { agreed.max(0) };
    (closable - committed).max(0)
}

fn short(id: &str) -> String {
    id.chars().take(8).collect()
}

/// Signed centi-contracts → "+2 YES", "0.37 NO", "0".
pub fn signed_contracts(centi: i64) -> String {
    match centi {
        0 => "0".into(),
        c if c > 0 => format!("{} YES", fmt_qty(c)),
        c => format!("{} NO", fmt_qty(-c)),
    }
}

fn signed_usd(value: Decimal) -> String {
    if value > Decimal::ZERO {
        format!("+{}", usd(value))
    } else {
        usd(value)
    }
}

#[cfg(test)]
mod tests {
    use super::closing_capacity;

    /// Holding 100 YES, a second "sell 100 YES" can't also count as
    /// closing (it would buy 100 NO), and a position Kalshi hasn't confirmed closes nothing.
    #[test]
    fn closing_capacity_counts_other_orders_and_kalshi() {
        assert_eq!(closing_capacity(10_000, Some(10_000), false, 0), 10_000);
        assert_eq!(closing_capacity(10_000, Some(10_000), false, 10_000), 0, "first sell already claims it");
        assert_eq!(closing_capacity(10_000, None, false, 0), 0, "unknown at Kalshi");
        assert_eq!(closing_capacity(10_000, Some(4_000), false, 0), 4_000, "the smaller figure wins");
        assert_eq!(closing_capacity(10_000, Some(-4_000), false, 0), 0, "disagreeing signs");
        assert_eq!(closing_capacity(-500, Some(-500), true, 0), 500, "a YES bid closes NO");
        assert_eq!(closing_capacity(-500, Some(-500), false, 0), 0, "a YES ask doesn't close NO");
    }
}
