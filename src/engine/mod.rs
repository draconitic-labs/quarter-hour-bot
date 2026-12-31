//! The engine task. It alone owns books, index prints, market identity, the
//! settlement checks, orders and the ledger; feed tasks only send it `Input`s. Every 250 ms it publishes a view for the window.

pub mod books;
pub mod boxes;
pub mod mode_l;
#[cfg(test)]
mod option_tests;
pub mod options;
pub mod pickup;
#[cfg(test)]
mod replay;
pub mod scan;
pub mod settle;
#[cfg(test)]
mod testkit;
pub mod trading;

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use rust_decimal::Decimal;
use serde::Serialize;
use tokio::sync::{mpsc, watch};

use boxes::{BoxView, Boxes};
use pickup::{Pickup, PickupView};
use scan::{Scan, ScanView};
use crate::exchange::ExchangeState;
use crate::exec::ExecResult;
use mode_l::{ModeL, ModeLView};
use trading::{Controls, TradeInput, TradeView, Trading};
use crate::journal::{Journal, JournalView};
use crate::log::Log;
use crate::market::{
    book::Book,
    identity::{Lane, MarketMeta, Rollover, SeriesMeta},
    index::{round_half_even, round_half_up, Convention, IndexFeed, RelayAvg},
    spot::{SpotStatus, SpotTick},
};
use crate::units::{fmt_px, fmt_qty, hms, now_ms};
use crate::venue::ws::{Desired, Lifecycle, WsData, WsStatus};

/// Consecutive matching windows that decide the settlement convention.
const DECIDE_STREAK: u32 = 10;
const MAX_CHECKS: usize = 200;
const LAG_SAMPLES: usize = 4096;

pub enum Input {
    Ws { data: WsData, recv: Instant, recv_ms: i64 },
    WsStatus(WsStatus),
    Spot { tick: SpotTick, recv: Instant, recv_ms: i64 },
    SpotStatus(SpotStatus),
    Series { ticker: String, result: Result<SeriesMeta, String> },
    Markets { series: String, result: Result<Vec<MarketMeta>, String> },
    /// Every strike of an hourly ladder's event closing at `close_ms` (the box).
    Ladders { series: String, close_ms: i64, result: Result<Vec<MarketMeta>, String> },
    /// `floor_strike`: Kalshi's strike as re-read with the result (it may post after close).
    Settled { ticker: String, expiration_value: Option<Decimal>, result: Option<String>, floor_strike: Option<Decimal> },
    Exchange(ExchangeState),
    RestCall { what: &'static str, status: Option<u16>, latency_ms: u64, error: Option<String> },
    Exec(ExecResult),
    Trade(TradeInput),
}

impl Input {
    pub fn ws(data: WsData) -> Self {
        Input::Ws { data, recv: Instant::now(), recv_ms: now_ms() }
    }
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct MarketRow {
    pub series: String,
    pub ticker: String,
    pub state: String,
    pub closes_in: String,
    pub strike: String,
    pub index_id: String,
    pub index_value: String,
    pub index_age: String,
    pub final_a: String,
    pub final_b: String,
    pub relay: String,
    pub bid: String,
    pub bid_size: String,
    pub ask: String,
    pub ask_size: String,
    pub book_age: String,
    pub generation: String,
    /// Row class: live, dark, waiting, none.
    pub tone: String,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct SourceRow {
    pub name: String,
    pub state: String,
    pub source_age: String,
    pub recv_age: String,
    pub count: String,
    pub note: String,
    pub tone: String,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct SettleRow {
    pub ticker: String,
    pub close: String,
    pub decimals: String,
    pub start_inclusive: String,
    pub end_inclusive: String,
    pub relay: String,
    pub kalshi: String,
    pub verdict: String,
    pub tone: String,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct EngineView {
    pub markets: Vec<MarketRow>,
    pub sources: Vec<SourceRow>,
    pub settlements: Vec<SettleRow>,
    pub settle_start_inclusive: String,
    pub settle_end_inclusive: String,
    pub settle_decided: String,
    pub exchange: String,
    pub exchange_paused: bool,
    pub engine_lag: String,
    pub ws_state: String,
    pub journal: Option<JournalView>,
    pub trade: TradeView,
    pub mode_l: ModeLView,
    pub boxes: BoxView,
    pub pickup: PickupView,
    pub scan: ScanView,
}

#[derive(Debug, Clone)]
struct ConvResult {
    count: u32,
    rounded: Option<Decimal>,
    half_even_differs: bool,
}

#[derive(Debug, Clone)]
struct SettleCheck {
    meta: MarketMeta,
    computed: Option<[ConvResult; 2]>,
    relay_final: Option<RelayAvg>,
    expiration_value: Option<Decimal>,
    result: Option<String>,
    matched: Option<[bool; 2]>,
    /// Fewer than 60 prints under a convention: shown, not scored.
    incomplete: bool,
    gave_up: bool,
    /// Our strike at close, kept for a Kalshi strike posted after close.
    strike_ours: Option<Decimal>,
}

#[derive(Debug, Default, Clone, Copy)]
struct ConvStats {
    total: u32,
    matched: u32,
    streak: u32,
}

/// The last REST call of one kind (DATA tab).
struct RestCall {
    status: Option<u16>,
    latency_ms: u64,
    error: Option<String>,
    at_ms: i64,
}

#[derive(Default)]
struct WsView {
    connected_since: Option<i64>,
    last_frame_ms: Option<i64>,
    connects: u64,
    last_reason: Option<String>,
    resets: BTreeMap<String, u64>,
    credentials: Option<String>,
}

#[derive(Default)]
struct SpotState {
    last: Option<(SpotTick, i64)>,
    ticks: u64,
}

pub struct Engine {
    lanes: Vec<Lane>,
    indices: BTreeMap<String, IndexFeed>,
    /// Coinbase's price when each index's latest CF print arrived (Mode L's spot guard).
    spot_at_print: BTreeMap<String, f64>,
    relayed: Option<Vec<String>>,
    spots: BTreeMap<String, SpotState>,
    spot_connected: Option<bool>,
    spot_connects: u64,
    spot_reason: Option<String>,
    ws: WsView,
    checks: VecDeque<SettleCheck>,
    stats: [ConvStats; 2],
    pub decided: Option<Convention>,
    exchange: ExchangeState,
    lag_us: VecDeque<u64>,
    generation: u64,
    resnapshot: u64,
    /// A book went bad; a fresh snapshot is due (at most one resubscribe per 5 s).
    resnapshot_wanted: bool,
    resnapshot_at_ms: i64,
    rest_last: BTreeMap<&'static str, RestCall>,
    stale_book_frames: u64,
    conflicts_logged: Vec<(String, String)>,
    desired_tx: watch::Sender<Desired>,
    settle_tx: mpsc::Sender<String>,
    view: Arc<Mutex<EngineView>>,
    log: Log,
    journal: Journal,
    trading: Trading,
    mode_l: ModeL,
    boxes: Boxes,
    pickup: Pickup,
    scan: Scan,
    /// Fee records of the hourly series (the box's ladders, SCAN's ladders and ranges),
    /// read by discovery like the 15-minute ones.
    hourly_fees: BTreeMap<String, crate::venue::fees::FeeModel>,
    /// Results Kalshi announced on the lifecycle channel or the settlement watch, kept
    /// for the markets an option has an order on: ticker → (YES won, when). The options'
    /// books use them where no settlement record exists.
    results: BTreeMap<String, (bool, i64)>,
    results_pruned_ms: i64,
    /// Trade ids of the unattributed fills in the last read (each is logged once).
    unattributed_seen: BTreeSet<String>,
    /// When the frame being handled was read off its socket (PICKUP journals how long
    /// the engine took from there to its decision).
    input_recv: Option<Instant>,
    /// Receive time of the last book frame on any market (book stream liveness).
    last_book_frame_ms: i64,
}

/// Results older than this are forgotten (the books' reads never reach further back).
const KEEP_RESULTS_MS: i64 = 15 * 86_400_000;

impl Engine {
    /// `feeds`: where the engine publishes the wanted market set, and settlement watches.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        series: &[String],
        feeds: (watch::Sender<Desired>, mpsc::Sender<String>),
        view: Arc<Mutex<EngineView>>,
        log: Log,
        journal: Journal,
        trading: Trading,
        mode_l: ModeL,
        boxes: Boxes,
        options: (Pickup, Scan),
    ) -> Self {
        let (desired_tx, settle_tx) = feeds;
        Self {
            lanes: series.iter().map(|series| Lane::new(series)).collect(),
            indices: BTreeMap::new(),
            spot_at_print: BTreeMap::new(),
            relayed: None,
            spots: BTreeMap::new(),
            spot_connected: None,
            spot_connects: 0,
            spot_reason: None,
            ws: WsView::default(),
            checks: VecDeque::new(),
            stats: [ConvStats::default(); 2],
            decided: None,
            exchange: ExchangeState::default(),
            lag_us: VecDeque::with_capacity(LAG_SAMPLES),
            generation: 0,
            resnapshot: 0,
            resnapshot_wanted: false,
            resnapshot_at_ms: 0,
            rest_last: BTreeMap::new(),
            stale_book_frames: 0,
            conflicts_logged: Vec::new(),
            desired_tx,
            settle_tx,
            view,
            log,
            journal,
            trading,
            mode_l,
            boxes,
            pickup: options.0,
            scan: options.1,
            hourly_fees: BTreeMap::new(),
            results: BTreeMap::new(),
            results_pruned_ms: 0,
            unattributed_seen: BTreeSet::new(),
            input_recv: None,
            last_book_frame_ms: 0,
        }
    }

    pub async fn run(mut self, mut rx: mpsc::Receiver<Input>) {
        let mut tick = tokio::time::interval(Duration::from_millis(250));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                input = rx.recv() => match input {
                    Some(input) => self.handle(input),
                    None => return,
                },
                _ = tick.tick() => {
                    let now = now_ms();
                    self.on_clock(now);
                    self.publish(now);
                }
            }
        }
    }

    fn record_lag(&mut self, recv: Instant) {
        if self.lag_us.len() == LAG_SAMPLES {
            self.lag_us.pop_front();
        }
        self.lag_us.push_back(u64::try_from(recv.elapsed().as_micros()).unwrap_or(u64::MAX));
    }

    pub fn handle(&mut self, input: Input) {
        self.handle_at(input, now_ms());
    }

    /// `handle` at a given time (the journal replay drives the engine with recorded
    /// receive times).
    pub fn handle_at(&mut self, input: Input, now: i64) {
        match input {
            Input::Ws { data, recv, recv_ms } => {
                self.record_lag(recv);
                self.ws.last_frame_ms = Some(recv_ms);
                self.input_recv = Some(recv);
                self.on_ws(data, recv_ms, now);
                self.input_recv = None;
            }
            Input::WsStatus(status) => self.on_ws_status(status, now),
            Input::Spot { tick, recv, recv_ms } => {
                self.record_lag(recv);
                let product = tick.product.clone();
                let state = self.spots.entry(product.clone()).or_default();
                state.ticks += 1;
                state.last = Some((tick, recv_ms));
                // The spot guard's input moved: PICKUP re-arms that coin's market.
                self.input_recv = Some(recv);
                self.pickup_on_spot(&product, now);
                self.input_recv = None;
            }
            Input::SpotStatus(status) => match status {
                SpotStatus::Connected => {
                    self.spot_connected = Some(true);
                    self.spot_connects += 1;
                    if self.spot_connects > 1 {
                        self.log.push("Coinbase spot feed reconnected.");
                    }
                }
                SpotStatus::Disconnected(reason) => {
                    self.spot_connected = Some(false);
                    self.log.push(format!("Coinbase spot feed down: {reason}"));
                    self.spot_reason = Some(reason);
                }
            },
            Input::Series { ticker, result } => match result {
                Ok(meta) => match self.lanes.iter_mut().find(|lane| lane.series == ticker) {
                    Some(lane) => {
                        if meta.frequency != "fifteen_min" {
                            self.log.push(format!("{ticker}: series frequency is {:?}, not fifteen_min.", meta.frequency));
                        }
                        lane.series_meta = Some(meta);
                    }
                    // An hourly series: its fee record prices the box's and SCAN's legs there.
                    None => {
                        let model = crate::venue::fees::FeeModel { fee_type: meta.fee_type.clone(), multiplier: meta.fee_multiplier };
                        if model != crate::venue::fees::FeeModel::default() {
                            self.log.push(format!("{ticker}: fee record is {} × {} (not the plain taker fee).", model.fee_type, model.multiplier));
                        }
                        self.hourly_fees.insert(ticker, model);
                    }
                },
                Err(error) => self.log.push(format!("{ticker}: series record unavailable ({error}).")),
            },
            Input::Markets { series, result } => {
                if let Ok(metas) = result {
                    let mut generation = self.generation;
                    let events = match self.lanes.iter_mut().find(|lane| lane.series == series) {
                        Some(lane) => lane.on_markets(metas, now, &mut generation),
                        None => Vec::new(),
                    };
                    self.generation = generation;
                    self.on_rollovers(&series, events, now);
                    // The record may carry a strike (or a pause) the arm was built without.
                    if let Some(ticker) = self.lanes.iter().find(|lane| lane.series == series).and_then(|lane| lane.current.as_ref()).map(|window| window.meta.ticker.clone()) {
                        self.pickup_rearm(&ticker, now);
                    }
                }
            }
            Input::Ladders { series, close_ms, result } => {
                self.scan_markets(&series, close_ms, &result, now);
                if self.boxes.cfg.ladders.contains(&series) {
                    self.box_ladders(&series, close_ms, result, now);
                }
            }
            Input::Settled { ticker, expiration_value, result, floor_strike } => self.on_settled(&ticker, expiration_value, result, floor_strike, now),
            Input::Exchange(state) => {
                let before = self.exchange.label();
                self.exchange = state;
                let after = self.exchange.label();
                if before != after {
                    self.log.push(format!("Exchange: {after}"));
                }
            }
            Input::RestCall { what, status, latency_ms, error } => {
                self.rest_last.insert(what, RestCall { status, latency_ms, error, at_ms: now });
            }
            Input::Exec(result) => self.on_exec(result, now),
            Input::Trade(input) => self.on_trade_input(input, now),
        }
    }

    fn on_ws(&mut self, data: WsData, recv_ms: i64, now: i64) {
        match data {
            WsData::BookSnapshot { ticker, yes, no, source_ms } => {
                self.last_book_frame_ms = recv_ms;
                // Shadow orders due by now meet the book as it was before this frame.
                self.scan_shadow_advance(now);
                self.pickup_resolve(&ticker, now);
                let Some(window) = self.lanes.iter_mut().find_map(|lane| lane.window_for(&ticker, now)) else {
                    let (boxed, scanned) = (self.boxes.on_snapshot(&ticker, &yes, &no, recv_ms), self.scan.on_snapshot(&ticker, &yes, &no, recv_ms));
                    if let Some(bad) = boxed {
                        self.resnapshot_wanted |= bad;
                        self.box_on_book(&ticker, now);
                    }
                    if let Some(bad) = scanned {
                        self.resnapshot_wanted |= bad;
                        self.scan_on_book(&ticker, now);
                    }
                    if boxed.is_none() && scanned.is_none() {
                        self.stale_book_frames += 1;
                    }
                    return;
                };
                match Book::from_snapshot(&yes, &no) {
                    Ok(book) if !book.crossed() => {
                        window.book = Some(book);
                        window.dark_reason.clear();
                        window.book_recv_ms = Some(recv_ms);
                        window.book_source_ms = source_ms;
                        self.pickup_rearm(&ticker, now);
                        self.pickup_on_book(&ticker, "snapshot", source_ms, now);
                        self.mode_l_on_book(&ticker, now);
                        self.box_on_book(&ticker, now);
                        self.scan_on_book(&ticker, now);
                    }
                    Ok(_) => {
                        window.go_dark("snapshot was crossed");
                        self.resnapshot_wanted = true;
                    }
                    Err(error) => {
                        window.go_dark(&format!("bad snapshot: {error}"));
                        self.resnapshot_wanted = true;
                    }
                }
            }
            WsData::BookDelta { ticker, yes_side, price, delta, source_ms } => {
                self.last_book_frame_ms = recv_ms;
                // Shadow orders due by now meet the book as it was before this frame.
                self.scan_shadow_advance(now);
                self.pickup_resolve(&ticker, now);
                let Some(window) = self.lanes.iter_mut().find_map(|lane| lane.window_for(&ticker, now)) else {
                    let (boxed, scanned) = (self.boxes.on_delta(&ticker, yes_side, price, delta, recv_ms), self.scan.on_delta(&ticker, yes_side, price, delta, recv_ms));
                    if let Some(bad) = boxed {
                        self.resnapshot_wanted |= bad;
                        self.box_on_book(&ticker, now);
                    }
                    if let Some(bad) = scanned {
                        self.resnapshot_wanted |= bad;
                        self.scan_on_book(&ticker, now);
                    }
                    if boxed.is_none() && scanned.is_none() {
                        self.stale_book_frames += 1;
                    }
                    return;
                };
                let Some(book) = window.book.as_mut() else { return };
                let applied = book.apply(yes_side, price, delta);
                let crossed = book.crossed();
                match applied {
                    Ok(()) if !crossed => {
                        window.book_recv_ms = Some(recv_ms);
                        window.book_source_ms = source_ms;
                        // PICKUP first: it answers this frame; Mode L evaluates at most
                        // ten times a second.
                        self.pickup_on_book(&ticker, "delta", source_ms, now);
                        self.mode_l_on_book(&ticker, now);
                        self.box_on_book(&ticker, now);
                        self.scan_on_book(&ticker, now);
                    }
                    Ok(()) => {
                        window.go_dark("book crossed after a delta — fresh snapshot requested");
                        self.resnapshot_wanted = true;
                    }
                    Err(error) => {
                        window.go_dark(&format!("{error} — fresh snapshot requested"));
                        self.resnapshot_wanted = true;
                    }
                }
            }
            WsData::BooksReset(reason) => {
                for window in self.lanes.iter_mut().filter_map(|lane| lane.current.as_mut()) {
                    window.go_dark(&reason);
                }
                self.boxes.books_dark();
                self.scan.books_dark();
                let kind = if reason.contains("gap") {
                    "sequence gaps"
                } else if reason.contains("rollover") {
                    "rollovers"
                } else {
                    "other resubscribes"
                };
                *self.ws.resets.entry(kind.into()).or_default() += 1;
                if kind != "rollovers" && reason != "connected" {
                    self.log.push(format!("Books dark: {reason}."));
                }
            }
            WsData::Index(print) => {
                let feed = self.indices.entry(print.index_id.clone()).or_default();
                if feed.insert(&print, recv_ms) {
                    match self.fresh_spot(&print.index_id, now) {
                        Some(price) => self.spot_at_print.insert(print.index_id.clone(), price),
                        None => self.spot_at_print.remove(&print.index_id),
                    };
                    self.try_compute_checks(now);
                    self.mode_l_on_print(&print.index_id, now);
                    self.pickup_on_print(&print.index_id, now);
                }
            }
            // A trade print: the tape moved on a market PICKUP may be armed on.
            WsData::Trade { ticker, source_ms } => self.pickup_on_book(&ticker, "trade", source_ms, now),
            WsData::IndexList(ids) => {
                self.log.push(format!("Kalshi relays {} CF indices: {}.", ids.len(), ids.join(", ")));
                self.relayed = Some(ids);
            }
            WsData::Lifecycle(event) => self.on_lifecycle(event, now),
            WsData::Fill(fill) => self.on_fill(fill, now),
            WsData::UserOrder(order) => self.on_user_order(order, now),
            WsData::Position(position) => self.on_venue_position(position),
            WsData::OrderGroup(event, group) => self.on_order_group(&event, &group),
        }
    }

    fn on_lifecycle(&mut self, event: Lifecycle, now: i64) {
        if event.event_type == "fee_update" {
            match (event.event_ticker.clone(), event.fee_type_override.clone(), event.fee_multiplier_override) {
                (Some(event_ticker), Some(fee_type), Some(multiplier)) => {
                    self.trading.fee_override(event_ticker, crate::venue::fees::FeeModel { fee_type, multiplier });
                }
                // Null overrides mean the override was cleared (asyncapi event_fee_update).
                (Some(event_ticker), None, _) => self.trading.clear_fee_override(&event_ticker),
                _ => {}
            }
            self.log.push(format!(
                "Fee update for {}: {} × {} (the fee model follows it).",
                event.event_ticker.unwrap_or_default(),
                event.fee_type_override.unwrap_or_else(|| "override cleared".into()),
                event.fee_multiplier_override.map(|value| value.to_string()).unwrap_or_default()
            ));
            return;
        }
        let Some(ticker) = event.ticker.clone() else { return };
        if let Some(paused) = event.is_deactivated {
            let (boxed, scanned) = (self.boxes.set_paused(&ticker, paused, now), self.scan.set_paused(&ticker, paused, now));
            if boxed || scanned {
                self.log.push(format!("{ticker} (ladder): trading {}.", if paused { "paused" } else { "resumed" }));
            }
        }
        if let Some(result) = &event.result {
            if let Some(check) = self.checks.iter_mut().find(|check| check.meta.ticker == ticker) {
                check.result = Some(result.clone());
            }
            if result == "yes" || result == "no" {
                self.on_result(&ticker, result, now);
            }
        }
        for lane in &mut self.lanes {
            if let Some(window) = lane.current.as_mut().filter(|window| window.meta.ticker == ticker) {
                if let Some(paused) = event.is_deactivated {
                    if paused != window.paused {
                        self.log.push(format!("{ticker}: trading {}.", if paused { "paused" } else { "resumed" }));
                    }
                    window.paused = paused;
                    window.paused_by_ws_at = Some(now);
                }
                if let Some(close_ms) = event.close_ms.filter(|close| *close != window.meta.close_ms) {
                    self.log.push(format!("{ticker}: close moved to {} UTC.", hms(close_ms)));
                    window.meta.close_ms = close_ms;
                    window.close_override = Some((close_ms, now));
                }
                if window.meta.floor_strike.is_none() {
                    window.meta.floor_strike = event.floor_strike;
                }
            }
        }
        // A pause, a resume, a moved close or a strike changes what PICKUP's arm was built on.
        if event.is_deactivated.is_some() || event.close_ms.is_some() || event.floor_strike.is_some() {
            self.pickup_rearm(&ticker, now);
        }
    }

    /// Kalshi announced a market's result (lifecycle or the settlement watch).
    fn on_result(&mut self, ticker: &str, result: &str, now: i64) {
        // Kept only where an option has an order: every hourly ladder market announces a
        // result, a few hundred an hour, and the books ask for these alone.
        let optioned = self.trading.orders.list.iter().any(|order| order.ticker == ticker && crate::exec::orders::Owner::of(&order.client_id) != crate::exec::orders::Owner::Main);
        if optioned {
            self.results.entry(ticker.to_owned()).or_insert((result == "yes", now));
        }
        self.mode_l_settle(ticker, result, now);
        self.pickup_settle(ticker, result, now);
    }

    fn on_ws_status(&mut self, status: WsStatus, now: i64) {
        match status {
            WsStatus::NoCredentials(error) => {
                if self.ws.credentials.as_deref() != Some(error.as_str()) {
                    self.log.push(format!("Kalshi websocket waiting for credentials: {error}"));
                }
                self.ws.credentials = Some(error);
            }
            WsStatus::Connected => {
                self.ws.credentials = None;
                self.ws.connected_since = Some(now);
                self.ws.connects += 1;
                self.log.push(if self.ws.connects == 1 { "Kalshi websocket connected." } else { "Kalshi websocket reconnected." });
                if self.ws.connects > 1 {
                    // Fills and order updates during the gap are re-read from REST.
                    self.trading_catch_up("websocket reconnect", now);
                }
            }
            WsStatus::Disconnected(reason) => {
                self.ws.connected_since = None;
                for window in self.lanes.iter_mut().filter_map(|lane| lane.current.as_mut()) {
                    window.go_dark("websocket disconnected");
                }
                self.boxes.books_dark();
                self.scan.books_dark();
                self.log.push(format!("Kalshi websocket down: {reason}"));
                self.ws.last_reason = Some(reason);
            }
            WsStatus::Subscribed { channel, sid } => {
                if channel != "orderbook_delta" && channel != "trade" {
                    self.log.push(format!("Subscribed to {channel} (sid {sid})."));
                }
            }
            WsStatus::VenueError(reason) => self.log.push(reason),
        }
    }

    fn on_rollovers(&mut self, series: &str, events: Vec<Rollover>, now: i64) {
        for event in events {
            match event {
                Rollover::Expired(meta) => {
                    let strike_ours = self.strike_check(&meta);
                    self.mode_l_window_closed(&meta.ticker);
                    self.pickup_window_closed(&meta.ticker, now);
                    self.log.push(format!("{} closed at {} UTC — WAITING for the next window.", meta.ticker, hms(meta.close_ms)));
                    let _ = self.settle_tx.try_send(meta.ticker.clone());
                    self.checks.push_back(SettleCheck {
                        meta: *meta,
                        computed: None,
                        relay_final: None,
                        expiration_value: None,
                        result: None,
                        matched: None,
                        incomplete: false,
                        gave_up: false,
                        strike_ours,
                    });
                    while self.checks.len() > MAX_CHECKS {
                        self.checks.pop_front();
                    }
                }
                Rollover::Installed { ticker, generation } => {
                    self.log.push(format!("{series}: {ticker} is live (generation {generation}); book dark until its snapshot."));
                }
                Rollover::Conflict { live, offered } => {
                    let pair = (live.clone(), offered.clone());
                    if !self.conflicts_logged.contains(&pair) {
                        self.log.push(format!("{series}: discovery offered {offered} while {live} is live — ignored."));
                        self.conflicts_logged.push(pair);
                        if self.conflicts_logged.len() > 32 {
                            self.conflicts_logged.remove(0);
                        }
                    }
                }
            }
        }
        self.try_compute_checks(now);
    }

    fn on_clock(&mut self, now: i64) {
        let mut all = Vec::new();
        let mut generation = self.generation;
        for lane in &mut self.lanes {
            let events = lane.tick(now, &mut generation);
            if !events.is_empty() {
                all.push((lane.series.clone(), events));
            }
        }
        self.generation = generation;
        for (series, events) in all {
            self.on_rollovers(&series, events, now);
        }
        self.try_compute_checks(now);
        self.trading_clock(now);
        self.mode_l_clock(now);
        self.pickup_clock(now);
        self.box_clock(now);
        self.scan_clock(now);
        // A ladder market both desks watch is streamed once: a desk that starts watching
        // it while the subscription stays as it is takes the other's book.
        let scan = &self.scan;
        self.boxes.adopt_books(|ticker| scan.book_of(ticker));
        let boxes = &self.boxes;
        self.scan.adopt_books(|ticker| boxes.book_of(ticker), now);
        if now - self.results_pruned_ms >= 60_000 {
            self.results_pruned_ms = now;
            self.results.retain(|_, (_, at)| now - *at < KEEP_RESULTS_MS);
        }
        self.publish_desired(now);
    }

    /// The window's strike, and whether it is ours: Kalshi's once posted; until then (the
    /// 2026-10-09 outage left it "TBD" all window) the one the rules define, from our own
    /// 60 prints before the open.
    fn strike_of(&self, meta: &MarketMeta) -> Option<(Decimal, bool)> {
        match meta.floor_strike {
            Some(strike) => Some((strike, false)),
            None => self.own_strike(meta).map(|strike| (strike, true)),
        }
    }

    /// Our strike, whether or not Kalshi posted one: needs rules text defining it as the
    /// average before the open (and no other `strike_type`) and all 60 of those prints.
    fn own_strike(&self, meta: &MarketMeta) -> Option<Decimal> {
        let rule = meta.open_average_strike && meta.strike_type.as_deref().is_none_or(|kind| kind == "greater_or_equal");
        let feed = self.indices.get(meta.index_id.as_ref()?)?;
        rule.then(|| feed.open_strike(meta.open_ms, meta.decimals?)).flatten()
    }

    /// At every close: Kalshi's strike against ours (the fallback's running evidence).
    /// Returns ours, so a Kalshi strike posted after close can still be compared.
    fn strike_check(&mut self, meta: &MarketMeta) -> Option<Decimal> {
        let prints = meta.index_id.as_ref().and_then(|id| self.indices.get(id)).map_or(0, |feed| feed.window_sum(meta.open_ms, Convention::StartInclusive).0);
        let ours = self.own_strike(meta);
        self.note_strike_check(&meta.ticker, meta.floor_strike, ours, Some(prints), false);
        ours
    }

    fn note_strike_check(&mut self, ticker: &str, kalshi: Option<Decimal>, ours: Option<Decimal>, prints: Option<u32>, after_close: bool) {
        let matched = kalshi.zip(ours).map(|(kalshi, ours)| kalshi == ours);
        if matched == Some(false) || (after_close && matched.is_some()) {
            self.log.push(format!(
                "Strike check {ticker}{}: Kalshi {} · ours {} {}",
                if after_close { " (Kalshi posted it after close)" } else { "" },
                kalshi.unwrap_or_default(),
                ours.unwrap_or_default(),
                if matched == Some(true) { "✓" } else { "✗ — the computed-strike fallback would have been wrong" }
            ));
        }
        self.journal.note(
            "strike_check",
            serde_json::json!({
                "ticker": ticker, "prints": prints, "after_close": after_close,
                "kalshi": kalshi.map(|v| v.to_string()), "ours": ours.map(|v| v.to_string()), "matched": matched,
            }),
        );
    }

    /// A check is computed once the print stamped at close (or later) has arrived, or
    /// 10 s after close with whatever arrived (the counts show any shortfall).
    fn try_compute_checks(&mut self, now: i64) {
        for check in self.checks.iter_mut().filter(|check| check.computed.is_none()) {
            let close = check.meta.close_ms;
            let feed = check.meta.index_id.as_ref().and_then(|id| self.indices.get(id));
            let ready = feed.is_some_and(|feed| feed.has_print_at_or_after(close)) || now >= close + 10_000;
            if !ready {
                continue;
            }
            let compute = |convention: Convention| {
                let (count, raw) = feed.map_or((0, None), |feed| feed.window(close, convention));
                let rounded = raw.zip(check.meta.decimals).map(|(raw, decimals)| round_half_up(raw, decimals));
                let half_even_differs = raw
                    .zip(check.meta.decimals)
                    .is_some_and(|(raw, decimals)| round_half_even(raw, decimals) != round_half_up(raw, decimals));
                ConvResult { count, rounded, half_even_differs }
            };
            check.computed = Some([compute(Convention::StartInclusive), compute(Convention::EndInclusive)]);
            check.relay_final = feed.and_then(|feed| feed.relay_at(close)).cloned();
        }
        self.evaluate_checks();
    }

    fn on_settled(&mut self, ticker: &str, expiration_value: Option<Decimal>, result: Option<String>, floor_strike: Option<Decimal>, now: i64) {
        if let Some(result) = result.as_deref().filter(|result| *result == "yes" || *result == "no") {
            self.on_result(ticker, result, now);
        }
        // A strike Kalshi posted only after close (the 2026-10-09 outage): compare it now.
        let late = floor_strike.and_then(|kalshi| {
            let check = self.checks.iter_mut().find(|check| check.meta.ticker == ticker && check.meta.floor_strike.is_none())?;
            check.meta.floor_strike = Some(kalshi);
            Some((kalshi, check.strike_ours))
        });
        if let Some((kalshi, ours)) = late {
            self.note_strike_check(ticker, Some(kalshi), ours, None, true);
        }
        if let Some(check) = self.checks.iter_mut().find(|check| check.meta.ticker == ticker) {
            check.expiration_value = expiration_value;
            if result.is_some() {
                check.result = result;
            }
            check.gave_up = expiration_value.is_none();
        }
        self.evaluate_checks();
    }

    fn evaluate_checks(&mut self) {
        for index in 0..self.checks.len() {
            let check = &self.checks[index];
            let (Some(computed), Some(value), None) = (&check.computed, check.expiration_value, check.matched) else {
                continue;
            };
            let matched = [computed[0].rounded == Some(value), computed[1].rounded == Some(value)];
            // A window missing prints (started mid-minute, a reconnect) says nothing about
            // the settlement rule: shown, but not scored.
            let complete = computed[0].count == 60 && computed[1].count == 60;
            if complete {
                for (stats, hit) in self.stats.iter_mut().zip(matched) {
                    stats.total += 1;
                    if hit {
                        stats.matched += 1;
                        stats.streak += 1;
                    } else {
                        stats.streak = 0;
                    }
                }
            }
            let text = |result: &ConvResult| {
                format!(
                    "{} prints → {}",
                    result.count,
                    result.rounded.map_or("—".into(), |value| value.to_string())
                )
            };
            self.log.push(format!(
                "Settlement check {}{}: Kalshi {} · [T−60s,T) {} {} · (T−60s,T] {} {}",
                check.meta.ticker,
                if complete { "" } else { " (incomplete — not scored)" },
                value,
                text(&computed[0]),
                if matched[0] { "✓" } else { "✗" },
                text(&computed[1]),
                if matched[1] { "✓" } else { "✗" },
            ));
            self.journal.note(
                "settle_check",
                serde_json::json!({
                    "ticker": check.meta.ticker,
                    "index_id": check.meta.index_id,
                    "close_ms": check.meta.close_ms,
                    "decimals": check.meta.decimals,
                    "expiration_value": value.to_string(),
                    "result": check.result,
                    "start_inclusive": {"count": computed[0].count, "rounded": computed[0].rounded.map(|v| v.to_string()), "matched": matched[0], "half_even_differs": computed[0].half_even_differs},
                    "end_inclusive": {"count": computed[1].count, "rounded": computed[1].rounded.map(|v| v.to_string()), "matched": matched[1], "half_even_differs": computed[1].half_even_differs},
                    "relay_final": check.relay_final.as_ref().map(|relay| serde_json::json!({"value": relay.value.to_string(), "window_size": relay.window_size})),
                    "scored": complete,
                }),
            );
            self.checks[index].matched = Some(matched);
            self.checks[index].incomplete = !complete;
            if !complete {
                continue;
            }
            if let Some(current) = self.decided {
                let side = if current == Convention::StartInclusive { 0 } else { 1 };
                if !matched[side] {
                    self.log.push(format!(
                        "Settlement convention UNDECIDED again: {} missed on {}.",
                        current.label(),
                        self.checks[index].meta.ticker
                    ));
                    self.decided = None;
                }
            }
            let decided = match (self.stats[0].streak >= DECIDE_STREAK, self.stats[1].streak >= DECIDE_STREAK) {
                (true, false) => Some(Convention::StartInclusive),
                (false, true) => Some(Convention::EndInclusive),
                _ => None,
            };
            if decided.is_some() && self.decided.is_none() {
                self.log.push(format!(
                    "Settlement convention decided: {} matched {DECIDE_STREAK} windows in a row.",
                    decided.map(Convention::label).unwrap_or_default()
                ));
                self.decided = decided;
            }
        }
    }

    fn publish_desired(&mut self, now: i64) {
        let mut tickers: Vec<String> = self.lanes.iter().filter_map(|lane| lane.current.as_ref()).map(|w| w.meta.ticker.clone()).collect();
        tickers.extend(self.boxes.tickers(now));
        tickers.extend(self.scan.tickers(now));
        tickers.sort();
        tickers.dedup();
        let mut index_ids: Vec<String> =
            self.lanes.iter().filter_map(|lane| lane.current.as_ref()).filter_map(|w| w.meta.index_id.clone()).collect();
        index_ids.sort();
        index_ids.dedup();
        if self.resnapshot_wanted && now - self.resnapshot_at_ms >= 5_000 {
            self.resnapshot += 1;
            self.resnapshot_at_ms = now;
            self.resnapshot_wanted = false;
        }
        let next = Desired { tickers, index_ids, resnapshot: self.resnapshot };
        self.desired_tx.send_if_modified(|current| {
            if *current == next {
                false
            } else {
                *current = next;
                true
            }
        });
    }

    fn publish(&mut self, now: i64) {
        let view = EngineView {
            markets: self.market_rows(now),
            sources: self.source_rows(now),
            settlements: self.settle_rows(),
            settle_start_inclusive: stats_text(self.stats[0]),
            settle_end_inclusive: stats_text(self.stats[1]),
            settle_decided: match self.decided {
                Some(convention) => format!("{} (matched {DECIDE_STREAK} in a row)", convention.label()),
                None => format!("not yet — needs {DECIDE_STREAK} matches in a row"),
            },
            exchange: self.exchange.label(),
            exchange_paused: self.exchange.trading_active == Some(false),
            engine_lag: self.lag_text(),
            ws_state: match (&self.ws.credentials, self.ws.connected_since) {
                (Some(error), _) => format!("NO CREDENTIALS — {error}"),
                (None, Some(since)) => format!("CONNECTED {}", age(now - since)),
                (None, None) => format!("DOWN — {}", self.ws.last_reason.clone().unwrap_or_else(|| "connecting".into())),
            },
            journal: Some(self.journal.view()),
            trade: self.trade_view(now),
            mode_l: self.mode_l_view(),
            boxes: self.box_view(),
            pickup: self.pickup_view(now),
            scan: self.scan_view(now),
        };
        if let Ok(mut slot) = self.view.lock() {
            *slot = view;
        }
    }

    fn lag_text(&self) -> String {
        if self.lag_us.is_empty() {
            return "no samples yet".into();
        }
        let mut samples: Vec<u64> = self.lag_us.iter().copied().collect();
        samples.sort_unstable();
        let pick = |q: f64| samples[((samples.len() - 1) as f64 * q).round() as usize];
        format!("p50 {:.2} ms · p99 {:.2} ms ({} msgs)", pick(0.5) as f64 / 1000.0, pick(0.99) as f64 / 1000.0, samples.len())
    }

    fn market_rows(&self, now: i64) -> Vec<MarketRow> {
        self.lanes
            .iter()
            .map(|lane| {
                let short = lane.series.trim_start_matches("KX").trim_end_matches("15M").to_owned();
                let Some(window) = &lane.current else {
                    let (state, tone) = match (&lane.staged, lane.listed) {
                        (Some(next), _) => (format!("WAITING — next opens {} UTC", hms(next.open_ms)), "waiting"),
                        (None, Some((0, _))) => ("NO MARKETS LISTED".into(), "none"),
                        (None, Some(_)) => ("WAITING — successor not listed yet".into(), "waiting"),
                        (None, None) => ("DISCOVERING".into(), "waiting"),
                    };
                    return MarketRow {
                        series: short,
                        ticker: lane.staged.as_ref().map(|meta| meta.ticker.clone()).unwrap_or_default(),
                        state,
                        tone: tone.into(),
                        ..MarketRow::default()
                    };
                };
                let meta = &window.meta;
                let feed = meta.index_id.as_ref().and_then(|id| self.indices.get(id));
                let close = meta.close_ms;
                let in_final_minute = now >= close - 60_000 && now < close;
                let final_text = |convention: Convention| -> String {
                    if !in_final_minute {
                        return String::new();
                    }
                    match feed.map(|feed| feed.window(close, convention)) {
                        Some((count, Some(avg))) => {
                            let shown = meta.decimals.map_or(avg, |decimals| round_half_up(avg, decimals + 2));
                            format!("{count}/60 · {shown}")
                        }
                        _ => "0/60".into(),
                    }
                };
                let relay = if in_final_minute {
                    feed.and_then(|feed| feed.relay_latest(close - 60_000, close))
                        .map(|relay| format!("{}/60 · {}", relay.window_size, relay.value.normalize()))
                        .unwrap_or_default()
                } else {
                    String::new()
                };
                let (state, tone) = if window.paused {
                    ("PAUSED".to_owned(), "dark")
                } else if window.book.is_some() {
                    ("LIVE".to_owned(), "live")
                } else {
                    (format!("DARK — {}", window.dark_reason), "dark")
                };
                let bid = window.book.as_ref().and_then(Book::best_bid);
                let ask = window.book.as_ref().and_then(Book::best_ask);
                MarketRow {
                    series: short,
                    ticker: meta.ticker.clone(),
                    state,
                    closes_in: clock((close - now).max(0)),
                    strike: match self.strike_of(meta) {
                        Some((strike, false)) => strike.to_string(),
                        Some((strike, true)) => format!("{strike} (ours — Kalshi TBD)"),
                        None => "pending".into(),
                    },
                    index_id: meta.index_id.clone().unwrap_or_default(),
                    index_value: feed.and_then(|feed| feed.last).map(|(_, value, ..)| value.to_string()).unwrap_or_default(),
                    index_age: feed.and_then(|feed| feed.last).map(|(source_ms, ..)| age(now - source_ms)).unwrap_or_default(),
                    final_a: final_text(Convention::StartInclusive),
                    final_b: final_text(Convention::EndInclusive),
                    relay,
                    bid: bid.map(|(price, _)| fmt_px(price)).unwrap_or_default(),
                    bid_size: bid.map(|(_, qty)| fmt_qty(qty)).unwrap_or_default(),
                    ask: ask.map(|(price, _)| fmt_px(price)).unwrap_or_default(),
                    ask_size: ask.map(|(_, qty)| fmt_qty(qty)).unwrap_or_default(),
                    book_age: window.book.as_ref().and(window.book_recv_ms).map(|at| age(now - at)).unwrap_or_default(),
                    generation: window.generation.to_string(),
                    tone: tone.into(),
                }
            })
            .collect()
    }

    fn source_rows(&self, now: i64) -> Vec<SourceRow> {
        let mut rows = Vec::new();
        let resets = self.ws.resets.iter().map(|(kind, count)| format!("{count} {kind}")).collect::<Vec<_>>().join(", ");
        rows.push(SourceRow {
            name: "Kalshi websocket".into(),
            state: if self.ws.connected_since.is_some() { "CONNECTED".into() } else { "DOWN".into() },
            source_age: String::new(),
            recv_age: self.ws.last_frame_ms.map(|at| age(now - at)).unwrap_or_default(),
            count: format!("{} connects", self.ws.connects),
            note: format!(
                "book resubscribes: {} · stale book frames {}{}",
                if resets.is_empty() { "none".into() } else { resets },
                self.stale_book_frames,
                self.ws.last_reason.as_ref().map(|reason| format!(" · last drop: {reason}")).unwrap_or_default()
            ),
            tone: if self.ws.connected_since.is_some() { "live".into() } else { "dark".into() },
        });
        let mut wanted: Vec<String> = self.lanes.iter().filter_map(|lane| lane.current.as_ref()?.meta.index_id.clone()).collect();
        wanted.sort();
        wanted.dedup();
        for id in &wanted {
            let feed = self.indices.get(id);
            let relayed = self.relayed.as_ref().map(|ids| ids.contains(id));
            let source_age_ms = feed.and_then(|feed| feed.last).map(|(source_ms, ..)| now - source_ms);
            rows.push(SourceRow {
                name: format!("Index {id}"),
                state: match (source_age_ms, relayed) {
                    (_, Some(false)) => "NOT RELAYED".into(),
                    (Some(ms), _) if ms <= 3_000 => "FRESH".into(),
                    (Some(_), _) => "STALE".into(),
                    (None, _) => "NO PRINTS".into(),
                },
                source_age: source_age_ms.map(age).unwrap_or_default(),
                recv_age: feed.and_then(|feed| feed.last).map(|(_, _, recv_ms, _)| age(now - recv_ms)).unwrap_or_default(),
                count: feed.map(|feed| format!("{} prints", feed.total)).unwrap_or_default(),
                note: feed
                    .map(|feed| {
                        let relay_lag = feed.last.and_then(|(source_ms, _, _, relay)| relay.map(|relay| relay - source_ms));
                        format!(
                            "duplicates {} · out of order {} · future-stamped {}{}",
                            feed.duplicates,
                            feed.out_of_order,
                            feed.future,
                            relay_lag.map(|lag| format!(" · Kalshi relay lag {lag} ms")).unwrap_or_default()
                        )
                    })
                    .unwrap_or_default(),
                tone: if source_age_ms.is_some_and(|ms| ms <= 3_000) { "live".into() } else { "dark".into() },
            });
        }
        for (product, state) in &self.spots {
            let Some((tick, recv_ms)) = &state.last else { continue };
            let source_age_ms = tick.source_ms.map(|source| now - source);
            rows.push(SourceRow {
                name: format!("Coinbase {product}"),
                state: if source_age_ms.is_some_and(|ms| ms <= 30_000) { "FRESH".into() } else { "QUIET".into() },
                source_age: source_age_ms.map(age).unwrap_or_default(),
                recv_age: age(now - recv_ms),
                count: format!("{} ticks", state.ticks),
                note: format!(
                    "last {}{}",
                    tick.price,
                    match (tick.bid, tick.ask) {
                        (Some(bid), Some(ask)) => format!(" · bid {bid} / ask {ask}"),
                        _ => String::new(),
                    }
                ),
                tone: if source_age_ms.is_some_and(|ms| ms <= 30_000) { "live".into() } else { "dark".into() },
            });
        }
        if self.spot_connected == Some(false) {
            rows.push(SourceRow {
                name: "Coinbase websocket".into(),
                state: "DOWN".into(),
                note: self.spot_reason.clone().unwrap_or_default(),
                tone: "dark".into(),
                ..SourceRow::default()
            });
        }
        for (what, call) in &self.rest_last {
            rows.push(SourceRow {
                name: format!("REST {what}"),
                state: call.status.map_or("NO RESPONSE".into(), |status| format!("HTTP {status}")),
                source_age: String::new(),
                recv_age: age(now - call.at_ms),
                count: format!("{} ms", call.latency_ms),
                note: call.error.clone().unwrap_or_default(),
                tone: if call.error.is_none() { "live".into() } else { "dark".into() },
            });
        }
        let journal = self.journal.view();
        rows.push(SourceRow {
            name: "Journal".into(),
            state: if journal.error.is_some() || journal.drops > 0 { "FAULT".into() } else { "WRITING".into() },
            source_age: String::new(),
            recv_age: String::new(),
            count: format!("{} records · {:.1} MB", journal.records, journal.bytes as f64 / 1e6),
            note: format!(
                "drops {}{} · {}",
                journal.drops,
                journal.error.map(|error| format!(" · {error}")).unwrap_or_default(),
                journal.file.unwrap_or(journal.dir)
            ),
            tone: if journal.drops > 0 { "dark".into() } else { "live".into() },
        });
        rows
    }

    fn settle_rows(&self) -> Vec<SettleRow> {
        self.checks
            .iter()
            .rev()
            .take(40)
            .map(|check| {
                let side = |index: usize| -> String {
                    let Some(computed) = &check.computed else { return "waiting for the close print".into() };
                    let result = &computed[index];
                    let mark = match check.matched {
                        Some(matched) if matched[index] => " ✓",
                        Some(_) => " ✗",
                        None => "",
                    };
                    format!(
                        "{} · {}{}{}",
                        result.count,
                        result.rounded.map_or("—".into(), |value| value.to_string()),
                        mark,
                        if result.half_even_differs { " (half-even differs)" } else { "" }
                    )
                };
                let (verdict, tone) = match (check.matched, check.gave_up) {
                    (Some(_), _) if check.incomplete => ("incomplete window — not scored".to_owned(), "waiting"),
                    (Some([true, true]), _) => ("both match".to_owned(), "live"),
                    (Some([true, false]), _) => ("[T−60s,T) only".to_owned(), "live"),
                    (Some([false, true]), _) => ("(T−60s,T] only".to_owned(), "live"),
                    (Some([false, false]), _) => ("NEITHER matches".to_owned(), "dark"),
                    (None, true) => ("Kalshi never posted a value".to_owned(), "dark"),
                    (None, false) if check.computed.is_some() => ("waiting for Kalshi's value".to_owned(), "waiting"),
                    (None, false) => ("waiting for prints".to_owned(), "waiting"),
                };
                SettleRow {
                    ticker: check.meta.ticker.clone(),
                    close: format!("{} UTC", hms(check.meta.close_ms)),
                    decimals: check.meta.decimals.map(|decimals| decimals.to_string()).unwrap_or_else(|| "?".into()),
                    start_inclusive: side(0),
                    end_inclusive: side(1),
                    relay: check
                        .relay_final
                        .as_ref()
                        .map(|relay| format!("{} · {}", relay.window_size, relay.value.normalize()))
                        .unwrap_or_default(),
                    kalshi: check.expiration_value.map(|value| value.to_string()).unwrap_or_default(),
                    verdict: match &check.result {
                        Some(result) => format!("{verdict} · result {result}"),
                        None => verdict,
                    },
                    tone: tone.into(),
                }
            })
            .collect()
    }
}

fn stats_text(stats: ConvStats) -> String {
    if stats.total == 0 {
        return "no windows checked yet".into();
    }
    format!("matched {} of {} · streak {}", stats.matched, stats.total, stats.streak)
}

/// Milliseconds → "0.4 s", "12 s", "3 m 05 s".
fn age(ms: i64) -> String {
    if ms < 0 {
        return format!("{:.1} s ahead", -ms as f64 / 1000.0);
    }
    if ms < 10_000 {
        format!("{:.1} s", ms as f64 / 1000.0)
    } else if ms < 120_000 {
        format!("{} s", ms / 1000)
    } else {
        format!("{} m {:02} s", ms / 60_000, ms % 60_000 / 1000)
    }
}

/// Milliseconds → "MM:SS".
fn clock(ms: i64) -> String {
    let seconds = (ms + 999) / 1000;
    format!("{:02}:{:02}", seconds / 60, seconds % 60)
}

/// Starts the journal, the engine task and its feeds (Kalshi websocket, Coinbase spot,
/// REST discovery, the exec worker). Must be called inside the tokio runtime. `tx`/`rx`
/// is the engine's input channel; the window keeps a clone of `tx` for its commands.
/// Returns the journal (flushed at quit) and Mode L's loss-stop flag (the window turns
/// OFF when it trips).
pub fn start(
    config: &crate::config::Config,
    log: Log,
    view: Arc<Mutex<EngineView>>,
    tx: mpsc::Sender<Input>,
    rx: mpsc::Receiver<Input>,
    controls: Controls,
) -> anyhow::Result<(Journal, Arc<std::sync::atomic::AtomicBool>)> {
    use crate::venue::{rest::Rest, ws};

    let journal = Journal::start(config.journal_dir.clone());
    let (desired_tx, desired_rx) = watch::channel(Desired::default());
    let (settle_tx, settle_rx) = mpsc::channel(1024);
    let exec = crate::exec::spawn(
        Rest::new(&config.rest_base_url)?,
        config.key_id_path.clone(),
        config.private_key_path.clone(),
        config.kill_file.clone(),
        tx.clone(),
        journal.clone(),
    );
    let trading = Trading::new(exec, controls, config.fuse_contracts_per_15s, now_ms(), config.data_dir.clone(), log.clone());
    let mode_l = ModeL::new(config.mode_l.clone(), &config.data_dir, now_ms());
    let tripped = mode_l.tripped.clone();
    let boxes = Boxes::new(config.boxes.clone());
    let options = (Pickup::new(config.pickup.clone(), &config.data_dir, now_ms()), Scan::new(config.scan.clone()));
    let engine = Engine::new(&config.series, (desired_tx, settle_tx), view, log, journal.clone(), trading, mode_l, boxes, options);
    tokio::spawn(engine.run(rx));

    // Every hourly series either two-leg desk reads: the box's ladders, SCAN's ladders
    // and SCAN's range ladders.
    let mut hourly: Vec<String> = config.boxes.ladders.iter().chain(&config.scan.ladders).chain(config.scan.ranges.keys()).cloned().collect();
    hourly.sort();
    hourly.dedup();

    let ws_config = ws::WsConfig {
        url: config.ws_url.clone(),
        key_id_path: config.key_id_path.clone(),
        private_key_path: config.private_key_path.clone(),
        // Hourly lifecycle too: pauses, fee updates and results of the two-leg markets.
        series: config.series.iter().chain(&hourly).cloned().collect(),
        index_silence: Duration::from_secs(config.index_silence_seconds),
    };
    tokio::spawn(ws::run(ws_config, desired_rx, tx.clone(), journal.clone()));

    let products = config.series.iter().map(|series| spot_product(series)).collect();
    let silence = Duration::from_secs(config.spot_silence_seconds);
    tokio::spawn(crate::market::spot::run(products, silence, tx.clone(), journal.clone()));

    let rest = Rest::new(&config.rest_base_url)?;
    let credentials = crate::discovery::Credentials {
        key_id_path: config.key_id_path.clone(),
        private_key_path: config.private_key_path.clone(),
    };
    // Discovery reads the box's ladders as it always did; what only SCAN reads comes after.
    let paced: Vec<String> = hourly.iter().filter(|series| !config.boxes.ladders.contains(series)).cloned().collect();
    let hourly = crate::discovery::Hourly { ladders: config.boxes.ladders.clone(), paced };
    tokio::spawn(crate::discovery::run(rest, config.series.clone(), hourly, credentials, tx, settle_rx, journal.clone()));
    Ok((journal, tripped))
}

/// The Coinbase product for a 15m series (KXBTC15M → BTC-USD).
pub fn spot_product(series: &str) -> String {
    format!("{}-USD", series.trim_start_matches("KX").trim_end_matches("15M"))
}

/// A Coinbase tick older than this is not used by Mode L's spot guard.
pub const SPOT_FRESH_MS: i64 = 2_000;

impl Engine {
    /// The latest Coinbase price for the asset settling on `index_id`, if fresh.
    pub(super) fn fresh_spot(&self, index_id: &str, now: i64) -> Option<f64> {
        let lane = self.lanes.iter().find(|lane| lane.current.as_ref().is_some_and(|window| window.meta.index_id.as_deref() == Some(index_id)))?;
        let (tick, recv_ms) = self.spots.get(&spot_product(&lane.series))?.last.as_ref()?;
        (now - recv_ms <= SPOT_FRESH_MS).then_some(tick.price)
    }
}
