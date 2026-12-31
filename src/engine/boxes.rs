//! The box — ladder ↔ 15-minute same-close arbitrage.
//!
//! On the hour, the hourly "above K" ladder (KXETHD, …) and the 15-minute market closing
//! then (KXETH15M) settle on the same number (406 of 406 closes, 7 coins, 2026-10-07/10).
//! With K a ladder strike and K15 the 15-minute strike:
//! - K < K15: ladder YES (pays v > K) + 15-minute NO (pays v < K15) pays ≥ $1 whatever v is;
//! - K ≥ K15: 15-minute YES (pays v ≥ K15) + ladder NO (pays v ≤ K) pays ≥ $1.
//!
//! A box is that pair bought for less than $1 after fees.
//!
//! From the 15-minute window's open until T−`stop_seconds`, the ladder strikes nearest
//! K15 (`neighbors` on each side, chosen before T−3 min so a late choice can't make
//! Mode L's books go dark in its band) stream books. The best pair at the top of both
//! books is sized so the first leg at its price plus the second leg at its hedge limit
//! (worst cases) fit FUNDS and the crypto shard's cash (less one FUNDS kept for Mode L
//! when it is live), within both depths and a quarter of the order-group fuse. It fires
//! when it locks at least `min_profit` a pair.
//!
//! Both legs are IOC takers, the thinner first. The second leg goes out for what the
//! first filled, limited to the price where a pair loses at most `hedge_loss` (an IOC
//! still pays the resting price, so the limit only matters once the book has moved; a
//! small certain loss beats holding the first leg unhedged). Any unfilled remainder is
//! re-sent, at most once a second, while that price is on offer and no Mode L order is
//! open on that market (`hedge_tries`, until T−3 s). An order Kalshi hasn't answered in
//! 15 s stops being waited for. What stays unhedged is held to settlement and never
//! unwound.
//!
//! One box at a time, each sized from a balance read after the previous one ended. No
//! box starts while an order of ours rests on either leg's market, and Mode L stays out
//! of a market while a box is hedging there.
//!
//! OFF, the box switched off, or the coin's market switched off: the same boxes are
//! recorded in the shadow log instead.

use std::collections::{BTreeMap, VecDeque};

use rust_decimal::Decimal;
use serde::Serialize;

use super::{
    mode_l::{tick_above, tick_below},
    trading::ManualOrder,
    Engine,
};
use crate::config::BoxConfig;
use crate::exec::orders::{State, BOX_PREFIX, MODE_L_PREFIX, PICKUP_PREFIX, SCAN_PREFIX};
use crate::market::{
    book::Book,
    identity::{MarketMeta, PriceRange},
};
use crate::units::{fmt_px, fmt_qty, hms, px_decimal, qty_decimal, usd, PIPS};
use crate::venue::{
    fees::{ceil_6dp, ceil_to_step, worst_debit, FeeModel},
    orders::{Action, Outcome},
};

const KEEP_TRADES: usize = 200;
/// Box starts on one coin at least this far apart.
pub(super) const SPACING_MS: i64 = 2_000;
/// The second leg is not sent later than this before close (place() refuses inside 2 s).
pub(super) const HEDGE_STOP_MS: i64 = 3_000;
pub(super) const BOOK_FRESH_MS: i64 = 3_000;
/// An order Kalshi hasn't answered by then stops being waited for (the box ends, so the
/// one-at-a-time lock is released; positions show what really happened).
const ANSWER_WAIT_MS: i64 = 15_000;
/// Hedge orders at least this far apart.
pub(super) const HEDGE_SPACING_MS: i64 = 1_000;
/// A first leg still unresolved this long after the box started stops being waited for
/// (past the order lookup cycle).
const FIRST_FINAL_MS: i64 = 60_000;
/// Ladder strikes are chosen (and the websocket resubscribed for them) only before
/// this — inside it a resubscribe would darken Mode L's books in its band.
pub(super) const CHOOSE_BEFORE_MS: i64 = 180_000;

/// Best YES bid and best YES ask (price, size).
pub(super) type Top = (Option<(i64, i64)>, Option<(i64, i64)>);

/// Which pair.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// K < K15: ladder YES + 15-minute NO.
    LadderYes,
    /// K ≥ K15: 15-minute YES + ladder NO.
    FifteenYes,
    /// SCAN: any two legs whose paying regions cover every settlement value (each leg's
    /// `label` says which contract and side).
    Scan,
}

/// Whose two-leg trade: the box (FUNDS, the main book) or SCAN (its own money and book).
/// Both run the same execution below.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Desk {
    Box,
    Scan,
}

impl Desk {
    fn name(self) -> &'static str {
        match self {
            Desk::Box => "Box",
            Desk::Scan => "Scan",
        }
    }

    /// (first leg's origin, hedge's origin) for `place()`.
    fn origins(self) -> (&'static str, &'static str) {
        match self {
            Desk::Box => ("box", "box hedge"),
            Desk::Scan => ("scan", "scan hedge"),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Leg {
    pub ticker: String,
    /// Buys YES (else NO).
    pub yes: bool,
    /// The side's price at the top of its book (pips) and the size there (centi-contracts).
    pub price: i64,
    pub depth: i64,
    pub model: FeeModel,
    /// The market's price grid (the hedge's limit stays on it).
    pub ranges: Vec<PriceRange>,
    /// SCAN: the contract in words ("above 82999.99", "range 82900–82999.99", "15m ≥ K").
    pub label: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Candidate {
    pub kind: Kind,
    pub k_ladder: Decimal,
    /// [ladder leg, 15-minute leg].
    pub legs: [Leg; 2],
    /// Index into `legs` of the leg sent first (the thinner).
    pub first: usize,
    /// Pairs (centi-contracts) that fit FUNDS and cash with the second leg at its hedge
    /// limit, both depths and the cap. 0 when a pair doesn't pay.
    pub count: i64,
    /// What `count` pairs lock (≥ $1 a pair, less estimated fees and rounding).
    pub profit: Decimal,
    /// The second leg's limit `count` was sized with (None when `count` is 0). Hedges
    /// never go above it: a smaller remainder's own limit can sit a tick higher (fixed
    /// rounding margin per order), outside what sizing budgeted.
    pub hedge_limit: Option<i64>,
    /// What one pair locks.
    pub edge: Decimal,
}

/// One market's top of book, as the box sees it.
pub struct Quote<'a> {
    pub meta: &'a MarketMeta,
    /// Best YES bid and ask (price, size).
    pub bid: Option<(i64, i64)>,
    pub ask: Option<(i64, i64)>,
    pub model: FeeModel,
}

/// Estimated debit of buying `count` (centi-contracts) at side price `price` as a taker:
/// cost plus fee, rounded up to the balance step, plus two steps of rounding. An IOC
/// fills in a few pieces, and Kalshi rebates rounding in whole steps.
pub fn leg_cost(model: &FeeModel, count: i64, price: i64, step: Decimal) -> Decimal {
    let (count, price) = (qty_decimal(count), px_decimal(price));
    ceil_to_step(count * price + ceil_6dp(model.model_fee(true, count, price)), step) + step * Decimal::TWO
}

/// What `count` pairs lock: each pays at least $1.
pub fn pair_profit(count: i64, legs: [(&FeeModel, i64); 2], step: Decimal) -> Decimal {
    qty_decimal(count) - legs.iter().map(|(model, price)| leg_cost(model, count, *price, step)).sum::<Decimal>()
}

/// The most pairs (centi-contracts, at most `cap`) whose first leg at its price plus
/// second leg at its hedge limit (a pair losing at most `loss`) fit `funds` (worst-case
/// debits): Kalshi checks an IOC's cost at its limit price, so the hedge must be
/// affordable there (sized at the planned price, a cash-limited box's hedge was
/// rejected for balance).
pub fn pair_count(funds: Decimal, first: (&FeeModel, i64), second: (&FeeModel, &[PriceRange], bool, i64), cap: i64, loss: Decimal, step: Decimal) -> i64 {
    let fits = |count: i64| {
        let Some(limit) = hedge_limit(count, first, (second.0, second.1, second.2), second.3, loss, step) else { return false };
        worst_debit(first.0, true, qty_decimal(count), px_decimal(first.1), step) + worst_debit(second.0, true, qty_decimal(count), px_decimal(limit), step) <= funds
    };
    // Invariant: `low` fits (or is 0), `high` doesn't (or is past the depth).
    let (mut low, mut high) = (0_i64, cap.max(0) + 1);
    while high - low > 1 {
        let mid = low + (high - low) / 2;
        if fits(mid) {
            low = mid;
        } else {
            high = mid;
        }
    }
    low
}

/// One grid step up from side price `price` (a NO price p is the YES price 1 − p).
fn side_tick(ranges: &[PriceRange], yes: bool, price: i64) -> i64 {
    if yes {
        tick_above(ranges, price)
    } else {
        tick_below(ranges, PIPS - price)
    }
}

/// The highest side price on the second leg's grid, walking up from `start`, at which
/// `count` hedges of a first leg bought at `first.1` lose at most `loss` a pair (0:
/// break even). None when even `start` loses more.
pub fn hedge_limit(count: i64, first: (&FeeModel, i64), second: (&FeeModel, &[PriceRange], bool), start: i64, loss: Decimal, step: Decimal) -> Option<i64> {
    let (model, ranges, yes) = second;
    let floor = -loss * qty_decimal(count);
    let even = |price: i64| pair_profit(count, [first, (model, price)], step) >= floor;
    let mut best = None;
    let mut price = start;
    while price > 0 && price < PIPS && even(price) {
        best = Some(price);
        price += side_tick(ranges, yes, price);
    }
    best
}

/// The ladder strikes watched around `k15`: the `neighbors` highest below it and the
/// `neighbors` lowest at or above it ("above K" markets with a strike only).
pub fn choose_strikes(markets: &[MarketMeta], k15: Decimal, neighbors: usize) -> Vec<MarketMeta> {
    let mut usable: Vec<&MarketMeta> = markets.iter().filter(|market| market.strike_type.as_deref() == Some("greater") && market.floor_strike.is_some()).collect();
    usable.sort_by_key(|market| market.floor_strike);
    let split = usable.partition_point(|market| market.floor_strike.is_some_and(|strike| strike < k15));
    usable[split.saturating_sub(neighbors)..(split + neighbors).min(usable.len())].iter().map(|market| (*market).clone()).collect()
}

/// The best box between the 15-minute market (strike `k15`, YES on ≥) and the ladder
/// quotes, sized to `funds` (the hedge priced at a `hedge_loss` a pair) and at most
/// `max_count` pairs. None when no ladder has the prices for a pair.
pub fn best_box(k15: Decimal, fifteen: &Quote, ladders: &[Quote], funds: Decimal, max_count: i64, hedge_loss: Decimal, step: Decimal) -> Option<Candidate> {
    let mut best: Option<Candidate> = None;
    for ladder in ladders {
        let Some(k) = ladder.meta.floor_strike.filter(|_| ladder.meta.strike_type.as_deref() == Some("greater")) else { continue };
        let leg = |quote: &Quote, yes: bool, top: (i64, i64)| Leg {
            ticker: quote.meta.ticker.clone(),
            yes,
            price: top.0,
            depth: top.1,
            model: quote.model.clone(),
            ranges: quote.meta.price_ranges.clone(),
            label: String::new(),
        };
        // Buying NO at p is selling YES at the best YES bid 1 − p.
        let (kind, legs) = if k < k15 {
            let (Some(ask), Some((bid, size))) = (ladder.ask, fifteen.bid) else { continue };
            (Kind::LadderYes, [leg(ladder, true, ask), leg(fifteen, false, (PIPS - bid, size))])
        } else {
            let (Some((bid, size)), Some(ask)) = (ladder.bid, fifteen.ask) else { continue };
            (Kind::FifteenYes, [leg(ladder, false, (PIPS - bid, size)), leg(fifteen, true, ask)])
        };
        let prices = [(&legs[0].model, legs[0].price), (&legs[1].model, legs[1].price)];
        let edge = pair_profit(100, prices, step);
        // The thinner leg goes first: if it misses, nothing is held.
        let first = usize::from(legs[1].depth < legs[0].depth);
        let (lead, follow) = (&legs[first], &legs[1 - first]);
        // Sizing walks the hedge limit for each count tried: only when a pair pays.
        let count = if edge > Decimal::ZERO {
            let cap = legs[0].depth.min(legs[1].depth).min(max_count);
            pair_count(funds, (&lead.model, lead.price), (&follow.model, &follow.ranges, follow.yes, follow.price), cap, hedge_loss, step)
        } else {
            0
        };
        let profit = if count > 0 { pair_profit(count, prices, step) } else { Decimal::ZERO };
        let limit = if count > 0 { hedge_limit(count, (&lead.model, lead.price), (&follow.model, &follow.ranges, follow.yes), follow.price, hedge_loss, step) } else { None };
        let candidate = Candidate { kind, k_ladder: k, legs, first, count, profit, edge, hedge_limit: limit };
        // A profitable pair beats any other by the total it locks; among the rest, the
        // best edge a pair is shown (live: a −0.45 pair on 0.03 of depth "lost" less in
        // total than a −0.17 pair on 0.85, and was shown instead).
        let pays = |candidate: &Candidate| candidate.count > 0 && candidate.profit > Decimal::ZERO;
        let better = match &best {
            None => true,
            Some(best) => match (pays(&candidate), pays(best)) {
                (true, true) => candidate.profit > best.profit,
                (false, false) => candidate.edge > best.edge,
                (mine, _) => mine,
            },
        };
        if better {
            best = Some(candidate);
        }
    }
    best
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Phase {
    /// Recorded only (not live).
    Shadow,
    /// First leg sent; waiting for its IOC to finish.
    First,
    /// Second leg being sent / re-sent for what the first filled.
    Hedging,
    Done,
    /// The first leg filled nothing.
    Missed,
    /// Part (or all) of the first leg couldn't be hedged; held to settlement.
    Unhedged,
}

impl Phase {
    pub(super) fn label(self) -> &'static str {
        match self {
            Phase::Shadow => "SHADOW",
            Phase::First => "FIRST LEG",
            Phase::Hedging => "HEDGING",
            Phase::Done => "DONE",
            Phase::Missed => "MISSED",
            Phase::Unhedged => "UNHEDGED",
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct BoxTrade {
    pub(super) desk: Desk,
    pub(super) at_ms: i64,
    pub(super) series: String,
    pub(super) close_ms: i64,
    pub(super) candidate: Candidate,
    /// Index into `candidate.legs` of the leg sent first.
    pub(super) first: usize,
    pub(super) first_id: Option<String>,
    pub(super) first_filled: i64,
    pub(super) hedge_ids: Vec<String>,
    /// When the last hedge order was sent.
    pub(super) hedge_ms: i64,
    /// When the box reached DONE, MISSED or UNHEDGED.
    pub(super) ended_ms: i64,
    pub(super) tries: u32,
    pub(super) phase: Phase,
    pub(super) note: String,
    /// SCAN: what was seen at the start (the index move, each leg's quote age), journaled.
    pub(super) context: serde_json::Value,
    /// SCAN, not live: what its two orders would have met (None for the box and live trades).
    pub(super) shadow: Option<super::scan::ShadowRun>,
}

impl BoxTrade {
    pub(super) fn second(&self) -> &Leg {
        &self.candidate.legs[1 - self.first]
    }

    pub(super) fn live(&self) -> bool {
        self.phase != Phase::Shadow
    }

    pub(super) fn in_flight(&self) -> bool {
        matches!(self.phase, Phase::First | Phase::Hedging)
    }
}

/// The hour's ladder for one coin.
struct LadderSet {
    close_ms: i64,
    ladder_series: String,
    markets: Vec<MarketMeta>,
    /// The 15-minute strike the watch list was chosen around, and the chosen markets.
    around: Option<Decimal>,
    /// How many ladder markets the watch list was chosen from (a fuller list re-chooses).
    chosen_from: usize,
    watched: Vec<MarketMeta>,
    /// Ticker → (paused, when) from the websocket: outranks REST reads for WS_WINS_MS.
    ws_paused: BTreeMap<String, (bool, i64)>,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct BoxRow {
    pub coin: String,
    pub close: String,
    pub strike: String,
    pub watched: String,
    pub best: String,
    pub edge: String,
    pub size: String,
    pub state: String,
    pub tone: String,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct BoxTradeRow {
    pub time: String,
    pub coin: String,
    pub pair: String,
    pub size: String,
    pub first: String,
    pub second: String,
    pub state: String,
    pub locked: String,
    pub tone: String,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct BoxView {
    pub rows: Vec<BoxRow>,
    pub trades: Vec<BoxTradeRow>,
    pub summary: String,
    pub settings: String,
}

pub struct Boxes {
    pub cfg: BoxConfig,
    /// 15-minute series → its coin's ladder for the coming hourly close.
    sets: BTreeMap<String, LadderSet>,
    /// Watched ladder ticker → its book (None = dark until a snapshot) and receive time.
    books: BTreeMap<String, (Option<Book>, i64)>,
    pub(super) trades: VecDeque<BoxTrade>,
    rows: BTreeMap<String, BoxRow>,
    evaluated_ms: BTreeMap<String, i64>,
    counted_second: BTreeMap<String, i64>,
    day: i64,
    day_boxes: u32,
}

impl Boxes {
    pub fn new(cfg: BoxConfig) -> Self {
        Self {
            cfg,
            sets: BTreeMap::new(),
            books: BTreeMap::new(),
            trades: VecDeque::new(),
            rows: BTreeMap::new(),
            evaluated_ms: BTreeMap::new(),
            counted_second: BTreeMap::new(),
            day: 0,
            day_boxes: 0,
        }
    }

    /// Every watched ladder book goes dark (resubscribe, disconnect).
    pub fn books_dark(&mut self) {
        for (book, _) in self.books.values_mut() {
            *book = None;
        }
    }

    /// A box is sending or waiting on orders that involve `ticker` (Mode L stays out:
    /// its maker order could meet the box's IOC — Kalshi cancels a self-crossing taker).
    pub fn busy_on(&self, ticker: &str) -> bool {
        self.trades.iter().any(|trade| trade.in_flight() && trade.candidate.legs.iter().any(|leg| leg.ticker == ticker))
    }

    /// The ladder strikes the box watches for `series` (SCAN leaves the pairs of these
    /// with the 15-minute market to the box while the box is live).
    pub fn watched_tickers(&self, series: &str) -> Vec<&str> {
        self.sets.get(series).map(|set| set.watched.iter().map(|market| market.ticker.as_str()).collect()).unwrap_or_default()
    }

    /// A watched ladder market paused or resumed (lifecycle).
    pub fn set_paused(&mut self, ticker: &str, paused: bool, now: i64) -> bool {
        let mut found = false;
        for set in self.sets.values_mut() {
            let mut here = false;
            for market in set.watched.iter_mut().chain(set.markets.iter_mut()).filter(|market| market.ticker == ticker) {
                market.status = if paused { "paused".into() } else { "active".into() };
                here = true;
            }
            if here {
                set.ws_paused.insert(ticker.to_owned(), (paused, now));
            }
            found |= here;
        }
        found
    }

    /// Ladder tickers the websocket should stream.
    pub fn tickers(&self, now: i64) -> Vec<String> {
        self.sets.values().filter(|set| now < set.close_ms).flat_map(|set| set.watched.iter().map(|market| market.ticker.clone())).collect()
    }

    /// A watched ladder strike's book and when its last frame came (SCAN takes it for a
    /// contract it starts watching while the subscription stays as it is).
    pub fn book_of(&self, ticker: &str) -> Option<(&Book, i64)> {
        let (book, at) = self.books.get(ticker)?;
        Some((book.as_ref()?, *at))
    }

    /// Gives every watched strike whose book is dark the book `from` holds of it (SCAN's:
    /// both desks get every frame of a market both watch). Before SCAN, a newly watched
    /// strike always changed the subscription and so brought its snapshot; with SCAN
    /// already streaming it, nothing is sent again.
    pub fn adopt_books<'a>(&mut self, from: impl Fn(&str) -> Option<(&'a Book, i64)>) {
        for market in self.sets.values().flat_map(|set| set.watched.iter()) {
            if self.books.get(&market.ticker).is_none_or(|(book, _)| book.is_none()) {
                if let Some((book, at)) = from(&market.ticker) {
                    self.books.insert(market.ticker.clone(), (Some(book.clone()), at));
                }
            }
        }
    }

    fn watched(&self, ticker: &str) -> Option<&MarketMeta> {
        self.sets.values().flat_map(|set| set.watched.iter()).find(|market| market.ticker == ticker)
    }

    /// A ladder book frame. Returns None when `ticker` isn't watched, else whether the
    /// book went bad (a fresh snapshot is needed).
    pub fn on_snapshot(&mut self, ticker: &str, yes: &[(i64, i64)], no: &[(i64, i64)], recv_ms: i64) -> Option<bool> {
        self.watched(ticker)?;
        let slot = self.books.entry(ticker.to_owned()).or_insert((None, 0));
        match Book::from_snapshot(yes, no) {
            Ok(book) if !book.crossed() => {
                *slot = (Some(book), recv_ms);
                Some(false)
            }
            _ => {
                slot.0 = None;
                Some(true)
            }
        }
    }

    pub fn on_delta(&mut self, ticker: &str, yes_side: bool, price: i64, delta: i64, recv_ms: i64) -> Option<bool> {
        self.watched(ticker)?;
        let slot = self.books.entry(ticker.to_owned()).or_insert((None, 0));
        let Some(book) = slot.0.as_mut() else { return Some(false) };
        if book.apply(yes_side, price, delta).is_ok() && !book.crossed() {
            slot.1 = recv_ms;
            Some(false)
        } else {
            slot.0 = None;
            Some(true)
        }
    }
}

impl Engine {
    /// A watched ladder market and its book (for `place()`).
    pub(super) fn box_ladder(&self, ticker: &str) -> Option<(&MarketMeta, Option<&Book>)> {
        let meta = self.boxes.watched(ticker)?;
        Some((meta, self.boxes.books.get(ticker).and_then(|(book, _)| book.as_ref())))
    }

    /// Discovery read a ladder's event for `close_ms`.
    pub(super) fn box_ladders(&mut self, ladder: &str, close_ms: i64, result: Result<Vec<MarketMeta>, String>, now: i64) {
        let Ok(markets) = result else { return };
        if now >= close_ms {
            return;
        }
        let series = BoxConfig::fifteen_of(ladder);
        let fresh = || LadderSet { close_ms, ladder_series: ladder.to_owned(), markets: Vec::new(), around: None, chosen_from: 0, watched: Vec::new(), ws_paused: BTreeMap::new() };
        let set = self.boxes.sets.entry(series).or_insert_with(fresh);
        if set.close_ms != close_ms {
            *set = fresh();
        }
        // An empty or much shorter re-read is a bad read, not the event shrinking (
        // it emptied the watch list mid-box).
        if markets.len() * 2 < set.markets.len() || markets.is_empty() {
            return;
        }
        let mut markets = markets;
        // A websocket pause or resume outranks a REST record for WS_WINS_MS (the record
        // may predate it).
        for market in &mut markets {
            if let Some((paused, _)) = set.ws_paused.get(&market.ticker).filter(|(_, at)| now - at < crate::market::identity::WS_WINS_MS) {
                market.status = if *paused { "paused".into() } else { "active".into() };
            }
        }
        // A refresh keeps the watch list and updates its records (status).
        for watched in &mut set.watched {
            if let Some(fresh) = markets.iter().find(|market| market.ticker == watched.ticker) {
                *watched = fresh.clone();
            }
        }
        set.markets = markets;
    }

    /// The 15-minute window closing on the set's hour, its strike when the rule is "≥".
    pub(super) fn box_window(&self, series: &str, close_ms: i64) -> Option<(&crate::market::identity::Window, Option<Decimal>)> {
        let window = self.lanes.iter().find(|lane| lane.series == series)?.current.as_ref().filter(|window| window.meta.close_ms == close_ms)?;
        let strike = window.meta.floor_strike.filter(|_| window.meta.strike_type.as_deref() == Some("greater_or_equal"));
        Some((window, strike))
    }

    /// The 15-minute book's top without Mode L's own resting orders (never trade with
    /// ourselves).
    pub(super) fn box_fifteen_top(&self, window: &crate::market::identity::Window) -> Top {
        let (mut own_bids, mut own_asks) = (Vec::new(), Vec::new());
        for order in self.trading.orders.list.iter().filter(|order| order.ticker == window.meta.ticker && order.state == State::Resting && order.client_id.starts_with(MODE_L_PREFIX)) {
            let own = (order.yes_price, (order.count - order.filled).max(0));
            if order.bid {
                own_bids.push(own);
            } else {
                own_asks.push(own);
            }
        }
        let book = window.book.as_ref();
        (book.and_then(|book| book.best_bid_without(&own_bids)), book.and_then(|book| book.best_ask_without(&own_asks)))
    }

    /// Signed contracts (YES +, NO −) that the box's, SCAN's and PICKUP's orders bought on
    /// `ticker` (Mode L doesn't count them as its own position).
    pub(super) fn other_desk_contracts(&self, ticker: &str) -> i64 {
        self.trading
            .orders
            .list
            .iter()
            .filter(|order| order.ticker == ticker && [BOX_PREFIX, SCAN_PREFIX, PICKUP_PREFIX].iter().any(|prefix| order.client_id.starts_with(prefix)))
            .map(|order| if order.bid { order.filled } else { -order.filled })
            .sum()
    }

    /// One desk's trades.
    pub(super) fn desk_trades(&self, desk: Desk) -> &VecDeque<BoxTrade> {
        match desk {
            Desk::Box => &self.boxes.trades,
            Desk::Scan => &self.scan.trades,
        }
    }

    fn desk_trades_mut(&mut self, desk: Desk) -> &mut VecDeque<BoxTrade> {
        match desk {
            Desk::Box => &mut self.boxes.trades,
            Desk::Scan => &mut self.scan.trades,
        }
    }

    /// (hedge orders per trade, dollars a pair may lose to finish its hedge).
    fn desk_hedging(&self, desk: Desk) -> (u32, Decimal) {
        match desk {
            Desk::Box => (self.boxes.cfg.hedge_tries, self.boxes.cfg.hedge_loss),
            Desk::Scan => (self.scan.cfg.hedge_tries, self.scan.cfg.hedge_loss),
        }
    }

    /// A two-leg trade of either desk is sending or waiting on orders: one at a time
    /// across coins and desks, or two first legs could leave the second legs short of cash.
    pub(super) fn pair_in_flight(&self) -> Option<&BoxTrade> {
        self.boxes.trades.iter().chain(&self.scan.trades).find(|trade| trade.in_flight())
    }

    /// When the latest live two-leg trade of either desk started or ended.
    pub(super) fn last_live_pair_ms(&self) -> Option<i64> {
        self.boxes.trades.iter().chain(&self.scan.trades).filter(|trade| trade.live()).map(|trade| trade.at_ms.max(trade.ended_ms)).max()
    }

    /// Clock tick: drop closed hours, choose strikes once the 15-minute strike is known,
    /// evaluate every coin, move every box in flight along.
    pub(super) fn box_clock(&mut self, now: i64) {
        let today = now.div_euclid(86_400_000);
        if today != self.boxes.day {
            self.boxes.day = today;
            self.boxes.day_boxes = 0;
        }
        let closed: Vec<String> = self.boxes.sets.iter().filter(|(_, set)| now >= set.close_ms).map(|(series, _)| series.clone()).collect();
        for series in closed {
            if let Some(set) = self.boxes.sets.remove(&series) {
                for market in &set.watched {
                    self.boxes.books.remove(&market.ticker);
                }
            }
            self.boxes.rows.remove(&series);
        }
        let series: Vec<String> = self.boxes.sets.keys().cloned().collect();
        for series in series {
            let (close_ms, around, chosen_from, listed) = {
                let set = &self.boxes.sets[&series];
                (set.close_ms, set.around, set.chosen_from, set.markets.len())
            };
            let strike = self.box_window(&series, close_ms).and_then(|(_, strike)| strike);
            // Chosen once the strike is known (again if the ladder list grew), and
            // only before T−3 min.
            let due = now < close_ms - CHOOSE_BEFORE_MS;
            if let Some(k15) = strike.filter(|k15| due && (around != Some(*k15) || chosen_from != listed)) {
                let neighbors = self.boxes.cfg.neighbors;
                let set = self.boxes.sets.get_mut(&series).expect("listed above");
                let chosen = choose_strikes(&set.markets, k15, neighbors);
                let changed = chosen.iter().map(|market| &market.ticker).ne(set.watched.iter().map(|market| &market.ticker));
                set.around = Some(k15);
                set.chosen_from = listed;
                if changed {
                    set.watched = chosen;
                    let watched: Vec<String> = set.watched.iter().map(|market| market.ticker.clone()).collect();
                    self.boxes.books.retain(|ticker, _| !ticker.starts_with(&set.ladder_series) || watched.contains(ticker));
                    self.log.push(format!("Box {}: watching ladder strikes {} around the 15-minute strike {k15}.", short(&series), watched.join(", ")));
                }
            }
            self.box_evaluate(&series, now);
        }
        self.box_advance_all(now);
    }

    /// A book changed: re-evaluate the coin it belongs to (at most 10 times a second).
    pub(super) fn box_on_book(&mut self, ticker: &str, now: i64) {
        let series = self
            .boxes
            .sets
            .iter()
            .find(|(series, set)| set.watched.iter().any(|market| market.ticker == ticker) || ticker.starts_with(&format!("{series}-")))
            .map(|(series, _)| series.clone());
        let Some(series) = series else { return };
        if self.boxes.evaluated_ms.get(&series).is_some_and(|at| now - at < 100) {
            return;
        }
        self.box_evaluate(&series, now);
    }

    /// After every order result: move boxes in flight along at once (the second leg
    /// goes out as soon as the first leg's IOC is answered).
    pub(super) fn box_after_exec(&mut self, now: i64) {
        self.box_advance_all(now);
    }

    fn box_evaluate(&mut self, series: &str, now: i64) {
        self.boxes.evaluated_ms.insert(series.to_owned(), now);
        let Some(set) = self.boxes.sets.get(series) else { return };
        let close = set.close_ms;
        let watched_text = set.watched.iter().filter_map(|market| market.floor_strike).map(|strike| strike.to_string()).collect::<Vec<_>>().join(" · ");
        let mut row = BoxRow { coin: short(series), close: format!("{} UTC", hms(close)), watched: watched_text, ..BoxRow::default() };
        let (state, candidate) = self.box_find(series, close, now);
        if let Some(candidate) = &candidate {
            row.best = describe_pair(candidate);
            row.edge = format!("{:+.4} / pair", candidate.edge);
            row.size = format!("{} (depth {})", fmt_qty(candidate.count), fmt_qty(candidate.legs[0].depth.min(candidate.legs[1].depth)));
        }
        row.strike = self.box_window(series, close).and_then(|(_, strike)| strike).map(|strike| strike.to_string()).unwrap_or_else(|| "not posted".into());
        let state = match (state, candidate) {
            (None, Some(candidate)) => self.box_fire(series, close, candidate, now),
            (Some(gate), _) => gate,
            (None, None) => "no ladder quote".into(),
        };
        row.tone = if state.starts_with("BOX") || state.starts_with("WOULD") {
            "live".into()
        } else if state.starts_with("locked") || state.starts_with("box in flight") {
            "waiting".into()
        } else {
            "dark".into()
        };
        let second = now / 1000;
        if self.boxes.counted_second.get(series) != Some(&second) {
            self.boxes.counted_second.insert(series.to_owned(), second);
            self.journal.note(
                "box_eval",
                serde_json::json!({"series": series, "close_ms": close, "strike": row.strike, "best": row.best, "edge": row.edge, "size": row.size, "state": state}),
            );
        }
        row.state = state;
        self.boxes.rows.insert(series.to_owned(), row);
    }

    /// The first failing gate, or none; and the best pair on offer.
    fn box_find(&self, series: &str, close: i64, now: i64) -> (Option<String>, Option<Candidate>) {
        let Some(set) = self.boxes.sets.get(series) else { return (Some("no ladder".into()), None) };
        let Some((window, strike)) = self.box_window(series, close) else {
            return (Some("the 15-minute window closing on the hour isn't live".into()), None);
        };
        let Some(k15) = strike else { return (Some("15-minute strike not posted".into()), None) };
        if set.watched.is_empty() {
            return (Some("choosing ladder strikes".into()), None);
        }
        let step = self.trading.ledger.step.step;
        let controls = &self.trading.controls;
        // Cash Mode L may spend between the box's two legs stays out of the box's sizing.
        let reserve = if controls.on && controls.mode_l { controls.funds } else { Decimal::ZERO };
        let cap = self.boxes.cfg.max_funds.map_or(controls.funds, |cap| cap.min(controls.funds));
        let funds = match self.trading.shards.as_ref().map(|balance| balance.for_shard(2)) {
            Some(cash) => cap.min(cash - reserve).max(Decimal::ZERO),
            None => cap,
        };
        // Both legs count toward the order-group fuse (contracts matched per rolling 15 s,
        // every bot order): a box takes at most half of what's left, less a margin.
        let recent: i64 = self.trading.ledger.fills.iter().filter(|booked| now - booked.fill.ts_ms < 15_000).map(|booked| booked.fill.count).sum();
        let max_count = ((self.trading.fuse_limit * 100 - recent) / 2 - 500).min(self.trading.fuse_limit * 100 / 4).max(0);
        let (bid, ask) = self.box_fifteen_top(window);
        let fifteen = Quote { meta: &window.meta, bid, ask, model: self.fee_model(&window.meta.ticker) };
        let ladders: Vec<Quote> = set
            .watched
            .iter()
            .filter(|market| market.status == "active")
            .filter_map(|market| {
                let book = self.boxes.books.get(&market.ticker)?.0.as_ref()?;
                Some(Quote { meta: market, bid: book.best_bid(), ask: book.best_ask(), model: self.fee_model(&market.ticker) })
            })
            .collect();
        let candidate = best_box(k15, &fifteen, &ladders, funds, max_count, self.boxes.cfg.hedge_loss, step);
        let gate = if now > close - self.boxes.cfg.stop_seconds * 1000 {
            Some(format!("inside the last {} s", self.boxes.cfg.stop_seconds))
        } else if window.paused || self.exchange.trading_active == Some(false) {
            Some("trading paused".into())
        } else if window.book.is_none() {
            Some("15-minute book dark".into())
        } else if now - self.last_book_frame_ms > BOOK_FRESH_MS {
            Some("book stream silent".into())
        } else if ladders.is_empty() {
            Some("ladder books dark".into())
        } else {
            match &candidate {
                None => Some("no ladder quote".into()),
                Some(candidate) if candidate.edge <= Decimal::ZERO => Some(format!("no box ({:+.4} / pair)", candidate.edge)),
                Some(candidate) if candidate.count < 1 => Some(format!("box {:+.4} / pair, but its size rounds to 0 (FUNDS, cash, depth)", candidate.edge)),
                Some(candidate) if candidate.profit < self.boxes.cfg.min_profit * qty_decimal(candidate.count) => {
                    Some(format!("box below the bar ({:+.4} / pair < {})", candidate.edge, usd(self.boxes.cfg.min_profit)))
                }
                // Our own IOC could meet an order of ours resting there (Kalshi cancels a
                // self-crossing taker); only Mode L pulls its own, so none may rest at start.
                Some(candidate) if candidate.legs.iter().any(|leg| self.trading.orders.list.iter().any(|order| order.ticker == leg.ticker && order.state.is_open() && !order.ioc)) => {
                    Some("an order of ours rests on one of the pair's markets".into())
                }
                Some(_) => None,
            }
        };
        (gate, candidate)
    }

    /// Every rail for a new box on `series`; Ok(live) or the reason not.
    fn box_rails(&self, series: &str, close: i64, now: i64) -> Result<bool, String> {
        let controls = &self.trading.controls;
        let live = controls.on && controls.boxes && !controls.disabled_series.iter().any(|off| off == series) && !controls.kill;
        // One box in flight at a time, across coins (and SCAN's pairs): two first legs
        // at once could leave the second legs short of cash.
        if let Some(busy) = self.pair_in_flight() {
            return Err(if busy.series == series { "box in flight".into() } else { format!("box in flight on {}", short(&busy.series)) });
        }
        let mine = self.boxes.trades.iter().filter(|trade| trade.series == series && trade.close_ms == close && trade.live() == live);
        let count = mine.clone().count() as u32;
        if count >= self.boxes.cfg.max_per_close {
            return Err(format!("locked — {count} boxes this hour (max)"));
        }
        if mine.clone().any(|trade| now - trade.at_ms < SPACING_MS) {
            return Err("locked — spacing between boxes".into());
        }
        if live {
            if self.boxes.day_boxes >= self.boxes.cfg.max_per_day {
                return Err(format!("locked — {} boxes today (max)", self.boxes.day_boxes));
            }
            if self.mode_l_loss_stopped() {
                return Err("locked — daily loss stop reached (or today's P&L unknown)".into());
            }
            if self.trading.shards.is_none() {
                return Err("locked — shard cash not read yet".into());
            }
            // Sized from a balance read after the previous box spent (a box right
            // after another sized from the old balance and couldn't afford its hedge).
            let last = self.last_live_pair_ms();
            let read = self.trading.shards_ms;
            if last.is_some_and(|last| read <= last) {
                return Err("locked — waiting for a balance read after the last box".into());
            }
        }
        Ok(live)
    }

    fn box_fire(&mut self, series: &str, close: i64, candidate: Candidate, now: i64) -> String {
        let live = match self.box_rails(series, close, now) {
            Ok(live) => live,
            Err(reason) => return reason,
        };
        let first = candidate.first;
        let mut trade = BoxTrade {
            desk: Desk::Box,
            context: serde_json::Value::Null,
            shadow: None,
            at_ms: now,
            series: series.to_owned(),
            close_ms: close,
            candidate: candidate.clone(),
            first,
            first_id: None,
            first_filled: 0,
            hedge_ids: Vec::new(),
            hedge_ms: 0,
            ended_ms: 0,
            tries: 0,
            phase: Phase::Shadow,
            note: String::new(),
        };
        let pair = describe_pair(&candidate);
        if !live {
            self.box_record(trade, &format!("Box would fire (shadow): {pair} · {} pairs · locks {}", fmt_qty(candidate.count), usd(candidate.profit)));
            return "WOULD BOX (shadow)".into();
        }
        let leg = &candidate.legs[first];
        let request = ManualOrder {
            ticker: leg.ticker.clone(),
            action: Action::Buy,
            outcome: if leg.yes { Outcome::Yes } else { Outcome::No },
            price: fmt_px(leg.price),
            count: fmt_qty(candidate.count),
            taker: true,
            expires_ms: None,
        };
        match self.place(request, "box", false, now) {
            Ok((_, Some(client_id))) => {
                trade.first_id = Some(client_id);
                trade.phase = Phase::First;
                self.boxes.day_boxes += 1;
                self.box_record(trade, &format!("Box FIRED: {pair} · {} pairs · locks {} · first leg {}", fmt_qty(candidate.count), usd(candidate.profit), leg.ticker));
                "BOX FIRED".into()
            }
            Ok((_, None)) => "box order not sent".into(),
            Err(reason) => format!("locked — box order refused: {reason}"),
        }
    }

    pub(super) fn box_record(&mut self, trade: BoxTrade, text: &str) {
        self.log.push(text.to_owned());
        self.box_journal(&trade, "start");
        let trades = self.desk_trades_mut(trade.desk);
        trades.push_back(trade);
        while trades.len() > KEEP_TRADES {
            trades.pop_front();
        }
    }

    pub(super) fn box_journal(&self, trade: &BoxTrade, what: &str) {
        let legs: Vec<serde_json::Value> = trade
            .candidate
            .legs
            .iter()
            .map(|leg| {
                let mut note = serde_json::json!({"ticker": leg.ticker, "side": if leg.yes { "yes" } else { "no" }, "price": fmt_px(leg.price), "depth": fmt_qty(leg.depth)});
                // (The box's own note keeps the fields it always had.)
                if trade.desk == Desk::Scan {
                    note["contract"] = serde_json::json!(leg.label);
                }
                note
            })
            .collect();
        let mut note = serde_json::json!({
            "what": what, "series": trade.series, "close_ms": trade.close_ms, "phase": trade.phase.label(), "note": trade.note,
            "kind": format!("{:?}", trade.candidate.kind), "k_ladder": trade.candidate.k_ladder.to_string(), "legs": legs,
            "count": fmt_qty(trade.candidate.count), "profit": trade.candidate.profit.to_string(), "edge": trade.candidate.edge.to_string(),
            "first": trade.first, "first_id": trade.first_id, "first_filled": fmt_qty(trade.first_filled), "hedge_ids": trade.hedge_ids, "tries": trade.tries,
        });
        match trade.desk {
            Desk::Box => self.journal.note("box_trade", note),
            Desk::Scan => {
                note["hedge_limit"] = serde_json::json!(trade.candidate.hedge_limit.map(fmt_px));
                note["seen"] = trade.context.clone();
                note["shadow"] = serde_json::json!(trade.shadow.as_ref().map(|shadow| shadow.describe()));
                note["shadow_run"] = serde_json::json!(trade.shadow.as_ref().map(|shadow| shadow.detail()));
                self.journal.note("scan_trade", note);
            }
        }
    }

    /// Filled count and whether the order is still open (None: not found).
    fn box_order(&self, client_id: &str) -> Option<(i64, bool)> {
        self.trading.orders.list.iter().find(|order| order.client_id == client_id).map(|order| (order.filled, order.state.is_open()))
    }

    fn box_advance_all(&mut self, now: i64) {
        for desk in [Desk::Box, Desk::Scan] {
            for index in 0..self.desk_trades(desk).len() {
                if self.desk_trades(desk)[index].in_flight() {
                    self.box_advance(desk, index, now);
                }
            }
        }
    }

    fn box_advance(&mut self, desk: Desk, index: usize, now: i64) {
        let trade = self.desk_trades(desk)[index].clone();
        let (hedge_tries, _) = self.desk_hedging(desk);
        let mut next = trade.clone();
        let closing = now >= trade.close_ms - HEDGE_STOP_MS;
        match trade.phase {
            Phase::First => {
                // An IOC's answer is final; one Kalshi hasn't given in 15 s (or by T−3 s) is
                // not waited for (an unresolved order held the lock forever).
                let late = closing || now - trade.at_ms > ANSWER_WAIT_MS;
                match trade.first_id.as_deref().and_then(|id| self.box_order(id)) {
                    Some((_, true)) | None if !late => return,
                    Some((filled, open)) if filled > 0 => {
                        next.first_filled = filled;
                        next.phase = Phase::Hedging;
                        if open {
                            next.note = "first leg unconfirmed after 15 s — hedging what it filled".into();
                        }
                    }
                    Some((_, false)) => {
                        next.phase = Phase::Missed;
                        next.note = "first leg filled nothing — nothing held".into();
                    }
                    _ => {
                        next.phase = Phase::Unhedged;
                        next.note = "first leg unanswered after 15 s — check POSITIONS (Kalshi's record)".into();
                    }
                }
            }
            Phase::Hedging => {
                // Fills of the first leg reported late (a reconnect's catch-up) are hedged too.
                if let Some((filled, _)) = trade.first_id.as_deref().and_then(|id| self.box_order(id)) {
                    next.first_filled = next.first_filled.max(filled);
                }
                let trade = next.clone();
                let pending = trade.hedge_ids.last().and_then(|id| self.box_order(id)).is_some_and(|(_, open)| open);
                if pending && !closing && now - trade.hedge_ms <= ANSWER_WAIT_MS {
                    return; // the last hedge's answer is due
                }
                let hedged: i64 = trade.hedge_ids.iter().filter_map(|id| self.box_order(id)).map(|(filled, _)| filled).sum();
                let remainder = trade.first_filled - hedged;
                let first_open = trade.first_id.as_deref().and_then(|id| self.box_order(id)).is_some_and(|(_, open)| open);
                if remainder <= 0 && first_open && !closing && now - trade.at_ms < FIRST_FINAL_MS {
                    // Fully hedged so far, but the first leg's answer isn't final: more of
                    // it may still be reported (past Kalshi's ~1-minute lookup cycle the box
                    // ends, so it never holds the locks for the rest of the window).
                    next.note = format!("hedged {} so far — waiting for the first leg's final answer", fmt_qty(trade.first_filled));
                } else if remainder <= 0 {
                    next.phase = Phase::Done;
                    next.note = if first_open {
                        format!("hedged {} pairs; the first leg is still unconfirmed — check POSITIONS", fmt_qty(trade.first_filled))
                    } else {
                        format!("hedged {} pairs", fmt_qty(trade.first_filled))
                    };
                } else if pending || trade.tries >= hedge_tries || closing {
                    next.phase = Phase::Unhedged;
                    next.note = format!(
                        "{} of {} unhedged after {} tries{} — held to settlement",
                        fmt_qty(remainder),
                        fmt_qty(trade.first_filled),
                        trade.tries,
                        if pending { " (the last one unanswered)" } else { "" }
                    );
                } else if now - trade.hedge_ms >= HEDGE_SPACING_MS {
                    self.box_hedge(&mut next, remainder, now);
                }
            }
            _ => return,
        }
        if matches!(next.phase, Phase::Done | Phase::Missed | Phase::Unhedged) && next.ended_ms == 0 {
            next.ended_ms = now;
        }
        if next.phase != trade.phase || next.tries != trade.tries || next.note != trade.note || next.first_filled != trade.first_filled {
            if next.phase != trade.phase {
                self.log.push(format!("{} {} {}: {}{}", desk.name(), short(&next.series), next.phase.label(), describe_pair(&next.candidate), if next.note.is_empty() { String::new() } else { format!(" — {}", next.note) }));
                self.box_journal(&next, "phase");
            }
            let hedging_now = next.phase == Phase::Hedging && trade.phase == Phase::First;
            self.desk_trades_mut(desk)[index] = next;
            // A new phase may act at once (the hedge right after the first leg's answer).
            if hedging_now {
                self.box_advance(desk, index, now);
            }
        }
    }

    /// The price a hedge of `remainder` pairs may pay: the remainder's own limit (a pair
    /// losing at most the desk's hedge allowance), never above the limit sizing budgeted
    /// for (a small remainder whose own limit fails on rounding alone still hedges there).
    pub(super) fn hedge_price(&self, trade: &BoxTrade, remainder: i64) -> Option<i64> {
        let step = self.trading.ledger.step.step;
        let (first, second) = (&trade.candidate.legs[trade.first], trade.second());
        let (_, loss) = self.desk_hedging(trade.desk);
        let own = hedge_limit(remainder, (&first.model, first.price), (&second.model, &second.ranges, second.yes), second.price, loss, step);
        match (own, trade.candidate.hedge_limit) {
            (Some(own), Some(sized)) => Some(own.min(sized)),
            (own, sized) => own.or(sized),
        }
    }

    /// What the two-leg trades in flight may still send as hedges: (contracts of either
    /// desk, the dollars SCAN's would cost at their limits). A first leg not yet
    /// answered may fill whole; a hedge order already out is counted as an order. The
    /// options' fuse room and cash leave this alone (PICKUP could
    /// spend what a waiting SCAN hedge needed; the box's own is inside the main reserve).
    pub(super) fn hedges_owed(&self) -> (i64, Decimal) {
        let step = self.trading.ledger.step.step;
        let (mut contracts, mut scan_cash) = (0, Decimal::ZERO);
        let order = |id: &String| self.trading.orders.list.iter().find(|order| &order.client_id == id);
        for trade in self.boxes.trades.iter().chain(&self.scan.trades).filter(|trade| trade.in_flight()) {
            // While the first leg's order is open (unanswered, or its answer late) it may
            // still fill whole; after that, what it filled.
            let first_open = trade.first_id.as_ref().and_then(order).is_some_and(|order| order.state.is_open());
            let planned = if trade.phase == Phase::First || first_open { trade.candidate.count } else { trade.first_filled };
            // A hedge order still out may fill whole; an answered one covers what it
            // filled (booked or not), and the rest of it is owed again.
            let out: i64 = trade.hedge_ids.iter().filter_map(order).map(|order| if order.state.is_open() { order.count } else { order.filled }).sum();
            let owed = (planned - out).max(0);
            contracts += owed;
            if trade.desk == Desk::Scan && owed > 0 {
                let second = trade.second();
                let limit = trade.candidate.hedge_limit.unwrap_or(second.price);
                scan_cash += crate::venue::fees::worst_debit(&second.model, true, qty_decimal(owed), crate::units::px_decimal(limit), step);
            }
        }
        (contracts, scan_cash)
    }

    /// Sends the second leg for `remainder` pairs at the hedge limit (a pair losing at
    /// most `hedge_loss`), when the market offers that price; otherwise waits for it.
    fn box_hedge(&mut self, trade: &mut BoxTrade, remainder: i64, now: i64) {
        let second = trade.second().clone();
        let (hedge_tries, loss) = self.desk_hedging(trade.desk);
        let Some(limit) = self.hedge_price(trade, remainder) else {
            trade.note = format!("no second-leg price within {} a pair of break-even", usd(loss));
            trade.tries = hedge_tries;
            return;
        };
        // Kalshi cancels a taker that would cross our own resting order: wait for a Mode L
        // order there (Mode L stays out of this market while the box hedges, and pulls
        // it). No other order of ours rested there when the box started.
        if self.trading.orders.list.iter().any(|order| order.ticker == second.ticker && order.state.is_open() && order.client_id.starts_with(MODE_L_PREFIX)) {
            trade.note = "waiting for Mode L's order on the second leg's market to be pulled".into();
            return;
        }
        // The second market's price on our side now.
        let window = self.lanes.iter().filter_map(|lane| lane.current.as_ref()).find(|window| window.meta.ticker == second.ticker);
        let (bid, ask) = match window {
            Some(window) => self.box_fifteen_top(window),
            None => {
                let market = match trade.desk {
                    Desk::Box => self.box_ladder(&second.ticker),
                    Desk::Scan => self.scan_market(&second.ticker),
                };
                let book = market.and_then(|(_, book)| book);
                (book.and_then(Book::best_bid), book.and_then(Book::best_ask))
            }
        };
        let top = if second.yes { ask.map(|(price, _)| price) } else { bid.map(|(price, _)| PIPS - price) };
        if top.is_none_or(|price| price > limit) {
            trade.note = format!("waiting for the second leg at ≤ {} (now {})", fmt_px(limit), top.map_or("none".into(), fmt_px));
            return;
        }
        let request = ManualOrder {
            ticker: second.ticker.clone(),
            action: Action::Buy,
            outcome: if second.yes { Outcome::Yes } else { Outcome::No },
            price: fmt_px(limit),
            count: fmt_qty(remainder),
            taker: true,
            expires_ms: None,
        };
        trade.tries += 1;
        trade.hedge_ms = now;
        match self.place(request, trade.desk.origins().1, false, now) {
            Ok((_, Some(client_id))) => {
                trade.hedge_ids.push(client_id);
                trade.note = format!("second leg {} at ≤ {} (try {})", fmt_qty(remainder), fmt_px(limit), trade.tries);
            }
            Ok((_, None)) => trade.note = "second leg not sent".into(),
            Err(reason) => trade.note = format!("second leg refused: {reason}"),
        }
    }

    /// One two-leg trade (the box's or SCAN's) as a row of its log.
    pub(super) fn pair_trade_row(&self, trade: &BoxTrade) -> BoxTradeRow {
        let order = |id: &str| self.trading.orders.list.iter().find(|order| order.client_id == id);
        {
            {
                let first = &trade.candidate.legs[trade.first];
                let second = trade.second();
                let side = |leg: &Leg| match trade.candidate.kind {
                    Kind::Scan => format!("{} {} @ {}", leg.label, if leg.yes { "YES" } else { "NO" }, fmt_px(leg.price)),
                    _ => format!("{} {} @ {}", if leg.ticker.contains("15M-") { "15m" } else { "ladder" }, if leg.yes { "YES" } else { "NO" }, fmt_px(leg.price)),
                };
                let first_order = trade.first_id.as_deref().and_then(order);
                let hedges: Vec<_> = trade.hedge_ids.iter().filter_map(|id| order(id)).collect();
                let hedged: i64 = hedges.iter().map(|order| order.filled).sum();
                let spent = first_order.map_or(Decimal::ZERO, |order| order.spent) + hedges.iter().map(|order| order.spent).sum::<Decimal>();
                let locked = match (trade.phase, &trade.shadow) {
                    (Phase::Shadow, Some(shadow)) => shadow.describe(),
                    (Phase::Shadow, None) => format!("would lock {}", usd(trade.candidate.profit)),
                    (Phase::Done, _) => format!("{} (paid {} for {} pairs)", usd(qty_decimal(hedged.min(trade.first_filled)) - spent), usd(spent), fmt_qty(hedged)),
                    (Phase::Unhedged, _) => format!("{} pairs hedged · {} held unhedged", fmt_qty(hedged), fmt_qty(trade.first_filled - hedged)),
                    _ => String::new(),
                };
                BoxTradeRow {
                    time: hms(trade.at_ms),
                    coin: short(&trade.series),
                    pair: match trade.candidate.kind {
                        Kind::LadderYes => format!("ladder YES + 15m NO · K {}", trade.candidate.k_ladder),
                        Kind::FifteenYes => format!("15m YES + ladder NO · K {}", trade.candidate.k_ladder),
                        Kind::Scan => format!("{} + {}", pair_leg(&trade.candidate.legs[0]), pair_leg(&trade.candidate.legs[1])),
                    },
                    size: fmt_qty(trade.candidate.count),
                    first: match first_order {
                        Some(order) => format!("{} → {} filled", side(first), fmt_qty(order.filled)),
                        None if trade.phase == Phase::Shadow => side(first),
                        None => format!("{} → order not found", side(first)),
                    },
                    second: if trade.phase == Phase::Shadow {
                        side(second)
                    } else {
                        format!("{} → {} filled in {} tries", side(second), fmt_qty(hedged), trade.tries)
                    },
                    state: if trade.note.is_empty() { trade.phase.label().into() } else { format!("{} — {}", trade.phase.label(), trade.note) },
                    locked,
                    tone: match trade.phase {
                        Phase::Done => "live".into(),
                        Phase::Unhedged => "dark".into(),
                        _ => "waiting".into(),
                    },
                }
            }
        }
    }

    pub(super) fn box_view(&self) -> BoxView {
        let cfg = &self.boxes.cfg;
        let trades = self.boxes.trades.iter().rev().take(100).map(|trade| self.pair_trade_row(trade)).collect();
        let live: Vec<&BoxTrade> = self.boxes.trades.iter().filter(|trade| trade.live()).collect();
        let count = |phase: Phase| live.iter().filter(|trade| trade.phase == phase).count();
        BoxView {
            rows: self.boxes.rows.values().cloned().collect(),
            trades,
            summary: format!(
                "since start: {} live boxes ({} done · {} missed · {} unhedged) · {} shadow · {} live today of {}",
                live.len(),
                count(Phase::Done),
                count(Phase::Missed),
                count(Phase::Unhedged),
                self.boxes.trades.len() - live.len(),
                self.boxes.day_boxes,
                cfg.max_per_day
            ),
            settings: format!(
                "ladders {} · ≥ {} a pair after fees · T−{} s stop · ±{} strikes · {}/coin/hour · {}/day · {} hedge tries, a pair may lose ≤ {} to hedge · size: both legs within {}",
                cfg.ladders.join(" "),
                usd(cfg.min_profit),
                cfg.stop_seconds,
                cfg.neighbors,
                cfg.max_per_close,
                cfg.max_per_day,
                cfg.hedge_tries,
                usd(cfg.hedge_loss),
                cfg.max_funds.map_or("FUNDS".into(), |cap| format!("min(FUNDS, {})", usd(cap)))
            ),
        }
    }
}

pub(super) fn short(series: &str) -> String {
    series.trim_start_matches("KX").trim_end_matches("15M").to_owned()
}

/// "above 82999.99 NO": one SCAN leg in words.
fn pair_leg(leg: &Leg) -> String {
    format!("{} {}", leg.label, if leg.yes { "YES" } else { "NO" })
}

pub(super) fn describe_pair(candidate: &Candidate) -> String {
    let [ladder, fifteen] = &candidate.legs;
    match candidate.kind {
        Kind::LadderYes => format!("ladder >{} YES {} + 15m NO {}", candidate.k_ladder, fmt_px(ladder.price), fmt_px(fifteen.price)),
        Kind::FifteenYes => format!("15m YES {} + ladder >{} NO {}", fmt_px(fifteen.price), candidate.k_ladder, fmt_px(ladder.price)),
        Kind::Scan => format!("{} {} + {} {}", pair_leg(ladder), fmt_px(ladder.price), pair_leg(fifteen), fmt_px(fifteen.price)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::market::identity::tests::meta;
    use std::str::FromStr;

    fn d(text: &str) -> Decimal {
        Decimal::from_str(text).unwrap()
    }

    fn ladder(strike: &str) -> MarketMeta {
        let mut market = meta(&format!("KXETHD-26OCT0915-T{strike}"), 0, Some(strike));
        market.strike_type = Some("greater".into());
        market.price_ranges = vec![PriceRange { start: 0, end: 10_000, step: 100 }];
        market
    }

    /// A 19:00 ETH box: ladder ">2479.99" YES 0.38 + 15m "≥2480.01"
    /// NO 0.28. Each pair pays $1 whatever ETH settles at. $1 of FUNDS covers the ladder
    /// leg plus the 15m leg at its break-even limit: about one pair.
    #[test]
    fn the_eth_box_sizes_to_funds_and_locks_its_edge() {
        let step = d("0.0001");
        let model = FeeModel::default();
        let l = ladder("2479.99");
        let fifteen = meta("KXETH15M-26OCT091500-00", 0, Some("2480.01"));
        let quotes = [Quote { meta: &l, bid: Some((3_600, 500)), ask: Some((3_800, 12_700)), model: model.clone() }];
        let f = Quote { meta: &fifteen, bid: Some((7_200, 18_700)), ask: Some((7_300, 900)), model: model.clone() };
        let best = best_box(d("2480.01"), &f, &quotes, d("1.00"), 1_000_000, Decimal::ZERO, step).unwrap();
        assert_eq!(best.kind, Kind::LadderYes);
        assert_eq!((best.legs[0].yes, best.legs[0].price, best.legs[1].yes, best.legs[1].price), (true, 3_800, false, 2_800));
        // Per pair: 0.38 + 0.0165 fee + 0.28 + 0.0141 fee + rounding ≈ 0.6906 → edge ≈ 0.309.
        assert!(best.edge > d("0.30") && best.edge < d("0.31"), "{}", best.edge);
        // The ladder leg is thinner (127 < 187): it goes first.
        assert_eq!(best.first, 0);
        // First leg plus the hedge at its break-even limit fit $1 (worst cases); one more
        // hundredth doesn't.
        let debit = |count: i64| {
            let limit = hedge_limit(count, (&model, 3_800), (&model, &[], false), 2_800, Decimal::ZERO, step).unwrap();
            worst_debit(&model, true, qty_decimal(count), d("0.38"), step) + worst_debit(&model, true, qty_decimal(count), px_decimal(limit), step)
        };
        assert!(debit(best.count) <= d("1.00") && debit(best.count + 1) > d("1.00"), "{}", best.count);
        assert!((95..=105).contains(&best.count), "{}", best.count);
        assert_eq!(best.profit, pair_profit(best.count, [(&model, 3_800), (&model, 2_800)], step));
        // The hedge's ceiling is the limit the size was budgeted with.
        assert_eq!(best.hedge_limit, hedge_limit(best.count, (&model, 3_800), (&model, &[], false), 2_800, Decimal::ZERO, step));
    }

    /// K ≥ K15 pairs the other way: 15m YES + ladder NO; K = K15 belongs here (v = K pays
    /// the 15m YES).
    #[test]
    fn a_ladder_strike_at_or_above_k15_pairs_15m_yes_with_ladder_no() {
        let step = d("0.0001");
        let model = FeeModel::default();
        let l = ladder("2480.01");
        let fifteen = meta("KXETH15M-26OCT091500-00", 0, Some("2480.01"));
        let quotes = [Quote { meta: &l, bid: Some((6_000, 300)), ask: Some((6_100, 300)), model: model.clone() }];
        let f = Quote { meta: &fifteen, bid: Some((5_000, 300)), ask: Some((5_100, 300)), model: model.clone() };
        let best = best_box(d("2480.01"), &f, &quotes, d("5.00"), 1_000_000, Decimal::ZERO, step).unwrap();
        assert_eq!(best.kind, Kind::FifteenYes);
        // 15m YES at 0.51 + ladder NO at 1 − 0.60 = 0.40.
        assert_eq!((best.legs[1].yes, best.legs[1].price, best.legs[0].yes, best.legs[0].price), (true, 5_100, false, 4_000));
        assert!(best.edge > Decimal::ZERO);
        assert_eq!(best.count, 300, "capped at the 3-contract depth");
    }

    /// No pair when the prices add to a dollar or more after fees.
    #[test]
    fn a_fair_book_has_no_box() {
        let step = d("0.0001");
        let model = FeeModel::default();
        let l = ladder("2479.99");
        let fifteen = meta("KXETH15M-26OCT091500-00", 0, Some("2480.01"));
        let quotes = [Quote { meta: &l, bid: Some((5_500, 1_000)), ask: Some((5_600, 1_000)), model: model.clone() }];
        let f = Quote { meta: &fifteen, bid: Some((5_400, 1_000)), ask: Some((5_500, 1_000)), model }; // 15m NO 0.46
        let best = best_box(d("2480.01"), &f, &quotes, d("1.00"), 1_000_000, Decimal::ZERO, step).unwrap();
        assert!(best.edge < Decimal::ZERO, "0.56 + 0.46 > 1: {}", best.edge);
    }

    /// With no box on offer, the pair shown is the best edge, not the smallest loss.
    #[test]
    fn without_a_box_the_best_edge_is_shown() {
        let step = d("0.0001");
        let model = FeeModel::default();
        let (below, above) = (ladder("82599.99"), ladder("82699.99"));
        let fifteen = meta("KXBTC15M-26OCT100400-00", 0, Some("82680.75"));
        let quotes = [
            Quote { meta: &below, bid: Some((9_000, 300)), ask: Some((9_100, 3)), model: model.clone() }, // YES 0.91 × 0.03 + NO 0.52: −0.45
            Quote { meta: &above, bid: Some((3_600, 300)), ask: Some((3_700, 300)), model: model.clone() }, // 15m YES 0.50 + NO 0.64: −0.17
        ];
        let f = Quote { meta: &fifteen, bid: Some((4_800, 300)), ask: Some((5_000, 300)), model };
        let best = best_box(d("82680.75"), &f, &quotes, d("1.00"), 1_000_000, Decimal::ZERO, step).unwrap();
        assert_eq!((best.kind, best.k_ladder), (Kind::FifteenYes, d("82699.99")));
    }

    /// The hedge limit is the highest grid price where the pair still breaks even, and
    /// paying one tick more would lose.
    #[test]
    fn the_hedge_limit_is_the_break_even_price() {
        let step = d("0.0001");
        let model = FeeModel::default();
        let grid = vec![PriceRange { start: 0, end: 1_000, step: 10 }, PriceRange { start: 1_000, end: 9_000, step: 100 }, PriceRange { start: 9_000, end: 10_000, step: 10 }];
        // First leg: 1.49 ladder YES at 0.38; second: 15m NO, planned at 0.28.
        let limit = hedge_limit(149, (&model, 3_800), (&model, &grid, false), 2_800, Decimal::ZERO, step).unwrap();
        assert!(pair_profit(149, [(&model, 3_800), (&model, limit)], step) >= Decimal::ZERO);
        assert!(pair_profit(149, [(&model, 3_800), (&model, limit + side_tick(&grid, false, limit))], step) < Decimal::ZERO);
        assert_eq!(limit, 5_800, "0.38 + 0.58 + fees ≈ 0.993; 0.59 would cost more than $1");
        // A planned price that already loses has no limit.
        assert_eq!(hedge_limit(149, (&model, 3_800), (&model, &grid, false), 6_500, Decimal::ZERO, step), None);
    }

    /// The NO side of a tapered grid steps like the YES side mirrored (NO 0.095 is YES
    /// 0.905, whose step is 0.001).
    #[test]
    fn no_side_ticks_mirror_the_yes_grid() {
        let grid = vec![PriceRange { start: 0, end: 1_000, step: 10 }, PriceRange { start: 1_000, end: 9_000, step: 100 }, PriceRange { start: 9_000, end: 10_000, step: 10 }];
        assert_eq!(side_tick(&grid, false, 950), 10);
        assert_eq!(side_tick(&grid, false, 1_000), 100, "NO 0.10 = YES 0.90 → next NO 0.11");
        assert_eq!(side_tick(&grid, true, 9_000), 10, "YES 0.90 → 0.901");
        assert_eq!(side_tick(&grid, true, 8_900), 100, "YES 0.89 → 0.90");
    }

    /// Two strikes below K15 and two at or above it, nearest first.
    #[test]
    fn strikes_are_chosen_around_k15() {
        let markets: Vec<MarketMeta> = ["2419.99", "2439.99", "2459.99", "2479.99", "2499.99", "2519.99", "2539.99"].iter().map(|strike| ladder(strike)).collect();
        let strikes = |k15: &str| choose_strikes(&markets, d(k15), 2).iter().map(|market| market.floor_strike.unwrap().to_string()).collect::<Vec<_>>();
        assert_eq!(strikes("2480.01"), ["2459.99", "2479.99", "2499.99", "2519.99"]);
        assert_eq!(strikes("2479.99"), ["2439.99", "2459.99", "2479.99", "2499.99"], "K = K15 counts as at-or-above");
        assert_eq!(strikes("2400.00"), ["2419.99", "2439.99"]);
    }

    /// Pair sizing never exceeds the cap and fits FUNDS with the hedge priced at its
    /// break-even limit ($5 of cash, ETH 0.38 + 0.28 sized at the planned prices
    /// to 7.23 pairs, whose hedge at its 0.58 limit needed $4.32 with $2.13 left).
    #[test]
    fn pair_count_affords_the_hedge_at_its_limit() {
        let (model, step) = (FeeModel::default(), d("0.0001"));
        let grid = vec![PriceRange { start: 0, end: 1_000, step: 10 }, PriceRange { start: 1_000, end: 9_000, step: 100 }, PriceRange { start: 9_000, end: 10_000, step: 10 }];
        let second = (&model, grid.as_slice(), false, 2_800);
        assert_eq!(pair_count(d("1.00"), (&model, 3_800), second, 37, Decimal::ZERO, step), 37);
        assert_eq!(pair_count(d("0"), (&model, 3_800), second, 1_000, Decimal::ZERO, step), 0);
        let count = pair_count(d("5.00"), (&model, 3_800), second, 100_000, Decimal::ZERO, step);
        let limit = hedge_limit(count, (&model, 3_800), (&model, &grid, false), 2_800, Decimal::ZERO, step).unwrap();
        let first_debit = worst_debit(&model, true, qty_decimal(count), d("0.38"), step);
        let hedge_cost = worst_debit(&model, true, qty_decimal(count), px_decimal(limit), step);
        assert!(first_debit + hedge_cost <= d("5.00"), "{count} pairs: the hedge at {limit} fits what the first leg left");
        assert!(count < 723, "{count}: fewer pairs than sizing at the planned prices");
    }

    /// With a hedge loss allowed, the limit climbs to the highest grid price where a pair
    /// loses at most that much, one tick more loses more, and sizing affords the hedge
    /// there (fewer pairs than at break-even).
    #[test]
    fn the_hedge_may_lose_up_to_hedge_loss_a_pair() {
        let (model, step) = (FeeModel::default(), d("0.0001"));
        let grid = vec![PriceRange { start: 0, end: 1_000, step: 10 }, PriceRange { start: 1_000, end: 9_000, step: 100 }, PriceRange { start: 9_000, end: 10_000, step: 10 }];
        let first = (&model, 3_800);
        let second = (&model, grid.as_slice(), false);
        let even = hedge_limit(149, first, second, 2_800, Decimal::ZERO, step).unwrap();
        let limit = hedge_limit(149, first, second, 2_800, d("0.03"), step).unwrap();
        assert!(limit > even, "{limit} vs break-even {even}");
        let floor = -d("0.03") * qty_decimal(149);
        assert!(pair_profit(149, [first, (&model, limit)], step) >= floor);
        assert!(pair_profit(149, [first, (&model, limit + side_tick(&grid, false, limit))], step) < floor);
        assert_eq!(limit, 6_100, "0.38 + 0.61 + fees ≈ 1.023: 2.3¢ lost a pair; 0.62 would lose 3.3¢");
        // A pair already losing more than the allowance at its planned price has no limit.
        assert_eq!(hedge_limit(149, first, second, 6_300, d("0.03"), step), None);
        let at_even = pair_count(d("5.00"), first, (&model, grid.as_slice(), false, 2_800), 100_000, Decimal::ZERO, step);
        let at_loss = pair_count(d("5.00"), first, (&model, grid.as_slice(), false, 2_800), 100_000, d("0.03"), step);
        assert!(at_loss < at_even, "{at_loss} vs {at_even}");
        let hedge = hedge_limit(at_loss, first, second, 2_800, d("0.03"), step).unwrap();
        assert!(worst_debit(&model, true, qty_decimal(at_loss), d("0.38"), step) + worst_debit(&model, true, qty_decimal(at_loss), px_decimal(hedge), step) <= d("5.00"));
    }
}
