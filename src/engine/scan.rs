//! SCAN — the box for more pairs. It buys two contracts that together pay at least $1
//! whatever the hourly settlement value is, when both asks together cost less than $1
//! after both fees and a buffer. It predicts nothing.
//!
//! The 15-minute market closing on the hour, the hourly "above K" ladder and the hourly
//! range ladder of one coin settle on one number (the half-up rounded average of the 60
//! CF prints before the close; 42,727 "above" and 44,586 range results recomputed from it
//! with no difference). Each contract is therefore
//! an interval of that rounded value:
//! - 15-minute: value ≥ K;
//! - above: value > K;
//! - range: A ≤ value ≤ B (its tails: value < K, value > K).
//!
//! A leg is a contract and a side: YES pays on the interval, NO pays off it. Two legs on
//! two contracts are a **pair** when their two paying regions cover every value: then the
//! pair pays at least $1, so in a consistent market its two asks sum to at least $1.
//! The box's two pairs are two cases of this rule.
//!
//! One margin. The store's results follow the rounded value also where the value landed
//! on a strike (13 hourly closes and 13
//! 15-minute closes): "above K" at K was NO 7 of 7 — comparing the unrounded average
//! with K would have made about half of those YES; at one grid step over K it was YES
//! 6 of 6 — comparing the unrounded average with the round number above K would have
//! made about half of those NO; the 15-minute market at its strike was YES 13 of 13.
//! Seven closes are still few, so an hourly contract's leg is not counted as paying on
//! its own strike values. That takes out every pair that pays nothing when an hourly
//! contract is decided on the unrounded average at its own strike: a range's NO with
//! the NO of "above" that range's top strike, the 15-minute YES with the NO of "above"
//! one grid step under the 15-minute strike, a tail of the range ladder against its
//! neighbour or against "above" of the same strike. The box's two pairs are unchanged.
//! What every pair still rests on: the 15-minute market pays YES exactly when the
//! rounded value is at or above its strike (the 13 closes, and every settlement check
//! the bot has run), and no hourly contract is decided against a number other than its
//! listed strike (the 6 closes; the contract's own wording).
//!
//! Execution is the box's own code (`boxes.rs`): first leg IOC, second leg for what the
//! first filled up to the hedge limit, what stays unhedged held to settlement. The one
//! difference is which leg goes first (`first_leg`): the leg the
//! last index move made cheap — the one that gains from the move — because that is the
//! quote others take within milliseconds; the thinner leg when there was no move or the
//! pair has a range leg.
//!
//! With the box live on a coin, the box keeps its own pairs (the 15-minute market against
//! the ladder strikes it watches); SCAN takes every other pair, and those too when the
//! box is off.

use std::collections::{BTreeMap, VecDeque};

use rust_decimal::{prelude::ToPrimitive, Decimal};
use serde::Serialize;

use super::{
    boxes::{choose_strikes, describe_pair, hedge_limit, pair_count, pair_profit, short, BoxTrade, BoxTradeRow, Candidate, Desk, Kind, Leg, Phase, Top, BOOK_FRESH_MS, CHOOSE_BEFORE_MS, HEDGE_SPACING_MS, HEDGE_STOP_MS, SPACING_MS},
    options::{OptionState, AWAIT_SETTLEMENT_MS},
    pickup::{less_taken, walk_fill},
    trading::ManualOrder,
    Engine,
};
use crate::config::ScanConfig;
use crate::exec::orders::Owner;
use crate::market::{book::Book, identity::MarketMeta};
use crate::units::{fmt_px, fmt_qty, hms, qty_decimal, usd, PIPS};
use crate::venue::orders::{Action, Outcome};

/// The watch list is first chosen this long before the hourly close: 35 s after the
/// 15-minute window closing then opens, 15 s after discovery starts reading the hourly
/// ladders. By then every coin's listings are in, so all coins choose on one clock tick
/// and the websocket resubscribes once for all of them instead of once per listing.
const CHOOSE_FROM_MS: i64 = 865_000;

/// After a full evaluation that sent nothing, the next one for that coin waits this long
/// (the cheap per-frame check keeps running; this bounds the sizing work while a pair
/// that can't be taken stays on the book).
const FULL_EVAL_SPACING_MS: i64 = 50;

/// A contract's YES region on the settlement grid: inclusive bounds in units of
/// 10⁻ᴺ (N = the settlement decimals), None = unbounded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Interval {
    pub lo: Option<i64>,
    pub hi: Option<i64>,
}

/// `value` on the settlement grid, or None when it has more decimals than the grid.
fn units(value: Decimal, decimals: u32) -> Option<i64> {
    let value = value.normalize();
    if value.scale() > decimals {
        return None;
    }
    value.checked_mul(Decimal::from(10_i64.checked_pow(decimals)?))?.to_i64()
}

impl Interval {
    /// From Kalshi's `strike_type` and strikes. None: an unknown rule, a missing strike,
    /// a strike finer than the settlement rounding, or an empty range.
    pub fn of(strike_type: &str, floor: Option<Decimal>, cap: Option<Decimal>, decimals: u32) -> Option<Self> {
        let at = |strike: Option<Decimal>| strike.and_then(|strike| units(strike, decimals));
        let interval = match strike_type {
            "greater_or_equal" => Interval { lo: Some(at(floor)?), hi: None },
            "greater" => Interval { lo: Some(at(floor)?.checked_add(1)?), hi: None },
            "less" => Interval { lo: None, hi: Some(at(cap.or(floor))?.checked_sub(1)?) },
            "less_or_equal" => Interval { lo: None, hi: Some(at(cap.or(floor))?) },
            "between" => Interval { lo: Some(at(floor)?), hi: Some(at(cap)?) },
            _ => return None,
        };
        match (interval.lo, interval.hi) {
            (Some(lo), Some(hi)) if lo > hi => None,
            _ => Some(interval),
        }
    }

    /// Whether `self` lies inside `other`.
    fn within(self, other: Interval) -> bool {
        let low = match (other.lo, self.lo) {
            (None, _) => true,
            (Some(_), None) => false,
            (Some(outer), Some(inner)) => outer <= inner,
        };
        let high = match (other.hi, self.hi) {
            (None, _) => true,
            (Some(_), None) => false,
            (Some(outer), Some(inner)) => inner <= outer,
        };
        low && high
    }

    /// The values a NO on this contract pays on: below the interval and above it.
    fn outside(self) -> Vec<Interval> {
        let below = self.lo.and_then(|lo| lo.checked_sub(1)).map(|hi| Interval { lo: None, hi: Some(hi) });
        let above = self.hi.and_then(|hi| hi.checked_add(1)).map(|lo| Interval { lo: Some(lo), hi: None });
        below.into_iter().chain(above).collect()
    }

    /// The region a leg pays on.
    fn pays(self, yes: bool) -> Vec<Interval> {
        if yes {
            vec![self]
        } else {
            self.outside()
        }
    }

    /// How a leg on this contract moves with the value: +1 gains when it rises, −1 when
    /// it falls, None for a range (it gains from neither).
    pub fn direction(self, yes: bool) -> Option<i32> {
        match (self.lo, self.hi) {
            (Some(_), None) => Some(if yes { 1 } else { -1 }),
            (None, Some(_)) => Some(if yes { -1 } else { 1 }),
            _ => None,
        }
    }

    /// Distance from `value` to the interval (0 inside it).
    fn distance(self, value: i64) -> i64 {
        match (self.lo, self.hi) {
            (Some(lo), _) if value < lo => lo.saturating_sub(value),
            (_, Some(hi)) if value > hi => value.saturating_sub(hi),
            _ => 0,
        }
    }
}

/// The values a leg is counted as paying on: its side's region of the contract, less the
/// grid values in `unsure` (an hourly contract's strikes). A strike sits at an end of a
/// region, so taking it out shortens the region by one value there.
pub fn sure(interval: Interval, unsure: &[i64], yes: bool) -> Vec<Interval> {
    interval
        .pays(yes)
        .into_iter()
        .filter_map(|mut region| {
            for point in unsure {
                // (No value beyond the i64 range: the region is dropped, never widened.)
                if region.lo == Some(*point) {
                    region.lo = Some(point.checked_add(1)?);
                }
                if region.hi == Some(*point) {
                    region.hi = Some(point.checked_sub(1)?);
                }
            }
            match (region.lo, region.hi) {
                (Some(lo), Some(hi)) if lo > hi => None,
                _ => Some(region),
            }
        })
        .collect()
}

/// The values none of `regions` holds (`regions`: apart from each other, lowest first).
fn gaps(regions: &[Interval]) -> Vec<Interval> {
    let mut gaps = Vec::new();
    // Where the stretch not yet held begins (None: unbounded below).
    let mut from: Option<i64> = None;
    for region in regions {
        if let Some(below) = region.lo.and_then(|lo| lo.checked_sub(1)) {
            if from.is_none_or(|from| from <= below) {
                gaps.push(Interval { lo: from, hi: Some(below) });
            }
        }
        // Nothing lies above a region that runs to the end of the range.
        match region.hi.map(|hi| hi.checked_add(1)) {
            Some(Some(next)) => from = Some(next),
            Some(None) | None => return gaps,
        }
    }
    gaps.push(Interval { lo: from, hi: None });
    gaps
}

/// Whether two legs between them pay on every value: wherever the first does not, the
/// second does. `first` and `second` are the legs' paying regions (`sure`). The second
/// leg's regions are apart from each other, so each gap of the first must lie inside one.
pub fn covers(first: &[Interval], second: &[Interval]) -> bool {
    gaps(first).iter().all(|gap| second.iter().any(|region| gap.within(*region)))
}

/// The leg sent first (index into the pair): the one that gains from the index's last
/// move when both legs move with the value, else the thinner (the box's rule; equally
/// deep, the second — the hourly leg of a pair with the 15-minute market, as the box).
pub fn first_leg(directions: [Option<i32>; 2], depths: [i64; 2], move_sign: i32) -> usize {
    if let (true, [Some(first), Some(second)]) = (move_sign != 0, directions) {
        if first == move_sign && second != move_sign {
            return 0;
        }
        if second == move_sign && first != move_sign {
            return 1;
        }
    }
    usize::from(depths[1] <= depths[0])
}

/// One watched contract of a coin's hour. Index 0 of a set is the 15-minute market,
/// whose book is the lane's; the hourly contracts keep theirs here.
#[derive(Debug, Clone)]
struct Contract {
    meta: MarketMeta,
    interval: Interval,
    /// Grid values its result is not counted on: an hourly contract's own strikes (none
    /// for the 15-minute market, whose "≥ strike" the settlement checks confirm).
    unsure: Vec<i64>,
    label: String,
    book: Option<Book>,
    book_ms: i64,
    /// Best YES bid and ask as last seen, and when either price last changed.
    top: Top,
    top_changed_ms: i64,
}

impl Contract {
    /// What a buyer of `yes` (or NO) pays at the top and the size there.
    fn side_top(&self, yes: bool) -> Option<(i64, i64)> {
        side_of(self.top, yes)
    }

    /// The values a leg on this contract is counted as paying on.
    fn pays(&self, yes: bool) -> Vec<Interval> {
        sure(self.interval, &self.unsure, yes)
    }
}

fn side_of(top: Top, yes: bool) -> Option<(i64, i64)> {
    if yes {
        top.1
    } else {
        top.0.map(|(price, size)| (PIPS - price, size))
    }
}

/// Two legs that cover every value: (contract index, YES?) twice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PairSpec {
    a: (usize, bool),
    b: (usize, bool),
}

/// One coin's hour.
struct ScanSet {
    close_ms: i64,
    /// Every "above" strike and every range contract Kalshi lists for the hour.
    above: Vec<MarketMeta>,
    ranges: Vec<MarketMeta>,
    /// The 15-minute strike the watch list was chosen around, and from how many markets.
    around: Option<Decimal>,
    chosen_from: (usize, usize),
    contracts: Vec<Contract>,
    pairs: Vec<PairSpec>,
    /// Contract index → the pairs it is a leg of.
    pairs_of: Vec<Vec<usize>>,
    /// Ticker → (paused, when) from the websocket: outranks REST reads for WS_WINS_MS.
    ws_paused: BTreeMap<String, (bool, i64)>,
    next_full_ms: i64,
    /// The last thing the evaluation said (the row's state between evaluations).
    state: Option<(String, i64)>,
}

impl ScanSet {
    /// The pair's two asks at the top of their books sum under $1 (before fees): worth a
    /// full evaluation. Integers only.
    fn cheap(&self, pair: PairSpec) -> bool {
        match (self.contracts[pair.a.0].side_top(pair.a.1), self.contracts[pair.b.0].side_top(pair.b.1)) {
            (Some((first, _)), Some((second, _))) => first + second < PIPS,
            _ => false,
        }
    }

    /// The sum of the pair's two asks at the top of their books, when both are on offer
    /// on active markets with live books.
    fn sum(&self, pair: PairSpec) -> Option<i64> {
        let leg = |leg: (usize, bool)| {
            let contract = &self.contracts[leg.0];
            (contract.meta.status == "active").then(|| contract.side_top(leg.1)).flatten().map(|(price, _)| price)
        };
        Some(leg(pair.a)? + leg(pair.b)?)
    }
}

/// What a shadow pair's two orders would have met.
#[derive(Debug, Clone, Default)]
pub struct ShadowRun {
    stage: ShadowStage,
    due_ms: i64,
    first_filled: i64,
    first_cost: Decimal,
    /// When the first leg's answer would have come (the hedge starts there).
    first_ms: i64,
    hedged: i64,
    hedge_cost: Decimal,
    /// When the last hedge fill would have come.
    hedged_ms: i64,
    tries: u32,
    latency_ms: i64,
    /// Side price → contracts earlier hedge orders of this pair already took there (the
    /// book is not changed by a shadow fill).
    taken: BTreeMap<i64, i64>,
}

/// Where a shadow pair stands. Each order meets the book `latency_ms` after it is sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum ShadowStage {
    /// The first leg's order is on its way.
    #[default]
    First,
    /// Looking for the hedge's price, as the live hedge does.
    Look,
    /// A hedge order is on its way, sent at this time with this limit.
    Hedge { sent_ms: i64, limit: i64 },
    Done,
}

impl ShadowRun {
    pub fn describe(&self) -> String {
        match (self.stage, self.first_filled) {
            (ShadowStage::First, _) => "shadow: first leg pending".into(),
            (ShadowStage::Look | ShadowStage::Hedge { .. }, _) => format!("shadow: first leg would fill {} — hedge pending", fmt_qty(self.first_filled)),
            (ShadowStage::Done, 0) => format!("would MISS: first leg gone {} ms later (nothing held)", self.latency_ms),
            (ShadowStage::Done, _) if self.hedged >= self.first_filled => format!(
                "would be CLEAN: {} pairs, locks {} · hedged {} ms after the first leg with {} order(s)",
                fmt_qty(self.hedged),
                usd(qty_decimal(self.hedged) - self.first_cost - self.hedge_cost),
                self.hedged_ms - self.first_ms,
                self.tries
            ),
            (ShadowStage::Done, _) => {
                format!("would be ONE-LEGGED: {} of {} unhedged after {} hedge order(s)", fmt_qty(self.first_filled - self.hedged), fmt_qty(self.first_filled), self.tries)
            }
        }
    }

    /// The run in numbers, for the journal.
    pub fn detail(&self) -> serde_json::Value {
        serde_json::json!({
            "first_filled": fmt_qty(self.first_filled), "first_cost": self.first_cost.to_string(),
            "hedged": fmt_qty(self.hedged), "hedge_cost": self.hedge_cost.to_string(), "hedge_orders": self.tries,
            "hedge_ms_after_first": (self.hedged > 0).then_some(self.hedged_ms - self.first_ms), "latency_ms": self.latency_ms,
        })
    }

    fn done(&self) -> bool {
        self.stage == ShadowStage::Done
    }
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct ScanRow {
    pub coin: String,
    pub close: String,
    pub strike: String,
    pub watched: String,
    pub pairs: String,
    pub best: String,
    pub edge: String,
    pub size: String,
    pub state: String,
    pub tone: String,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct ScanView {
    pub rows: Vec<ScanRow>,
    pub trades: Vec<BoxTradeRow>,
    pub summary: String,
    pub day: String,
    pub settings: String,
}

pub struct Scan {
    pub cfg: ScanConfig,
    /// 15-minute series → its coin's hour.
    sets: BTreeMap<String, ScanSet>,
    /// Watched hourly ticker → (15-minute series, contract index).
    index: BTreeMap<String, (String, usize)>,
    pub(super) trades: VecDeque<BoxTrade>,
    rows: BTreeMap<String, ScanRow>,
    counted_second: BTreeMap<String, i64>,
    day: i64,
    day_events: u32,
    /// The earliest moment a shadow pair's next check is due (i64::MAX: none pending).
    shadow_due_ms: i64,
    /// SCAN's own book, from Kalshi's records.
    pub ledger: OptionState,
}

impl Scan {
    pub fn new(cfg: ScanConfig) -> Self {
        Self {
            cfg,
            sets: BTreeMap::new(),
            index: BTreeMap::new(),
            trades: VecDeque::new(),
            rows: BTreeMap::new(),
            counted_second: BTreeMap::new(),
            day: 0,
            day_events: 0,
            shadow_due_ms: i64::MAX,
            ledger: OptionState::default(),
        }
    }

    /// Hourly tickers the websocket should stream.
    pub fn tickers(&self, now: i64) -> Vec<String> {
        self.sets.values().filter(|set| now < set.close_ms).flat_map(|set| set.contracts.iter().skip(1).map(|contract| contract.meta.ticker.clone())).collect()
    }

    /// Every watched hourly book goes dark (resubscribe, disconnect).
    pub fn books_dark(&mut self) {
        for contract in self.sets.values_mut().flat_map(|set| set.contracts.iter_mut().skip(1)) {
            contract.book = None;
            contract.top = (None, None);
        }
    }

    /// A pair of SCAN's is sending or waiting on orders that involve `ticker`.
    pub fn busy_on(&self, ticker: &str) -> bool {
        self.trades.iter().any(|trade| trade.in_flight() && trade.candidate.legs.iter().any(|leg| leg.ticker == ticker))
    }

    fn contract_mut(&mut self, ticker: &str) -> Option<&mut Contract> {
        let (series, index) = self.index.get(ticker)?;
        self.sets.get_mut(series)?.contracts.get_mut(*index).filter(|contract| contract.meta.ticker == ticker)
    }

    /// A watched hourly book frame. None when `ticker` isn't watched, else whether the
    /// book went bad (a fresh snapshot is needed).
    pub fn on_snapshot(&mut self, ticker: &str, yes: &[(i64, i64)], no: &[(i64, i64)], recv_ms: i64) -> Option<bool> {
        let contract = self.contract_mut(ticker)?;
        match Book::from_snapshot(yes, no) {
            Ok(book) if !book.crossed() => {
                contract.book = Some(book);
                contract.book_ms = recv_ms;
                Some(false)
            }
            _ => {
                contract.book = None;
                Some(true)
            }
        }
    }

    pub fn on_delta(&mut self, ticker: &str, yes_side: bool, price: i64, delta: i64, recv_ms: i64) -> Option<bool> {
        let contract = self.contract_mut(ticker)?;
        let Some(book) = contract.book.as_mut() else { return Some(false) };
        if book.apply(yes_side, price, delta).is_ok() && !book.crossed() {
            contract.book_ms = recv_ms;
            Some(false)
        } else {
            contract.book = None;
            Some(true)
        }
    }

    /// A watched hourly market paused or resumed (lifecycle).
    pub fn set_paused(&mut self, ticker: &str, paused: bool, now: i64) -> bool {
        let status = if paused { "paused" } else { "active" };
        let mut found = false;
        for set in self.sets.values_mut() {
            let mut here = false;
            // The listings too: a later choice of contracts starts from them.
            let listed = set.above.iter_mut().chain(set.ranges.iter_mut());
            let watched = set.contracts.iter_mut().skip(1).map(|contract| &mut contract.meta);
            for market in listed.chain(watched).filter(|market| market.ticker == ticker) {
                market.status = status.into();
                here = true;
            }
            if here {
                set.ws_paused.insert(ticker.to_owned(), (paused, now));
            }
            found |= here;
        }
        found
    }

    /// A watched hourly market's book and when its last frame came (the box takes it for
    /// a strike it starts watching while the subscription stays as it is).
    pub fn book_of(&self, ticker: &str) -> Option<(&Book, i64)> {
        let (series, index) = self.index.get(ticker)?;
        let contract = self.sets.get(series)?.contracts.get(*index).filter(|contract| contract.meta.ticker == ticker)?;
        Some((contract.book.as_ref()?, contract.book_ms))
    }

    /// Gives every watched hourly contract whose book is dark the book `from` holds of it
    /// (the box's: both desks get every frame of a market both watch, so the copy stays
    /// current). A market set that didn't change sends no fresh snapshot.
    pub fn adopt_books<'a>(&mut self, from: impl Fn(&str) -> Option<(&'a Book, i64)>, now: i64) {
        for contract in self.sets.values_mut().flat_map(|set| set.contracts.iter_mut().skip(1)).filter(|contract| contract.book.is_none()) {
            if let Some((book, at)) = from(&contract.meta.ticker) {
                contract.top = (book.best_bid(), book.best_ask());
                contract.top_changed_ms = now;
                contract.book = Some(book.clone());
                contract.book_ms = at;
            }
        }
    }

    /// The coin-hour a market belongs to ("KXETH15M 26OCT1004"): the hourly ladders'
    /// events and the 15-minute market closing on that hour. None outside SCAN's family.
    pub fn group_of(&self, ticker: &str) -> Option<String> {
        let mut parts = ticker.split('-');
        let (series, event) = (parts.next()?, parts.next()?);
        if let Some(fifteen) = self.cfg.fifteen_of(series) {
            return Some(format!("{fifteen} {event}"));
        }
        let hour = event.strip_suffix("00").filter(|_| event.len() == 11)?;
        self.cfg.scans(series).then(|| format!("{series} {hour}"))
    }
}

/// The contracts watched for one coin's hour around the 15-minute strike: the 15-minute
/// market itself, `above_neighbors` "above" strikes on each side, and the `ranges_watched`
/// range contracts nearest the strike. Contracts whose strike is finer than the
/// settlement rounding are left out.
fn choose(fifteen: &MarketMeta, above: &[MarketMeta], ranges: &[MarketMeta], cfg: &ScanConfig) -> Vec<Contract> {
    let (Some(k15), Some(decimals)) = (fifteen.floor_strike, fifteen.decimals) else { return Vec::new() };
    let contract = |meta: &MarketMeta, label: String, hourly: bool| {
        let interval = Interval::of(meta.strike_type.as_deref()?, meta.floor_strike, meta.cap_strike, decimals)?;
        let strikes = [meta.floor_strike, meta.cap_strike].into_iter().flatten().filter_map(|strike| units(strike, decimals));
        let unsure = if hourly { strikes.collect() } else { Vec::new() };
        Some(Contract { meta: meta.clone(), interval, unsure, label, book: None, book_ms: 0, top: (None, None), top_changed_ms: 0 })
    };
    let Some(first) = contract(fifteen, format!("15m ≥ {k15}"), false) else { return Vec::new() };
    let Some(at) = first.interval.lo else { return Vec::new() };
    let mut chosen = vec![first];
    chosen.extend(choose_strikes(above, k15, cfg.above_neighbors).iter().filter_map(|meta| contract(meta, format!("above {}", meta.floor_strike.unwrap_or_default()), true)));
    let mut near: Vec<Contract> = ranges
        .iter()
        .filter_map(|meta| {
            let label = match (meta.strike_type.as_deref(), meta.floor_strike, meta.cap_strike) {
                (Some("between"), Some(floor), Some(cap)) => format!("range {floor}–{cap}"),
                (Some("less"), _, Some(cap)) => format!("range below {cap}"),
                (Some("greater"), Some(floor), _) => format!("range above {floor}"),
                _ => return None,
            };
            contract(meta, label, true)
        })
        .collect();
    near.sort_by_key(|contract| (contract.interval.distance(at), contract.interval.lo));
    chosen.extend(near.into_iter().take(cfg.ranges_watched));
    chosen
}

/// Every pair of legs on two different contracts that covers every value.
fn pairs_of(contracts: &[Contract]) -> Vec<PairSpec> {
    let mut pairs = Vec::new();
    for a in 0..contracts.len() {
        for b in a + 1..contracts.len() {
            for (a_yes, b_yes) in [(true, true), (true, false), (false, true), (false, false)] {
                if covers(&contracts[a].pays(a_yes), &contracts[b].pays(b_yes)) {
                    pairs.push(PairSpec { a: (a, a_yes), b: (b, b_yes) });
                }
            }
        }
    }
    pairs
}

impl Engine {
    fn scan_live(&self, series: &str) -> bool {
        let controls = &self.trading.controls;
        controls.scan.live(controls.on, controls.kill, series)
    }

    /// A watched hourly market and its book (for `place()` and the hedge).
    pub(super) fn scan_market(&self, ticker: &str) -> Option<(&MarketMeta, Option<&Book>)> {
        let (series, index) = self.scan.index.get(ticker)?;
        let contract = self.scan.sets.get(series)?.contracts.get(*index).filter(|contract| contract.meta.ticker == ticker)?;
        Some((&contract.meta, contract.book.as_ref()))
    }

    /// Discovery read an hourly ladder's or range ladder's event for `close_ms`.
    pub(super) fn scan_markets(&mut self, hourly: &str, close_ms: i64, result: &Result<Vec<MarketMeta>, String>, now: i64) {
        let (Ok(markets), Some(series)) = (result, self.scan.cfg.fifteen_of(hourly)) else { return };
        if now >= close_ms || markets.is_empty() {
            return;
        }
        let is_range = self.scan.cfg.ranges.contains_key(hourly);
        let fresh = || ScanSet {
            close_ms,
            above: Vec::new(),
            ranges: Vec::new(),
            around: None,
            chosen_from: (0, 0),
            contracts: Vec::new(),
            pairs: Vec::new(),
            pairs_of: Vec::new(),
            ws_paused: BTreeMap::new(),
            next_full_ms: 0,
            state: None,
        };
        let set = self.scan.sets.entry(series).or_insert_with(fresh);
        if set.close_ms != close_ms {
            *set = fresh();
        }
        let list = if is_range { &mut set.ranges } else { &mut set.above };
        // A much shorter re-read is a bad read, not the event shrinking.
        if markets.len() * 2 < list.len() {
            return;
        }
        let mut markets = markets.clone();
        for market in &mut markets {
            // A websocket pause or resume outranks a REST record for WS_WINS_MS.
            if let Some((paused, _)) = set.ws_paused.get(&market.ticker).filter(|(_, at)| now - at < crate::market::identity::WS_WINS_MS) {
                market.status = if *paused { "paused".into() } else { "active".into() };
            }
            // A refresh keeps the watch list and updates its records (status).
            if let Some(watched) = set.contracts.iter_mut().skip(1).find(|contract| contract.meta.ticker == market.ticker) {
                watched.meta = market.clone();
            }
        }
        *list = markets;
    }

    /// Clock tick: drop closed hours, choose each coin's contracts once its 15-minute
    /// strike is known, move shadow pairs along, refresh the rows.
    pub(super) fn scan_clock(&mut self, now: i64) {
        let today = now.div_euclid(86_400_000);
        if today != self.scan.day {
            self.scan.day = today;
            self.scan.day_events = 0;
        }
        let closed: Vec<String> = self.scan.sets.iter().filter(|(_, set)| now >= set.close_ms).map(|(series, _)| series.clone()).collect();
        for series in closed {
            self.scan.sets.remove(&series);
            self.scan.rows.remove(&series);
            self.scan.counted_second.remove(&series);
            self.scan.index.retain(|_, (owner, _)| owner != &series);
        }
        let all: Vec<String> = self.scan.sets.keys().cloned().collect();
        for series in all {
            self.scan_choose(&series, now);
            self.scan_refresh_fifteen(&series, now);
            // A pair still on offer that no frame has re-checked since the last evaluation.
            let waiting = self.scan.sets.get(&series).is_some_and(|set| now >= set.next_full_ms && set.pairs.iter().any(|pair| set.cheap(*pair)));
            if waiting {
                self.scan_evaluate(&series, now);
            }
            self.scan_row(&series, now);
        }
        self.scan_shadow_advance(now);
    }

    /// Chooses the watch list and builds the pairs once the 15-minute strike is known —
    /// again when that strike changes or the listings grew. The pairs are always rebuilt
    /// from the strike in force (the 15-minute contract's interval is that strike). The
    /// watch list itself changes only before T−3 min: later, the resubscribe would darken
    /// Mode L's books inside its band; a strike that moved the list after that leaves
    /// `around` behind, and the gate stops every pair of the coin.
    fn scan_choose(&mut self, series: &str, now: i64) {
        let Some(set) = self.scan.sets.get(series) else { return };
        let close = set.close_ms;
        let Some((window, Some(k15))) = self.box_window(series, close) else { return };
        let listed = (set.above.len(), set.ranges.len());
        if now < close - CHOOSE_FROM_MS || (set.around == Some(k15) && set.chosen_from == listed) {
            return;
        }
        // A pair in flight keeps its markets: its hedge needs the second leg's record
        // and book.
        if self.scan.trades.iter().any(|trade| trade.in_flight() && trade.series == series) {
            return;
        }
        let mut contracts = choose(&window.meta, &set.above, &set.ranges, &self.scan.cfg);
        let Some(set) = self.scan.sets.get_mut(series) else { return };
        let same = contracts.iter().map(|contract| &contract.meta.ticker).eq(set.contracts.iter().map(|contract| &contract.meta.ticker));
        if !same && now >= close - CHOOSE_BEFORE_MS {
            return;
        }
        set.around = Some(k15);
        set.chosen_from = listed;
        // Books of contracts that stay watched are kept.
        for contract in &mut contracts {
            if let Some(old) = set.contracts.iter().find(|old| old.meta.ticker == contract.meta.ticker) {
                contract.book = old.book.clone();
                contract.book_ms = old.book_ms;
                contract.top = old.top;
                contract.top_changed_ms = old.top_changed_ms;
            }
        }
        set.pairs = pairs_of(&contracts);
        set.pairs_of = (0..contracts.len()).map(|index| set.pairs.iter().enumerate().filter(|(_, pair)| pair.a.0 == index || pair.b.0 == index).map(|(at, _)| at).collect()).collect();
        set.contracts = contracts;
        if same {
            return;
        }
        let watched: Vec<String> = set.contracts.iter().skip(1).map(|contract| contract.label.clone()).collect();
        let pairs = set.pairs.len();
        self.scan.index.retain(|_, (owner, _)| owner != series);
        if let Some(set) = self.scan.sets.get(series) {
            for (index, contract) in set.contracts.iter().enumerate().skip(1) {
                self.scan.index.insert(contract.meta.ticker.clone(), (series.to_owned(), index));
            }
        }
        self.log.push(format!("Scan {}: watching {} around the 15-minute strike {k15} — {pairs} pair(s) cover every value.", short(series), watched.join(", ")));
    }

    /// Keeps the 15-minute contract's record and top of book current (its book is the
    /// lane's; this is the clock's copy for the row — frames update it as they arrive).
    fn scan_refresh_fifteen(&mut self, series: &str, now: i64) {
        let Some(close) = self.scan.sets.get(series).map(|set| set.close_ms) else { return };
        let Some((window, _)) = self.box_window(series, close) else { return };
        let top: Top = (window.book.as_ref().and_then(Book::best_bid), window.book.as_ref().and_then(Book::best_ask));
        let (status, live) = (if window.paused { "paused" } else { "active" }, window.book.is_some());
        let Some(contract) = self.scan.sets.get_mut(series).and_then(|set| set.contracts.first_mut()) else { return };
        contract.meta.status = status.into();
        if !live || price_changed(contract.top, top) {
            contract.top_changed_ms = now;
        }
        contract.top = top;
    }

    /// A book frame for `ticker` was applied: update that contract's top and check only
    /// the pairs it is a leg of. Integers only unless a pair's two asks sum under $1.
    pub(super) fn scan_on_book(&mut self, ticker: &str, now: i64) {
        if self.scan.sets.is_empty() {
            return;
        }
        let (series, index) = match self.scan.index.get(ticker) {
            Some((series, index)) => (series.clone(), *index),
            None => {
                // The 15-minute market closing on the hour, if this is one.
                let Some(series) = ticker.split('-').next() else { return };
                let fifteen = self.scan.sets.get(series).and_then(|set| set.contracts.first());
                if fifteen.is_none_or(|contract| contract.meta.ticker != ticker) {
                    return;
                }
                (series.to_owned(), 0)
            }
        };
        let top: Top = if index == 0 {
            let book = self.lanes.iter().find(|lane| lane.series == series).and_then(|lane| lane.current.as_ref()).filter(|window| window.meta.ticker == ticker).and_then(|window| window.book.as_ref());
            (book.and_then(Book::best_bid), book.and_then(Book::best_ask))
        } else {
            let book = self.scan.sets.get(&series).and_then(|set| set.contracts.get(index)).and_then(|contract| contract.book.as_ref());
            (book.and_then(Book::best_bid), book.and_then(Book::best_ask))
        };
        let Some(set) = self.scan.sets.get_mut(&series) else { return };
        let Some(contract) = set.contracts.get_mut(index) else { return };
        if price_changed(contract.top, top) {
            contract.top_changed_ms = now;
        }
        contract.top = top;
        let cheap = set.pairs_of.get(index).is_some_and(|pairs| pairs.iter().any(|at| set.cheap(set.pairs[*at])));
        if cheap && now >= set.next_full_ms {
            self.scan_evaluate(&series, now);
        }
    }

    /// The index's move over the last 2 s for the coin of `series`: the change between
    /// the latest CF print and the one 2 s before it, plus Coinbase's move since the
    /// latest print when it is fresh (the same lead the spot guard uses).
    fn scan_index_move(&self, series: &str, now: i64) -> f64 {
        let Some(index_id) = self.lanes.iter().find(|lane| lane.series == series).and_then(|lane| lane.current.as_ref()).and_then(|window| window.meta.index_id.as_deref()) else { return 0.0 };
        let history = self.indices.get(index_id).map(|feed| feed.history()).unwrap_or_default();
        // A print older than 3 s says nothing about the last move (the index went quiet).
        let cf = history.last().filter(|(at, _)| now - at <= 3_000).and_then(|(at, latest)| {
            let before = history.iter().rev().find(|(earlier, _)| *earlier <= at - 2_000 && *earlier >= at - 5_000)?;
            Some(latest - before.1)
        });
        let lead = self.fresh_spot(index_id, now).zip(self.spot_at_print.get(index_id)).map(|(spot, at_print)| spot - at_print);
        cf.unwrap_or(0.0) + lead.unwrap_or(0.0)
    }

    /// The first gate that stops every pair of `series` now, if any.
    fn scan_gate(&self, series: &str, now: i64) -> Option<String> {
        let set = self.scan.sets.get(series)?;
        let Some((window, strike)) = self.box_window(series, set.close_ms) else {
            return Some("the 15-minute window closing on the hour isn't live".into());
        };
        if strike.is_none() {
            return Some("15-minute strike not posted".into());
        }
        if set.contracts.len() < 2 {
            return Some("choosing contracts".into());
        }
        if set.around != strike {
            return Some("the 15-minute strike changed after the pairs were chosen".into());
        }
        // An hourly leg is priced with its own series' fee record, never a guess.
        if let Some(hourly) = set.contracts.iter().skip(1).map(|contract| series_of(&contract.meta.ticker)).find(|hourly| !self.hourly_fees.contains_key(*hourly)) {
            return Some(format!("fee record of {hourly} not read yet"));
        }
        if now > set.close_ms - self.scan.cfg.stop_seconds * 1000 {
            return Some(format!("inside the last {} s", self.scan.cfg.stop_seconds));
        }
        if window.paused || self.exchange.trading_active == Some(false) {
            return Some("trading paused".into());
        }
        if now - self.last_book_frame_ms > BOOK_FRESH_MS {
            return Some("book stream silent".into());
        }
        None
    }

    /// One leg of a pair as it can be bought now: None when its market is paused, its
    /// book is dark or its side has no offer. The 15-minute leg is priced without Mode
    /// L's own resting orders (never trade with ourselves).
    fn scan_leg(&self, series: &str, set: &ScanSet, leg: (usize, bool)) -> Option<Leg> {
        let contract = set.contracts.get(leg.0)?;
        if contract.meta.status != "active" {
            return None;
        }
        let top: Top = if leg.0 == 0 {
            let (window, _) = self.box_window(series, set.close_ms)?;
            window.book.as_ref()?;
            self.box_fifteen_top(window)
        } else {
            contract.book.as_ref()?;
            contract.top
        };
        let (price, depth) = side_of(top, leg.1)?;
        Some(Leg {
            ticker: contract.meta.ticker.clone(),
            yes: leg.1,
            price,
            depth,
            model: self.fee_model(&contract.meta.ticker),
            ranges: contract.meta.price_ranges.clone(),
            label: contract.label.clone(),
        })
    }

    /// Dollars a pair of SCAN's may spend now, and whether it would be live. Err: live,
    /// but one of its shared rails stops it.
    fn scan_funds(&self, series: &str, now: i64) -> Result<(bool, Decimal), String> {
        let controls = &self.trading.controls;
        if self.scan_live(series) {
            let budget = self.option_budget(Owner::Scan, now)?;
            return Ok((true, budget.min(controls.scan.per_order).max(Decimal::ZERO)));
        }
        // Shadow without money set sizes like the box, so the shadow log shows a real size.
        let nominal = if controls.scan.per_order > Decimal::ZERO { controls.scan.per_order } else { self.boxes.cfg.max_funds.map_or(controls.funds, |cap| cap.min(controls.funds)) };
        Ok((false, nominal))
    }

    /// Full evaluation of one coin: the best pair on offer after fees, its gates and
    /// rails, and the order (or the shadow record).
    fn scan_evaluate(&mut self, series: &str, now: i64) {
        let state = match self.scan_gate(series, now) {
            Some(gate) => gate,
            None => match self.scan_best(series, now) {
                Ok(Some((candidate, live, context))) => self.scan_fire(series, candidate, live, context, now),
                Ok(None) => return self.scan_idle(series, now, None),
                Err(reason) => reason,
            },
        };
        let sent = state.starts_with("SCAN FIRED");
        self.scan_idle(series, now, Some((state, sent)));
    }

    fn scan_idle(&mut self, series: &str, now: i64, state: Option<(String, bool)>) {
        if let Some(set) = self.scan.sets.get_mut(series) {
            set.next_full_ms = now + FULL_EVAL_SPACING_MS;
            if let Some((state, _)) = state {
                set.state = Some((state, now));
            }
        }
    }

    /// The best pair that pays after fees, sized: Ok(None) when none does.
    #[allow(clippy::type_complexity)]
    fn scan_best(&self, series: &str, now: i64) -> Result<Option<(Candidate, bool, serde_json::Value)>, String> {
        let Some(set) = self.scan.sets.get(series) else { return Ok(None) };
        let (live, funds) = self.scan_funds(series, now)?;
        let step = self.trading.ledger.step.step;
        let controls = &self.trading.controls;
        // The box's own pairs stay the box's while it is live on this coin.
        let box_live = controls.on && controls.boxes && !controls.kill && !controls.disabled_series.iter().any(|off| off == series);
        let box_strikes = self.boxes.watched_tickers(series);
        // Both legs count toward the order-group fuse: as the box, at most half of what
        // is left of it, less a margin, and never more than a quarter of it.
        let max_count = (self.fuse_left(now) / 2 - 500).min(self.trading.fuse_limit * 100 / 4).max(0);
        let move_by = self.scan_index_move(series, now);
        let move_sign = if move_by > 0.0 { 1 } else if move_by < 0.0 { -1 } else { 0 };
        let mut best: Option<(Candidate, [i64; 2], bool)> = None;
        for pair in &set.pairs {
            let fifteen_with = |leg: (usize, bool), other: (usize, bool)| leg.0 == 0 && box_strikes.contains(&set.contracts[other.0].meta.ticker.as_str());
            if box_live && (fifteen_with(pair.a, pair.b) || fifteen_with(pair.b, pair.a)) {
                continue;
            }
            let (Some(first), Some(second)) = (self.scan_leg(series, set, pair.a), self.scan_leg(series, set, pair.b)) else { continue };
            if first.price + second.price >= PIPS {
                continue;
            }
            let legs = [first, second];
            let prices = [(&legs[0].model, legs[0].price), (&legs[1].model, legs[1].price)];
            let edge = pair_profit(100, prices, step);
            if edge <= Decimal::ZERO {
                continue;
            }
            let directions = [set.contracts[pair.a.0].interval.direction(pair.a.1), set.contracts[pair.b.0].interval.direction(pair.b.1)];
            let lead_at = first_leg(directions, [legs[0].depth, legs[1].depth], move_sign);
            let by_move = move_sign != 0 && directions.iter().all(Option::is_some);
            let (lead, follow) = (&legs[lead_at], &legs[1 - lead_at]);
            let cap = legs[0].depth.min(legs[1].depth).min(max_count);
            let count = pair_count(funds, (&lead.model, lead.price), (&follow.model, &follow.ranges, follow.yes, follow.price), cap, self.scan.cfg.hedge_loss, step);
            if count < 1 {
                continue;
            }
            let profit = pair_profit(count, prices, step);
            if profit < self.scan.cfg.min_profit * qty_decimal(count) {
                continue;
            }
            let limit = hedge_limit(count, (&lead.model, lead.price), (&follow.model, &follow.ranges, follow.yes), follow.price, self.scan.cfg.hedge_loss, step);
            let ages = [now - set.contracts[pair.a.0].top_changed_ms, now - set.contracts[pair.b.0].top_changed_ms];
            let candidate = Candidate { kind: Kind::Scan, k_ladder: Decimal::ZERO, legs, first: lead_at, count, profit, hedge_limit: limit, edge };
            if best.as_ref().is_none_or(|(held, ..)| candidate.profit > held.profit) {
                best = Some((candidate, ages, by_move));
            }
        }
        let Some((candidate, ages, by_move)) = best else { return Ok(None) };
        // Our own IOC could meet an order of ours there (Kalshi cancels a self-crossing
        // taker), and an order still in flight changes what the leg will meet: none of
        // ours may be open on either leg's market at the start.
        if candidate.legs.iter().any(|leg| self.trading.orders.list.iter().any(|order| order.ticker == leg.ticker && (order.state.is_open() || order.unbooked() > 0))) {
            return Err("an order of ours is open on one of the pair's markets".into());
        }
        let context = serde_json::json!({
            "index_move_2s": move_by, "first_leg_by": if by_move { "the index move" } else { "the thinner leg" },
            "quote_age_ms": ages, "funds": funds.to_string(),
        });
        Ok(Some((candidate, live, context)))
    }

    /// Every rail for a new pair on `series`, then the first leg (live) or the shadow
    /// record. Returns the row's state.
    fn scan_fire(&mut self, series: &str, candidate: Candidate, live: bool, context: serde_json::Value, now: i64) -> String {
        let Some(close) = self.scan.sets.get(series).map(|set| set.close_ms) else { return "no set".into() };
        // One two-leg trade in flight at a time, across coins and desks.
        if let Some(busy) = self.pair_in_flight() {
            return format!("{} in flight on {}", if busy.desk == Desk::Box { "box" } else { "pair" }, short(&busy.series));
        }
        let mine = self.scan.trades.iter().filter(|trade| trade.series == series && trade.close_ms == close && trade.live() == live);
        let count = mine.clone().count() as u32;
        if count >= self.scan.cfg.max_per_close {
            return format!("locked — {count} pairs this hour (max)");
        }
        if mine.clone().any(|trade| now - trade.at_ms < SPACING_MS) {
            return "locked — spacing between pairs".into();
        }
        if live {
            if self.scan.day_events >= self.scan.cfg.max_per_day {
                return format!("locked — {} pairs today (max)", self.scan.day_events);
            }
            // The loss stop reads Kalshi-settled P&L: nothing new from the moment a pair
            // is left one-legged until a read has counted that leg (or two hours after its
            // close). Only the first leg is asked for: the second may never have filled.
            let waiting = self.scan.trades.iter().find(|trade| {
                trade.phase == Phase::Unhedged && now - trade.close_ms <= AWAIT_SETTLEMENT_MS && !self.scan.ledger.book.counted.contains(&trade.candidate.legs[trade.first].ticker)
            });
            if let Some(trade) = waiting {
                return format!("locked — an unhedged leg isn't in today's P&L yet ({})", short(&trade.series));
            }
            // Sized from a balance read after the previous live pair of either desk spent.
            if self.last_live_pair_ms().is_some_and(|last| self.trading.shards_ms <= last) {
                return "locked — waiting for a balance read after the last pair".into();
            }
        }
        let first = candidate.first;
        let pair = describe_pair(&candidate);
        let mut trade = BoxTrade {
            desk: Desk::Scan,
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
            context,
            shadow: None,
        };
        if !live {
            let latency = self.scan.cfg.shadow_latency_ms;
            trade.shadow = Some(ShadowRun { due_ms: now + latency, latency_ms: latency, ..ShadowRun::default() });
            self.scan.shadow_due_ms = self.scan.shadow_due_ms.min(now + latency);
            self.box_record(trade, &format!("Scan would fire (shadow): {pair} · {} pairs · would lock {}", fmt_qty(candidate.count), usd(candidate.profit)));
            return "WOULD FIRE (shadow)".into();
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
        match self.place(request, "scan", false, now) {
            Ok((_, Some(client_id))) => {
                trade.first_id = Some(client_id);
                trade.phase = Phase::First;
                self.scan.day_events += 1;
                self.box_record(trade, &format!("Scan FIRED: {pair} · {} pairs · locks {} · first leg {}", fmt_qty(candidate.count), usd(candidate.profit), leg.ticker));
                "SCAN FIRED".into()
            }
            Ok((_, None)) => "pair order not sent".into(),
            Err(reason) => format!("locked — pair order refused: {reason}"),
        }
    }

    /// The book of either leg's market: the lane's for the 15-minute market, SCAN's own
    /// for an hourly one.
    fn pair_book(&self, ticker: &str) -> Option<&Book> {
        self.lanes
            .iter()
            .filter_map(|lane| lane.current.as_ref())
            .find(|window| window.meta.ticker == ticker)
            .map(|window| window.book.as_ref())
            .or_else(|| self.scan_market(ticker).map(|(_, book)| book))
            .flatten()
    }

    /// Moves the shadow pairs along as live execution would move them, each order meeting
    /// the book as it stands `shadow_latency_ms` after it is sent:
    /// - the first leg, sent at the decision, at its price;
    /// - with its answer, the hedge for what it filled: the live limit (`hedge_price`); an
    ///   order goes out — and a try is spent — when that price is on offer in what earlier
    ///   hedge orders of this pair have left, else the next look is one clock tick on;
    /// - the next hedge order a second after the last; no hedge order in the last seconds.
    pub(super) fn scan_shadow_advance(&mut self, now: i64) {
        if now < self.scan.shadow_due_ms {
            return;
        }
        let mut next_due = i64::MAX;
        for index in 0..self.scan.trades.len() {
            let trade = &self.scan.trades[index];
            let Some(run) = trade.shadow.as_ref().filter(|run| !run.done()) else { continue };
            if now < run.due_ms {
                next_due = next_due.min(run.due_ms);
                continue;
            }
            let mut run = run.clone();
            let (first, second) = (&trade.candidate.legs[trade.first], trade.second());
            let offers = |ticker: &str, yes: bool, limit: i64, taken: &BTreeMap<i64, i64>| less_taken(self.pair_book(ticker).map(|book| book.side_asks_up_to(yes, limit)).unwrap_or_default(), taken);
            // One pass can take several steps: the first leg's answer starts the hedge.
            // Each step happens at the time it was due (`at`), not at the time of the
            // frame that got it looked at: the book is still as it stood then, and the
            // hedge leaves when the answer would have come.
            while !run.done() && now >= run.due_ms {
                let at = run.due_ms;
                match run.stage {
                    ShadowStage::First => {
                        let levels = offers(&first.ticker, first.yes, first.price, &BTreeMap::new());
                        (run.first_filled, run.first_cost) = walk_fill(&levels, trade.candidate.count, &first.model);
                        run.first_ms = at;
                        run.stage = if run.first_filled > 0 { ShadowStage::Look } else { ShadowStage::Done };
                    }
                    ShadowStage::Look => {
                        let remainder = run.first_filled - run.hedged;
                        let limit = if at >= trade.close_ms - HEDGE_STOP_MS { None } else { self.hedge_price(trade, remainder) };
                        match limit {
                            // The last seconds, or no price within the allowance: held.
                            None => run.stage = ShadowStage::Done,
                            Some(limit) if offers(&second.ticker, second.yes, limit, &run.taken).is_empty() => run.due_ms = at + 250,
                            Some(limit) => {
                                run.tries += 1;
                                run.stage = ShadowStage::Hedge { sent_ms: at, limit };
                                run.due_ms = at + run.latency_ms;
                            }
                        }
                    }
                    ShadowStage::Hedge { sent_ms, limit } => {
                        let levels = offers(&second.ticker, second.yes, limit, &run.taken);
                        let (filled, cost) = walk_fill(&levels, run.first_filled - run.hedged, &second.model);
                        let mut left = filled;
                        for (price, size) in &levels {
                            let take = left.min(*size);
                            if take <= 0 {
                                break;
                            }
                            *run.taken.entry(*price).or_default() += take;
                            left -= take;
                        }
                        if filled > 0 {
                            run.hedged += filled;
                            run.hedge_cost += cost;
                            run.hedged_ms = at;
                        }
                        let over = run.hedged >= run.first_filled || run.tries >= self.scan.cfg.hedge_tries;
                        run.stage = if over { ShadowStage::Done } else { ShadowStage::Look };
                        run.due_ms = sent_ms + HEDGE_SPACING_MS;
                    }
                    ShadowStage::Done => {}
                }
            }
            let done = run.done();
            if !done {
                next_due = next_due.min(run.due_ms);
            }
            let text = run.describe();
            self.scan.trades[index].shadow = Some(run);
            if done {
                self.scan.trades[index].ended_ms = now;
                let trade = self.scan.trades[index].clone();
                self.log.push(format!("Scan {} (shadow) {}: {text}", short(&trade.series), describe_pair(&trade.candidate)));
                self.box_journal(&trade, "shadow");
            }
        }
        self.scan.shadow_due_ms = next_due;
    }

    fn scan_row(&mut self, series: &str, now: i64) {
        let Some(set) = self.scan.sets.get(series) else { return };
        let step = self.trading.ledger.step.step;
        // The pair nearest to paying, for the row: the lowest sum of its two asks.
        let nearest = set.pairs.iter().filter_map(|pair| Some((set.sum(*pair)?, *pair))).min_by_key(|(sum, _)| *sum);
        let best: Option<(i64, [Leg; 2])> = nearest.and_then(|(sum, pair)| Some((sum, [self.scan_leg(series, set, pair.a)?, self.scan_leg(series, set, pair.b)?])));
        let gate = self.scan_gate(series, now);
        let recent = set.state.as_ref().filter(|(_, at)| now - at <= 2_000).map(|(state, _)| state.clone());
        let live = self.scan_live(series);
        let (best_text, edge_text, size_text, idle) = match &best {
            Some((_, legs)) => {
                let edge = pair_profit(100, [(&legs[0].model, legs[0].price), (&legs[1].model, legs[1].price)], step);
                (
                    format!("{} {} {} + {} {} {}", legs[0].label, if legs[0].yes { "YES" } else { "NO" }, fmt_px(legs[0].price), legs[1].label, if legs[1].yes { "YES" } else { "NO" }, fmt_px(legs[1].price)),
                    format!("{edge:+.4} / pair"),
                    format!("depth {}", fmt_qty(legs[0].depth.min(legs[1].depth))),
                    format!("no pair ({edge:+.4} / pair after fees){}", if live { "" } else { " — shadow" }),
                )
            }
            None => (String::new(), String::new(), String::new(), "no pair has both sides on offer".to_owned()),
        };
        let state = gate.or(recent).unwrap_or(idle);
        let tone = if state.starts_with("SCAN FIRED") || state.starts_with("WOULD") {
            "live"
        } else if state.starts_with("locked") || state.contains("in flight") || state.starts_with("no pair") {
            "waiting"
        } else {
            "dark"
        };
        let row = ScanRow {
            coin: short(series),
            close: format!("{} UTC", hms(set.close_ms)),
            strike: set.around.map(|strike| strike.to_string()).unwrap_or_else(|| "not posted".into()),
            watched: set.contracts.iter().skip(1).map(|contract| contract.label.clone()).collect::<Vec<_>>().join(" · "),
            pairs: set.pairs.len().to_string(),
            best: best_text,
            edge: edge_text,
            size: size_text,
            state,
            tone: tone.into(),
        };
        let second = now / 1000;
        if self.scan.counted_second.get(series) != Some(&second) {
            self.scan.counted_second.insert(series.to_owned(), second);
            self.journal.note(
                "scan_eval",
                serde_json::json!({"series": series, "close_ms": set.close_ms, "strike": row.strike, "pairs": set.pairs.len(), "best": row.best, "edge": row.edge, "size": row.size, "state": row.state}),
            );
        }
        self.scan.rows.insert(series.to_owned(), row);
    }

    pub(super) fn scan_view(&self, now: i64) -> ScanView {
        let scan = &self.scan;
        let cfg = &scan.cfg;
        let controls = &self.trading.controls;
        let live: Vec<&BoxTrade> = scan.trades.iter().filter(|trade| trade.live()).collect();
        let count = |phase: Phase| live.iter().filter(|trade| trade.phase == phase).count();
        let shadow: Vec<&ShadowRun> = scan.trades.iter().filter_map(|trade| trade.shadow.as_ref()).filter(|run| run.done()).collect();
        let (missed, clean) = (shadow.iter().filter(|run| run.first_filled == 0).count(), shadow.iter().filter(|run| run.first_filled > 0 && run.hedged >= run.first_filled).count());
        ScanView {
            rows: scan.rows.values().cloned().collect(),
            trades: scan.trades.iter().rev().take(100).map(|trade| self.pair_trade_row(trade)).collect(),
            summary: format!(
                "since start: {} live events ({} clean · {} missed · {} one-legged) · {} shadow ({} would be clean · {} would miss · {} would be one-legged) · {} live today of {}",
                live.len(),
                count(Phase::Done),
                count(Phase::Missed),
                count(Phase::Unhedged),
                scan.trades.len() - live.len(),
                clean,
                missed,
                shadow.len() - clean - missed,
                scan.day_events,
                cfg.max_per_day
            ),
            day: self.option_day_text(Owner::Scan, now),
            settings: format!(
                "above ±{} strikes · {} ranges · ≥ {} a pair after fees · T−{} s stop · {}/coin/hour · {}/day · {} hedge tries, a pair may lose ≤ {} to hedge · first leg: the one the last index move made cheap, else the thinner · shadow legs checked {} ms later · {}",
                cfg.above_neighbors,
                cfg.ranges_watched,
                usd(cfg.min_profit),
                cfg.stop_seconds,
                cfg.max_per_close,
                cfg.max_per_day,
                cfg.hedge_tries,
                usd(cfg.hedge_loss),
                cfg.shadow_latency_ms,
                match (controls.on, controls.scan.enabled, controls.scan.funded()) {
                    (true, true, true) => "LIVE".to_owned(),
                    (_, true, false) => format!("switched on, but {} — shadow only", controls.scan.unfunded_text()),
                    (false, true, true) => "OFF — shadow only".to_owned(),
                    (_, false, _) => "switched off — shadow only".to_owned(),
                }
            ),
        }
    }
}

/// The series of a market ticker ("KXBTCD-26OCT1216-T82999.99" → "KXBTCD").
fn series_of(ticker: &str) -> &str {
    ticker.split('-').next().unwrap_or_default()
}

fn price_changed(old: Top, new: Top) -> bool {
    old.0.map(|(price, _)| price) != new.0.map(|(price, _)| price) || old.1.map(|(price, _)| price) != new.1.map(|(price, _)| price)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::market::identity::tests::meta;
    use std::str::FromStr;

    fn d(text: &str) -> Decimal {
        Decimal::from_str(text).unwrap()
    }

    /// A contract as the pair rule sees it: its interval and, for an hourly contract, its
    /// strikes (the values it is not counted on).
    #[derive(Debug, Clone)]
    struct Spec(Interval, Vec<i64>);

    fn grid(value: &str) -> i64 {
        units(d(value), 2).unwrap()
    }

    /// The 15-minute market: value ≥ k.
    fn at_least(k: &str) -> Spec {
        Spec(Interval::of("greater_or_equal", Some(d(k)), None, 2).unwrap(), Vec::new())
    }

    /// An hourly "above k".
    fn above(k: &str) -> Spec {
        Spec(Interval::of("greater", Some(d(k)), None, 2).unwrap(), vec![grid(k)])
    }

    /// An hourly range a–b.
    fn between(a: &str, b: &str) -> Spec {
        Spec(Interval::of("between", Some(d(a)), Some(d(b)), 2).unwrap(), vec![grid(a), grid(b)])
    }

    /// The hourly range ladder's bottom tail: below x.
    fn below(x: &str) -> Spec {
        Spec(Interval::of("less", None, Some(d(x)), 2).unwrap(), vec![grid(x)])
    }

    fn pair(a: &Spec, a_yes: bool, b: &Spec, b_yes: bool) -> bool {
        covers(&sure(a.0, &a.1, a_yes), &sure(b.0, &b.1, b_yes))
    }

    /// Every value near the strikes, tried one grid step at a time: a pair "covers" exactly
    /// when on each of them at least one leg pays and that value is not one of its
    /// contract's own strikes.
    fn pays_everywhere(a: &Spec, a_yes: bool, b: &Spec, b_yes: bool) -> bool {
        let pays = |spec: &Spec, yes: bool, value: i64| {
            let inside = spec.0.lo.is_none_or(|lo| value >= lo) && spec.0.hi.is_none_or(|hi| value <= hi);
            inside == yes && !spec.1.contains(&value)
        };
        (8_280_000..=8_330_000).all(|value| pays(a, a_yes, value) || pays(b, b_yes, value))
    }

    /// The rounding grid, boundary by boundary (BTC settles to 2 decimals).
    #[test]
    fn contracts_are_intervals_of_the_rounded_value() {
        assert_eq!(at_least("83000.01").0, Interval { lo: Some(8_300_001), hi: None });
        // "Above 82999.99" is "83000.00 or more" on the grid.
        assert_eq!(above("82999.99").0, Interval { lo: Some(8_300_000), hi: None });
        assert_eq!(between("82900", "82999.99").0, Interval { lo: Some(8_290_000), hi: Some(8_299_999) });
        assert_eq!(Interval::of("less", None, Some(d("72.75")), 4), Some(Interval { lo: None, hi: Some(727_499) }));
        // A strike finer than the settlement rounding is left out; so are unknown rules.
        assert_eq!(Interval::of("greater", Some(d("82999.995")), None, 2), None);
        assert_eq!(Interval::of("structured", Some(d("1")), None, 2), None);
        assert_eq!(Interval::of("between", Some(d("5")), Some(d("4")), 2), None);
        // DOGE: 7 decimals.
        assert_eq!(Interval::of("greater", Some(d("0.0849999")), None, 7), Some(Interval { lo: Some(850_000), hi: None }));
        // A strike too large for the grid is no contract, not a panic.
        assert_eq!(Interval::of("greater", Some(Decimal::MAX), None, 7), None);
    }

    /// An hourly leg is not counted on its contract's own strike values: "above 82999.99"
    /// NO pays surely only up to 82999.98, a range's YES only strictly inside its strikes.
    #[test]
    fn an_hourly_leg_is_not_counted_on_its_own_strikes() {
        let ladder = above("82999.99");
        assert_eq!(sure(ladder.0, &ladder.1, true), [Interval { lo: Some(8_300_000), hi: None }], "YES: from the first value above the strike, as before");
        assert_eq!(sure(ladder.0, &ladder.1, false), [Interval { lo: None, hi: Some(8_299_998) }], "NO: not on 82999.99 itself");
        let range = between("83000", "83099.99");
        assert_eq!(sure(range.0, &range.1, true), [Interval { lo: Some(8_300_001), hi: Some(8_309_998) }]);
        assert_eq!(sure(range.0, &range.1, false), [Interval { lo: None, hi: Some(8_299_999) }, Interval { lo: Some(8_310_000), hi: None }], "NO: outside it, as before");
        let tail = below("83000");
        assert_eq!(sure(tail.0, &tail.1, false), [Interval { lo: Some(8_300_001), hi: None }]);
        // The 15-minute market's own boundary is counted (the settlement checks confirm it).
        let fifteen = at_least("83000.00");
        assert_eq!(sure(fifteen.0, &fifteen.1, false), [Interval { lo: None, hi: Some(8_299_999) }]);
        // A one-value range has no sure YES at all.
        let point = between("83000", "83000");
        assert!(sure(point.0, &point.1, true).is_empty());
        assert!(!pair(&point, true, &at_least("83000.01"), false));
    }

    /// `covers` against brute force over every grid value around the strikes, for every
    /// pair of contracts and sides that can meet at one hourly close.
    #[test]
    fn a_pair_covers_exactly_when_one_leg_pays_on_every_value() {
        let contracts = [
            at_least("83000.01"),
            at_least("82999.99"),
            above("82899.99"),
            above("82999.99"),
            above("83000.00"),
            above("83099.99"),
            between("82900", "82999.99"),
            between("83000", "83099.99"),
            between("83100", "83199.99"),
            below("82900"),
            Spec(Interval::of("greater", Some(d("83099.99")), None, 2).unwrap(), vec![grid("83099.99")]),
        ];
        let (mut pairs, mut covering) = (0, 0);
        for a in &contracts {
            for b in &contracts {
                for (a_yes, b_yes) in [(true, true), (true, false), (false, true), (false, false)] {
                    let expected = pays_everywhere(a, a_yes, b, b_yes);
                    assert_eq!(pair(a, a_yes, b, b_yes), expected, "{a:?} {a_yes} + {b:?} {b_yes}");
                    pairs += 1;
                    covering += usize::from(expected);
                }
            }
        }
        assert_eq!(pairs, 484);
        assert!(covering > 40, "{covering} covering pairs");
    }

    /// The box's two pairs are two cases of the rule, with its exact boundary: the
    /// ladder strike strictly below the 15-minute strike for ladder YES + 15m NO.
    #[test]
    fn the_boxs_two_pairs_are_cases_of_the_rule() {
        let fifteen = at_least("83000.01");
        // K < K15: ladder YES + 15-minute NO.
        assert!(pair(&above("82999.99"), true, &fifteen, false));
        assert!(pair(&above("83000.00"), true, &fifteen, false));
        assert!(!pair(&above("83000.01"), true, &fifteen, false), "at 83000.01 the 15m is YES and the ladder (> 83000.01) is NO: nothing pays");
        // K ≥ K15: 15-minute YES + ladder NO.
        assert!(pair(&fifteen, true, &above("83000.01"), false));
        assert!(pair(&fifteen, true, &above("83099.99"), false));
        assert!(!pair(&fifteen, true, &above("82999.99"), false), "at 83000.00 the ladder is YES and the 15m is NO");
    }

    /// The new cases: YES on the wider contract + NO on a range inside it; NO + NO on two
    /// contracts that cannot both pay; YES + YES on two that together cover everything.
    #[test]
    fn range_pairs() {
        let range = between("83000", "83099.99");
        assert!(pair(&above("82999.99"), true, &range, false), "the range lies inside 'above 82999.99'");
        assert!(!pair(&above("83000.00"), true, &range, false), "83000.00 is in the range but not above 83000.00");
        assert!(pair(&at_least("83000.00"), true, &range, false));
        assert!(pair(&range, false, &between("83100", "83199.99"), false), "two ranges never both pay");
        // The range and "above its top strike" never both pay if both go by the rounded
        // value. An average of 83099.994 rounds into the range and is above 83099.99
        // unrounded: were either decided that way, both NO legs would lose. No pair.
        assert!(!pair(&range, false, &above("83099.99"), false));
        assert!(!pair(&range, false, &above("83099.98"), false), "83099.99 is in both");
        assert!(pair(&below("83000"), true, &at_least("83000.00"), true), "below 83000 or at least 83000: every value");
        assert!(!pair(&below("83000"), true, &above("83000.00"), true), "83000.00 itself pays neither");
        assert!(!pair(&range, true, &between("83100", "83199.99"), true));
    }

    /// After a fall the NO-buying leg goes first, after a rise the YES-buying leg;
    /// with no move, or a range leg, the thinner one (the box's rule).
    #[test]
    fn the_leg_the_move_made_cheap_goes_first() {
        let (up, down) = (above("82999.99").0.direction(true), above("82999.99").0.direction(false));
        assert_eq!((up, down), (Some(1), Some(-1)));
        // BTC fell; legs [ladder NO (104 deep), 15m YES (68 deep)].
        assert_eq!(first_leg([down, up], [10_400, 6_800], -1), 0, "the ladder NO leg, though the 15m leg is thinner");
        assert_eq!(first_leg([down, up], [10_400, 6_800], 1), 1);
        assert_eq!(first_leg([down, up], [10_400, 6_800], 0), 1, "no move: the thinner");
        assert_eq!(first_leg([down, up], [6_800, 10_400], 0), 0);
        let range = between("83000", "83099.99").0.direction(false);
        assert_eq!(range, None);
        assert_eq!(first_leg([up, range], [10_400, 6_800], -1), 1, "a range leg: the thinner");
        assert_eq!(below("83000").0.direction(true), Some(-1));
    }

    fn market(ticker: &str, kind: &str, floor: Option<&str>, cap: Option<&str>) -> MarketMeta {
        let mut market = meta(ticker, 0, floor);
        market.strike_type = Some(kind.into());
        market.cap_strike = cap.map(d);
        market
    }

    /// Around a 15-minute strike of 83000.01: three "above" strikes each side, the range
    /// holding the strike and its two neighbours, and the pairs among them.
    #[test]
    fn the_watch_list_and_its_pairs() {
        let fifteen = meta("KXBTC15M-26OCT121600-00", 0, Some("83000.01"));
        let above: Vec<MarketMeta> = (0..12).map(|step| market(&format!("KXBTCD-26OCT1216-T{}", 82_499 + step * 100), "greater", Some(&format!("{}.99", 82_499 + step * 100)), None)).collect();
        let ranges: Vec<MarketMeta> =
            (0..8).map(|step| market(&format!("KXBTC-26OCT1216-B{}", 82_650 + step * 100), "between", Some(&format!("{}", 82_600 + step * 100)), Some(&format!("{}.99", 82_699 + step * 100)))).collect();
        let contracts = choose(&fifteen, &above, &ranges, &ScanConfig::default());
        let labels: Vec<&str> = contracts.iter().map(|contract| contract.label.as_str()).collect();
        assert_eq!(
            labels,
            [
                "15m ≥ 83000.01",
                "above 82799.99",
                "above 82899.99",
                "above 82999.99",
                "above 83099.99",
                "above 83199.99",
                "above 83299.99",
                "range 83000–83099.99",
                "range 82900–82999.99",
                "range 83100–83199.99"
            ]
        );
        let pairs = pairs_of(&contracts);
        // The box's pairs with the nearest strikes are among them …
        assert!(pairs.contains(&PairSpec { a: (0, false), b: (3, true) }), "15m NO + above 82999.99 YES");
        assert!(pairs.contains(&PairSpec { a: (0, true), b: (4, false) }), "15m YES + above 83099.99 NO");
        // … and so are the range pairs.
        assert!(pairs.contains(&PairSpec { a: (3, true), b: (7, false) }), "above 82999.99 YES + range 83000–83099.99 NO");
        assert!(pairs.contains(&PairSpec { a: (7, false), b: (8, false) }), "two ranges, NO + NO");
        assert!(pairs.contains(&PairSpec { a: (0, false), b: (8, false) }), "15m NO + range 82900–82999.99 NO: never both YES");
        assert!(!pairs.contains(&PairSpec { a: (0, false), b: (9, false) }), "the 15m and the range 83100–83199.99 are both YES inside that range");
        assert!(!pairs.contains(&PairSpec { a: (0, true), b: (7, false) }), "83000.00 is in the range but under the 15m strike");
        for pair in &pairs {
            let spec = |index: usize| Spec(contracts[index].interval, contracts[index].unsure.clone());
            assert!(pays_everywhere(&spec(pair.a.0), pair.a.1, &spec(pair.b.0), pair.b.1));
        }
        // No hourly pair leans on a strike value: a range's NO with the NO of "above" its
        // top strike is left out (range 83000–83099.99 with above 83099.99).
        assert!(!pairs.contains(&PairSpec { a: (4, false), b: (7, false) }));
    }

    /// A market in SCAN's family belongs to its coin's hour; anything else has no group.
    #[test]
    fn markets_group_by_coin_and_hour() {
        let scan = Scan::new(ScanConfig::default());
        let hour = Some("KXETH15M 26OCT1004".to_owned());
        assert_eq!(scan.group_of("KXETHD-26OCT1004-T2489.99"), hour);
        assert_eq!(scan.group_of("KXETH-26OCT1004-B2495"), hour);
        assert_eq!(scan.group_of("KXETH15M-26OCT100400-00"), hour);
        // SOL's range series is KXSOLE; its ladder and 15-minute series are KXSOLD, KXSOL15M.
        let sol = Some("KXSOL15M 26OCT1004".to_owned());
        assert_eq!(scan.group_of("KXSOLE-26OCT1004-B185"), sol);
        assert_eq!(scan.group_of("KXSOLD-26OCT1004-T184.99"), sol);
        assert_eq!(scan.group_of("KXSOL15M-26OCT100400-00"), sol);
        assert_eq!(scan.group_of("KXSOL-26OCT1004-B185"), None, "not the series the hourly range markets are listed under");
        assert_eq!(scan.group_of("KXETH15M-26OCT100415-15"), None, "not closing on the hour");
        assert_eq!(scan.group_of("KXNEAR15M-26OCT100400-00"), None, "no ladder of NEAR's is scanned");
        assert_eq!(scan.group_of("KXGOLD-26OCT1004-B1"), None);
    }
}
