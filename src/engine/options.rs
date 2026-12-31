//! What PICKUP and SCAN share: each has its own book, read from Kalshi's records, and its
//! own money — ALLOCATED, a per-order (per-event) cap and a daily loss stop — which never
//! draws on what Mode L and the box can spend.

use rust_decimal::Decimal;

use super::books::{OptionBook, LOSS_COUNT_MAX_MS, MAIN_LEAD_MS};
use super::trading::OptionControls;
use super::Engine;
use crate::exec::orders::{OrderRec, Owner};
use crate::units::{px_decimal, qty_decimal, usd, PIPS};
use crate::venue::fees::worst_debit;

/// How long after its close an entry Kalshi's records haven't counted keeps blocking
/// (the same two hours Mode L waits).
pub const AWAIT_SETTLEMENT_MS: i64 = 2 * 3_600_000;

/// Kalshi's records are read once a minute. A read older than this no longer vouches for
/// an option's P&L (the exec task is stuck or its replies are lost): the option stops.
const READ_STALE_MS: i64 = 180_000;

/// An option order sent this long before the shard balance was requested may or may not
/// be inside that balance yet: it is counted as spent since the read.
const BALANCE_LEAD_MS: i64 = 2_000;

/// One option's book as the engine last read it.
#[derive(Debug, Default)]
pub struct OptionState {
    pub book: OptionBook,
    /// When the last read landed, or why it failed. None: not read yet.
    pub read: Option<Result<i64, String>>,
    /// Where that read's fills start (orders older than this are not in `book`).
    pub from_ms: i64,
    /// Fills in that read, on the markets the books count, whose order Kalshi's order
    /// list does not hold. They are counted in the main book, as every fill always was;
    /// PICKUP and SCAN stop while there is one ("A difference shows as
    /// UNATTRIBUTED and blocks the two new options").
    pub unattributed: u32,
}

impl OptionState {
    pub fn set(&mut self, book: OptionBook, from_ms: i64, unattributed: u32, now: i64) {
        self.book = book;
        self.from_ms = from_ms;
        self.unattributed = unattributed;
        self.read = Some(Ok(now));
    }

    pub fn failed(&mut self, error: String) {
        self.read = Some(Err(error));
    }

    /// Why the option's own numbers stop it, if they do: its P&L unknown (not read, the
    /// read failed or is old, a market settled without a winner), its loss count cut
    /// short, or its daily loss stop.
    pub fn stopped(&self, option: &OptionControls, now: i64) -> Option<String> {
        match &self.read {
            None => return Some("locked — today's P&L not read yet".into()),
            Some(Err(error)) => return Some(format!("locked — today's P&L unknown ({error})")),
            Some(Ok(at)) if now - at > READ_STALE_MS => return Some(format!("locked — today's P&L was last read {} s ago", (now - at) / 1000)),
            // A read from before the number was typed did not look at this option's fills
            // (nor at an earlier run's): the next one comes within seconds.
            Some(Ok(at)) if *at < option.since_ms => return Some("locked — waiting for a read of Kalshi's records made after ALLOCATED was set".into()),
            Some(Ok(_)) => {}
        }
        if self.unattributed > 0 {
            return Some("locked — UNATTRIBUTED fill(s) in the daily read".into());
        }
        // The read reaches back 14 days at most. Past that the losses since ALLOCATED was
        // set would drop out of the count one by one and become spendable again.
        if option.since_ms > 0 && now - option.since_ms > LOSS_COUNT_MAX_MS {
            return Some("locked — ALLOCATED was set 14 days ago: press Enter on it (or change it) to start its loss count again".into());
        }
        if let Some(fault) = &self.book.fault {
            return Some(format!("locked — P&L unknown: {fault}"));
        }
        if self.book.today <= -option.loss_stop {
            return Some(format!("locked — daily loss stop reached ({} realized today)", usd(self.book.today)));
        }
        None
    }

    /// "today" line for the window. `lock`: what stops the option's next order now, if
    /// its money is set (shown here all the time, not only when an order is refused).
    pub fn day_text(&self, option: &OptionControls, at_risk: Decimal, left: Decimal, lock: Option<String>) -> String {
        let realized = match &self.read {
            Some(Ok(_)) => format!(
                "{} realized on {} market(s) · {} won · {} lost",
                usd(self.book.today),
                self.book.markets_today,
                self.book.won_today,
                self.book.lost_today
            ),
            Some(Err(error)) => format!("unknown ({error})"),
            None => "not read yet".into(),
        };
        format!(
            "today (UTC, from Kalshi's fills and settlements): {realized} · at risk now {} · ALLOCATED {} ({} left) · since it was set {}{}{}",
            usd(at_risk),
            usd(option.allocated),
            usd(left.max(Decimal::ZERO)),
            usd(self.book.since),
            // Shown whatever else holds the option: it is a fault in the records.
            if self.unattributed > 0 {
                format!(" · UNATTRIBUTED: {} fill(s) on these markets with no order in Kalshi's order list (each is named in the log; the stop lifts when they leave the daily read)", self.unattributed)
            } else {
                String::new()
            },
            match lock {
                Some(reason) if option.funded() => format!(" — {}", reason.trim_start_matches("locked — ")),
                _ => String::new(),
            }
        )
    }
}

impl Engine {
    fn option(&self, owner: Owner) -> Option<(&OptionControls, &OptionState)> {
        match owner {
            Owner::Pickup => Some((&self.trading.controls.pickup, &self.pickup.ledger)),
            Owner::Scan => Some((&self.trading.controls.scan, &self.scan.ledger)),
            Owner::Main => None,
        }
    }

    /// What one order has at risk: what its booked fills cost as purchases, plus the worst
    /// debit at its limit price of the contracts not booked yet — those Kalshi's reply
    /// says filled whose fill records haven't arrived (the reply comes 5–10 ms before the
    /// websocket's fill frame), and those still open. An answered IOC with every fill
    /// booked is exactly its fills' cost.
    pub(super) fn order_at_risk(&self, order: &OrderRec) -> Decimal {
        let open = if order.state.is_open() { (order.count - order.filled).max(0) } else { 0 };
        let pending = order.unbooked() + open;
        if pending == 0 {
            return order.cost;
        }
        let price = px_decimal(if order.bid { order.yes_price } else { PIPS - order.yes_price });
        order.cost + worst_debit(&self.fee_model(&order.ticker), !order.post_only, qty_decimal(pending), price, self.trading.ledger.step.step)
    }

    /// What the option has at risk now: its unsettled fills and its orders in flight.
    /// This run's orders are read from the order records (fresher than Kalshi's fill
    /// list); earlier runs' fills from the last read.
    pub(super) fn option_at_risk(&self, owner: Owner) -> Decimal {
        let Some((_, state)) = self.option(owner) else { return Decimal::ZERO };
        let mut total = Decimal::ZERO;
        let mut mine: Vec<&str> = Vec::new();
        for order in self.trading.orders.list.iter().filter(|order| Owner::of(&order.client_id) == owner) {
            if let Some(order_id) = &order.order_id {
                mine.push(order_id);
            }
            // Counted by a read (settled), or older than what a read covers.
            if state.book.counted.contains(&order.ticker) || order.created_ms < state.from_ms {
                continue;
            }
            total += self.order_at_risk(order);
        }
        total + state.book.open.iter().filter(|open| !mine.contains(&open.order_id.as_str())).map(|open| open.cost).sum::<Decimal>()
    }

    /// ALLOCATED, less the option's own net realized loss since it was set, less what is
    /// at risk now. Winnings are not added.
    pub(super) fn option_left(&self, owner: Owner) -> Decimal {
        let Some((option, state)) = self.option(owner) else { return Decimal::ZERO };
        option.allocated + state.book.since.min(Decimal::ZERO) - self.option_at_risk(owner)
    }

    /// Cash on the crypto shard Mode L and the box can spend at once: an option's order
    /// must leave it there. The box's part stays while a box is in flight, whatever its
    /// switch says by then: it finishes its hedge after OFF.
    pub(super) fn main_reserve(&self) -> Decimal {
        let controls = &self.trading.controls;
        let mode_l = if controls.on && controls.mode_l { controls.funds } else { Decimal::ZERO };
        let box_in_flight = self.boxes.trades.iter().any(|trade| trade.in_flight());
        let boxes = if (controls.on && controls.boxes) || box_in_flight { self.boxes.cfg.max_funds.map_or(controls.funds, |cap| cap.min(controls.funds)) } else { Decimal::ZERO };
        mode_l + boxes
    }

    /// What both options' orders may have taken from the crypto shard since its balance
    /// was read (the balance is re-read 1.5 s after every fill and every 30 s; until then
    /// it still shows that cash): every option order sent since shortly before that
    /// read, and any older one still open or with fills not booked (a create call can
    /// take seconds to reach Kalshi).
    fn options_spent_since_balance(&self) -> Decimal {
        let since = self.trading.shards_ms - BALANCE_LEAD_MS;
        self.trading
            .orders
            .list
            .iter()
            // (`updated_ms`: an order answered or filled since that read was requested.)
            .filter(|order| Owner::of(&order.client_id) != Owner::Main && (order.created_ms >= since || order.updated_ms >= since || order.state.is_open() || order.unbooked() > 0))
            .map(|order| self.order_at_risk(order))
            .sum()
    }

    /// A fill of the option that no read has counted yet and that is not an order of this
    /// run: an earlier run's entry. This run has no record of its window — its side, its
    /// tries, whether its pair was hedged — so the option sends nothing until Kalshi's
    /// records have counted it (its market settled and a read came). Bounded like this
    /// run's own "awaiting settlement" rails: a fill is at most 20 minutes before its
    /// market's close, and the wait ends two hours after that.
    fn earlier_run_entry(&self, owner: Owner, now: i64) -> Option<&str> {
        let (_, state) = self.option(owner)?;
        let mine = |order_id: &str| self.trading.orders.list.iter().any(|order| order.intent.is_some() && order.order_id.as_deref() == Some(order_id));
        let waiting = |ts_ms: i64| ts_ms == 0 || now - ts_ms <= MAIN_LEAD_MS + AWAIT_SETTLEMENT_MS;
        state.book.open.iter().find(|open| waiting(open.ts_ms) && !mine(&open.order_id)).map(|open| open.ticker.as_str())
    }

    /// Dollars a new live order of the option may spend: what is left of ALLOCATED and
    /// what the crypto shard holds above the main book's reserve. Err: the shared rails
    /// that stop it (KILL, the fuse, the reconciliation, its own P&L or loss stop, cash
    /// not read).
    pub(super) fn option_budget(&self, owner: Owner, now: i64) -> Result<Decimal, String> {
        let Some((option, state)) = self.option(owner) else { return Err("locked — not an option".into()) };
        if self.trading.controls.kill {
            return Err("locked — KILL".into());
        }
        if !self.trading.fuse_armed() {
            return Err("locked — the order-group fuse is not armed (not created yet, or triggered)".into());
        }
        // The last value Kalshi's balance gave: a booking after the balance read leaves
        // no current value until the next read, and must not open the rail meanwhile.
        match self.trading.ledger.reconciliation().or(self.trading.last_difference) {
            None => return Err("locked — the ledger has not been checked against Kalshi's balance yet".into()),
            Some(difference) if !difference.is_zero() => return Err(format!("locked — ledger − Kalshi is {}, not $0.00", usd(difference))),
            Some(_) => {}
        }
        if let Some(reason) = state.stopped(option, now) {
            return Err(reason);
        }
        if let Some(ticker) = self.earlier_run_entry(owner, now) {
            return Err(format!("locked — an entry from before this start isn't in today's P&L yet: {ticker}"));
        }
        let Some(shards) = &self.trading.shards else { return Err("locked — shard cash not read yet".into()) };
        // Cash on the shard, less the main book's reserve, less what option orders took
        // since that balance, less the hedge a SCAN pair in flight may still have to buy.
        let (_, hedge_cash) = self.hedges_owed();
        Ok(self.option_left(owner).min(shards.for_shard(2) - self.main_reserve() - self.options_spent_since_balance() - hedge_cash))
    }

    /// Contracts (centi) the order-group fuse still has room for: its limit less the last
    /// 15 s of booked fills, less everything of ours that can still match or has matched
    /// without a fill record yet (every open order's unfilled rest, every answered
    /// order's unbooked fills), less the hedges the two-leg trades in flight may still
    /// send (the box's and SCAN's: an option's order must not use up their room).
    pub(super) fn fuse_left(&self, now: i64) -> i64 {
        let recent: i64 = self.trading.ledger.fills.iter().filter(|booked| now - booked.fill.ts_ms < 15_000).map(|booked| booked.fill.count).sum();
        let pending: i64 = self.trading.orders.list.iter().map(|order| order.unbooked() + if order.state.is_open() { (order.count - order.filled).max(0) } else { 0 }).sum();
        let (hedges, _) = self.hedges_owed();
        (self.trading.fuse_limit * 100 - recent - pending - hedges).max(0)
    }

    /// Contracts (centi) one order may match without tripping the fuse: the room left,
    /// less 5 contracts.
    pub(super) fn fuse_room(&self, now: i64) -> i64 {
        (self.fuse_left(now) - 500).max(0)
    }

    /// The window's line for an option.
    pub(super) fn option_day_text(&self, owner: Owner, now: i64) -> String {
        match self.option(owner) {
            Some((option, state)) => state.day_text(option, self.option_at_risk(owner), self.option_left(owner), self.option_budget(owner, now).err()),
            None => String::new(),
        }
    }
}
