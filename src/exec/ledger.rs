//! The ledger: fills → position and cash, settlements, and
//! the reconciliation "ledger cash − Kalshi balance", which should read $0.0000.
//!
//! - Cash per fill = signed revenue − `fee_cost` (the venue's own fee number, never a
//!   modeled one; P24). Revenue nets against an opposite position the way Kalshi does:
//!   a YES+NO pair is worth $1 at once.
//! - The position before a fill comes from the venue's `post_position_fp` when present.
//! - Settlements are booked from Kalshi's settlement records (`revenue`, in cents).
//! - The account's balance step is learned from fills: `revenue − fee_cost` always
//!   lands on the step grid.

use std::collections::{BTreeMap, HashSet, VecDeque};

use rust_decimal::Decimal;

use crate::units::{px_decimal, qty_decimal, usd, PIPS};
use crate::venue::{
    fees::{fill_money, step_evidence, FeeModel},
    orders::{VenueCashMove, VenueFill, VenuePosition, VenueSettlement},
};

const KEEP_FILLS: usize = 500;

#[derive(Debug, Clone)]
pub struct BookedFill {
    pub fill: VenueFill,
    /// The fill in the order's own terms ("SOLD 0.02 NO @ 0.32"), else outcome terms.
    pub text: String,
    /// What this fill moved cash by: revenue − fee_cost.
    pub cash: Decimal,
    /// Kalshi's `fee_cost` against the published fee + rounding model.
    pub fee_check: String,
    /// The bot order this fill belongs to, described in the order's own terms.
    pub order: Option<String>,
    pub position_after: i64,
    /// Ledger position disagreed with the venue's `post_position_fp`.
    pub position_mismatch: Option<i64>,
}

#[derive(Debug, Clone, Default)]
pub struct Position {
    /// Signed contracts, centi: positive YES, negative NO.
    pub contracts: i64,
    /// Kalshi's latest figure (REST positions or the `market_positions` channel).
    pub venue: Option<i64>,
    /// Cash flow of fills booked here (negative = paid).
    pub cash: Decimal,
    pub fees: Decimal,
    /// Held before this run started (cost unknown to the ledger).
    pub pre_existing: bool,
}

#[derive(Debug, Clone)]
pub struct StepKnowledge {
    pub step: Decimal,
    pub proven: bool,
    pub note: String,
}

impl Default for StepKnowledge {
    fn default() -> Self {
        Self { step: Decimal::new(1, 2), proven: false, note: "assumed $0.01 until a fill proves otherwise".into() }
    }
}

#[derive(Debug, Default)]
pub struct Ledger {
    /// Kalshi balance at the startup reconcile, and when it was read.
    pub baseline: Option<(Decimal, i64)>,
    /// Cash moved by booked fills, settlements, deposits and withdrawals since the
    /// baseline.
    pub cash_delta: Decimal,
    pub fills: VecDeque<BookedFill>,
    seen_fills: HashSet<String>,
    seen_settlements: HashSet<String>,
    seen_cash_moves: HashSet<String>,
    /// Per-order rounding accumulators for the fee check (fee_rounding docs).
    accumulators: BTreeMap<String, Decimal>,
    /// Fills whose position change is already inside a seeded position (startup race):
    /// their cash is booked, their contracts are not applied again.
    pub position_included: HashSet<String>,
    pub positions: BTreeMap<String, Position>,
    pub settlements: VecDeque<VenueSettlement>,
    pub step: StepKnowledge,
    pub venue_balance: Option<(Decimal, i64)>,
    pub last_booking_ms: Option<i64>,
}

impl Ledger {
    /// A fill already inside the baseline balance and the seeded positions.
    pub fn mark_fill_seen(&mut self, fill: &VenueFill) {
        self.seen_fills.insert(fill.key());
    }

    pub fn has_fill(&self, fill: &VenueFill) -> bool {
        self.seen_fills.contains(&fill.key())
    }

    /// Books a fill once. Returns the booked record (None for a duplicate).
    pub fn book_fill(&mut self, fill: VenueFill, order: Option<(String, String)>, model: &FeeModel, now_ms: i64) -> Option<&BookedFill> {
        if !self.seen_fills.insert(fill.key()) {
            return None;
        }
        let delta = if fill.outcome_yes { fill.count } else { -fill.count };
        let included = self.position_included.remove(&fill.key());
        let position = self.positions.entry(fill.ticker.clone()).or_default();
        let current = if included { position.contracts - delta } else { position.contracts };
        let before = fill.post_position.map_or(current, |after| after - delta);
        let position_mismatch = (fill.post_position.is_some() && before != current).then_some(current);
        let revenue = revenue(&fill, before);
        let cash = revenue - fill.fee_cost;
        position.contracts = before + delta;
        position.cash += cash;
        position.fees += fill.fee_cost;
        let after = position.contracts;
        self.cash_delta += cash;
        self.last_booking_ms = Some(now_ms);
        let (order, text) = match order {
            Some((order, text)) => (Some(order), text),
            None => (None, fill.describe()),
        };

        if !self.step.proven {
            match step_evidence(revenue, fill.fee_cost) {
                Some(step) if step < Decimal::new(1, 2) => {
                    self.step = StepKnowledge {
                        step,
                        proven: true,
                        note: format!("proven by fill {text} (cash {})", usd(cash)),
                    };
                }
                Some(_) => self.step.note = format!("consistent with $0.01 so far (last: fill {text}, cash {})", usd(cash)),
                None => self.step.note = format!("fill {text} cash {} is off both grids — check fee_cost", usd(cash)),
            }
        }

        // Check Kalshi's fee against the published model, at the step now known.
        let accumulator = self.accumulators.entry(fill.order_id.clone()).or_default();
        let model_fee = model.model_fee(fill.is_taker, qty_decimal(fill.count), px_decimal(fill.side_price()));
        let expected = fill_money(revenue, model_fee, self.step.step, accumulator);
        let fee_check = if expected.net_fee == fill.fee_cost {
            format!("matches model at ${} step", self.step.step)
        } else {
            format!("model says {} at ${} step", usd(expected.net_fee), self.step.step)
        };

        self.fills.push_back(BookedFill { fill, text, cash, fee_check, order, position_after: after, position_mismatch });
        while self.fills.len() > KEEP_FILLS {
            self.fills.pop_front();
        }
        self.fills.back()
    }

    /// Books a settlement once (Kalshi pays `revenue`; there is no settlement fee).
    pub fn book_settlement(&mut self, settlement: VenueSettlement, now_ms: i64) -> bool {
        if !self.seen_settlements.insert(settlement.key()) {
            return false;
        }
        self.cash_delta += settlement.revenue;
        if let Some(position) = self.positions.get_mut(&settlement.ticker) {
            position.cash += settlement.revenue;
            position.contracts = 0;
        }
        self.last_booking_ms = Some(now_ms);
        self.settlements.push_back(settlement);
        while self.settlements.len() > 100 {
            self.settlements.pop_front();
        }
        true
    }

    /// Books a deposit or withdrawal that moved the balance after the baseline balance
    /// was requested (earlier ones are inside it), once. False when not booked.
    pub fn book_cash_move(&mut self, cash_move: &VenueCashMove, now_ms: i64) -> bool {
        let Some((_, requested_ms)) = self.baseline else { return false };
        if cash_move.at_ms < requested_ms || !self.seen_cash_moves.insert(cash_move.id.clone()) {
            return false;
        }
        self.cash_delta += cash_move.amount;
        self.last_booking_ms = Some(now_ms);
        true
    }

    /// Settlements that happened before this run are known to the baseline already.
    pub fn mark_settlement_seen(&mut self, settlement: &VenueSettlement) {
        self.seen_settlements.insert(settlement.key());
    }

    /// Venue positions from a reconcile: the first one seeds pre-existing positions.
    pub fn apply_venue_positions(&mut self, positions: &[VenuePosition], first: bool) {
        for position in self.positions.values_mut() {
            position.venue = Some(0);
        }
        for venue in positions {
            let entry = self.positions.entry(venue.ticker.clone()).or_default();
            entry.venue = Some(venue.position);
            if first && venue.position != 0 {
                entry.contracts = venue.position;
                entry.pre_existing = true;
            }
        }
    }

    /// Sets the baseline from a balance requested at `requested_ms`. Fills booked before
    /// the baseline existed count only if they happened after that request (earlier ones
    /// are already inside the balance) — no double counting at startup.
    pub fn set_baseline(&mut self, balance: Decimal, requested_ms: i64) {
        self.baseline = Some((balance, requested_ms));
        self.cash_delta = self.fills.iter().filter(|booked| booked.fill.ts_ms >= requested_ms).map(|booked| booked.cash).sum();
    }

    /// Keeps the newest balance by request time (a slow, older read never replaces it).
    pub fn set_venue_balance(&mut self, balance: Decimal, requested_ms: i64) {
        if self.venue_balance.is_none_or(|(_, at)| requested_ms >= at) {
            self.venue_balance = Some((balance, requested_ms));
        }
    }

    pub fn ledger_cash(&self) -> Option<Decimal> {
        self.baseline.map(|(balance, _)| balance + self.cash_delta)
    }

    /// Ledger cash − Kalshi balance, once Kalshi's balance was requested after the last
    /// booking.
    pub fn reconciliation(&self) -> Option<Decimal> {
        let (venue, requested_ms) = self.venue_balance?;
        if self.last_booking_ms.is_some_and(|booked| booked >= requested_ms) {
            return None;
        }
        Some(self.ledger_cash()? - venue)
    }
}

/// Signed revenue of a fill given the position before it (centi, + YES / − NO).
/// Buying a side pays its price per contract; contracts that net against an opposite
/// position return $1 each (a YES+NO pair settles at $1).
pub fn revenue(fill: &VenueFill, before: i64) -> Decimal {
    let count = fill.count;
    let netted = if fill.outcome_yes { count.min((-before).max(0)) } else { count.min(before.max(0)) };
    let price = if fill.outcome_yes { fill.yes_price } else { PIPS - fill.yes_price };
    -qty_decimal(count) * crate::units::px_decimal(price) + qty_decimal(netted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn fill(trade: &str, outcome_yes: bool, count: i64, yes_price: i64, fee: &str, post: Option<i64>) -> VenueFill {
        VenueFill {
            trade_id: trade.into(),
            order_id: "o1".into(),
            client_order_id: Some("kh-1".into()),
            ticker: "KXBTC15M-X".into(),
            outcome_yes,
            count,
            yes_price,
            is_taker: true,
            fee_cost: Decimal::from_str(fee).unwrap(),
            ts_ms: 1,
            post_position: post,
        }
    }

    #[test]
    fn buy_then_sell_nets_cash_and_position() {
        let mut ledger = Ledger { baseline: Some((Decimal::from_str("1.00").unwrap(), 0)), ..Ledger::default() };
        // Buy 0.37 NO at 0.27 (YES 0.73), fee 0.0052 → cash −0.1051.
        let model = FeeModel::default();
        let booked = ledger.book_fill(fill("t1", false, 37, 7300, "0.0052", Some(-37)), None, &model, 1).unwrap();
        assert_eq!(booked.cash, Decimal::from_str("-0.1051").unwrap());
        assert_eq!(booked.fee_check, "matches model at $0.0001 step");
        assert!(ledger.step.proven, "a $0.0001-grid cash change proves the step");
        // Sell the 0.37 NO at 0.30 = buy YES at 0.70: nets, returns 0.37 × 0.30 − fee.
        let booked = ledger.book_fill(fill("t2", true, 37, 7000, "0.0055", Some(0)), None, &model, 2).unwrap();
        // 0.37 × 0.30 = 0.111 revenue, minus the 0.0055 fee.
        assert_eq!(booked.cash, Decimal::from_str("0.1055").unwrap());
        assert_eq!(ledger.positions["KXBTC15M-X"].contracts, 0);
        assert!(ledger.book_fill(fill("t2", true, 37, 7000, "0.0055", Some(0)), None, &model, 3).is_none(), "duplicate");
        ledger.venue_balance = Some((Decimal::from_str("1.0004").unwrap(), 5));
        assert_eq!(ledger.reconciliation(), Some(Decimal::ZERO));
    }

    /// A fill booked before the startup balance read (an earlier-run
    /// order filling during the reconcile) must not be counted twice.
    #[test]
    fn fill_before_the_baseline_is_not_double_counted() {
        let model = FeeModel::default();
        let mut ledger = Ledger::default();
        let mut early = fill("t1", false, 37, 7300, "0.0052", Some(-37));
        early.ts_ms = 1_000; // happened before the balance request at 2_000
        ledger.book_fill(early, None, &model, 1_500);
        ledger.set_baseline(Decimal::from_str("5.0000").unwrap(), 2_000);
        ledger.set_venue_balance(Decimal::from_str("5.0000").unwrap(), 2_500);
        assert_eq!(ledger.reconciliation(), Some(Decimal::ZERO));
    }

    /// Deposits and withdrawals applied after the baseline are booked once;
    /// earlier ones are already inside it.
    #[test]
    fn deposits_and_withdrawals_after_the_baseline_keep_the_reconciliation_at_zero() {
        use crate::venue::orders::parse_cash_move;
        let record = |id: &str, cents: i64, fee: i64, ts: i64, status: &str| {
            serde_json::json!({"id": id, "amount_cents": cents, "fee_cents": fee, "created_ts": ts, "finalized_ts": ts, "status": status, "type": "apm"})
        };
        let mut ledger = Ledger::default();
        ledger.set_baseline(Decimal::from_str("100.0001").unwrap(), 1_791_639_000_000);
        let before = parse_cash_move(&record("d0", 3_000, 0, 1_791_548_019, "applied"), true).unwrap();
        let deposit = parse_cash_move(&record("d1", 2_000, 0, 1_791_639_924, "applied"), true).unwrap();
        assert_eq!(parse_cash_move(&record("d2", 1_000, 0, 1_791_639_950, "pending"), true), None, "not in the balance yet");
        assert!(!ledger.book_cash_move(&before, 1_791_640_000_000), "inside the baseline");
        assert!(ledger.book_cash_move(&deposit, 1_791_640_000_000));
        assert!(!ledger.book_cash_move(&deposit, 1_791_640_030_000), "listed again on the next refresh");
        ledger.set_venue_balance(Decimal::from_str("120.0001").unwrap(), 1_791_640_005_000);
        assert_eq!(ledger.reconciliation(), Some(Decimal::ZERO));
        // A withdrawal counts from its request (the money is held from then on).
        let withdrawal = parse_cash_move(&record("w1", 1_500, 0, 1_791_640_100, "pending"), false).unwrap();
        assert_eq!(withdrawal.amount, Decimal::from_str("-15").unwrap());
        assert_eq!(parse_cash_move(&record("w2", 1_000, 0, 1_791_640_100, "failed"), false), None);
        assert!(ledger.book_cash_move(&withdrawal, 1_791_640_200_000));
        ledger.set_venue_balance(Decimal::from_str("105.0001").unwrap(), 1_791_640_205_000);
        assert_eq!(ledger.reconciliation(), Some(Decimal::ZERO));
        // A fee-bearing deposit is booked net of its fee.
        let card = parse_cash_move(&record("d3", 1_000, 25, 1_791_640_300, "applied"), true).unwrap();
        assert_eq!(card.amount, Decimal::from_str("9.75").unwrap());
    }
}
