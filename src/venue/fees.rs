//! Kalshi fees and balance rounding, exactly as `docs.kalshi.com/getting_started/fee_rounding`
//! describes:
//!
//! 1. trade fee = ceil_6dp(model fee)
//! 2. aligned change = floor_to_step(revenue − trade fee)   (revenue is signed, negative for buyers)
//! 3. rounding fee = (revenue − trade fee) − aligned change
//! 4. the order's accumulator takes the rounding fee
//! 5. the accumulator rebates whole balance steps, capped so the fill's net fee ≥ 0
//!
//! Model fee: taker 0.07·M·C·P·(1−P); maker 0.0175·M·C·P·(1−P) only on
//! `quadratic_with_maker_fees` series (all crypto 15m series are `quadratic` ×1 today).

use rust_decimal::{Decimal, RoundingStrategy};

/// The fee model of a series, overridable per event by `event_fee_update`.
#[derive(Debug, Clone, PartialEq)]
pub struct FeeModel {
    pub fee_type: String,
    pub multiplier: Decimal,
}

impl Default for FeeModel {
    fn default() -> Self {
        Self { fee_type: "quadratic".into(), multiplier: Decimal::ONE }
    }
}

impl FeeModel {
    /// Model fee for `count` contracts at YES-or-NO price `price` (P·(1−P) is symmetric).
    pub fn model_fee(&self, is_taker: bool, count: Decimal, price: Decimal) -> Decimal {
        let rate = match (self.fee_type.as_str(), is_taker) {
            (_, true) => Decimal::new(7, 2),
            ("quadratic_with_maker_fees", false) => Decimal::new(175, 4),
            _ => Decimal::ZERO,
        };
        rate * self.multiplier * count * price * (Decimal::ONE - price)
    }
}

pub fn ceil_6dp(value: Decimal) -> Decimal {
    value.round_dp_with_strategy(6, RoundingStrategy::ToPositiveInfinity)
}

/// Floors toward −∞ onto multiples of `step`.
pub fn floor_to_step(value: Decimal, step: Decimal) -> Decimal {
    (value / step).floor() * step
}

/// Ceils toward +∞ onto multiples of `step`.
pub fn ceil_to_step(value: Decimal, step: Decimal) -> Decimal {
    (value / step).ceil() * step
}

/// One fill's money, per the fee rounding doc.
#[derive(Debug, Clone, PartialEq)]
pub struct FillMoney {
    pub trade_fee: Decimal,
    pub rounding_fee: Decimal,
    pub rebate: Decimal,
    /// trade fee + rounding fee − rebate (never negative).
    pub net_fee: Decimal,
    /// What the balance moves by: aligned change + rebate = revenue − net fee.
    pub balance_change: Decimal,
}

/// Applies one fill to an order's accumulator. `revenue` is signed (negative for a buy).
pub fn fill_money(revenue: Decimal, model_fee: Decimal, step: Decimal, accumulator: &mut Decimal) -> FillMoney {
    let trade_fee = ceil_6dp(model_fee);
    let raw = revenue - trade_fee;
    let aligned = floor_to_step(raw, step);
    let rounding_fee = raw - aligned;
    *accumulator += rounding_fee;
    let cap = floor_to_step(trade_fee + rounding_fee, step);
    let rebate = floor_to_step(*accumulator, step).min(cap).max(Decimal::ZERO);
    *accumulator -= rebate;
    FillMoney {
        trade_fee,
        rounding_fee,
        rebate,
        net_fee: trade_fee + rounding_fee - rebate,
        balance_change: aligned + rebate,
    }
}

/// Worst-case fee-inclusive debit of buying `count` contracts at `price` (YES or NO
/// price), whatever way the order fills. This is what FUNDS caps.
///
/// Each fill rounds the balance change down to the step, by less than one step, and the
/// rebate is capped by that fill's own fee — so a zero-fee maker fill never gets its
/// rounding back. An order fills in at most one piece per 0.01 contract, so the bound is
/// cost + fee + one step per possible piece. When a 0.01 piece already lands on the step
/// grid with no fee, no fill can round and one step of margin is enough.
pub fn worst_debit(model: &FeeModel, is_taker: bool, count: Decimal, price: Decimal, step: Decimal) -> Decimal {
    let trade_fee = ceil_6dp(model.model_fee(is_taker, count, price));
    let piece = Decimal::new(1, 2);
    let pieces = (count / piece).ceil();
    let piece_fee = model.model_fee(is_taker, piece, price);
    let exact_pieces = ((piece * price) / step).fract() == Decimal::ZERO && piece_fee.is_zero();
    let margin = if exact_pieces {
        step
    } else if piece_fee >= step {
        // Every fill's fee is at least one step, so its rebate cap is too: the order's
        // rounding accumulator never carries two steps. Each piece's fee can also round
        // up by $0.000001.
        step * Decimal::TWO + pieces * Decimal::new(1, 6)
    } else {
        step * pieces
    };
    ceil_to_step(count * price + trade_fee, step) + margin
}

/// The balance step a fill proves: `revenue − fee_cost` always lands on the account's
/// grid. A value on the $0.0001 grid but off the $0.01 grid proves $0.0001; a value on
/// the $0.01 grid is consistent with both.
pub fn step_evidence(revenue: Decimal, fee_cost: Decimal) -> Option<Decimal> {
    let change = revenue - fee_cost;
    let cent = Decimal::new(1, 2);
    let deci = Decimal::new(1, 4);
    if (change / cent).fract() == Decimal::ZERO {
        Some(cent)
    } else if (change / deci).fract() == Decimal::ZERO {
        Some(deci)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn d(text: &str) -> Decimal {
        Decimal::from_str(text).unwrap()
    }

    /// §10: Kalshi's documented example at a $0.01 step, and E7 at a $0.0001 step.
    #[test]
    fn fee_and_balance_arithmetic_matches_kalshi_and_e7() {
        let mut accumulator = Decimal::ZERO;
        let money = fill_money(d("-0.055"), d("0.00363825"), d("0.01"), &mut accumulator);
        assert_eq!(money.trade_fee, d("0.003639"));
        assert_eq!(money.balance_change, d("-0.06"));
        assert_eq!(money.rounding_fee, d("0.001361"));
        assert_eq!(money.trade_fee + money.rounding_fee, d("0.005"));

        // E7: 0.37 NO at $0.27 moved this account's balance by −$0.1051.
        let model = FeeModel::default();
        let fee = model.model_fee(true, d("0.37"), d("0.27"));
        let mut accumulator = Decimal::ZERO;
        let money = fill_money(-(d("0.37") * d("0.27")), fee, d("0.0001"), &mut accumulator);
        assert_eq!(money.balance_change, d("-0.1051"));
        assert_eq!(step_evidence(-(d("0.37") * d("0.27")), money.net_fee), Some(d("0.0001")));
    }

    #[test]
    fn accumulator_rebates_whole_steps_across_fills() {
        // Kalshi's accumulator table: three fills each adding $0.004 at a $0.01 step.
        let mut accumulator = Decimal::ZERO;
        let mut rebates = Vec::new();
        for _ in 0..3 {
            // revenue −0.006 with a zero fee leaves a $0.004 rounding fee at a $0.01 step.
            let money = fill_money(d("-0.996"), d("0.01"), d("0.01"), &mut accumulator);
            rebates.push(money.rebate);
        }
        assert_eq!(rebates, vec![d("0"), d("0"), d("0.01")]);
        assert_eq!(accumulator, d("0.002"));
    }

    /// A zero-fee maker order at a deci-cent price, filled in 0.01 pieces,
    /// pays rounding on every piece and never gets it back. The bound must still hold.
    #[test]
    fn worst_debit_bounds_a_maker_order_filled_in_pieces() {
        let model = FeeModel::default();
        let (step, price) = (d("0.0001"), d("0.051"));
        let mut accumulator = Decimal::ZERO;
        let mut paid = Decimal::ZERO;
        for _ in 0..100 {
            let money = fill_money(-(d("0.01") * price), model.model_fee(false, d("0.01"), price), step, &mut accumulator);
            paid -= money.balance_change;
        }
        assert_eq!(paid, d("0.0600"));
        assert!(paid <= worst_debit(&model, false, d("1.00"), price, step));
        // On the cent grid a maker piece is exact, so the margin stays one step.
        assert_eq!(worst_debit(&model, false, d("1.00"), d("0.51"), step), d("0.5101"));
    }

    /// The bound holds on every grid price, maker and taker, for the worst fill pattern
    /// (1 contract in 0.01 pieces) and for a single fill, at the account's $0.0001 step.
    #[test]
    fn worst_debit_bounds_every_grid_price() {
        let model = FeeModel::default();
        let step = d("0.0001");
        let mut prices: Vec<Decimal> = (1..100).map(|cents| Decimal::new(cents, 2)).collect();
        prices.extend((1..100).map(|tenths| Decimal::new(tenths, 3)));
        prices.extend((901..1000).map(|tenths| Decimal::new(tenths, 3)));
        for price in prices {
            for taker in [false, true] {
                let bound = worst_debit(&model, taker, d("1.00"), price, step);
                let mut accumulator = Decimal::ZERO;
                let mut paid = Decimal::ZERO;
                for _ in 0..100 {
                    let money = fill_money(-(d("0.01") * price), model.model_fee(taker, d("0.01"), price), step, &mut accumulator);
                    paid -= money.balance_change;
                }
                assert!(paid <= bound, "pieces at {price} taker={taker}: paid {paid} > bound {bound}");
                let mut accumulator = Decimal::ZERO;
                let single = -fill_money(-price, model.model_fee(taker, d("1.00"), price), step, &mut accumulator).balance_change;
                assert!(single <= bound, "single fill at {price} taker={taker}");
            }
        }
    }

    /// §10: FUNDS $1.00 at an ask of $0.99 → the debit of the order shown and sent is
    /// ≤ $1.00 including fee.
    #[test]
    fn funds_cap_holds_at_a_99_cent_ask() {
        let model = FeeModel::default();
        let count = crate::exec::sizing::max_count(d("1.00"), d("0.99"), &model, true, d("0.0001"));
        assert!(count > Decimal::ZERO);
        assert!(worst_debit(&model, true, count, d("0.99"), d("0.0001")) <= d("1.00"));
        let one_more = count + d("0.01");
        assert!(worst_debit(&model, true, one_more, d("0.99"), d("0.0001")) > d("1.00"));
    }
}
