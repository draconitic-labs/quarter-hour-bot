//! FUNDS → contracts.

use rust_decimal::{prelude::ToPrimitive, Decimal};

use crate::venue::fees::{worst_debit, FeeModel};

/// The largest count on the 0.01-contract grid whose worst-case debit at `price`
/// (the price of the side being bought) is within `funds`. Zero if none fits.
pub fn max_count(funds: Decimal, price: Decimal, model: &FeeModel, is_taker: bool, step: Decimal) -> Decimal {
    if price <= Decimal::ZERO || funds <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    let centi = Decimal::new(1, 2);
    let fits = |hundredths: i64| worst_debit(model, is_taker, Decimal::new(hundredths, 2), price, step) <= funds;
    // Invariant: `low` fits (or is zero); `high` does not fit (a count costing more
    // than `funds` before fees can never fit).
    let mut low = 0_i64;
    let mut high = ((funds / price) / centi).ceil().to_i64().unwrap_or(i64::MAX / 4) + 1;
    while high - low > 1 {
        let mid = low + (high - low) / 2;
        if fits(mid) {
            low = mid;
        } else {
            high = mid;
        }
    }
    Decimal::new(low, 2)
}

/// A resting maker order that may later be amended to any lower price (Mode L follows
/// the ask down): sized so its worst debit fits FUNDS at every such price. One pip below
/// `price` stands for any lower price whose 0.01 pieces don't land on the step grid
/// (one step of rounding per piece); a lower price only costs less.
pub fn max_count_movable(funds: Decimal, price: Decimal, model: &FeeModel, step: Decimal) -> Decimal {
    let below = price - Decimal::new(1, 4);
    max_count(funds, price, model, false, step).min(max_count(funds, below, model, false, step))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    /// A maker order sized at 0.97 must fit FUNDS at every lower price on
    /// the fine grid, so following the ask down is never refused.
    #[test]
    fn movable_maker_size_fits_every_lower_price() {
        let (model, step, funds) = (FeeModel::default(), Decimal::from_str("0.0001").unwrap(), Decimal::from_str("1.00").unwrap());
        for target in (900..990).map(|mills| Decimal::new(mills, 3)) {
            let count = max_count_movable(funds, target, &model, step);
            assert!(count > Decimal::ZERO);
            for lower in (800..=990).map(|mills| Decimal::new(mills, 3)).filter(|lower| *lower <= target) {
                assert!(worst_debit(&model, false, count, lower, step) <= funds, "{count} placed at {target}, moved to {lower}");
            }
        }
    }
}
