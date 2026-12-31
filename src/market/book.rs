//! Integer order book in YES terms.
//!
//! The websocket subscription sets `use_yes_price: true`, so Kalshi reports no-side
//! levels on the YES scale: a NO bid at 30¢ arrives as a YES ask at 0.70. Yes-side
//! levels are YES bids; no-side levels are YES asks. Levels are integer pips →
//! integer centi-contracts, so a level that goes to exactly zero disappears.

use std::collections::BTreeMap;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Book {
    bids: BTreeMap<i64, i64>,
    asks: BTreeMap<i64, i64>,
}

impl Book {
    /// `yes` = YES bids, `no` = no-side levels already on the YES scale (YES asks).
    pub fn from_snapshot(yes: &[(i64, i64)], no: &[(i64, i64)]) -> Result<Self, String> {
        let mut book = Book::default();
        for &(price, qty) in yes {
            book.set(true, price, qty)?;
        }
        for &(price, qty) in no {
            book.set(false, price, qty)?;
        }
        Ok(book)
    }

    fn set(&mut self, yes_side: bool, price: i64, qty: i64) -> Result<(), String> {
        check_price(price)?;
        if qty < 0 {
            return Err(format!("negative snapshot level {qty} at {price}"));
        }
        if qty > 0 {
            self.side(yes_side).insert(price, qty);
        }
        Ok(())
    }

    /// Applies one delta. A level that would go negative means the book is wrong.
    pub fn apply(&mut self, yes_side: bool, price: i64, delta: i64) -> Result<(), String> {
        check_price(price)?;
        let levels = self.side(yes_side);
        let next = levels.get(&price).copied().unwrap_or(0) + delta;
        match next {
            0 => {
                levels.remove(&price);
            }
            qty if qty > 0 => {
                levels.insert(price, qty);
            }
            qty => return Err(format!("level went negative ({qty}) at {price}")),
        }
        Ok(())
    }

    fn side(&mut self, yes_side: bool) -> &mut BTreeMap<i64, i64> {
        if yes_side {
            &mut self.bids
        } else {
            &mut self.asks
        }
    }

    /// Best YES bid (price, size).
    pub fn best_bid(&self) -> Option<(i64, i64)> {
        self.bids.iter().next_back().map(|(price, qty)| (*price, *qty))
    }

    /// Best YES ask (price, size). The NO bid it came from is 1 − this price.
    pub fn best_ask(&self) -> Option<(i64, i64)> {
        self.asks.iter().next().map(|(price, qty)| (*price, *qty))
    }

    /// Best YES bid with `own` (price, size) — the bot's own resting bids — taken out.
    pub fn best_bid_without(&self, own: &[(i64, i64)]) -> Option<(i64, i64)> {
        self.bids.iter().rev().map(|(price, qty)| (*price, qty - own_at(own, *price))).find(|(_, qty)| *qty > 0)
    }

    /// Best YES ask with `own` (price, size) — the bot's own resting asks — taken out.
    pub fn best_ask_without(&self, own: &[(i64, i64)]) -> Option<(i64, i64)> {
        self.asks.iter().map(|(price, qty)| (*price, qty - own_at(own, *price))).find(|(_, qty)| *qty > 0)
    }

    /// What is on offer to a buyer of one side at `limit` or better, best price first:
    /// (that side's price, size). Buying NO at q lifts the YES bid at 1 − q.
    pub fn side_asks_up_to(&self, yes: bool, limit: i64) -> Vec<(i64, i64)> {
        if yes {
            self.asks.range(..=limit).map(|(price, qty)| (*price, *qty)).collect()
        } else {
            self.bids.range(crate::units::PIPS - limit..).rev().map(|(price, qty)| (crate::units::PIPS - price, *qty)).collect()
        }
    }

    /// Every level, as a snapshot lists them: (YES bids, YES asks). The replay hands the
    /// engine a snapshot of a book it starts to watch, as Kalshi does at subscribe time.
    #[cfg(test)]
    pub fn levels(&self) -> [Vec<(i64, i64)>; 2] {
        let list = |side: &BTreeMap<i64, i64>| side.iter().map(|(price, qty)| (*price, *qty)).collect();
        [list(&self.bids), list(&self.asks)]
    }

    pub fn crossed(&self) -> bool {
        matches!((self.best_bid(), self.best_ask()), (Some((bid, _)), Some((ask, _))) if bid >= ask)
    }
}

fn own_at(own: &[(i64, i64)], price: i64) -> i64 {
    own.iter().filter(|(at, _)| *at == price).map(|(_, qty)| qty).sum()
}

fn check_price(price: i64) -> Result<(), String> {
    if (1..crate::units::PIPS).contains(&price) {
        Ok(())
    } else {
        Err(format!("price {price} pips is outside (0, 1)"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// §10: a level going exactly to zero leaves no phantom level (E18), and the YES ask
    /// equals 1 − the best NO bid.
    #[test]
    fn zeroed_level_disappears_and_yes_ask_is_one_minus_best_no_bid() {
        // NO bids at 54¢ and 50¢ arrive on the YES scale as asks at 0.46 and 0.50.
        let mut book = Book::from_snapshot(&[(4500, 472_224), (4400, 100)], &[(4600, 902_813), (5000, 50)]).unwrap();
        let best_no_bid = 5400;
        assert_eq!(book.best_ask().unwrap().0, crate::units::PIPS - best_no_bid);
        assert_eq!(book.best_bid(), Some((4500, 472_224)));

        book.apply(true, 4500, -472_224).unwrap();
        assert_eq!(book.best_bid(), Some((4400, 100)), "zeroed level must vanish");
        book.apply(false, 4600, -902_813).unwrap();
        assert_eq!(book.best_ask(), Some((5000, 50)));
        assert!(!book.crossed());

        assert!(book.apply(true, 4400, -101).is_err(), "negative level is an error, not dust");
        book.apply(true, 5100, 1).unwrap();
        assert!(book.crossed());
    }

    /// A buyer's view of one side up to a limit, best price first (PICKUP's shadow fill
    /// and its journal use it).
    #[test]
    fn side_asks_list_what_a_buyer_can_take() {
        // YES bids 0.29 × 3.63 and 0.27 × 4; YES asks 0.31 × 2 and 0.40 × 9.
        let book = Book::from_snapshot(&[(2900, 363), (2700, 400)], &[(3100, 200), (4000, 900)]).unwrap();
        assert_eq!(book.side_asks_up_to(true, 3500), [(3100, 200)]);
        assert_eq!(book.side_asks_up_to(true, 4000), [(3100, 200), (4000, 900)]);
        assert!(book.side_asks_up_to(true, 3000).is_empty());
        // NO is offered at 0.71 (the 0.29 YES bid) and at 0.73.
        assert_eq!(book.side_asks_up_to(false, 7100), [(7100, 363)]);
        assert_eq!(book.side_asks_up_to(false, 9500), [(7100, 363), (7300, 400)]);
        assert!(book.side_asks_up_to(false, 7000).is_empty());
    }

    /// The bot's own resting orders are taken out of the best bid/ask.
    #[test]
    fn own_orders_leave_the_best_prices() {
        // YES bids 0.97 × 1.03 (ours) and 0.95 × 2; YES ask 0.98 × 5 (on the YES scale).
        let book = Book::from_snapshot(&[(9700, 103), (9500, 200)], &[(9800, 500)]).unwrap();
        assert_eq!(book.best_bid_without(&[(9700, 103)]), Some((9500, 200)));
        assert_eq!(book.best_bid_without(&[(9700, 3)]), Some((9700, 100)), "someone else also bids 0.97");
        assert_eq!(book.best_bid_without(&[]), Some((9700, 103)));
        assert_eq!(book.best_ask_without(&[(9800, 500)]), None);
    }
}
