//! Separate books: whose money each fill is (PICKUP, SCAN, or the main book of Mode L,
//! the box and manual orders), from Kalshi's own fill, order and settlement records.
//!
//! - An option's realized P&L on a resolved market is the sum over its own fills of
//!   contracts × (1 if that side won, else 0, minus the price paid) minus the fee. Every
//!   fill is the purchase of one side at a price (a sale of YES is a purchase of NO at
//!   1 − price), so the books add up to Kalshi's per-market number whatever netting did.
//! - The main book's number is still `realized_today` (unchanged). On a market where an
//!   option also has fills, Kalshi's settlement payout covers both books' contracts, so
//!   the main book is given the payout of its own net position there instead.
//! - SCAN's pair settles on two or three markets at different times (DOGE's ladder
//!   30 minutes after its 15-minute market): its fills in one coin-hour group count only
//!   once every market of that group it has fills on is resolved, so one leg alone never
//!   shows a false loss or gain.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use rust_decimal::Decimal;

use super::mode_l::realized_today;
use crate::exec::orders::Owner;
use crate::units::{px_decimal, qty_decimal};
use crate::venue::orders::{VenueFill, VenueSettlement};

/// Mode L's daily read covers fills from this long before UTC midnight (the 23:45 window
/// fills yesterday and settles today). Kept exactly: the main book's number must not
/// change when a longer window is read for an option.
pub const MAIN_LEAD_MS: i64 = 1_200_000;

/// The furthest back a read goes for an option whose ALLOCATED was set long ago. Past it
/// the option's loss count would be cut short, so the option stops until the number is
/// set again (`OptionState::stopped`).
pub const BOOK_READ_MAX_MS: i64 = 14 * 86_400_000;

/// An option's read starts this long before its ALLOCATED was set: a position open at
/// that moment was bought at most 20 minutes before its market's close and can settle
/// up to two hours after it, and its result counts in "since" once it settles.
pub const SINCE_LEAD_MS: i64 = 2 * 3_600_000 + MAIN_LEAD_MS;

/// How old an ALLOCATED may be before its loss count can no longer be read back whole.
pub const LOSS_COUNT_MAX_MS: i64 = BOOK_READ_MAX_MS - SINCE_LEAD_MS;

/// One read of Kalshi's records for the books.
#[derive(Debug, Clone, Default)]
pub struct BookRead {
    /// Fills were read from here (Unix ms).
    pub from_ms: i64,
    /// Settlements were read from here: UTC midnight while no option's fills can lie in
    /// the read (the original's request), else `from_ms`.
    pub settlements_from_ms: i64,
    pub settlements: Vec<VenueSettlement>,
    /// Client ids filled in from Kalshi's order list (REST fills carry only the order id).
    pub fills: Vec<VenueFill>,
    /// The fills were tied to their orders (an option's fills can lie in the read).
    /// False: none can, and every fill is the main book's.
    pub attributed: bool,
    /// Fills on the series a book counts whose order has no known client id.
    pub unattributed: u32,
    /// Kalshi's order list was needed for those and could not be read.
    pub orders_error: Option<String>,
}

/// How a market came out, and when (None when the time is not known).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Resolved {
    pub yes: bool,
    pub at_ms: Option<i64>,
}

/// One option's book from one read.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct OptionBook {
    /// Realized on markets resolved today (UTC): the loss stop's number.
    pub today: Decimal,
    /// Realized by fills since ALLOCATED was last set, on resolved markets.
    pub since: Decimal,
    pub markets_today: u32,
    pub won_today: u32,
    pub lost_today: u32,
    /// Markets whose fills of this option are counted above.
    pub counted: HashSet<String>,
    /// Fills on markets not counted yet.
    pub open: Vec<OpenFill>,
    /// A market the option traded settled without a yes/no result: its P&L is unknown.
    pub fault: Option<String>,
}

/// One fill of an option on a market no read has counted yet.
#[derive(Debug, Clone, PartialEq)]
pub struct OpenFill {
    pub order_id: String,
    pub ticker: String,
    /// What it cost as a purchase: contracts × the bought side's price, plus the fee.
    pub cost: Decimal,
    /// When it filled (0: Kalshi's record had no readable time).
    pub ts_ms: i64,
}

#[derive(Debug, Clone, Default)]
pub struct DayBooks {
    /// The main book: (realized today, markets with fills, settled markets counted).
    pub main: (Decimal, u32, Vec<String>),
    pub pickup: OptionBook,
    pub scan: OptionBook,
}

/// What the books need besides the read.
pub struct BookCtx<'a> {
    pub day_start_ms: i64,
    /// Series whose settled P&L counts in the main book (15-minute series + box ladders).
    pub main_series: &'a [String],
    /// The box's ladders (the main book's own grouping, as before).
    pub ladders: &'a [String],
    /// When each option's ALLOCATED was last set: [PICKUP, SCAN].
    pub since_ms: [i64; 2],
    /// A market's result from a source other than the settlement record (lifecycle).
    pub known: &'a dyn Fn(&str) -> Option<Resolved>,
    /// SCAN's coin-hour group of a market ("KXETH 26OCT1004"), None outside the family.
    pub scan_group: &'a dyn Fn(&str) -> Option<String>,
}

fn owner(fill: &VenueFill) -> Owner {
    Owner::of(fill.client_order_id.as_deref().unwrap_or_default())
}

/// P&L of one fill held to settlement: contracts × (payout − price) − fee.
pub fn fill_pnl(fill: &VenueFill, yes_won: bool) -> Decimal {
    let payout = if fill.outcome_yes == yes_won { Decimal::ONE } else { Decimal::ZERO };
    qty_decimal(fill.count) * (payout - px_decimal(fill.side_price())) - fill.fee_cost
}

/// What a fill cost as a purchase: contracts × the bought side's price, plus the fee.
pub fn fill_cost(fill: &VenueFill) -> Decimal {
    qty_decimal(fill.count) * px_decimal(fill.side_price()) + fill.fee_cost
}

/// A market's result: the settlement record's when it says yes or no, else `known`.
fn resolve(ticker: &str, settlements: &[VenueSettlement], known: &dyn Fn(&str) -> Option<Resolved>) -> Option<Resolved> {
    settlements
        .iter()
        .find(|settlement| settlement.ticker == ticker)
        .and_then(|settlement| match settlement.result.as_str() {
            "yes" => Some(Resolved { yes: true, at_ms: settlement.settled_ms }),
            "no" => Some(Resolved { yes: false, at_ms: settlement.settled_ms }),
            _ => None,
        })
        .or_else(|| known(ticker))
}

/// One option's book. `group`: the pair group of a market (SCAN), None for no grouping.
fn option_book(mine: &[&VenueFill], read: &BookRead, ctx: &BookCtx, since_ms: i64, group: &dyn Fn(&str) -> Option<String>) -> OptionBook {
    let mut book = OptionBook::default();
    let tickers: BTreeSet<&str> = mine.iter().map(|fill| fill.ticker.as_str()).collect();
    let results: BTreeMap<&str, Option<Resolved>> = tickers.iter().map(|ticker| (*ticker, resolve(ticker, &read.settlements, ctx.known))).collect();
    // A group counts only when every market of it this option has fills on is resolved.
    let complete = |ticker: &str| match group(ticker) {
        Some(key) => tickers.iter().filter(|other| group(other).as_ref() == Some(&key)).all(|other| results[other].is_some()),
        None => true,
    };
    for ticker in &tickers {
        let fills = mine.iter().filter(|fill| fill.ticker == *ticker);
        let Some(resolved) = results[ticker].filter(|_| complete(ticker)) else {
            // A settlement record that names no winner (never seen on these markets) would
            // leave the option's P&L unknown: say so instead of guessing.
            if let Some(settlement) = read.settlements.iter().find(|settlement| settlement.ticker == *ticker && results[ticker].is_none()) {
                book.fault = Some(format!("{ticker} settled with result {:?}", settlement.result));
            }
            book.open.extend(fills.map(|fill| OpenFill { order_id: fill.order_id.clone(), ticker: fill.ticker.clone(), cost: fill_cost(fill), ts_ms: fill.ts_ms }));
            continue;
        };
        book.counted.insert((*ticker).to_owned());
        let mut market = Decimal::ZERO;
        for fill in fills {
            market += fill_pnl(fill, resolved.yes);
        }
        // Whether this market resolved at or after `from`. A pair's markets go together:
        // if any of its group resolved since, the whole group counts (one leg alone
        // would show a gain or a loss the pair never had).
        let resolved_since = |from: i64| {
            let then = |at: Option<i64>| at.is_none_or(|at| at >= from);
            match group(ticker) {
                Some(key) => tickers.iter().filter(|other| group(other).as_ref() == Some(&key)).any(|other| results[other].is_some_and(|other| then(other.at_ms))),
                None => then(resolved.at_ms),
            }
        };
        // Realized since ALLOCATED was set: every market resolved from then on, also one
        // whose position was already open when the number was typed.
        if resolved_since(since_ms) {
            book.since += market;
        }
        if resolved_since(ctx.day_start_ms) {
            book.today += market;
            book.markets_today += 1;
            if market > Decimal::ZERO {
                book.won_today += 1;
            } else if market < Decimal::ZERO {
                book.lost_today += 1;
            }
        }
    }
    book
}

/// Every book from one read.
pub fn day_books(read: &BookRead, ctx: &BookCtx) -> DayBooks {
    let of = |who: Owner| -> Vec<&VenueFill> { read.fills.iter().filter(|fill| owner(fill) == who).collect() };
    let (pickup_fills, scan_fills) = (of(Owner::Pickup), of(Owner::Scan));
    let pickup = option_book(&pickup_fills, read, ctx, ctx.since_ms[0], &|_| None);
    let scan = option_book(&scan_fills, read, ctx, ctx.since_ms[1], ctx.scan_group);

    // The main book, computed as before from today's settlements and the fills since
    // 20 minutes before midnight.
    let shared: BTreeSet<&str> = pickup_fills.iter().chain(&scan_fills).map(|fill| fill.ticker.as_str()).collect();
    // A read that starts where the main book's always did is used whole, as before. Only
    // a longer one (an option's ALLOCATED was set earlier) is cut back to that window; a
    // fill with no readable time is kept either way.
    let longer = read.from_ms < ctx.day_start_ms - MAIN_LEAD_MS;
    let main_fills: Vec<VenueFill> = read
        .fills
        .iter()
        .filter(|fill| owner(fill) == Owner::Main && (!longer || fill.ts_ms == 0 || fill.ts_ms >= ctx.day_start_ms - MAIN_LEAD_MS))
        .cloned()
        .collect();
    // Settlements asked for since midnight are used as they came, as before; a list asked
    // for from earlier is cut back to today's.
    let earlier = read.settlements_from_ms < ctx.day_start_ms;
    let today: Vec<VenueSettlement> = read
        .settlements
        .iter()
        .filter(|settlement| !earlier || settlement.settled_ms.is_none_or(|at| at >= ctx.day_start_ms))
        .map(|settlement| {
            let mut settlement = settlement.clone();
            if shared.contains(settlement.ticker.as_str()) {
                // Kalshi's payout here covers an option's contracts too: the main book gets
                // the payout of its own net position (unknown winner: left as Kalshi's).
                let net: i64 = main_fills.iter().filter(|fill| fill.ticker == settlement.ticker).map(|fill| if fill.outcome_yes { fill.count } else { -fill.count }).sum();
                match settlement.result.as_str() {
                    "yes" => settlement.revenue = qty_decimal(net.max(0)),
                    "no" => settlement.revenue = qty_decimal((-net).max(0)),
                    _ => {}
                }
            }
            settlement
        })
        .collect();
    let main = realized_today(&today, &main_fills, ctx.main_series, ctx.ladders);
    DayBooks { main, pickup, scan }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn d(text: &str) -> Decimal {
        Decimal::from_str(text).unwrap()
    }

    #[allow(clippy::too_many_arguments)]
    fn fill(trade: &str, client: &str, ticker: &str, outcome_yes: bool, count: i64, yes_price: i64, fee: &str, ts_ms: i64) -> VenueFill {
        VenueFill {
            trade_id: trade.into(),
            order_id: format!("o-{trade}"),
            client_order_id: Some(client.into()),
            ticker: ticker.into(),
            outcome_yes,
            count,
            yes_price,
            is_taker: true,
            fee_cost: d(fee),
            ts_ms,
            post_position: None,
        }
    }

    fn settled(ticker: &str, result: &str, revenue: &str, at_ms: i64) -> VenueSettlement {
        VenueSettlement { ticker: ticker.into(), result: result.into(), revenue: d(revenue), settled_ms: Some(at_ms) }
    }

    const DAY: i64 = 1_791_763_200_000; // 2026-10-12 00:00 UTC

    fn ctx<'a>(series: &'a [String], ladders: &'a [String], known: &'a dyn Fn(&str) -> Option<Resolved>, group: &'a dyn Fn(&str) -> Option<String>) -> BookCtx<'a> {
        BookCtx { day_start_ms: DAY, main_series: series, ladders, since_ms: [DAY - 86_400_000, DAY - 86_400_000], known, scan_group: group }
    }

    fn no_known(_: &str) -> Option<Resolved> {
        None
    }

    fn no_group(_: &str) -> Option<String> {
        None
    }

    /// PICKUP's 22 NO at 0.71 and Mode L's 23.01 NO at 0.85 on the same market: each book
    /// gets its own fills' result, and the two add up to Kalshi's number for the market.
    #[test]
    fn two_books_on_one_market_split_kalshis_number() {
        let market = "KXXRP15M-26OCT121230-30";
        let series = vec!["KXXRP15M".to_owned()];
        let read = BookRead {
            from_ms: DAY - MAIN_LEAD_MS,
            settlements: vec![settled(market, "no", "45.01", DAY + 60_000)],
            fills: vec![
                fill("a", "kh-pk-1", market, false, 2_200, 2_900, "0.3170", DAY + 1_000),
                fill("b", "kh-ml-1", market, false, 2_301, 1_500, "0.2054", DAY + 1_100),
            ],
            attributed: true,
            ..BookRead::default()
        };
        let books = day_books(&read, &ctx(&series, &[], &no_known, &no_group));
        // PICKUP: 22 × (1 − 0.71) − 0.3170 = 6.063. Mode L: 23.01 × 0.15 − 0.2054 = 3.2461.
        assert_eq!(books.pickup.today, d("6.0630"));
        assert_eq!(books.pickup.since, d("6.0630"));
        assert_eq!((books.pickup.markets_today, books.pickup.won_today, books.pickup.lost_today), (1, 1, 0));
        assert_eq!(books.main.0, d("3.2461"));
        assert_eq!(books.main.2, [market]);
        // Kalshi's number for the market: cash of both fills + the 45.01 payout.
        let kalshi = -d("22") * d("0.71") - d("0.3170") - d("23.01") * d("0.85") - d("0.2054") + d("45.01");
        assert_eq!(books.pickup.today + books.main.0, kalshi);
        assert!(books.scan.counted.is_empty() && books.pickup.open.is_empty());
    }

    /// With no option fills the main book's number is exactly `realized_today`'s, and a
    /// lost PICKUP entry counts in PICKUP's book only.
    #[test]
    fn the_main_book_is_unchanged_without_option_fills() {
        let series = vec!["KXBTC15M".to_owned(), "KXETH15M".to_owned()];
        let settlements = vec![settled("KXBTC15M-A", "no", "1.00", DAY + 5), settled("KXETH15M-B", "no", "0", DAY + 6)];
        let main = vec![fill("a", "kh-ml-1", "KXBTC15M-A", false, 100, 300, "0.0021", DAY + 1), fill("b", "kh-1", "KXETH15M-B", true, 100, 9_800, "0.0014", DAY + 2)];
        let old = realized_today(&settlements, &main, &series, &[]);
        let mut fills = main.clone();
        fills.push(fill("c", "kh-pk-9", "KXSOL15M-C", true, 500, 9_000, "0.0315", DAY + 3));
        let read = BookRead { from_ms: DAY - MAIN_LEAD_MS, settlements: [settlements, vec![settled("KXSOL15M-C", "no", "0", DAY + 9)]].concat(), fills, attributed: true, ..BookRead::default() };
        let books = day_books(&read, &ctx(&series, &[], &no_known, &no_group));
        assert_eq!(books.main, old);
        assert_eq!(books.main.0, d("-0.9535"));
        // 5 YES at 0.90 lost: −4.50 − 0.0315.
        assert_eq!(books.pickup.today, d("-4.5315"));
        assert_eq!((books.pickup.won_today, books.pickup.lost_today), (0, 1));
    }

    /// The owner decides the book, not the series: PICKUP's winning entry on a BTC market
    /// (a main-book series) and Kalshi's $5 payout for it leave the main book exactly
    /// where its own fills put it.
    #[test]
    fn an_options_fill_on_a_main_series_stays_out_of_the_main_book() {
        let series = vec!["KXBTC15M".to_owned()];
        let main = vec![fill("a", "kh-ml-1", "KXBTC15M-A", false, 100, 300, "0.0021", DAY + 1)];
        let (mine, theirs) = (settled("KXBTC15M-A", "no", "1.00", DAY + 5), settled("KXBTC15M-B", "yes", "5.00", DAY + 900));
        let old = realized_today(std::slice::from_ref(&mine), &main, &series, &[]);
        let mut fills = main.clone();
        fills.push(fill("b", "kh-pk-7", "KXBTC15M-B", true, 500, 9_000, "0.0315", DAY + 600));
        let read = BookRead { from_ms: DAY - MAIN_LEAD_MS, settlements: vec![mine, theirs], fills, attributed: true, ..BookRead::default() };
        let books = day_books(&read, &ctx(&series, &[], &no_known, &no_group));
        assert_eq!(books.main.0, old.0, "PICKUP's $5 payout is not the main book's");
        assert_eq!(books.main.1, old.1);
        // 5 YES at 0.90 won: 5 × 0.10 − 0.0315.
        assert_eq!(books.pickup.today, d("0.4685"));
    }

    /// A read reaching back days (an option's ALLOCATED was set then) gives the main book
    /// the number its own 20-minutes-before-midnight read gives: older fills are an
    /// option's business only.
    #[test]
    fn a_longer_read_leaves_the_main_books_number_alone() {
        let series = vec!["KXBTC15M".to_owned(), "KXBTCD".to_owned()];
        let ladder = "KXBTCD-26OCT1204-T82999.99";
        let settlements = vec![settled("KXBTC15M-A", "no", "1.00", DAY + 5), settled(ladder, "yes", "3.00", DAY + 14_400_000)];
        let today = vec![fill("a", "kh-ml-1", "KXBTC15M-A", false, 100, 300, "0.0021", DAY + 1), fill("b", "kh-ml-2", "KXBTC15M-A", false, 50, 400, "0.0010", DAY - 600_000)];
        let short = BookRead { from_ms: DAY - MAIN_LEAD_MS, settlements: settlements.clone(), fills: today.clone(), attributed: true, ..BookRead::default() };
        // The same day read from three days back: a manual ladder order filled two days
        // ago (its market settles today), and an old PICKUP entry.
        let mut fills = today;
        fills.push(fill("c", "", ladder, true, 300, 6_000, "0.0504", DAY - 2 * 86_400_000));
        fills.push(fill("d", "kh-pk-1", "KXBTC15M-Z", true, 100, 9_000, "0.0063", DAY - 2 * 86_400_000 + 5));
        let long = BookRead { from_ms: DAY - 3 * 86_400_000, settlements, fills, attributed: true, ..BookRead::default() };
        let context = ctx(&series, &[], &no_known, &no_group);
        assert_eq!(day_books(&long, &context).main, day_books(&short, &context).main);
        // A read of the usual length is used whole, as it always was — also a fill Kalshi
        // returned from just before its start, or one whose time could not be read.
        let mut edge = short.clone();
        edge.fills.push(fill("e", "kh-ml-3", "KXBTC15M-A", false, 10, 300, "0.0002", DAY - MAIN_LEAD_MS - 400));
        edge.fills.push(fill("f", "kh-ml-4", "KXBTC15M-A", false, 10, 300, "0.0002", 0));
        assert_eq!(day_books(&edge, &context).main, realized_today(&edge.settlements, &edge.fills, &series, &[]));
        // In the longer read the timeless fill is kept too; only the dated old ones go.
        let mut long_edge = long.clone();
        long_edge.fills.push(fill("f", "kh-ml-4", "KXBTC15M-A", false, 10, 300, "0.0002", 0));
        let mut short_edge = short.clone();
        short_edge.fills.push(fill("f", "kh-ml-4", "KXBTC15M-A", false, 10, 300, "0.0002", 0));
        assert_eq!(day_books(&long_edge, &context).main, day_books(&short_edge, &context).main);
    }

    /// The main book's settlements: a list asked for since midnight is used as it came
    /// (the original's request, while no option's fills can lie in the read); one asked
    /// for from earlier is cut back to today's, so yesterday's 23:50 result of a market
    /// filled at 23:45 stays in yesterday.
    #[test]
    fn the_main_book_counts_todays_settlements_only() {
        let series = vec!["KXBTC15M".to_owned()];
        let fills = vec![fill("a", "kh-ml-1", "KXBTC15M-Y", false, 100, 300, "0.0021", DAY - 900_000), fill("b", "kh-ml-2", "KXBTC15M-T", false, 100, 300, "0.0021", DAY + 1)];
        let (yesterday, today) = (settled("KXBTC15M-Y", "no", "1.00", DAY - 600_000), settled("KXBTC15M-T", "no", "1.00", DAY + 5));
        let context = ctx(&series, &[], &no_known, &no_group);
        // Asked for from 23:40 (an option's fills may lie in the read): both come back.
        let wide = BookRead { from_ms: DAY - MAIN_LEAD_MS, settlements_from_ms: DAY - MAIN_LEAD_MS, settlements: vec![yesterday.clone(), today.clone()], fills: fills.clone(), attributed: true, ..BookRead::default() };
        // Asked for since midnight (never funded): Kalshi returns today's alone.
        let plain = BookRead { from_ms: DAY - MAIN_LEAD_MS, settlements_from_ms: DAY, settlements: vec![today.clone()], fills: fills.clone(), ..BookRead::default() };
        let original = realized_today(std::slice::from_ref(&today), &fills, &series, &[]);
        assert_eq!(day_books(&wide, &context).main, original);
        assert_eq!(day_books(&plain, &context).main, original);
        assert_eq!(original.0, d("0.0279"), "one market: 1.00 − 0.97 − 0.0021");
        // And a list asked for since midnight is not second-guessed.
        let odd = BookRead { settlements: vec![yesterday.clone(), today.clone()], ..plain.clone() };
        assert_eq!(day_books(&odd, &context).main, realized_today(&[yesterday, today], &fills, &series, &[]));
    }

    /// A settlement record without a time counts today, in an option's book as in the
    /// main one (Kalshi's list was asked for today's).
    #[test]
    fn a_settlement_without_a_time_counts_today() {
        let market = "KXBTC15M-26OCT120015-15";
        let fills = vec![fill("a", "kh-pk-1", market, true, 100, 9_000, "0.0063", DAY + 5)];
        let untimed = VenueSettlement { ticker: market.into(), result: "no".into(), revenue: Decimal::ZERO, settled_ms: None };
        let read = BookRead { from_ms: DAY - MAIN_LEAD_MS, settlements: vec![untimed], fills, attributed: true, ..BookRead::default() };
        let books = day_books(&read, &ctx(&[], &[], &no_known, &no_group));
        assert_eq!(books.pickup.today, d("-0.9063"));
        assert_eq!((books.pickup.markets_today, books.pickup.lost_today), (1, 1));
        assert!(books.pickup.counted.contains(market));
    }

    /// A market that settled with no winner named leaves the option's P&L unknown: its
    /// fills stay at risk and the book says why.
    #[test]
    fn a_settlement_without_a_winner_is_a_fault_not_a_guess() {
        let market = "KXBTC15M-26OCT120015-15";
        let fills = vec![fill("a", "kh-pk-1", market, true, 100, 9_000, "0.0063", DAY + 5)];
        let read = BookRead { from_ms: DAY - MAIN_LEAD_MS, settlements: vec![settled(market, "void", "0.90", DAY + 900)], fills, attributed: true, ..BookRead::default() };
        let books = day_books(&read, &ctx(&[], &[], &no_known, &no_group));
        assert!(books.pickup.fault.as_deref().is_some_and(|fault| fault.contains("void")), "{:?}", books.pickup.fault);
        assert_eq!(books.pickup.today, Decimal::ZERO);
        assert_eq!(books.pickup.open.len(), 1);
    }

    /// A SCAN pair on DOGE: the 15-minute NO leg settles first and loses; the ladder YES
    /// leg settles 30 minutes later and pays. Until both are resolved neither counts and
    /// both stay at risk; then the pair's real result does.
    #[test]
    fn a_scan_pair_counts_only_when_every_leg_is_resolved() {
        let (ladder, fifteen) = ("KXDOGED-26OCT1204-T0.0849999", "KXDOGE15M-26OCT120400-00");
        let fills = vec![fill("a", "kh-sc-1", ladder, true, 400, 3_800, "0.0660", DAY + 1), fill("b", "kh-sc-2", fifteen, false, 400, 7_200, "0.0565", DAY + 2)];
        let group = |ticker: &str| ticker.contains("DOGE").then(|| "KXDOGE 26OCT1204".to_owned());
        let one = BookRead { from_ms: DAY - MAIN_LEAD_MS, settlements: vec![settled(fifteen, "yes", "0", DAY + 10)], fills: fills.clone(), attributed: true, ..BookRead::default() };
        let books = day_books(&one, &ctx(&[], &[], &no_known, &group));
        assert_eq!(books.scan.today, Decimal::ZERO, "the 15-minute leg alone would show −1.1765");
        assert!(books.scan.counted.is_empty());
        // At risk: 4 × 0.38 + 0.0660 and 4 × 0.28 + 0.0565.
        assert_eq!(books.scan.open.iter().map(|open| open.cost).sum::<Decimal>(), d("2.7625"));
        let both = BookRead { settlements: vec![settled(fifteen, "yes", "0", DAY + 10), settled(ladder, "yes", "4.00", DAY + 1_800_000)], ..one };
        let books = day_books(&both, &ctx(&[], &[], &no_known, &group));
        // 4 × (1 − 0.38) − 0.0660 − 4 × 0.28 − 0.0565 = 1.2375.
        assert_eq!(books.scan.today, d("1.2375"));
        assert_eq!(books.scan.counted.len(), 2);
        assert!(books.scan.open.is_empty());
        assert_eq!((books.scan.won_today, books.scan.lost_today), (1, 1), "one market of the pair pays, the other does not");
    }

    /// A pair's two markets count in "since" together. ALLOCATED typed between DOGE's
    /// 15-minute result and its ladder's, 30 minutes later: the pair resolved since, so
    /// both legs count — not the ladder's gain alone.
    #[test]
    fn a_pair_counts_since_allocated_as_one() {
        let (ladder, fifteen) = ("KXDOGED-26OCT1204-T0.0849999", "KXDOGE15M-26OCT120400-00");
        let fills = vec![fill("a", "kh-sc-1", ladder, true, 400, 3_800, "0.0660", DAY + 1), fill("b", "kh-sc-2", fifteen, false, 400, 7_200, "0.0565", DAY + 2)];
        let group = |ticker: &str| ticker.contains("DOGE").then(|| "KXDOGE15M 26OCT1204".to_owned());
        let read = BookRead { from_ms: DAY - MAIN_LEAD_MS, settlements: vec![settled(fifteen, "yes", "0", DAY + 10), settled(ladder, "yes", "4.00", DAY + 1_800_000)], fills, attributed: true, ..BookRead::default() };
        let mut context = ctx(&[], &[], &no_known, &group);
        context.since_ms = [DAY, DAY + 900_000];
        let books = day_books(&read, &context);
        assert_eq!(books.scan.since, d("1.2375"), "the pair's result, both legs");
        context.since_ms = [DAY, DAY + 1_800_001];
        assert_eq!(day_books(&read, &context).scan.since, Decimal::ZERO, "the whole pair resolved before the number was typed");
        // The same for "today": the 15-minute leg resolved a second before midnight, the
        // ladder's after it. The pair counts today, whole — not the ladder's gain alone.
        let across = BookRead { settlements: vec![settled(fifteen, "yes", "0", DAY - 1_000), settled(ladder, "yes", "4.00", DAY + 1_800_000)], ..read.clone() };
        assert_eq!(day_books(&across, &context).scan.today, d("1.2375"));
        // Both before midnight: yesterday's.
        let before = BookRead { settlements: vec![settled(fifteen, "yes", "0", DAY - 2_000), settled(ladder, "yes", "4.00", DAY - 1_000)], ..read.clone() };
        assert_eq!(day_books(&before, &context).scan.today, Decimal::ZERO);
    }

    /// A result known only from the lifecycle (Kalshi listed no settlement because the
    /// account's two books netted to nothing there) still resolves the option's fills.
    /// "Since ALLOCATED was set" goes by when a market resolved: a position already open
    /// when the number was typed counts once it resolves; a market resolved before it
    /// counts today but not since.
    #[test]
    fn a_lifecycle_result_resolves_what_no_settlement_lists() {
        let market = "KXBTC15M-26OCT120015-15";
        let fills = vec![fill("a", "kh-pk-1", market, true, 100, 9_000, "0.0063", DAY + 5), fill("b", "kh-pk-2", market, true, 100, 8_000, "0.0112", DAY + 50)];
        let read = BookRead { from_ms: DAY - MAIN_LEAD_MS, settlements: vec![], fills, attributed: true, ..BookRead::default() };
        let known = |ticker: &str| (ticker == market).then_some(Resolved { yes: true, at_ms: Some(DAY + 900_000) });
        let mut context = ctx(&[], &[], &known, &no_group);
        context.since_ms = [DAY + 10, DAY];
        let books = day_books(&read, &context);
        assert_eq!(books.pickup.today, d("0.2825"), "0.10 − 0.0063 + 0.20 − 0.0112");
        assert_eq!(books.pickup.since, d("0.2825"), "the market resolved after ALLOCATED was set: both fills, the one from before it too");
        context.since_ms = [DAY + 900_001, DAY];
        let books = day_books(&read, &context);
        assert_eq!((books.pickup.today, books.pickup.since), (d("0.2825"), Decimal::ZERO), "resolved before ALLOCATED was set");
        // Unresolved: at risk, not counted.
        let pending = day_books(&read, &ctx(&[], &[], &no_known, &no_group));
        assert_eq!(pending.pickup.today, Decimal::ZERO);
        assert_eq!(pending.pickup.open.len(), 2);
    }

    /// The identity the books rest on: for any sequence of fills on one market starting
    /// flat, the per-fill results add up to the cash with netting plus the settlement
    /// payout of the final position (Kalshi's number, which `realized_today` computes).
    #[test]
    fn per_fill_results_add_up_to_cash_with_netting_plus_the_payout() {
        let series = vec!["KXBTC15M".to_owned()];
        let market = "KXBTC15M-X";
        let mut seed = 0x2545_f491_4f6c_dd1d_u64;
        let mut next = |bound: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % bound
        };
        for case in 0..400 {
            let fills: Vec<VenueFill> = (0..1 + next(6))
                .map(|index| {
                    let yes = next(2) == 0;
                    fill(&format!("{case}-{index}"), "kh-ml-x", market, yes, 1 + next(500) as i64, 100 + 100 * next(98) as i64, "0.0100", DAY + 1 + index as i64)
                })
                .collect();
            let net: i64 = fills.iter().map(|fill| if fill.outcome_yes { fill.count } else { -fill.count }).sum();
            for yes_won in [true, false] {
                let payout = qty_decimal(if yes_won { net.max(0) } else { (-net).max(0) });
                let settlement = VenueSettlement { ticker: market.into(), result: if yes_won { "yes" } else { "no" }.into(), revenue: payout, settled_ms: Some(DAY + 99) };
                let (kalshi, ..) = realized_today(&[settlement], &fills, &series, &[]);
                let per_fill: Decimal = fills.iter().map(|fill| fill_pnl(fill, yes_won)).sum();
                assert_eq!(per_fill, kalshi, "case {case}, yes_won {yes_won}");
            }
        }
    }
}
