//! PICKUP and SCAN on a whole engine (the test rig): the rules both must keep,
//! and regressions.

use rust_decimal::Decimal;
use serde_json::Value;

use super::books::BookRead;
use super::testkit::{controls, funded, usd, Rig};
use super::trading::Controls;
use crate::exec::orders::Owner;
use crate::market::identity::{MarketMeta, PriceRange};
use crate::venue::fees::{worst_debit, FeeModel};
use crate::venue::orders::{CreateOrder, VenueFill};

const DAY: i64 = 1_791_763_200_000; // 2026-10-12 00:00 UTC
/// The 15-minute window 16:45 → 17:00 UTC (13:00 Eastern): it closes on the hour.
const OPEN: i64 = DAY + 16 * 3_600_000 + 45 * 60_000;
const CLOSE: i64 = OPEN + 900_000;
/// Prints start 30 s before the open: enough for the volatility estimate by the band,
/// too few for a strike of our own (Kalshi's is the one in the record).
const START: i64 = OPEN - 30_000;
const BTC: &str = "KXBTC15M-26OCT121300-00";
const ETH: &str = "KXETH15M-26OCT121300-00";
/// 40 s before the close: inside Mode L's band and the settlement minute.
const NOW: i64 = CLOSE - 40_000;

fn grid() -> Vec<PriceRange> {
    vec![PriceRange { start: 0, end: 1_000, step: 10 }, PriceRange { start: 1_000, end: 9_000, step: 100 }, PriceRange { start: 9_000, end: 10_000, step: 10 }]
}

fn market(series: &str, ticker: &str, index: &str, kind: &str, floor: Option<&str>, cap: Option<&str>, open_ms: i64) -> MarketMeta {
    MarketMeta {
        ticker: ticker.into(),
        series: series.into(),
        open_ms,
        close_ms: CLOSE,
        status: "active".into(),
        floor_strike: floor.map(usd),
        cap_strike: cap.map(usd),
        strike_type: Some(kind.into()),
        open_average_strike: kind == "greater_or_equal",
        decimals: Some(2),
        index_id: Some(index.into()),
        exchange_index: Some(2),
        price_ranges: grid(),
        expiration_value: None,
        result: None,
    }
}

/// The index at `base`, one print a second, stepping `swing` up and down: no net move
/// over any two seconds.
fn wobble(base: i64, swing: i64) -> impl Fn(i64) -> Decimal {
    move |at| Decimal::from(base + swing * ((at / 1000) % 2))
}

/// A rig with `series`' 15-minute windows live (strike 83,000 / 2,500) and every index
/// printed up to `until`: BTC at `btc` ± `swing`.
fn rig_with(series: &[&str], controls: Controls, btc: i64, swing: i64, until: i64) -> Rig {
    let mut rig = Rig::new(series, controls, START);
    let feed = |rig: &mut Rig, from: i64, to: i64| {
        let mut at = from;
        while at <= to {
            rig.prints("BRTI", at, at, wobble(btc, swing));
            if series.contains(&"KXETH15M") {
                rig.prints("ETHUSD_RTI", at, at, wobble(2_600, 1));
            }
            at += 1_000;
        }
    };
    feed(&mut rig, START, OPEN);
    rig.markets("KXBTC15M", vec![market("KXBTC15M", BTC, "BRTI", "greater_or_equal", Some("83000"), None, OPEN)], OPEN + 500);
    if series.contains(&"KXETH15M") {
        rig.markets("KXETH15M", vec![market("KXETH15M", ETH, "ETHUSD_RTI", "greater_or_equal", Some("2500"), None, OPEN)], OPEN + 500);
    }
    feed(&mut rig, OPEN + 1_000, until);
    rig
}

/// BTC locked on YES (the index 400 above the strike, quiet) up to `until`.
fn locked(controls: Controls, until: i64) -> Rig {
    rig_with(&["KXBTC15M"], controls, 83_400, 1, until)
}

/// The window ON with PICKUP funded and switched on; Mode L and the box off, so every
/// order in the test is PICKUP's.
fn pickup_live(allocated: &str, per_order: &str, loss_stop: &str) -> Controls {
    Controls { on: true, mode_l: false, pickup: funded(allocated, per_order, loss_stop), ..controls() }
}

/// Cash on the crypto shard, the fuse armed and the option's P&L read: a live order can go.
fn ready(rig: &mut Rig, cash: &str) {
    rig.open_for_orders(cash, NOW - 20_000);
    rig.book_read(BookRead { from_ms: DAY - 1_200_000, attributed: true, ..BookRead::default() }, NOW - 10_000);
    rig.sent();
}

/// YES bid 0.80 × 100 and YES asked at `ask` × `depth` contracts.
fn quote(rig: &mut Rig, ticker: &str, ask: i64, depth: i64, at: i64) {
    rig.snapshot(ticker, &[(8_000, 10_000)], &[(ask, depth * 100)], at);
}

fn pickup_orders(rig: &mut Rig) -> Vec<CreateOrder> {
    rig.sent().into_iter().filter(|order| order.client_order_id.starts_with("kh-pk-")).collect()
}

fn text(note: &Value, key: &str) -> String {
    note[key].as_str().unwrap_or_default().to_owned()
}

/// PICKUP's per-frame check is Mode L's own evaluation. On the same
/// book at the same moment its p_lock, p_use and edge are Mode L's, and it fires exactly
/// when that edge is above zero and the ask is at or under 0.95.
#[test]
fn the_fast_check_is_mode_ls_evaluation_at_the_ask() {
    for (ask, bid, fires) in [(9_000, 8_000, true), (9_500, 9_400, true), (9_510, 9_400, false), (9_000, 3_000, false), (7_100, 6_000, true)] {
        let mut rig = locked(controls(), NOW);
        rig.snapshot(BTC, &[(bid, 10_000)], &[(ask, 5_000)], NOW + 200);
        let found = rig.engine.mode_l_find(0, NOW + 200).expect("a live window");
        let math = found.math.as_ref().expect("lock math");
        let fired = rig.notes("pickup_fire");
        assert_eq!(fired.len(), usize::from(fires), "ask {ask} bid {bid}: {:?}", found.gate);
        let mode_l_clears = found.edge.is_some_and(|edge| edge > 0.0);
        assert_eq!(fires, mode_l_clears && ask <= 9_500, "ask {ask} bid {bid}: Mode L's edge {:?}", found.edge);
        if let Some(note) = fired.first() {
            assert_eq!(note["p_lock"].as_f64(), Some(math.p_lock));
            assert_eq!(note["p_use"].as_f64(), found.p_use);
            assert_eq!(note["edge"].as_f64(), found.edge);
            assert_eq!(text(note, "side"), "yes");
            assert_eq!(note["live"], false, "the window is OFF");
        }
    }
}

/// The Coinbase guard only ever lowers p_lock. A move away from the
/// strike leaves it as the prints gave it; a move toward it lowers it; a move through
/// it disarms. PICKUP's arm carries the guarded number.
#[test]
fn the_spot_guard_only_lowers_p_lock() {
    // A noisy index (±40 a second) 400 above the strike: locked, with room to fall.
    let mut rig = rig_with(&["KXBTC15M"], controls(), 83_400, 40, NOW - 1_000);
    rig.spot("BTC-USD", 83_400.0, NOW - 500);
    rig.prints("BRTI", NOW, NOW, wobble(83_400, 40)); // Coinbase stood at 83,400 when it came
    let lock = |rig: &Rig, at: i64| {
        let (found, math) = rig.engine.lock_part(0, at, 0.5).expect("a live window");
        (found.base.expect("lock math").p_lock, math.map(|math| math.p_lock), found.gate)
    };
    let (base, guarded, _) = lock(&rig, NOW + 100);
    assert_eq!(guarded, Some(base), "no move since the print: the prints' own number");
    assert!(base > 0.985 && base < 1.0, "{base}");

    rig.spot("BTC-USD", 83_700.0, NOW + 150);
    assert_eq!(lock(&rig, NOW + 160).1, Some(base), "a move away from the strike never raises it");

    let mut last = base;
    for (step, fall) in [50.0, 150.0, 300.0].into_iter().enumerate() {
        let at = NOW + 200 + 10 * step as i64;
        rig.spot("BTC-USD", 83_400.0 - fall, at);
        let (unguarded, guarded, _) = lock(&rig, at + 1);
        let guarded = guarded.expect("still YES-favored");
        assert_eq!(unguarded, base, "the unguarded number does not move with Coinbase");
        assert!(guarded < last, "a fall of {fall}: {guarded} is not under {last}");
        last = guarded;
    }
    // PICKUP: armed on the guarded number. After the 300 fall it is under the bar, and a
    // quote that cleared the bar a moment ago is left alone.
    assert!(last < 0.985, "{last}");
    quote(&mut rig, BTC, 9_000, 50, NOW + 300);
    assert!(rig.notes("pickup_fire").is_empty());
    // Under what the remaining prints must average (about 82,790 with 20 of the 60
    // prints in at 83,420): the other side would be favored. No lock at all.
    rig.spot("BTC-USD", 82_500.0, NOW + 400);
    let (_, guarded, gate) = lock(&rig, NOW + 401);
    assert_eq!(guarded, None);
    assert!(gate.is_some_and(|gate| gate.contains("Coinbase has moved past the threshold")));
    // Back where it was: armed again, and the same quote fires on the next frame.
    rig.spot("BTC-USD", 83_400.0, NOW + 500);
    rig.delta(BTC, false, 9_000, -100, NOW + 510);
    let fired = rig.notes("pickup_fire");
    assert_eq!(fired.len(), 1);
    assert_eq!(fired[0]["p_lock"].as_f64(), Some(base));
}

/// An arm is void once its index print would be stale. A quote that
/// clears the bar 1.4 s after the print fires; the same quote at 1.6 s does not.
#[test]
fn an_expired_arm_never_fires() {
    for (late_ms, fires) in [(1_400, true), (1_600, false)] {
        let mut rig = locked(controls(), NOW);
        quote(&mut rig, BTC, 9_700, 50, NOW + 200); // armed; asked above the cap
        assert!(rig.notes("pickup_fire").is_empty());
        // Sellers come in at 0.90: a book delta, which re-arms nothing.
        rig.delta(BTC, false, 9_000, 5_000, NOW + late_ms);
        assert_eq!(rig.notes("pickup_fire").len(), usize::from(fires), "{late_ms} ms after the print");
    }
}

/// A decision that is not live never reaches `place()`. OFF, its money
/// at $0, switched off, its market off, or KILL: the decision is journaled as a shadow
/// order, filled from the book 20 ms later, and no order is created.
#[test]
fn a_shadow_decision_never_sends_an_order() {
    let live = pickup_live("50", "20", "10");
    let cases: [(&str, Controls); 5] = [
        ("the window OFF", Controls { on: false, ..live.clone() }),
        ("its money at $0", Controls { pickup: funded("50", "0", "10"), ..live.clone() }),
        ("switched off", Controls { pickup: super::trading::OptionControls { enabled: false, ..funded("50", "20", "10") }, ..live.clone() }),
        ("its market off", Controls { pickup: super::trading::OptionControls { disabled: vec!["KXBTC15M".into()], ..funded("50", "20", "10") }, ..live.clone() }),
        ("KILL", Controls { kill: true, ..live.clone() }),
    ];
    for (name, controls) in cases {
        let mut rig = locked(controls, NOW);
        ready(&mut rig, "200");
        quote(&mut rig, BTC, 9_000, 50, NOW + 200);
        let fired = rig.notes("pickup_fire");
        assert_eq!(fired.len(), 1, "{name}");
        assert_eq!(fired[0]["live"], false, "{name}");
        assert!(rig.sent().is_empty(), "{name}: an order was created");
        // The shadow order meets the book as it stands 20 ms later.
        rig.delta(BTC, true, 7_900, 100, NOW + 221);
        let filled = rig.notes("pickup_shadow_fill");
        assert_eq!(filled.len(), 1, "{name}");
        assert_eq!(text(&filled[0], "filled"), text(&fired[0], "count"), "{name}");
        assert!(rig.sent().is_empty(), "{name}");
    }
}

/// A shadow fill is held back from the window's later shadow orders: ten contracts
/// offered at 0.90 are counted once, not once per shadow order. (The book still shows
/// them — a shadow takes nothing — so the window's second and third shadow orders go
/// out for the same ten, and meet none.)
#[test]
fn shadow_orders_do_not_fill_the_same_contracts_twice() {
    let mut rig = locked(controls(), NOW);
    quote(&mut rig, BTC, 9_000, 10, NOW + 200); // 10 offered; FUNDS $20 would take 22
    for at in [NOW + 221, NOW + 260, NOW + 300] {
        rig.delta(BTC, true, 7_900, 100, at); // the order due by now resolves, the next goes out
    }
    assert_eq!(rig.notes("pickup_fire").len(), 3, "three IOCs a window");
    let filled: Vec<String> = rig.notes("pickup_shadow_fill").iter().map(|note| text(note, "filled")).collect();
    assert_eq!(filled, ["10", "0", "0"]);
}

/// A live order is PICKUP's own: an IOC buy of the favored side at the ask that cleared
/// the bar, within PER ORDER, carrying its prefix and the fuse's order group.
#[test]
fn a_live_order_is_an_ioc_at_the_ask_within_per_order() {
    let mut rig = locked(pickup_live("50", "20", "10"), NOW);
    ready(&mut rig, "200");
    quote(&mut rig, BTC, 9_000, 50, NOW + 200);
    let orders = rig.sent();
    assert_eq!(orders.len(), 1);
    let order = &orders[0];
    assert!(order.client_order_id.starts_with("kh-pk-"));
    assert_eq!((order.ticker.as_str(), order.book_side, order.yes_price), (BTC, "bid", 9_000));
    assert!(order.immediate_or_cancel && !order.post_only && !order.reduce_only);
    assert_eq!(order.order_group_id.as_deref(), Some("group-1"));
    let debit = worst_debit(&FeeModel::default(), true, Decimal::new(order.count, 2), usd("0.90"), usd("0.0001"));
    assert!(debit <= usd("20") && debit > usd("19.9"), "sized to PER ORDER: {debit}");
    let fired = rig.notes("pickup_fire");
    assert_eq!(fired[0]["live"], true);
    assert_eq!(text(&fired[0], "client_id"), order.client_order_id);
}

/// Kalshi's reply names the filled count 5–10 ms before
/// the fill records arrive. In that gap the order must still count as unanswered and at
/// risk — before the fix a second and third IOC went out at the full PER ORDER each.
#[test]
fn an_answered_order_counts_until_its_fills_are_booked() {
    let mut rig = locked(pickup_live("50", "20", "10"), NOW);
    ready(&mut rig, "200");
    quote(&mut rig, BTC, 9_000, 50, NOW + 200);
    let first = rig.sent().remove(0);
    // Kalshi: 5 of it filled, the rest canceled. The fill frame has not come yet.
    rig.answer_ioc(&first, 500, NOW + 215);
    let unbooked = worst_debit(&FeeModel::default(), true, usd("5"), usd("0.90"), usd("0.0001"));
    assert_eq!(rig.engine.option_at_risk(Owner::Pickup), unbooked, "the 5 contracts are at risk before their fill record");
    for at in [NOW + 216, NOW + 218, NOW + 220] {
        rig.delta(BTC, false, 9_000, -10, at);
        assert!(rig.sent().is_empty(), "a second IOC went out before the first one's fills were booked");
    }
    // The fill record: 5 at 0.90, fee $0.0315.
    rig.fill(&first, 500, 9_000, "0.0315", NOW + 225);
    assert_eq!(rig.engine.option_at_risk(Owner::Pickup), usd("4.5315"));
    assert_eq!(rig.engine.option_left(Owner::Pickup), usd("45.4685"));
    // Now the next IOC may go, for what is left of PER ORDER: $20 − $4.5315.
    rig.delta(BTC, false, 9_000, -10, NOW + 230);
    let second = rig.sent().remove(0);
    let debit = worst_debit(&FeeModel::default(), true, Decimal::new(second.count, 2), usd("0.90"), usd("0.0001"));
    assert!(debit <= usd("15.4685") && debit > usd("15.3"), "{debit}");
    // Two answers that filled nothing; the window's third IOC is its last.
    rig.answer_ioc(&second, 0, NOW + 245);
    rig.delta(BTC, false, 9_000, -10, NOW + 250);
    let third = rig.sent().remove(0);
    rig.answer_ioc(&third, 0, NOW + 265);
    rig.delta(BTC, false, 9_000, -10, NOW + 270);
    assert!(rig.sent().is_empty(), "a fourth IOC in one window");
}

/// The fuse counts what can still match: an order in flight and fills not yet booked
/// take their contracts out of the room a new order is sized to.
#[test]
fn the_fuse_room_counts_orders_in_flight() {
    let mut rig = locked(pickup_live("500", "200", "10"), NOW);
    ready(&mut rig, "2000");
    assert_eq!(rig.engine.fuse_room(NOW + 100), 9_500, "100 contracts a 15 s, less 5");
    quote(&mut rig, BTC, 9_000, 500, NOW + 200);
    let first = rig.sent().remove(0);
    assert_eq!(first.count, 9_500, "PER ORDER would buy 220: the fuse room caps it");
    assert_eq!(rig.engine.fuse_room(NOW + 201), 0, "in flight: it may all match");
    rig.answer_ioc(&first, 9_500, NOW + 215);
    assert_eq!(rig.engine.fuse_room(NOW + 216), 0, "answered, its fills not booked yet");
    rig.fill(&first, 9_500, 9_000, "0.5985", NOW + 225);
    assert_eq!(rig.engine.fuse_room(NOW + 226), 0, "booked: inside the 15 s");
}

/// PICKUP's rails, one at a time: each stops the order that would otherwise go.
#[test]
fn each_rail_stops_a_live_order() {
    let funded_rig = |controls: Controls, cash: &str| {
        let mut rig = locked(controls, NOW);
        ready(&mut rig, cash);
        rig
    };
    let fires = |rig: &mut Rig| {
        quote(rig, BTC, 9_000, 50, NOW + 200);
        pickup_orders(rig)
    };
    // The control: with nothing in the way it fires.
    assert_eq!(fires(&mut funded_rig(pickup_live("50", "20", "10"), "200")).len(), 1);

    // ALLOCATED under PER ORDER: the order is cut to ALLOCATED.
    let orders = fires(&mut funded_rig(pickup_live("6", "20", "10"), "200"));
    let debit = worst_debit(&FeeModel::default(), true, Decimal::new(orders[0].count, 2), usd("0.90"), usd("0.0001"));
    assert!(debit <= usd("6") && debit > usd("5.9"), "{debit}");

    // The fuse: no order group yet.
    let mut rig = locked(pickup_live("50", "20", "10"), NOW);
    rig.balance("200", Some("startup"), NOW - 20_000);
    rig.book_read(BookRead { from_ms: DAY - 1_200_000, attributed: true, ..BookRead::default() }, NOW - 10_000);
    rig.sent();
    assert!(fires(&mut rig).is_empty(), "no fuse, no order");

    // Its own P&L not read; read too long ago; the read failed.
    let mut rig = locked(pickup_live("50", "20", "10"), NOW);
    rig.open_for_orders("200", NOW - 20_000);
    rig.sent();
    assert!(fires(&mut rig).is_empty(), "P&L not read yet");
    let mut rig = locked(pickup_live("50", "20", "10"), NOW);
    rig.open_for_orders("200", NOW - 400_000);
    rig.book_read(BookRead { from_ms: DAY - 1_200_000, attributed: true, ..BookRead::default() }, NOW - 181_000);
    rig.sent();
    assert!(fires(&mut rig).is_empty(), "a read 3 minutes old vouches for nothing");

    // The daily loss stop: a lost PICKUP entry of −$10.6455 today against a $10 stop.
    let lost = "KXBTC15M-26OCT120115-15";
    let fill = VenueFill {
        trade_id: "t-lost".into(),
        order_id: "o-lost".into(),
        client_order_id: Some("kh-pk-earlier".into()),
        ticker: lost.into(),
        outcome_yes: true,
        count: 1_150,
        yes_price: 9_200,
        is_taker: true,
        fee_cost: usd("0.0655"),
        ts_ms: DAY + 3_600_000,
        post_position: None,
    };
    let settlement = crate::venue::orders::VenueSettlement { ticker: lost.into(), result: "no".into(), revenue: Decimal::ZERO, settled_ms: Some(DAY + 3_700_000) };
    let mut rig = locked(pickup_live("50", "20", "10"), NOW);
    rig.open_for_orders("200", NOW - 20_000);
    rig.book_read(BookRead { from_ms: DAY - 1_200_000, settlements: vec![settlement], fills: vec![fill], attributed: true, ..BookRead::default() }, NOW - 10_000);
    rig.sent();
    assert_eq!(rig.engine.pickup.ledger.book.today, usd("-10.6455"));
    assert!(fires(&mut rig).is_empty(), "past its daily loss stop");

    // Cash above the main book's reserve: $23 on the shard, Mode L's FUNDS of $20 held
    // back, so PICKUP may spend $3 — and Mode L's own order goes for its $20.
    let mut rig = funded_rig(Controls { mode_l: true, ..pickup_live("50", "20", "10") }, "23");
    quote(&mut rig, BTC, 9_000, 50, NOW + 200);
    let orders = rig.sent();
    let debit_of = |prefix: &str| -> Decimal {
        orders.iter().filter(|order| order.client_order_id.starts_with(prefix)).map(|order| worst_debit(&FeeModel::default(), true, Decimal::new(order.count, 2), usd("0.90"), usd("0.0001"))).sum()
    };
    assert!(debit_of("kh-pk-") <= usd("3") && debit_of("kh-pk-") > usd("2.9"), "{}", debit_of("kh-pk-"));
    assert!(debit_of("kh-ml-") <= usd("20") && debit_of("kh-ml-") > usd("19.9"), "Mode L keeps its $20: {}", debit_of("kh-ml-"));
}

/// The reconciliation rail holds between balance reads. A ledger $50 off Kalshi's
/// balance stops PICKUP; a booking after that read leaves no current value, and the
/// last one still stops it (before the fix, the missing value let the order through).
#[test]
fn a_ledger_off_kalshis_balance_stops_the_option_until_a_read_clears_it() {
    let mut rig = locked(pickup_live("50", "20", "10"), NOW);
    ready(&mut rig, "200");
    rig.balance("150", None, NOW - 5_000); // Kalshi says $150; the ledger has $200
    quote(&mut rig, BTC, 9_700, 50, NOW + 100);
    // A fill of somebody else's order is booked: the ledger now has no value to compare.
    let stranger = CreateOrder {
        ticker: ETH.into(),
        client_order_id: "manual-1".into(),
        book_side: "bid",
        count: 100,
        yes_price: 5_000,
        immediate_or_cancel: true,
        post_only: false,
        reduce_only: false,
        exchange_index: 2,
        order_group_id: None,
        expiration_s: None,
    };
    rig.fill(&stranger, 100, 5_000, "0.0175", NOW + 150);
    assert_eq!(rig.engine.trading.ledger.reconciliation(), None);
    rig.delta(BTC, false, 9_000, 5_000, NOW + 200);
    assert!(rig.sent().is_empty(), "the ledger was $50 off at the last read");
    // A read that agrees: 200 − 0.5175 for the stranger's fill.
    rig.balance("199.4825", None, NOW + 300);
    rig.delta(BTC, false, 9_000, -10, NOW + 400);
    assert_eq!(pickup_orders(&mut rig).len(), 1);
}

/// One market a quarter-hour: with a PICKUP fill on BTC, a quote on ETH that clears
/// the bar in the same quarter-hour is left alone. (The control: with nothing on BTC
/// the same ETH quote fires.)
#[test]
fn one_market_per_quarter_hour() {
    let two = || {
        let mut rig = rig_with(&["KXBTC15M", "KXETH15M"], pickup_live("50", "20", "10"), 83_400, 1, NOW);
        ready(&mut rig, "200");
        rig
    };
    let mut rig = two();
    quote(&mut rig, ETH, 9_000, 50, NOW + 205);
    assert_eq!(pickup_orders(&mut rig).len(), 1, "ETH alone clears the bar and fires");

    let mut rig = two();
    quote(&mut rig, BTC, 9_000, 50, NOW + 200);
    let first = pickup_orders(&mut rig).remove(0);
    quote(&mut rig, ETH, 9_000, 50, NOW + 205);
    assert!(pickup_orders(&mut rig).is_empty(), "ETH while BTC's order is unanswered");
    rig.answer_ioc(&first, 500, NOW + 215);
    rig.fill(&first, 500, 9_000, "0.0315", NOW + 225);
    rig.delta(ETH, false, 9_000, -10, NOW + 230);
    assert!(pickup_orders(&mut rig).is_empty(), "ETH while PICKUP holds BTC this quarter-hour");
}

/// A PICKUP fill Kalshi's records hold: `count` contracts of YES at `price` on `ticker`.
fn pickup_fill(order_id: &str, client_id: &str, ticker: &str, count: i64, price: i64, fee: &str, at: i64) -> VenueFill {
    VenueFill {
        trade_id: format!("t-{order_id}"),
        order_id: order_id.into(),
        client_order_id: Some(client_id.into()),
        ticker: ticker.into(),
        outcome_yes: true,
        count,
        yes_price: price,
        is_taker: true,
        fee_cost: usd(fee),
        ts_ms: at,
        post_position: None,
    }
}

fn settlement(ticker: &str, result: &str, at: i64) -> crate::venue::orders::VenueSettlement {
    crate::venue::orders::VenueSettlement { ticker: ticker.into(), result: result.into(), revenue: Decimal::ZERO, settled_ms: Some(at) }
}

/// A restart forgets this run's windows. An entry of an earlier run
/// that Kalshi's records have not counted yet — here 5 YES on the live BTC window,
/// bought before the restart — stops every new PICKUP order (its side, its tries and
/// what it spent of PER ORDER are not known here), and the window says why all the
/// time. Once a read has counted it, PICKUP goes on.
#[test]
fn an_entry_from_before_a_restart_stops_the_option_until_it_is_counted() {
    let mut rig = locked(pickup_live("50", "20", "10"), NOW);
    rig.open_for_orders("200", NOW - 20_000);
    let held = pickup_fill("o-before", "kh-pk-before-the-restart", BTC, 500, 9_000, "0.0315", NOW - 60_000);
    rig.book_read(BookRead { from_ms: DAY - 1_200_000, fills: vec![held.clone()], attributed: true, ..BookRead::default() }, NOW - 10_000);
    rig.sent();
    assert_eq!(rig.engine.option_at_risk(Owner::Pickup), usd("4.5315"), "it counts against ALLOCATED");
    quote(&mut rig, BTC, 9_000, 50, NOW + 200);
    assert!(rig.sent().is_empty(), "a new order on top of an entry this run knows nothing about");
    let day = rig.engine.option_day_text(Owner::Pickup, NOW + 300);
    assert!(day.contains(&format!("an entry from before this start isn't in today's P&L yet: {BTC}")), "{day}");
    // Settled and read: counted, and the next quote that clears the bar is taken.
    rig.book_read(BookRead { from_ms: DAY - 1_200_000, settlements: vec![settlement(BTC, "yes", NOW + 400)], fills: vec![held], attributed: true, ..BookRead::default() }, NOW + 500);
    assert_eq!(rig.engine.pickup.ledger.book.today, usd("0.4685"));
    rig.delta(BTC, false, 9_000, -10, NOW + 600);
    assert_eq!(pickup_orders(&mut rig).len(), 1);
}

/// The read goes back 14 days at most; an ALLOCATED typed longer ago would have its
/// oldest losses drop out of the count. The option stops and asks for the number again.
#[test]
fn an_allocated_set_more_than_two_weeks_ago_stops_the_option() {
    let mut controls = pickup_live("50", "20", "10");
    controls.pickup.since_ms = NOW - 15 * 86_400_000;
    let mut rig = locked(controls, NOW);
    ready(&mut rig, "200");
    quote(&mut rig, BTC, 9_000, 50, NOW + 200);
    assert!(rig.sent().is_empty());
    let day = rig.engine.option_day_text(Owner::Pickup, NOW + 300);
    assert!(day.contains("ALLOCATED was set 14 days ago: press Enter on it"), "{day}");
    // The line is where the read could no longer start 2 h 20 min before the number:
    // 14 days less that. A minute short of it the option still trades.
    let edge = 14 * 86_400_000 - 8_400_000;
    for (age, fires) in [(edge + 60_000, false), (edge - 60_000, true)] {
        let mut controls = pickup_live("50", "20", "10");
        controls.pickup.since_ms = NOW - age;
        let mut rig = locked(controls, NOW);
        ready(&mut rig, "200");
        quote(&mut rig, BTC, 9_000, 50, NOW + 200);
        assert_eq!(rig.sent().len(), usize::from(fires), "ALLOCATED set {age} ms ago");
    }
}

/// An option funded a moment ago waits for a read of Kalshi's records made after its
/// ALLOCATED was typed: the read before it did not look for its fills.
#[test]
fn a_newly_funded_option_waits_for_a_read_made_after_it() {
    let mut controls = pickup_live("50", "20", "10");
    controls.pickup.since_ms = NOW - 5_000;
    let mut rig = locked(controls, NOW);
    ready(&mut rig, "200"); // its read came 10 s before NOW: before the number was typed
    quote(&mut rig, BTC, 9_000, 50, NOW + 200);
    assert!(rig.sent().is_empty());
    let day = rig.engine.option_day_text(Owner::Pickup, NOW + 300);
    assert!(day.contains("waiting for a read of Kalshi's records made after ALLOCATED was set"), "{day}");
    rig.book_read(BookRead { from_ms: DAY - 1_200_000, attributed: true, ..BookRead::default() }, NOW + 400);
    rig.delta(BTC, false, 9_000, -10, NOW + 500);
    assert_eq!(pickup_orders(&mut rig).len(), 1);
}

/// Typing ALLOCATED asks for Kalshi's records on the next clock tick, not a minute on.
#[test]
fn a_changed_allocated_asks_for_the_records_at_once() {
    let mut rig = Rig::new(&["KXBTC15M"], controls(), START);
    rig.clock(NOW);
    let reads = |rig: &mut Rig| rig.commands().into_iter().filter(|command| matches!(command, crate::exec::ExecCmd::DayPnl { .. })).count();
    assert_eq!(reads(&mut rig), 1, "the minute's read");
    rig.clock(NOW + 250);
    assert_eq!(reads(&mut rig), 0, "the next is a minute on");
    let mut typed = controls();
    typed.pickup = funded("50", "20", "10");
    typed.pickup.since_ms = NOW + 300;
    rig.engine.handle_at(super::Input::Trade(super::trading::TradeInput::Controls(typed)), NOW + 300);
    rig.clock(NOW + 500);
    assert_eq!(reads(&mut rig), 1, "asked again at once");
}

/// A number written into operator.json by hand has no start for its loss count: it
/// does not fund the option (shadow only).
#[test]
fn money_without_a_start_time_does_not_fund_an_option() {
    let mut controls = pickup_live("50", "20", "10");
    controls.pickup.since_ms = 0;
    let mut rig = locked(controls, NOW);
    ready(&mut rig, "200");
    quote(&mut rig, BTC, 9_000, 50, NOW + 200);
    assert!(rig.sent().is_empty());
    assert_eq!(rig.notes("pickup_fire")[0]["live"], false);
}

/// ALLOCATED less the option's own realized loss since it was set: after a −$4.5315
/// entry, $6 of ALLOCATED leaves $1.4685 for the next order, and a failed read of
/// Kalshi's records stops the option outright.
#[test]
fn a_realized_loss_comes_out_of_allocated_and_a_failed_read_stops_the_option() {
    let lost = "KXBTC15M-26OCT121245-45";
    let read = BookRead {
        from_ms: DAY - 1_200_000,
        settlements: vec![settlement(lost, "no", NOW - 900_000)],
        fills: vec![pickup_fill("o-lost", "kh-pk-lost", lost, 500, 9_000, "0.0315", NOW - 960_000)],
        attributed: true,
        ..BookRead::default()
    };
    let mut rig = locked(pickup_live("6", "20", "10"), NOW);
    rig.open_for_orders("200", NOW - 20_000);
    rig.book_read(read, NOW - 10_000);
    rig.sent();
    assert_eq!(rig.engine.pickup.ledger.book.since, usd("-4.5315"));
    assert_eq!(rig.engine.option_left(Owner::Pickup), usd("1.4685"));
    quote(&mut rig, BTC, 9_000, 50, NOW + 200);
    let orders = pickup_orders(&mut rig);
    let debit = worst_debit(&FeeModel::default(), true, Decimal::new(orders[0].count, 2), usd("0.90"), usd("0.0001"));
    assert!(debit <= usd("1.4685") && debit > usd("1.45"), "{debit}");

    let mut rig = locked(pickup_live("50", "20", "10"), NOW);
    ready(&mut rig, "200");
    rig.exec_result(crate::exec::ExecResult::DayPnl(DAY, Err("fills: HTTP 503".into())), NOW - 5_000);
    quote(&mut rig, BTC, 9_000, 50, NOW + 200);
    assert!(rig.sent().is_empty(), "today's P&L unknown");
    let day = rig.engine.option_day_text(Owner::Pickup, NOW + 300);
    assert!(day.contains("unknown (fills: HTTP 503)"), "{day}");
}

/// A fill that reached the ledger before its order's exchange id was known (the create
/// call hung, the catch-up read listed the fill by order id alone) is credited to the
/// order once the id is learned: the reply's filled count is then booked, not pending
/// for good.
#[test]
fn a_fill_booked_before_its_orders_id_was_known_is_credited_to_the_order() {
    let mut rig = locked(pickup_live("50", "20", "10"), NOW);
    ready(&mut rig, "200");
    quote(&mut rig, BTC, 9_000, 50, NOW + 200);
    let order = rig.sent().remove(0);
    let stray = VenueFill { client_order_id: None, ..pickup_fill(&format!("o-{}", order.client_order_id), "", BTC, 500, 9_000, "0.0315", NOW + 210) };
    rig.ws(crate::venue::ws::WsData::Fill(stray), NOW + 212);
    rig.answer_ioc(&order, 500, NOW + 3_000);
    let record = rig.engine.trading.orders.list.iter().find(|record| record.client_id == order.client_order_id).expect("the order");
    assert_eq!((record.filled, record.fill_sum, record.unbooked()), (500, 500, 0));
    assert_eq!(record.cost, usd("4.5315"));
    assert_eq!(rig.engine.option_at_risk(Owner::Pickup), usd("4.5315"));
    assert_eq!(rig.engine.fuse_room(NOW + 3_001), 9_000, "the 5 contracts count once, as booked fills");
}

/// Cash on the shard above the main book's reserve, less what both options' orders
/// may have taken since that balance was read — also an order sent well before the
/// read that Kalshi has not answered (a create call can take seconds).
#[test]
fn an_option_order_in_flight_comes_out_of_the_cash_the_other_may_spend() {
    let mut controls = pickup_live("50", "20", "10");
    controls.scan = funded("50", "40", "10");
    let mut rig = locked(controls, NOW);
    ready(&mut rig, "30");
    assert_eq!(rig.engine.option_budget(Owner::Scan, NOW + 100), Ok(usd("30")), "the whole shard: nothing reserved, nothing spent");
    quote(&mut rig, BTC, 9_000, 50, NOW + 200);
    let order = pickup_orders(&mut rig).remove(0);
    let debit = worst_debit(&FeeModel::default(), true, Decimal::new(order.count, 2), usd("0.90"), usd("0.0001"));
    assert_eq!(rig.engine.option_budget(Owner::Scan, NOW + 201), Ok(usd("30") - debit));
    // A balance read requested 5 s later still shows the $30 (Kalshi has not seen the
    // order): the order is older than the read, and still open.
    rig.balance("30", None, NOW + 5_200);
    assert_eq!(rig.engine.option_budget(Owner::Scan, NOW + 5_300), Ok(usd("30") - debit));
    // Answered with 5 filled, and booked: that balance read ($30) was requested before
    // Kalshi took the $4.5315, so it still comes out until the next read shows it.
    rig.answer_ioc(&order, 500, NOW + 5_400);
    rig.fill(&order, 500, 9_000, "0.0315", NOW + 5_410);
    assert_eq!(rig.engine.option_budget(Owner::Scan, NOW + 5_500), Ok(usd("30") - usd("4.5315")));
    rig.balance("25.4685", None, NOW + 9_000);
    assert_eq!(rig.engine.option_budget(Owner::Scan, NOW + 9_100), Ok(usd("25.4685")), "in the balance now: counted once");
}

/// The fuse rail follows the order group: triggered, no option order; a new group
/// created in its place has not been triggered.
#[test]
fn a_triggered_fuse_stops_the_option_and_a_new_group_clears_it() {
    let mut rig = locked(pickup_live("50", "20", "10"), NOW);
    ready(&mut rig, "200");
    rig.ws(crate::venue::ws::WsData::OrderGroup("triggered".into(), "group-1".into()), NOW + 100);
    quote(&mut rig, BTC, 9_000, 50, NOW + 200);
    assert!(rig.sent().is_empty(), "the fuse has tripped");
    rig.ws(crate::venue::ws::WsData::OrderGroup("deleted".into(), "group-1".into()), NOW + 300);
    rig.exec_result(crate::exec::ExecResult::Group { what: "create", reply: crate::venue::rest::Reply::Ok("{\"order_group_id\":\"group-2\"}".into()) }, NOW + 400);
    rig.delta(BTC, false, 9_000, -10, NOW + 500);
    let orders = pickup_orders(&mut rig);
    assert_eq!(orders.len(), 1);
    assert_eq!(orders[0].order_group_id.as_deref(), Some("group-2"));
}

/// The loss stop reads Kalshi-settled P&L, so a filled entry on a closed market blocks
/// the next window's entries until a read has counted it.
#[test]
fn a_filled_entry_blocks_the_next_window_until_kalshis_records_count_it() {
    let mut rig = locked(pickup_live("50", "20", "10"), NOW);
    ready(&mut rig, "200");
    quote(&mut rig, BTC, 9_000, 50, NOW + 200);
    let first = pickup_orders(&mut rig).remove(0);
    rig.answer_ioc(&first, 500, NOW + 215);
    rig.fill(&first, 500, 9_000, "0.0315", NOW + 225);
    // The next window (17:00 → 17:15), fed to 40 s before its close. Its strike is the
    // average of the minute before its open, 83,400.50 (ours and Kalshi's agree); the
    // index then stands 400 above it, so YES is locked again.
    let next = "KXBTC15M-26OCT121315-15";
    let later = NOW + 900_000;
    rig.prints("BRTI", NOW + 1_000, CLOSE - 1_000, wobble(83_400, 1));
    rig.prints("BRTI", CLOSE, CLOSE, wobble(83_800, 1));
    let mut meta = market("KXBTC15M", next, "BRTI", "greater_or_equal", Some("83400.50"), None, CLOSE);
    meta.close_ms = CLOSE + 900_000;
    rig.markets("KXBTC15M", vec![meta], CLOSE + 500);
    rig.prints("BRTI", CLOSE + 1_000, later, wobble(83_800, 1));
    rig.balance("195.4685", None, later - 20_000);
    let fill_of_first = pickup_fill(&format!("o-{}", first.client_order_id), &first.client_order_id, BTC, 500, 9_000, "0.0315", NOW + 225);
    // A read that does not hold the first market's result yet.
    rig.book_read(BookRead { from_ms: DAY - 1_200_000, fills: vec![fill_of_first.clone()], attributed: true, ..BookRead::default() }, later - 10_000);
    rig.sent();
    quote(&mut rig, next, 9_000, 50, later + 200);
    assert!(pickup_orders(&mut rig).is_empty(), "the first entry's result is not in a read yet");
    rig.clock(later + 250);
    let state = rig.engine.pickup_view(later + 250).rows[0].state.clone();
    assert_eq!(state, format!("locked — an earlier entry isn't in today's P&L yet: {BTC}"));
    // The settlement record arrives in the next read: +$0.4685, and the rail lifts.
    rig.book_read(BookRead { from_ms: DAY - 1_200_000, settlements: vec![settlement(BTC, "yes", CLOSE + 60_000)], fills: vec![fill_of_first], attributed: true, ..BookRead::default() }, later + 300);
    rig.delta(next, false, 9_000, -10, later + 400);
    assert_eq!(pickup_orders(&mut rig).len(), 1);
}

/// What the engine asks of Kalshi's records each minute. While no option's fills can
/// lie in the read it is the original's request and nobody's fills are looked up; with
/// an option holding money the read starts where its ALLOCATED was set and names the
/// series a book counts.
#[test]
fn the_records_read_is_the_original_until_an_options_fills_can_be_in_it() {
    let read_of = |controls: Controls| {
        let mut rig = Rig::new(&["KXBTC15M"], controls, START);
        rig.clock(NOW);
        rig.commands().into_iter().find_map(|command| match command {
            crate::exec::ExecCmd::DayPnl { day_start_ms, from_ms, attribute } => Some((day_start_ms, from_ms, attribute)),
            _ => None,
        })
    };
    // Never funded.
    assert_eq!(read_of(controls()), Some((DAY, DAY - 1_200_000, None)));
    // Funded yesterday noon: from 2 h 20 min before that (a position open when the
    // number was typed counts once it settles), with the counted series.
    let (_, from_ms, attribute) = read_of(pickup_live("50", "20", "10")).expect("a read");
    assert_eq!(from_ms, super::testkit::FUNDED_AT - 8_400_000);
    let series = attribute.expect("attributed");
    for counted in ["KXBTC15M", "KXBTCD", "KXHYPED", "KXBTC", "KXSOLE"] {
        assert!(series.iter().any(|series| series == counted), "{counted} in {series:?}");
    }
    // Set back to $0 yesterday: its last fills came before that, outside today's read.
    let mut emptied = controls();
    emptied.pickup = super::trading::OptionControls { since_ms: DAY - 6 * 3_600_000, ..Default::default() };
    assert_eq!(read_of(emptied), Some((DAY, DAY - 1_200_000, None)));
    // Set back to $0 this morning: today's read may hold its fills.
    let mut emptied = controls();
    emptied.pickup = super::trading::OptionControls { since_ms: DAY + 3_600_000, ..Default::default() };
    let (_, from_ms, attribute) = read_of(emptied).expect("a read");
    assert_eq!(from_ms, DAY - 1_200_000);
    assert!(attribute.is_some());
    // Funded 20 days ago: 14 days back at most.
    let mut old = pickup_live("50", "20", "10");
    old.pickup.since_ms = NOW - 20 * 86_400_000;
    assert_eq!(read_of(old).map(|(_, from_ms, _)| from_ms), Some(NOW - 14 * 86_400_000));
}

/// Whose fill, when Kalshi's order list gave no owner. This run's own records say it
/// first, whatever the list said. A fill on a counted series left without an owner is
/// the main book's when the list was read (an option's order would be in it), and
/// stops every book when the list could not be read. A fill on any other market is
/// nobody's here.
#[test]
fn a_fill_without_an_owner_stops_the_books_only_when_the_order_list_failed() {
    let mut controls = pickup_live("50", "20", "10");
    controls.loss_stop = Some(usd("30"));
    let mut rig = locked(controls, NOW);
    ready(&mut rig, "200");
    quote(&mut rig, BTC, 9_000, 50, NOW + 200);
    let order = rig.sent().remove(0);
    rig.answer_ioc(&order, 500, NOW + 215);
    rig.fill(&order, 500, 9_000, "0.0315", NOW + 225);
    let own = VenueFill { client_order_id: Some(String::new()), ..pickup_fill(&format!("o-{}", order.client_order_id), "", BTC, 500, 9_000, "0.0315", NOW + 225) };
    let unowned = |ticker: &str| VenueFill { client_order_id: None, ..pickup_fill("o-nobody", "", ticker, 100, 5_000, "0.0175", NOW - 3_600_000) };
    let read = |fills: Vec<VenueFill>, orders_error: Option<&str>| BookRead { from_ms: DAY - 1_200_000, fills, attributed: true, orders_error: orders_error.map(str::to_owned), ..BookRead::default() };

    // The list named no client for this run's own order: the record does.
    rig.book_read(read(vec![own.clone()], None), NOW + 1_000);
    assert_eq!(rig.engine.pickup.ledger.book.open.len(), 1, "PICKUP's fill, by this run's record");
    // Another market's fill without an owner, the list unreadable: nobody's here.
    rig.book_read(read(vec![own.clone(), unowned("KXNHLEAST-27-TOR")], Some("orders: HTTP 503")), NOW + 2_000);
    assert!(matches!(rig.engine.pickup.ledger.read, Some(Ok(_))));
    assert!(!rig.engine.mode_l_loss_stopped());
    // A counted market's fill without an owner, the list read: the main book's (here a
    // lost YES at 0.50: −$0.5175 in Mode L's number), and Mode L goes on. It is still a
    // fault in the records: PICKUP and SCAN stop and say UNATTRIBUTED.
    let lost = settlement("KXBTC15M-26OCT121200-00", "no", NOW - 3_000_000);
    rig.book_read(BookRead { settlements: vec![lost], ..read(vec![own.clone(), unowned("KXBTC15M-26OCT121200-00")], None) }, NOW + 3_000);
    assert!(matches!(rig.engine.pickup.ledger.read, Some(Ok(_))));
    assert!(!rig.engine.mode_l_loss_stopped());
    assert!(rig.engine.mode_l_view().day.contains("-$0.5175 realized on 1 market(s)"), "{}", rig.engine.mode_l_view().day);
    assert_eq!(rig.engine.pickup.ledger.book.today, Decimal::ZERO, "not PICKUP's");
    let budget = rig.engine.option_budget(Owner::Pickup, NOW + 3_100);
    assert!(matches!(&budget, Err(reason) if reason.contains("UNATTRIBUTED fill(s) in the daily read")), "{budget:?}");
    assert!(rig.engine.option_day_text(Owner::Pickup, NOW + 3_100).contains("UNATTRIBUTED: 1 fill(s)"));
    assert!(rig.engine.option_day_text(Owner::Scan, NOW + 3_100).contains("UNATTRIBUTED: 1 fill(s)"), "shown for SCAN too, unfunded as it is");
    // The fill is named once, in the journal (and the log): which one, and its order.
    let named = rig.notes("unattributed_fill");
    assert_eq!(named.len(), 1);
    assert_eq!((text(&named[0], "ticker"), text(&named[0], "order_id")), ("KXBTC15M-26OCT121200-00".to_owned(), "o-nobody".to_owned()));
    rig.book_read(BookRead { settlements: vec![settlement("KXBTC15M-26OCT121200-00", "no", NOW - 3_000_000)], ..read(vec![own.clone(), unowned("KXBTC15M-26OCT121200-00")], None) }, NOW + 3_500);
    assert!(rig.notes("unattributed_fill").is_empty(), "not named again while it stays in the read");
    // The same with the list unreadable: it could be anybody's. Every loss stop reads
    // unknown until a read is whole.
    rig.book_read(read(vec![own.clone(), unowned("KXBTC15M-26OCT121200-00")], Some("orders: HTTP 503")), NOW + 4_000);
    assert!(matches!(&rig.engine.pickup.ledger.read, Some(Err(error)) if error.contains("could not be tied to an order")));
    assert!(rig.engine.mode_l_loss_stopped(), "Mode L's loss stop is unknown too");
    rig.book_read(read(vec![own], None), NOW + 5_000);
    assert!(!rig.engine.mode_l_loss_stopped(), "the next whole read clears it");
}

/// An entry from before a restart blocks for as long as this run's own rails would:
/// until two hours after its market's close. A market Kalshi never lists a result for
/// does not hold the option for good (its cost stays against ALLOCATED).
#[test]
fn the_wait_for_an_earlier_runs_entry_ends_two_hours_after_its_close() {
    let mut rig = locked(pickup_live("50", "20", "10"), NOW);
    rig.open_for_orders("200", NOW - 20_000);
    let old = pickup_fill("o-before", "kh-pk-before-the-restart", "KXBTC15M-26OCT120900-00", 500, 9_000, "0.0315", NOW - 3 * 3_600_000);
    rig.book_read(BookRead { from_ms: DAY - 1_200_000, fills: vec![old], attributed: true, ..BookRead::default() }, NOW - 10_000);
    rig.sent();
    assert_eq!(rig.engine.option_left(Owner::Pickup), usd("45.4685"), "still against ALLOCATED");
    quote(&mut rig, BTC, 9_000, 50, NOW + 200);
    assert_eq!(pickup_orders(&mut rig).len(), 1, "three hours on, the wait is over");
}

/// PICKUP's arm follows the strike: armed on our own strike while Kalshi's is not
/// posted, it is rebuilt the moment Kalshi's arrives (here one that leaves no lock).
#[test]
fn a_strike_that_arrives_rebuilds_the_arm() {
    for (posted, fires) in [(None, true), (Some("83400"), false)] {
        // The window opens with no strike from Kalshi; ours is the minute before the
        // open, 83,000.50, and the index then stands 400 above it.
        let mut rig = Rig::new(&["KXBTC15M"], controls(), OPEN - 400_000);
        rig.prints("BRTI", OPEN - 400_000, OPEN - 1_000, wobble(83_000, 1));
        rig.markets("KXBTC15M", vec![MarketMeta { floor_strike: None, ..market("KXBTC15M", BTC, "BRTI", "greater_or_equal", None, None, OPEN) }], OPEN + 500);
        rig.prints("BRTI", OPEN, NOW, wobble(83_400, 1));
        quote(&mut rig, BTC, 9_700, 50, NOW + 200); // armed (asked above the cap)
        if let Some(strike) = posted {
            // Kalshi's strike arrives by discovery: 83,400 — the index is on it, no lock.
            rig.markets("KXBTC15M", vec![market("KXBTC15M", BTC, "BRTI", "greater_or_equal", Some(strike), None, OPEN)], NOW + 300);
        }
        rig.delta(BTC, false, 9_000, 5_000, NOW + 400);
        assert_eq!(rig.notes("pickup_fire").len(), usize::from(fires), "Kalshi's strike {posted:?}");
    }
}

// ---- SCAN ---------------------------------------------------------------------------

const LADDER: &str = "KXBTCD-26OCT1213-T83099.99";
/// Five minutes before the hourly close: after the watch list is chosen, outside Mode
/// L's band.
const SCAN_AT: i64 = CLOSE - 300_000;

fn ladder_markets() -> Vec<MarketMeta> {
    ["82799.99", "82899.99", "82999.99", "83099.99", "83199.99", "83299.99"]
        .iter()
        .map(|strike| market("KXBTCD", &format!("KXBTCD-26OCT1213-T{strike}"), "BRTI", "greater", Some(strike), None, CLOSE - 86_400_000))
        .collect()
}

fn range_markets() -> Vec<MarketMeta> {
    [("82900", "82999.99"), ("83000", "83099.99"), ("83100", "83199.99")]
        .iter()
        .map(|(floor, cap)| market("KXBTC", &format!("KXBTC-26OCT1213-B{floor}"), "BRTI", "between", Some(floor), Some(cap), CLOSE - 86_400_000))
        .collect()
}

/// BTC at 83,050 against a 15-minute strike of 83,000, the hour's ladder (and, with
/// `ranges`, its range ladder) listed and the watch list chosen.
fn hourly_rig(controls: Controls, ranges: bool) -> Rig {
    let mut rig = Rig::new(&["KXBTC15M"], controls, START);
    rig.prints("BRTI", START, OPEN, wobble(83_050, 1));
    rig.markets("KXBTC15M", vec![market("KXBTC15M", BTC, "BRTI", "greater_or_equal", Some("83000"), None, OPEN)], OPEN + 500);
    rig.fee_record("KXBTCD", OPEN + 600);
    rig.fee_record("KXBTC", OPEN + 700);
    rig.hourly("KXBTCD", CLOSE, ladder_markets(), OPEN + 20_000);
    if ranges {
        rig.hourly("KXBTC", CLOSE, range_markets(), OPEN + 21_000);
    }
    rig.prints("BRTI", OPEN + 1_000, OPEN + 40_000, wobble(83_050, 1));
    rig.clock(OPEN + 40_500); // the watch list is chosen here
    rig.prints("BRTI", OPEN + 41_000, SCAN_AT, wobble(83_050, 1));
    rig
}

/// 15-minute YES asked 0.45 × 60 and the 83,099.99 ladder's NO offered at 0.50 × 40
/// (its YES bid): the pair "15m YES + above 83099.99 NO" for $0.95.
/// The ladder's snapshot comes 150 ms after the 15-minute one (the box looks at a coin
/// at most ten times a second): the pair is there, and taken, from `at + 150`.
fn cheap_pair(rig: &mut Rig, at: i64) {
    rig.snapshot(BTC, &[(4_000, 10_000)], &[(4_500, 6_000)], at);
    rig.snapshot(LADDER, &[(5_000, 4_000)], &[(5_500, 4_000)], at + 150);
}

fn legs(note: &Value) -> Vec<(String, String, String, String)> {
    let mut legs: Vec<_> = note["legs"].as_array().expect("legs").iter().map(|leg| (text(leg, "ticker"), text(leg, "side"), text(leg, "price"), text(leg, "depth"))).collect();
    legs.sort();
    legs
}

/// On the box's own pairs SCAN finds what the box finds. Both in shadow
/// on one book: the same two legs at the same prices, the same size, the same profit,
/// the same first leg.
#[test]
fn on_the_boxs_pairs_scan_finds_what_the_box_finds() {
    let mut rig = hourly_rig(Controls { boxes: true, ..controls() }, false);
    cheap_pair(&mut rig, SCAN_AT + 200);
    let (boxed, scanned) = (rig.notes("box_trade"), rig.notes("scan_trade"));
    assert_eq!((boxed.len(), scanned.len()), (1, 1), "one shadow record each");
    let (boxed, scanned) = (&boxed[0], &scanned[0]);
    assert_eq!(legs(boxed), legs(scanned));
    assert_eq!(legs(scanned), [(BTC.to_owned(), "yes".into(), "0.45".into(), "60".into()), (LADDER.to_owned(), "no".into(), "0.50".into(), "40".into())]);
    for key in ["count", "profit", "edge"] {
        assert_eq!(boxed[key], scanned[key], "{key}");
    }
    let first = |note: &Value| text(&note["legs"][note["first"].as_u64().expect("first") as usize], "ticker");
    assert_eq!(first(boxed), LADDER, "the thinner leg");
    assert_eq!(first(scanned), LADDER);
    assert!(scanned["count"].as_str().is_some_and(|count| count != "0"));
    assert!(rig.sent().is_empty(), "the window is OFF: nothing is sent");
    // The box's own note keeps the fields it had; SCAN's names each leg's contract.
    assert!(boxed["legs"][0].get("contract").is_none());
    assert_eq!(text(&scanned["legs"][0], "contract"), "15m ≥ 83000");
}

/// A shadow pair is checked against the book 20 ms later, leg by leg, as the live
/// execution would meet it.
#[test]
fn a_shadow_pair_is_followed_through_both_legs() {
    let mut rig = hourly_rig(controls(), true);
    cheap_pair(&mut rig, SCAN_AT + 200);
    assert_eq!(rig.notes("scan_trade").len(), 1);
    rig.delta(BTC, true, 3_900, 100, SCAN_AT + 372); // first leg checked 20 ms on; the hedge goes out with its answer
    rig.delta(BTC, true, 3_900, 100, SCAN_AT + 393); // the hedge order lands 20 ms after that
    let done = rig.notes("scan_trade");
    assert_eq!(done.len(), 1);
    assert_eq!(text(&done[0], "what"), "shadow");
    assert!(text(&done[0], "shadow").starts_with("would be CLEAN"), "{}", done[0]["shadow"]);
    assert!(text(&done[0], "shadow").ends_with("hedged 20 ms after the first leg with 1 order(s)"), "{}", done[0]["shadow"]);
    assert_eq!(done[0]["shadow_run"]["hedge_orders"], 1);
    assert!(rig.sent().is_empty());
}

fn scan_live() -> Controls {
    Controls { on: true, mode_l: false, scan: funded("30", "10", "5"), ..controls() }
}

fn scan_ready(rig: &mut Rig) {
    rig.open_for_orders("200", SCAN_AT - 20_000);
    rig.book_read(BookRead { from_ms: DAY - 1_200_000, attributed: true, ..BookRead::default() }, SCAN_AT - 10_000);
    rig.sent();
}

/// A live pair: the first leg is SCAN's own IOC; the hedge follows its answer for what
/// it filled; both legs together stay within PER EVENT.
#[test]
fn a_live_pair_sends_the_first_leg_then_hedges_what_it_filled() {
    let mut rig = hourly_rig(scan_live(), true);
    scan_ready(&mut rig);
    cheap_pair(&mut rig, SCAN_AT + 200);
    let orders = rig.sent();
    assert_eq!(orders.len(), 1, "the first leg only");
    let first = &orders[0];
    assert!(first.client_order_id.starts_with("kh-sc-"));
    // Buying NO at 0.50 is selling YES at 0.50.
    assert_eq!((first.ticker.as_str(), first.book_side, first.yes_price, first.immediate_or_cancel), (LADDER, "ask", 5_000, true));
    assert_eq!(first.order_group_id.as_deref(), Some("group-1"));
    // 6 of it fill.
    rig.answer_ioc(first, 600, SCAN_AT + 366);
    let hedges = rig.sent();
    assert_eq!(hedges.len(), 1, "the hedge goes with the first leg's answer");
    let hedge = &hedges[0];
    assert!(hedge.client_order_id.starts_with("kh-sc-"));
    assert_eq!((hedge.ticker.as_str(), hedge.book_side, hedge.count, hedge.immediate_or_cancel), (BTC, "bid", 600, true));
    assert!(hedge.yes_price >= 4_500, "at its limit, not under the ask: {}", hedge.yes_price);
    // Both legs at their limits are within PER EVENT ($10) for the size sent.
    let step = usd("0.0001");
    let pair = worst_debit(&FeeModel::default(), true, Decimal::new(first.count, 2), usd("0.50"), step)
        + worst_debit(&FeeModel::default(), true, Decimal::new(first.count, 2), Decimal::new(hedge.yes_price, 4), step);
    assert!(pair <= usd("10"), "{pair}");
    rig.fill(first, 600, 5_000, "0.1050", SCAN_AT + 370);
    rig.answer_ioc(hedge, 600, SCAN_AT + 380);
    rig.fill(hedge, 600, 4_500, "0.1040", SCAN_AT + 385);
    let phases: Vec<String> = rig.notes("scan_trade").iter().map(|note| text(note, "phase")).collect();
    assert_eq!(phases, ["FIRST LEG", "HEDGING", "DONE"]);
    // SCAN's money at risk is what the two legs cost: 6 × 0.50 + 0.1050 + 6 × 0.45 + 0.1040.
    assert_eq!(rig.engine.option_at_risk(Owner::Scan), usd("5.9090"));
    assert_eq!(rig.engine.option_at_risk(Owner::Pickup), Decimal::ZERO);
}

/// A pair left one-legged stops SCAN at once — not only after the close — until a read
/// of Kalshi's records has counted the held leg.
#[test]
fn a_one_legged_pair_stops_scan_until_its_leg_is_counted() {
    let mut rig = hourly_rig(scan_live(), true);
    scan_ready(&mut rig);
    cheap_pair(&mut rig, SCAN_AT + 200);
    let first = rig.sent().remove(0);
    rig.answer_ioc(&first, 600, SCAN_AT + 366);
    rig.fill(&first, 600, 5_000, "0.1050", SCAN_AT + 370);
    // Five hedge orders, a second apart, each answered with nothing filled.
    let mut at = SCAN_AT + 366;
    for attempt in 1..=5 {
        let hedge = rig.sent().into_iter().find(|order| order.ticker == BTC).unwrap_or_else(|| panic!("hedge order {attempt}"));
        rig.answer_ioc(&hedge, 0, at + 15);
        at += 1_000;
        rig.snapshot(BTC, &[(4_000, 10_000)], &[(4_500, 6_000)], at - 10); // the ask is still shown
        rig.clock(at);
    }
    let phases: Vec<String> = rig.notes("scan_trade").iter().map(|note| text(note, "phase")).collect();
    assert_eq!(phases.last().map(String::as_str), Some("UNHEDGED"), "{phases:?}");
    // The pair is still on the book and a balance read has come; SCAN stays out.
    rig.balance("196.895", None, at + 100);
    for step in 1..=5 {
        cheap_pair(&mut rig, at + 3_000 * step);
        rig.clock(at + 3_000 * step + 10);
    }
    assert!(rig.sent().iter().all(|order| !order.client_order_id.starts_with("kh-sc-")), "a new pair while one leg is held uncounted");
    let states: Vec<String> = rig.notes("scan_eval").iter().map(|note| text(note, "state")).collect();
    assert!(states.iter().any(|state| state.contains("unhedged leg isn't in today's P&L yet")), "{states:?}");
}

/// A SCAN pair in flight still has its hedge to buy. Until that order
/// is out, its cash at the hedge limit and its contracts are held back from what
/// PICKUP may spend and from the fuse room — or PICKUP could take them and leave the
/// pair one-legged.
#[test]
fn a_pair_in_flight_keeps_its_hedge_cash_and_fuse_room_from_the_other_option() {
    let mut controls = scan_live();
    controls.pickup = funded("50", "20", "10");
    let mut rig = hourly_rig(controls, true);
    rig.open_for_orders("12", SCAN_AT - 20_000);
    rig.book_read(BookRead { from_ms: DAY - 1_200_000, attributed: true, ..BookRead::default() }, SCAN_AT - 10_000);
    rig.sent();
    assert_eq!(rig.engine.option_budget(Owner::Pickup, SCAN_AT + 100), Ok(usd("12")), "the whole shard");
    assert_eq!(rig.engine.fuse_left(SCAN_AT + 100), 10_000);
    cheap_pair(&mut rig, SCAN_AT + 200);
    let first = rig.sent().remove(0);
    let limit = rig.notes("scan_trade")[0]["hedge_limit"].as_str().map(usd).expect("the pair's hedge limit");
    let step = usd("0.0001");
    let leg = worst_debit(&FeeModel::default(), true, Decimal::new(first.count, 2), usd("0.50"), step);
    let hedge = worst_debit(&FeeModel::default(), true, Decimal::new(first.count, 2), limit, step);
    // The first leg is out and may fill whole: its own debit, and the hedge it would need.
    assert_eq!(rig.engine.option_budget(Owner::Pickup, SCAN_AT + 360), Ok(usd("12") - leg - hedge));
    assert_eq!(rig.engine.fuse_left(SCAN_AT + 360), 10_000 - 2 * first.count);
    // 6 fill; the hedge for those 6 goes out: it is an order now, nothing more is owed.
    rig.answer_ioc(&first, 600, SCAN_AT + 366);
    rig.fill(&first, 600, 5_000, "0.1050", SCAN_AT + 370);
    let hedge_order = rig.sent().remove(0);
    assert_eq!(hedge_order.count, 600);
    assert_eq!(rig.engine.hedges_owed(), (0, Decimal::ZERO));
    assert_eq!(rig.engine.fuse_left(SCAN_AT + 371), 10_000 - 600 - 600, "6 booked, 6 in flight");
    // The hedge is answered: 2 of the 6 filled, the rest canceled; its fill record has
    // not come yet. The other 4 will be sent again a second on: they are owed now.
    rig.answer_ioc(&hedge_order, 200, SCAN_AT + 380);
    let (contracts, cash) = rig.engine.hedges_owed();
    assert_eq!(contracts, 400);
    assert_eq!(cash, worst_debit(&FeeModel::default(), true, usd("4"), limit, step));
    assert_eq!(rig.engine.fuse_left(SCAN_AT + 381), 10_000 - 600 - 200 - 400, "6 booked, 2 filled and unbooked, 4 owed");
}

/// A shadow pair's hedge orders do not fill the same contracts twice.
/// The first leg would fill whole; the hedge side then shows 4 contracts, unchanged for
/// five seconds. One order takes the 4, the next four find nothing: ONE-LEGGED, not
/// "clean" after three passes over the same 4.
#[test]
fn a_shadow_hedge_takes_what_is_offered_once() {
    let mut rig = hourly_rig(controls(), true);
    cheap_pair(&mut rig, SCAN_AT + 200);
    let start = rig.notes("scan_trade").remove(0);
    let count: f64 = start["count"].as_str().and_then(|text| text.parse().ok()).expect("count");
    assert!(count > 10.0, "{count}");
    // Before the first leg's check: all but 4 of the 15-minute asks are pulled.
    rig.delta(BTC, false, 4_500, -5_600, SCAN_AT + 360);
    // The first leg is checked and fills whole; the hedge goes out at once for the 4 it
    // sees, and takes them 20 ms later. From then on it sees nothing it has not taken:
    // no order, no try spent, a look every clock tick until the last seconds.
    rig.delta(BTC, true, 3_900, 100, SCAN_AT + 372);
    for second in 0..7 {
        rig.clock(SCAN_AT + 400 + 1_000 * second);
    }
    rig.clock(CLOSE - 2_900);
    rig.clock(CLOSE - 2_650); // (looks are 250 ms apart: the one inside the last 3 s ends it)
    // (With 4 still on offer a second, smaller shadow pair starts two seconds on; this
    // is the first pair's own end.)
    let done: Vec<Value> = rig.notes("scan_trade").into_iter().filter(|note| text(note, "what") == "shadow" && note["count"] == start["count"]).collect();
    assert_eq!(done.len(), 1, "{done:?}");
    let text = text(&done[0], "shadow");
    assert_eq!(text, format!("would be ONE-LEGGED: {} of {} unhedged after 1 hedge order(s)", count - 4.0, count), "{text}");
}

/// The box's cash stays reserved while a box is in flight, whatever its switch says by
/// then (it finishes its hedge after it is switched off): an option may not spend it.
#[test]
fn the_boxs_cash_stays_reserved_while_a_box_is_in_flight() {
    let live = Controls { on: true, mode_l: false, boxes: true, ..controls() };
    let mut rig = hourly_rig(live.clone(), false);
    scan_ready(&mut rig);
    assert_eq!(rig.engine.main_reserve(), usd("20"), "the box may spend FUNDS");
    cheap_pair(&mut rig, SCAN_AT + 200);
    let first = rig.sent().remove(0);
    assert!(first.client_order_id.starts_with("kh-bx-"), "{}", first.client_order_id);
    // The box is switched off with its first leg out.
    rig.engine.handle_at(super::Input::Trade(super::trading::TradeInput::Controls(Controls { boxes: false, ..live })), SCAN_AT + 360);
    assert_eq!(rig.engine.main_reserve(), usd("20"), "still held: the hedge may follow");
    // The first leg filled nothing: the box is over, and so is its reserve.
    rig.answer_ioc(&first, 0, SCAN_AT + 370);
    assert_eq!(rig.engine.main_reserve(), Decimal::ZERO);
}

/// The strike in force decides the pairs. If the 15-minute strike moves after they were
/// chosen, they are rebuilt for it; a pair that covered every value under the old
/// strike and no longer does is gone.
#[test]
fn a_moved_strike_rebuilds_the_pairs() {
    let mut rig = hourly_rig(controls(), true);
    // Kalshi corrects the strike to 83,150: above the 83,099.99 ladder strike now, so
    // "15m YES + above 83099.99 NO" pays nothing between 83,100.00 and 83,149.99.
    rig.markets("KXBTC15M", vec![market("KXBTC15M", BTC, "BRTI", "greater_or_equal", Some("83150"), None, OPEN)], SCAN_AT + 100);
    cheap_pair(&mut rig, SCAN_AT + 200);
    assert!(rig.notes("scan_trade").is_empty(), "the old pair was taken before the pairs were rebuilt");
    rig.clock(SCAN_AT + 300);
    cheap_pair(&mut rig, SCAN_AT + 400);
    assert!(rig.notes("scan_trade").is_empty(), "under the new strike this is no pair");
}
