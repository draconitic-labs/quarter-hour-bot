//! Order records and their state machine: client id → exchange id → terminal.
//!
//! - Records are keyed by `client_order_id` ("kh-…"), so a fill or update that arrives
//!   before the create response is matched by client id, never a fault (flagship
//!   unknown-ID fault).
//! - An ambiguous create (timeout, network error, 5xx, or a 409 duplicate) is resolved
//!   by looking the client id up at Kalshi (with growing waits, capped); if it is not
//!   there, the same request is re-sent once with the same client id (a duplicate returns
//!   409, never a 2nd order). An order Kalshi said it has (409) is never marked "never
//!   placed", and an ambiguous reply never overwrites what the websocket already said.
//! - A fill after a cancel is kept: the order's filled count and the ledger both move
//!   (IOC/cancel dropping fill tracking).

use std::collections::VecDeque;

use rust_decimal::Decimal;

use crate::units::{fmt_px, fmt_qty, PIPS};
use crate::venue::{
    orders::{parse_mutation, Action, CreateOrder, Outcome, VenueFill, VenueOrder},
    rest::Reply,
};

pub const CLIENT_PREFIX: &str = "kh-";
/// Mode L's orders, recognizable after a restart (an earlier run's maker order
/// must not be invisible to the new run's limits).
pub const MODE_L_PREFIX: &str = "kh-ml-";
/// The box's orders (both legs and hedges).
pub const BOX_PREFIX: &str = "kh-bx-";
/// PICKUP's orders (its own book: its own money, loss stop and tally).
pub const PICKUP_PREFIX: &str = "kh-pk-";
/// SCAN's orders (both legs and hedges; its own book).
pub const SCAN_PREFIX: &str = "kh-sc-";
const KEEP_ORDERS: usize = 300;

/// A new client id with `prefix` (one of the prefixes above).
pub fn new_client_id(prefix: &str) -> String {
    format!("{prefix}{}", uuid::Uuid::new_v4())
}

/// The prefix an order's client id carries (an amend keeps it).
pub fn prefix_of(client_id: &str) -> &'static str {
    [MODE_L_PREFIX, BOX_PREFIX, PICKUP_PREFIX, SCAN_PREFIX].into_iter().find(|prefix| client_id.starts_with(prefix)).unwrap_or(CLIENT_PREFIX)
}

/// Whose book an order's fills belong to. PICKUP and SCAN each keep their own; everything
/// else (Mode L, the box, manual orders, orders placed outside the bot) is the main book.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Owner {
    Main,
    Pickup,
    Scan,
}

impl Owner {
    pub fn of(client_id: &str) -> Self {
        if client_id.starts_with(PICKUP_PREFIX) {
            Owner::Pickup
        } else if client_id.starts_with(SCAN_PREFIX) {
            Owner::Scan
        } else {
            Owner::Main
        }
    }
}
/// Lookups per ambiguous order before giving a final answer (~1 minute of waits).
pub const MAX_LOOKUPS: u32 = 8;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum State {
    Sending,
    Resting,
    Executed,
    Canceled,
    Rejected,
    /// We don't know yet whether Kalshi has it; being resolved by client id.
    Unknown,
}

impl State {
    pub fn label(&self) -> &'static str {
        match self {
            State::Sending => "SENDING",
            State::Resting => "RESTING",
            State::Executed => "EXECUTED",
            State::Canceled => "CANCELED",
            State::Rejected => "REJECTED",
            State::Unknown => "RESOLVING",
        }
    }

    pub fn is_open(&self) -> bool {
        matches!(self, State::Sending | State::Resting | State::Unknown)
    }
}

#[derive(Debug, Clone)]
pub struct OrderRec {
    pub client_id: String,
    pub order_id: Option<String>,
    pub ticker: String,
    /// The operator's intent, when this run placed it.
    pub intent: Option<(Action, Outcome)>,
    /// YES-leg side and price.
    pub bid: bool,
    pub yes_price: i64,
    pub count: i64,
    /// max(what Kalshi reported filled, sum of distinct fills booked).
    pub filled: i64,
    pub fill_sum: i64,
    pub remaining: i64,
    pub ioc: bool,
    pub post_only: bool,
    pub state: State,
    pub note: String,
    pub origin: &'static str,
    pub created_ms: i64,
    pub updated_ms: i64,
    pub exchange_index: i64,
    /// max(Kalshi's cumulative order fees, sum of this order's fill fees) — combined
    /// with max like `filled`, because both messages report the same fee.
    pub fees: Decimal,
    pub fill_fees: Decimal,
    /// Cash this order's fills have paid (for FUNDS on an amend).
    pub spent: Decimal,
    /// What this order's fills cost as purchases held to settlement: contracts × the price
    /// of the side bought, plus fees, whatever netting paid back (an option's money at risk).
    pub cost: Decimal,
    /// Kalshi answered 409 for this client id: the order exists there.
    pub exists_at_venue: bool,
    /// Filled count when an amend was sent: the amend reply's `fill_count` adds to this
    /// (not to `filled`, which a websocket fill may already have raised).
    pub filled_at_amend: Option<i64>,
    pub cancel_requested: bool,
    pub resent: bool,
    /// The exact request, for an idempotent re-send.
    pub request: Option<CreateOrder>,
}

impl OrderRec {
    /// Contracts Kalshi's reply says this order filled whose fill records are not booked
    /// yet. The reply lands 5–10 ms before the websocket's fill frame, and `cost` and
    /// `spent` only move when that frame is booked (in that gap an
    /// option's budget read the order as answered and free). Orders this run placed only:
    /// an adopted order's fills were never booked here.
    pub fn unbooked(&self) -> i64 {
        if self.intent.is_some() {
            (self.filled - self.fill_sum).max(0)
        } else {
            0
        }
    }

    /// "BUY NO 0.37 @ 0.27" in the order's own terms; YES-leg terms when the intent is
    /// not known (orders found at Kalshi).
    pub fn describe(&self) -> String {
        match self.intent {
            Some((action, outcome)) => {
                let side_price = if outcome == Outcome::Yes { self.yes_price } else { PIPS - self.yes_price };
                format!(
                    "{} {} {} @ {}",
                    if action == Action::Buy { "BUY" } else { "SELL" },
                    if outcome == Outcome::Yes { "YES" } else { "NO" },
                    fmt_qty(self.count),
                    fmt_px(side_price)
                )
            }
            None if self.bid => format!("BUY YES {} @ {}", fmt_qty(self.count), fmt_px(self.yes_price)),
            None => format!("BUY NO {} @ {}", fmt_qty(self.count), fmt_px(PIPS - self.yes_price)),
        }
    }
}

/// What the engine should do next for an order.
#[derive(Debug, PartialEq)]
pub enum Next {
    Nothing,
    Lookup { client_id: String, ticker: String, attempt: u32 },
    Cancel { client_id: String, order_id: String, exchange_index: i64 },
    Resend(Box<CreateOrder>),
}

#[derive(Debug, Default)]
pub struct Orders {
    pub list: VecDeque<OrderRec>,
}

impl Orders {
    pub fn insert(&mut self, rec: OrderRec) {
        self.list.push_back(rec);
        while self.list.len() > KEEP_ORDERS {
            match self.list.iter().position(|order| !order.state.is_open()) {
                Some(index) => {
                    self.list.remove(index);
                }
                None => break,
            }
        }
    }

    pub fn by_client(&mut self, client_id: &str) -> Option<&mut OrderRec> {
        self.list.iter_mut().find(|order| order.client_id == client_id)
    }

    pub fn by_order_id(&mut self, order_id: &str) -> Option<&mut OrderRec> {
        self.list.iter_mut().find(|order| order.order_id.as_deref() == Some(order_id))
    }

    fn find(&mut self, order_id: &str, client_id: Option<&str>) -> Option<&mut OrderRec> {
        let index = self.list.iter().position(|order| {
            order.order_id.as_deref() == Some(order_id) || client_id.is_some_and(|client| !client.is_empty() && order.client_id == client)
        })?;
        self.list.get_mut(index)
    }

    /// The create call came back.
    pub fn on_created(&mut self, client_id: &str, reply: &Reply, now: i64) -> Next {
        let Some(order) = self.by_client(client_id) else { return Next::Nothing };
        order.updated_ms = now;
        match reply {
            Reply::Ok(body) => match parse_mutation(body) {
                Some(mutation) => {
                    order.order_id = Some(mutation.order_id.clone());
                    if let Some(filled) = mutation.fill_count {
                        order.filled = order.filled.max(filled);
                    }
                    let remaining = mutation.remaining_count.unwrap_or(order.count - order.filled);
                    order.remaining = remaining;
                    if order.state.is_open() {
                        order.state = match (remaining > 0, order.ioc) {
                            (true, false) => State::Resting,
                            (false, _) => State::Executed,
                            (true, true) => State::Canceled,
                        };
                        if order.post_only && !order.ioc && remaining == 0 && order.filled == 0 {
                            // PostOnlyCrossCancel: Kalshi cancels a post-only order that would cross.
                            order.state = State::Canceled;
                            order.note = "post-only would have crossed — Kalshi canceled it".into();
                        }
                        if order.ioc && order.filled < order.count {
                            order.state = State::Canceled;
                            order.note = if order.filled == 0 {
                                "IOC: nothing filled at this price".into()
                            } else {
                                format!("IOC: {} of {} filled, rest canceled", fmt_qty(order.filled), fmt_qty(order.count))
                            };
                            order.remaining = 0;
                        }
                    }
                    if order.cancel_requested && order.state == State::Resting {
                        return Next::Cancel { client_id: order.client_id.clone(), order_id: mutation.order_id, exchange_index: order.exchange_index };
                    }
                    Next::Nothing
                }
                None => {
                    if order.state == State::Sending {
                        order.state = State::Unknown;
                    }
                    order.note = "create reply unreadable — resolving by client id".into();
                    Next::Lookup { client_id: order.client_id.clone(), ticker: order.ticker.clone(), attempt: 0 }
                }
            },
            Reply::Http { status: 409, .. } => {
                order.exists_at_venue = true;
                if order.state == State::Sending {
                    order.state = State::Unknown;
                }
                order.note = "409: Kalshi already has this client id — resolving".into();
                Next::Lookup { client_id: order.client_id.clone(), ticker: order.ticker.clone(), attempt: 0 }
            }
            reply if reply.ambiguous() => {
                // Never overwrite what the websocket already reported (RESTING/EXECUTED).
                if order.state == State::Sending {
                    order.state = State::Unknown;
                    order.note = format!("{} — resolving by client id", reply.reason());
                    Next::Lookup { client_id: order.client_id.clone(), ticker: order.ticker.clone(), attempt: 0 }
                } else {
                    order.note = format!("{} (state already known from the websocket)", reply.reason());
                    Next::Nothing
                }
            }
            reply => {
                if order.state == State::Sending {
                    order.state = State::Rejected;
                }
                order.note = reply.reason();
                Next::Nothing
            }
        }
    }

    /// Result of looking an ambiguous order up by client id.
    pub fn on_found(&mut self, client_id: &str, found: Option<VenueOrder>, error: Option<String>, attempt: u32, resend_allowed: bool, now: i64) -> Next {
        if let Some(venue) = found {
            self.on_venue_order(&venue, now);
            return match self.by_client(client_id) {
                Some(order) if order.cancel_requested && order.state == State::Resting => Next::Cancel {
                    client_id: order.client_id.clone(),
                    order_id: venue.order_id,
                    exchange_index: order.exchange_index,
                },
                _ => Next::Nothing,
            };
        }
        let Some(order) = self.by_client(client_id) else { return Next::Nothing };
        if !matches!(order.state, State::Unknown | State::Resting) {
            return Next::Nothing; // a websocket update already resolved it
        }
        order.updated_ms = now;
        let again = Next::Lookup { client_id: order.client_id.clone(), ticker: order.ticker.clone(), attempt: attempt + 1 };
        let last = attempt + 1 >= MAX_LOOKUPS;
        if order.state == State::Resting {
            // A resting order missing from Kalshi's resting list: find its final state.
            return if error.is_some() && !last { again } else { Next::Nothing };
        }
        match (error, order.exists_at_venue, order.resent, resend_allowed, order.request.clone()) {
            (Some(error), ..) if !last => {
                order.note = format!("lookup failed ({error}) — retrying");
                again
            }
            (None, false, false, true, Some(request)) if !order.ioc && attempt >= 1 => {
                order.resent = true;
                order.state = State::Sending;
                order.note = "not at Kalshi — re-sent with the same client id".into();
                Next::Resend(Box::new(request))
            }
            _ if !last => {
                order.note = format!("not listed at Kalshi yet — checking again ({}/{MAX_LOOKUPS})", attempt + 1);
                again
            }
            (_, true, ..) => {
                order.note = "Kalshi says it has this order (409) but doesn't list it — check kalshi.com".into();
                Next::Nothing
            }
            (Some(error), ..) => {
                order.note = format!("could not check Kalshi after {MAX_LOOKUPS} tries ({error}) — check kalshi.com");
                Next::Nothing
            }
            _ => {
                order.state = State::Rejected;
                order.note = format!("not found at Kalshi after {MAX_LOOKUPS} checks — never placed");
                Next::Nothing
            }
        }
    }

    /// A `user_order` update or a reconciled order. Unknown "kh-" orders are adopted as
    /// placed by an earlier run; anything else is shown as external.
    pub fn on_venue_order(&mut self, venue: &VenueOrder, now: i64) {
        let state = match venue.status.as_str() {
            "resting" => State::Resting,
            "executed" => State::Executed,
            "canceled" => State::Canceled,
            _ => State::Unknown,
        };
        if let Some(order) = self.find(&venue.order_id, Some(&venue.client_order_id)) {
            order.order_id = Some(venue.order_id.clone());
            order.filled = order.filled.max(venue.fill_count);
            order.remaining = venue.remaining_count;
            order.yes_price = venue.yes_price;
            order.fees = order.fill_fees.max(venue.fees);
            if state != State::Unknown {
                order.state = state;
            }
            order.updated_ms = now;
            return;
        }
        let origin = if venue.client_order_id.starts_with(CLIENT_PREFIX) { "earlier run" } else { "external" };
        self.insert(OrderRec {
            client_id: venue.client_order_id.clone(),
            order_id: Some(venue.order_id.clone()),
            ticker: venue.ticker.clone(),
            intent: None,
            bid: venue.bid,
            yes_price: venue.yes_price,
            count: venue.initial_count.unwrap_or(venue.fill_count + venue.remaining_count),
            filled: venue.fill_count,
            fill_sum: 0,
            remaining: venue.remaining_count,
            ioc: false,
            post_only: false,
            state,
            note: format!("found at Kalshi ({origin})"),
            origin,
            created_ms: venue.created_ms.unwrap_or(now),
            updated_ms: now,
            exchange_index: venue.exchange_index.unwrap_or(2),
            fees: venue.fees,
            fill_fees: Decimal::ZERO,
            spent: Decimal::ZERO,
            cost: Decimal::ZERO,
            exists_at_venue: true,
            filled_at_amend: None,
            cancel_requested: false,
            resent: false,
            request: None,
        });
    }

    /// A fill for one of our orders: returns (order description, fill in the order's own
    /// terms). Fills are kept whatever state the order is in.
    pub fn on_fill(&mut self, fill: &VenueFill, now: i64) -> Option<(String, String)> {
        let order = self.find(&fill.order_id, fill.client_order_id.as_deref())?;
        order.order_id.get_or_insert_with(|| fill.order_id.clone());
        order.updated_ms = now;
        order.fill_fees += fill.fee_cost;
        order.fees = order.fees.max(order.fill_fees);
        // Called once per distinct fill (the ledger dedupes); `user_order` counts may
        // already include it, so the two are combined with max, never added.
        order.fill_sum += fill.count;
        order.filled = order.filled.max(order.fill_sum);
        if order.state.is_open() {
            order.remaining = (order.count - order.filled).max(0);
            if order.remaining == 0 {
                order.state = State::Executed;
            }
        }
        if order.state == State::Canceled && !order.ioc {
            order.note = format!("late fill after cancel: {} — kept", fill.describe());
        }
        let text = match order.intent {
            // "SOLD 0.02 NO @ 0.32": the side the operator chose, at that side's price.
            Some((action, outcome)) => format!(
                "{} {} {} @ {}",
                if action == Action::Buy { "BOUGHT" } else { "SOLD" },
                fmt_qty(fill.count),
                if outcome == Outcome::Yes { "YES" } else { "NO" },
                fmt_px(if outcome == Outcome::Yes { fill.yes_price } else { PIPS - fill.yes_price })
            ),
            None => fill.describe(),
        };
        Some((order.describe(), text))
    }

    pub fn on_canceled(&mut self, client_id: &str, reply: &Reply, now: i64) -> Next {
        let Some(order) = self.by_client(client_id) else { return Next::Nothing };
        order.updated_ms = now;
        match reply {
            Reply::Ok(_) => {
                order.state = State::Canceled;
                order.remaining = 0;
                order.note = "canceled".into();
                Next::Nothing
            }
            Reply::Http { status: 404, .. } => {
                order.note = "cancel: Kalshi has no resting order (filled or already canceled) — checking".into();
                Next::Lookup { client_id: order.client_id.clone(), ticker: order.ticker.clone(), attempt: 0 }
            }
            reply => {
                order.note = format!("cancel failed: {}", reply.reason());
                Next::Nothing
            }
        }
    }

    /// Amend replies carry the order's new client id; the record follows it.
    pub fn on_amended(&mut self, client_id: &str, new_client_id: &str, new_price: Option<i64>, reply: &Reply, now: i64) {
        let Some(order) = self.by_client(client_id) else { return };
        order.updated_ms = now;
        match reply {
            Reply::Ok(body) => {
                order.client_id = new_client_id.to_owned();
                if let Some(price) = new_price {
                    order.yes_price = price;
                }
                if let Some(mutation) = parse_mutation(body) {
                    order.order_id = Some(mutation.order_id);
                    // An amend's `fill_count` counts only what the amend itself filled, on top
                    // of what was filled when it was sent; a websocket fill for the same
                    // contracts may already be in `filled`, so combine with max.
                    let base = order.filled_at_amend.take().unwrap_or(order.filled);
                    order.filled = order.filled.max(order.fill_sum).max(base + mutation.fill_count.unwrap_or(0));
                    if let Some(remaining) = mutation.remaining_count {
                        order.remaining = remaining;
                        order.count = order.filled + remaining;
                        if remaining > 0 && order.state.is_open() {
                            order.state = State::Resting;
                        }
                    }
                }
                order.note = format!("amended to {}", fmt_px(order.yes_price));
            }
            reply => {
                order.filled_at_amend = None;
                order.note = format!("amend failed: {}", reply.reason());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(client_id: &str) -> OrderRec {
        OrderRec {
            client_id: client_id.into(),
            order_id: None,
            ticker: "KXBTC15M-X".into(),
            intent: Some((Action::Buy, Outcome::No)),
            bid: false,
            yes_price: 5300,
            count: 200,
            filled: 0,
            fill_sum: 0,
            remaining: 200,
            ioc: false,
            post_only: true,
            state: State::Sending,
            note: String::new(),
            origin: "manual",
            created_ms: 0,
            updated_ms: 0,
            exchange_index: 2,
            fees: Decimal::ZERO,
            fill_fees: Decimal::ZERO,
            spent: Decimal::ZERO,
            cost: Decimal::ZERO,
            exists_at_venue: false,
            filled_at_amend: None,
            cancel_requested: false,
            resent: false,
            request: Some(CreateOrder {
                ticker: "KXBTC15M-X".into(),
                client_order_id: client_id.into(),
                book_side: "ask",
                count: 200,
                yes_price: 5300,
                immediate_or_cancel: false,
                post_only: true,
                reduce_only: false,
                exchange_index: 2,
                order_group_id: None,
                expiration_s: None,
            }),
        }
    }

    fn fill(order_id: &str, client: Option<&str>) -> VenueFill {
        VenueFill {
            trade_id: "t1".into(),
            order_id: order_id.into(),
            client_order_id: client.map(str::to_owned),
            ticker: "KXBTC15M-X".into(),
            outcome_yes: false,
            count: 100,
            yes_price: 5300,
            is_taker: false,
            fee_cost: Decimal::ZERO,
            ts_ms: 0,
            post_position: Some(-100),
        }
    }

    /// §10: cancel acknowledged, then a late fill → the fill is kept and counted.
    #[test]
    fn late_fill_after_cancel_is_kept() {
        let mut orders = Orders::default();
        orders.insert(rec("kh-a"));
        let created = Reply::Ok(r#"{"order_id":"o-a","client_order_id":"kh-a","fill_count":"0.00","remaining_count":"2.00","ts_ms":1}"#.into());
        assert_eq!(orders.on_created("kh-a", &created, 1), Next::Nothing);
        assert_eq!(orders.by_client("kh-a").unwrap().state, State::Resting);
        orders.on_canceled("kh-a", &Reply::Ok(r#"{"order_id":"o-a","reduced_by":"2.00","ts_ms":2}"#.into()), 2);
        assert_eq!(orders.by_client("kh-a").unwrap().state, State::Canceled);
        let (order, text) = orders.on_fill(&fill("o-a", None), 3).unwrap();
        // (an IOC that timed out is never re-sent; see ambiguous_create_resolves_by_client_id)
        assert_eq!((order.as_str(), text.as_str()), ("BUY NO 2 @ 0.47", "BOUGHT 1 NO @ 0.47"));
        let order = orders.by_client("kh-a").unwrap();
        assert_eq!(order.filled, 100);
        assert!(order.note.contains("late fill"));

        // A fill before the order update must shrink what an amend resizes.
        orders.insert(rec("kh-f"));
        orders.on_created("kh-f", &created_reply("o-f"), 1);
        orders.on_fill(&VenueFill { trade_id: "t9".into(), ..fill("o-f", None) }, 2);
        let order = orders.by_client("kh-f").unwrap();
        assert_eq!((order.filled, order.remaining, order.count - order.filled), (100, 100, 100));

        // An amend that fills part of the rest reports only its own fills —
        // in either arrival order with the websocket fill.
        orders.by_client("kh-f").unwrap().filled_at_amend = Some(100);
        let amended = Reply::Ok(r#"{"order_id":"o-f","client_order_id":"kh-g","fill_count":"0.50","remaining_count":"0.50","ts_ms":3}"#.into());
        orders.on_amended("kh-f", "kh-g", Some(5000), &amended, 3);
        let order = orders.by_client("kh-g").unwrap();
        assert_eq!((order.filled, order.remaining, order.count, order.state.clone()), (150, 50, 200, State::Resting));

        orders.insert(rec("kh-h"));
        orders.on_created("kh-h", &created_reply("o-h"), 1);
        orders.on_fill(&VenueFill { trade_id: "t10".into(), ..fill("o-h", None) }, 2); // 1 of 2 filled
        orders.by_client("kh-h").unwrap().filled_at_amend = Some(100);
        orders.on_fill(&VenueFill { trade_id: "t11".into(), count: 50, ..fill("o-h", None) }, 3); // websocket first
        orders.on_amended("kh-h", "kh-i", Some(5000), &amended, 4);
        let order = orders.by_client("kh-i").unwrap();
        assert_eq!((order.filled, order.remaining, order.count), (150, 50, 200), "the amend's fill is counted once");
    }

    fn created_reply(order_id: &str) -> Reply {
        Reply::Ok(format!(r#"{{"order_id":"{order_id}","fill_count":"0.00","remaining_count":"2.00","ts_ms":1}}"#))
    }

    /// §10: ambiguous create (5xx / 409) → resolved by client id; a fill that arrives
    /// before any exchange id is known is matched by client id, never a fault.
    #[test]
    fn ambiguous_create_resolves_by_client_id() {
        let mut orders = Orders::default();
        orders.insert(rec("kh-b"));
        let next = orders.on_created("kh-b", &Reply::Http { status: 503, reason: "HTTP 503".into() }, 1);
        assert_eq!(next, Next::Lookup { client_id: "kh-b".into(), ticker: "KXBTC15M-X".into(), attempt: 0 });
        assert_eq!(orders.by_client("kh-b").unwrap().state, State::Unknown);
        // A fill arrives with an exchange id we have never seen, plus our client id.
        assert!(orders.on_fill(&fill("o-b", Some("kh-b")), 2).is_some());
        assert_eq!(orders.by_client("kh-b").unwrap().order_id.as_deref(), Some("o-b"));

        // Timeout, two lookups find nothing → re-send once with the same client id.
        orders.insert(rec("kh-c"));
        orders.on_created("kh-c", &Reply::Network("request timed out".into()), 1);
        assert!(matches!(orders.on_found("kh-c", None, None, 0, true, 2), Next::Lookup { attempt: 1, .. }));
        let next = orders.on_found("kh-c", None, None, 1, true, 2);
        assert!(matches!(next, Next::Resend(request) if request.client_order_id == "kh-c"));
        // The re-send answers 409 and the lookup lags — the order exists
        // at Kalshi, so it must never be marked "never placed"; lookups continue.
        orders.on_created("kh-c", &Reply::Http { status: 409, reason: "HTTP 409".into() }, 3);
        assert!(matches!(orders.on_found("kh-c", None, None, 0, true, 4), Next::Lookup { attempt: 1, .. }));
        assert!(matches!(orders.on_found("kh-c", None, None, MAX_LOOKUPS - 1, true, 5), Next::Nothing));
        assert_eq!(orders.by_client("kh-c").unwrap().state, State::Unknown);
        // Lookup errors back off and stop at the cap instead of spinning.
        orders.insert(rec("kh-e"));
        orders.on_created("kh-e", &Reply::Network("request timed out".into()), 1);
        let error = Some("credentials: missing".to_owned());
        assert!(matches!(orders.on_found("kh-e", None, error.clone(), 2, false, 2), Next::Lookup { attempt: 3, .. }));
        assert_eq!(orders.on_found("kh-e", None, error, MAX_LOOKUPS - 1, false, 3), Next::Nothing);

        // Lookup finds it → adopted with its exchange id and status.
        orders.insert(rec("kh-d"));
        orders.on_created("kh-d", &Reply::Network("request timed out".into()), 1);
        let venue = VenueOrder {
            order_id: "o-d".into(),
            client_order_id: "kh-d".into(),
            ticker: "KXBTC15M-X".into(),
            status: "resting".into(),
            bid: false,
            yes_price: 5300,
            fill_count: 0,
            remaining_count: 200,
            initial_count: Some(200),
            fees: Decimal::ZERO,
            created_ms: None,
            exchange_index: Some(2),
        };
        orders.on_found("kh-d", Some(venue), None, 0, true, 2);
        let order = orders.by_client("kh-d").unwrap();
        assert_eq!((order.state.clone(), order.order_id.as_deref()), (State::Resting, Some("o-d")));
    }
}
