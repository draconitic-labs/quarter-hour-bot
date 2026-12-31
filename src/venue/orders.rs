//! V2 order endpoints and portfolio records (field names from `openapi.yaml` v3.34.0).
//!
//! YES/NO conversion happens here, once: every order is sent on the YES leg
//! (`side: bid` = buy YES; `side: ask` = sell YES / buy NO at 1 − price), and every
//! record coming back is turned into YES-terms with an explicit outcome side.

use std::str::FromStr;

use rust_decimal::Decimal;
use serde_json::{json, Value};

use crate::units::{fmt_px, parse_px, parse_qty, parse_rfc3339_ms, qty_decimal, PIPS};

pub const ORDERS_PATH: &str = "/trade-api/v2/portfolio/events/orders";

/// The operator's view of a side: buy/sell YES/NO at that side's own price.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Outcome {
    Yes,
    No,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Action {
    Buy,
    Sell,
}

/// YES-leg book side and YES price for an operator intent at `side_price` pips.
/// Buy YES = bid at p; sell YES = ask at p; buy NO at q = ask at 1 − q; sell NO at q = bid at 1 − q.
pub fn to_yes_leg(action: Action, outcome: Outcome, side_price: i64) -> (&'static str, i64) {
    match (action, outcome) {
        (Action::Buy, Outcome::Yes) => ("bid", side_price),
        (Action::Sell, Outcome::Yes) => ("ask", side_price),
        (Action::Buy, Outcome::No) => ("ask", PIPS - side_price),
        (Action::Sell, Outcome::No) => ("bid", PIPS - side_price),
    }
}

/// Exact create body. `count` is centi-contracts, `yes_price` pips.
#[derive(Debug, Clone, PartialEq)]
pub struct CreateOrder {
    pub ticker: String,
    pub client_order_id: String,
    pub book_side: &'static str,
    pub count: i64,
    pub yes_price: i64,
    pub immediate_or_cancel: bool,
    pub post_only: bool,
    pub reduce_only: bool,
    pub exchange_index: i64,
    pub order_group_id: Option<String>,
    /// GTC orders only: Kalshi cancels the order at this Unix second.
    pub expiration_s: Option<i64>,
}

impl CreateOrder {
    pub fn body(&self) -> Value {
        let mut body = json!({
            "ticker": self.ticker,
            "client_order_id": self.client_order_id,
            "side": self.book_side,
            "count": format!("{:.2}", qty_decimal(self.count)),
            "price": format!("{:.4}", crate::units::px_decimal(self.yes_price)),
            "time_in_force": if self.immediate_or_cancel { "immediate_or_cancel" } else { "good_till_canceled" },
            "self_trade_prevention_type": "taker_at_cross",
            "post_only": self.post_only,
            "reduce_only": self.reduce_only,
            "cancel_order_on_pause": true,
            "exchange_index": self.exchange_index,
        });
        if let Some(group) = &self.order_group_id {
            body["order_group_id"] = json!(group);
        }
        if let (Some(expiration), false) = (self.expiration_s, self.immediate_or_cancel) {
            body["expiration_time"] = json!(expiration);
        }
        body
    }
}

/// Amend body: new YES price and new total count (filled + desired remaining).
pub fn amend_body(ticker: &str, book_side: &str, yes_price: i64, total_count: i64, client_order_id: &str, updated_client_order_id: &str, exchange_index: i64) -> Value {
    json!({
        "ticker": ticker,
        "side": book_side,
        "price": format!("{:.4}", crate::units::px_decimal(yes_price)),
        "count": format!("{:.2}", qty_decimal(total_count)),
        "client_order_id": client_order_id,
        "updated_client_order_id": updated_client_order_id,
        "exchange_index": exchange_index,
    })
}

/// Result of a create/amend call: what filled immediately.
#[derive(Debug, Clone, Default)]
pub struct Mutation {
    pub order_id: String,
    pub fill_count: Option<i64>,
    pub remaining_count: Option<i64>,
}

pub fn parse_mutation(body: &str) -> Option<Mutation> {
    let value: Value = serde_json::from_str(body).ok()?;
    let value = value.get("order").unwrap_or(&value);
    Some(Mutation {
        order_id: value["order_id"].as_str()?.to_owned(),
        fill_count: value["fill_count"].as_str().and_then(parse_qty),
        remaining_count: value["remaining_count"].as_str().and_then(parse_qty),
    })
}

/// An order as Kalshi reports it (REST `Order` or WS `user_order`), in YES-terms.
#[derive(Debug, Clone)]
pub struct VenueOrder {
    pub order_id: String,
    pub client_order_id: String,
    pub ticker: String,
    pub status: String,
    /// `outcome_side == yes` (`book_side == bid`).
    pub bid: bool,
    pub yes_price: i64,
    pub fill_count: i64,
    pub remaining_count: i64,
    pub initial_count: Option<i64>,
    pub fees: Decimal,
    pub created_ms: Option<i64>,
    pub exchange_index: Option<i64>,
}

fn decimal(value: &Value) -> Option<Decimal> {
    match value {
        Value::String(text) if !text.trim().is_empty() => Decimal::from_str(text.trim()).ok(),
        Value::Number(number) => Decimal::from_str(&number.to_string()).ok(),
        _ => None,
    }
}

fn is_bid(value: &Value) -> Option<bool> {
    match (value["book_side"].as_str(), value["outcome_side"].as_str()) {
        (Some("bid"), _) | (None, Some("yes")) => Some(true),
        (Some("ask"), _) | (None, Some("no")) => Some(false),
        _ => None,
    }
}

pub fn parse_order(value: &Value) -> Option<VenueOrder> {
    Some(VenueOrder {
        order_id: value["order_id"].as_str()?.to_owned(),
        client_order_id: value["client_order_id"].as_str().unwrap_or_default().to_owned(),
        ticker: value["ticker"].as_str().or_else(|| value["market_ticker"].as_str())?.to_owned(),
        status: value["status"].as_str().unwrap_or_default().to_owned(),
        bid: is_bid(value)?,
        yes_price: value["yes_price_dollars"].as_str().and_then(parse_px)?,
        fill_count: value["fill_count_fp"].as_str().and_then(parse_qty).unwrap_or(0),
        remaining_count: value["remaining_count_fp"].as_str().and_then(parse_qty).unwrap_or(0),
        initial_count: value["initial_count_fp"].as_str().and_then(parse_qty),
        fees: decimal(&value["taker_fees_dollars"]).unwrap_or_default() + decimal(&value["maker_fees_dollars"]).unwrap_or_default(),
        created_ms: value["created_ts_ms"]
            .as_i64()
            .or_else(|| value["created_time"].as_str().and_then(parse_rfc3339_ms)),
        exchange_index: value["exchange_index"].as_i64(),
    })
}

/// A fill (REST `Fill` or WS `fill`), in YES-terms with an explicit outcome side.
#[derive(Debug, Clone, PartialEq)]
pub struct VenueFill {
    pub trade_id: String,
    pub order_id: String,
    pub client_order_id: Option<String>,
    pub ticker: String,
    /// The fill moved the position toward YES (`outcome_side == yes`).
    pub outcome_yes: bool,
    pub count: i64,
    pub yes_price: i64,
    pub is_taker: bool,
    pub fee_cost: Decimal,
    pub ts_ms: i64,
    /// WS only: the signed position after this fill.
    pub post_position: Option<i64>,
}

impl VenueFill {
    /// Unique per fill on this account (one side of one trade).
    pub fn key(&self) -> String {
        format!("{}/{}", self.trade_id, self.order_id)
    }

    /// The price of the side this fill bought: YES price for YES, 1 − YES for NO.
    pub fn side_price(&self) -> i64 {
        if self.outcome_yes {
            self.yes_price
        } else {
            PIPS - self.yes_price
        }
    }

    pub fn describe(&self) -> String {
        format!(
            "{} {} @ {}",
            crate::units::fmt_qty(self.count),
            if self.outcome_yes { "YES" } else { "NO" },
            fmt_px(self.side_price())
        )
    }
}

pub fn parse_fill(value: &Value) -> Option<VenueFill> {
    let yes_price = value["yes_price_dollars"].as_str().and_then(parse_px).or_else(|| {
        // REST fills carry both prices; a NO-only record converts once, here.
        value["no_price_dollars"].as_str().and_then(parse_px).map(|no| PIPS - no)
    })?;
    Some(VenueFill {
        trade_id: value["trade_id"].as_str().or_else(|| value["fill_id"].as_str())?.to_owned(),
        order_id: value["order_id"].as_str()?.to_owned(),
        client_order_id: value["client_order_id"].as_str().filter(|id| !id.is_empty()).map(str::to_owned),
        ticker: value["market_ticker"].as_str().or_else(|| value["ticker"].as_str())?.to_owned(),
        outcome_yes: is_bid(value)?,
        count: value["count_fp"].as_str().and_then(parse_qty)?,
        yes_price,
        is_taker: value["is_taker"].as_bool().unwrap_or(false),
        fee_cost: decimal(&value["fee_cost"]).unwrap_or_default(),
        ts_ms: value["ts_ms"]
            .as_i64()
            .or_else(|| value["created_time"].as_str().and_then(parse_rfc3339_ms))
            .or_else(|| value["ts"].as_i64().map(|seconds| seconds * 1000))
            .unwrap_or_default(),
        post_position: value["post_position_fp"].as_str().and_then(parse_qty),
    })
}

#[derive(Debug, Clone)]
pub struct VenuePosition {
    pub ticker: String,
    /// Signed: positive YES, negative NO (centi-contracts).
    pub position: i64,
}

pub fn parse_position(value: &Value) -> Option<VenuePosition> {
    Some(VenuePosition {
        ticker: value["ticker"].as_str().or_else(|| value["market_ticker"].as_str())?.to_owned(),
        position: value["position_fp"].as_str().and_then(parse_qty)?,
    })
}

#[derive(Debug, Clone)]
pub struct VenueSettlement {
    pub ticker: String,
    pub result: String,
    /// Payout in dollars (`revenue` is integer cents).
    pub revenue: Decimal,
    pub settled_ms: Option<i64>,
}

impl VenueSettlement {
    pub fn key(&self) -> String {
        format!("{}/{}", self.ticker, self.settled_ms.unwrap_or_default())
    }
}

/// A deposit or withdrawal that moved the balance.
#[derive(Debug, Clone, PartialEq)]
pub struct VenueCashMove {
    pub id: String,
    /// "deposit" or "withdrawal".
    pub kind: &'static str,
    /// Signed balance change in dollars: a deposit net of its fee, a withdrawal plus its
    /// fee. Every record seen so far (2026-08 → 10) had fee 0, so the fee direction is
    /// unverified; a wrong guess shows in the reconciliation as exactly the fee.
    pub amount: Decimal,
    pub fee: Decimal,
    /// When it moved the balance: a deposit when applied, a withdrawal when requested
    /// (the usual practice: the money is held from the request on).
    pub at_ms: i64,
}

/// One entry of `GET /portfolio/deposits` (`deposit` true) or `/portfolio/withdrawals`
/// (record shape read 2026-10-10: `amount_cents`, `fee_cents`, `created_ts`,
/// `finalized_ts` in seconds, `status` "applied", `type` "apm"). A deposit counts once
/// applied; a withdrawal from its request unless it failed or was canceled.
pub fn parse_cash_move(value: &Value, deposit: bool) -> Option<VenueCashMove> {
    let status = value["status"].as_str().unwrap_or_default();
    let counts = if deposit { status == "applied" } else { !["failed", "canceled", "cancelled", "rejected", "returned"].contains(&status) };
    if !counts {
        return None;
    }
    let amount = Decimal::new(value["amount_cents"].as_i64()?.abs(), 2);
    let fee = Decimal::new(value["fee_cents"].as_i64().unwrap_or(0).abs(), 2);
    let at = if deposit { value["finalized_ts"].as_i64().or_else(|| value["created_ts"].as_i64())? } else { value["created_ts"].as_i64()? };
    Some(VenueCashMove {
        id: value["id"].as_str()?.to_owned(),
        kind: if deposit { "deposit" } else { "withdrawal" },
        amount: if deposit { amount - fee } else { -(amount + fee) },
        fee,
        at_ms: at * 1000,
    })
}

pub fn parse_settlement(value: &Value) -> Option<VenueSettlement> {
    Some(VenueSettlement {
        ticker: value["ticker"].as_str()?.to_owned(),
        result: value["market_result"].as_str().unwrap_or_default().to_owned(),
        revenue: Decimal::new(value["revenue"].as_i64()?, 2),
        settled_ms: value["settled_time"].as_str().and_then(parse_rfc3339_ms),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// §10: a NO fill at $0.47 is booked as 0.47 NO (the HYPE N1 sign flip).
    #[test]
    fn no_fill_keeps_its_no_price_and_side() {
        // WS fills carry the YES price only: NO at 0.47 = YES 0.53, outcome no.
        let ws: Value = serde_json::from_str(r#"{"trade_id":"t1","order_id":"o1","client_order_id":"kh-1","market_ticker":"KXBTC15M-X","is_taker":true,
            "yes_price_dollars":"0.5300","count_fp":"2.00","fee_cost":"0.017472","ts_ms":1,"post_position_fp":"-2.00","outcome_side":"no","book_side":"ask"}"#).unwrap();
        let fill = parse_fill(&ws).unwrap();
        assert!(!fill.outcome_yes);
        assert_eq!(fill.side_price(), 4700);
        assert_eq!(fill.describe(), "2 NO @ 0.47");
        assert_eq!(fill.post_position, Some(-200));

        // REST fills carry both prices; the result is identical.
        let rest: Value = serde_json::from_str(r#"{"fill_id":"f1","trade_id":"t1","order_id":"o1","ticker":"KXBTC15M-X","market_ticker":"KXBTC15M-X","is_taker":true,
            "yes_price_dollars":"0.5300","no_price_dollars":"0.4700","count_fp":"2.00","fee_cost":"0.017472","outcome_side":"no","book_side":"ask","exchange_index":2}"#).unwrap();
        assert_eq!(parse_fill(&rest).unwrap().describe(), "2 NO @ 0.47");

        // Buying NO at 0.47 is sent as a YES-leg ask at 0.53.
        assert_eq!(to_yes_leg(Action::Buy, Outcome::No, 4700), ("ask", 5300));
    }
}
