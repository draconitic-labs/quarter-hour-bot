//! The exec task: every order REST call runs here, never on the engine task.
//! The engine sends `ExecCmd`s; results come back as `Input::Exec`.
//!
//! - The KILL file is checked immediately before every create and amend.
//! - Calls run concurrently (a slow create never holds up a cancel).
//! - A 429 has no Retry-After header: cancels back off exponentially and retry.

pub mod ledger;
pub mod orders;
pub mod sizing;

use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use reqwest::Method;
use serde_json::{json, Value};
use tokio::sync::{mpsc, Semaphore};

use crate::engine::books::BookRead;
use crate::engine::Input;
use crate::journal::Journal;
use crate::venue::{
    auth::Signer,
    orders::{
        parse_cash_move, parse_fill, parse_order, parse_position, parse_settlement, CreateOrder, VenueCashMove, VenueFill, VenueOrder, VenuePosition,
        VenueSettlement, ORDERS_PATH,
    },
    rest::{Balance, Reply, Rest, API_PREFIX},
};

#[derive(Debug, Clone)]
pub enum ExecCmd {
    Create(CreateOrder),
    Cancel { client_id: String, order_id: String, exchange_index: i64 },
    Amend { client_id: String, new_client_id: String, new_price: i64, order_id: String, body: Value },
    /// SAFE STOP: cancel these orders (client id, order id, shard) in batches.
    CancelAll { orders: Vec<(String, String, i64)> },
    /// KILL: Kalshi's cancel-all (every resting order on every shard).
    CancelEverything,
    /// Find an order by client id after an ambiguous create (all statuses, this ticker).
    /// Waits 0.3 s × 2^attempt (capped at 15 s) first, so failures never spin.
    Lookup { client_id: String, ticker: String, attempt: u32 },
    /// Balance (read first), resting orders, positions, settlements since `since_ms`,
    /// and fills since `fills_since_ms` (catch-up for anything the websocket missed).
    /// `reason` = Some(..) for a reconcile (startup, ON, reconnect), None for a refresh.
    Portfolio { reason: Option<String>, since_ms: i64, fills_since_ms: i64 },
    GroupCreate { contracts_limit: i64, exchange_index: i64 },
    GroupTrigger { group_id: String, exchange_index: i64 },
    GroupReset { group_id: String, exchange_index: i64 },
    /// Kalshi's settlements and fills for the books: today's realized P&L of the main
    /// book (day starting `day_start_ms`), and each option's since `from_ms`.
    /// `attribute`: None while no option's fills can lie in the read — the two requests
    /// and their answer are then the original's. Some(series): each fill on one of these
    /// series (the ones a book counts) is tied to its order's client id through Kalshi's
    /// order list.
    DayPnl { day_start_ms: i64, from_ms: i64, attribute: Option<Vec<String>> },
    /// Move cash between shards of this account (operator-pressed only).
    Transfer { amount: rust_decimal::Decimal, from_shard: i64, to_shard: i64 },
}

#[derive(Debug, Clone)]
pub enum ExecResult {
    Created { client_id: String, reply: Reply },
    /// Refused locally before any request was sent.
    Refused { client_id: String, reason: String },
    Canceled { client_id: String, reply: Reply },
    Amended { client_id: String, new_client_id: String, new_price: i64, reply: Reply },
    CanceledAll { replies: Vec<(String, Reply)> },
    CanceledEverything(Reply),
    Found { client_id: String, order: Option<VenueOrder>, error: Option<String>, attempt: u32 },
    Portfolio { reason: Option<String>, snapshot: Result<Portfolio, String> },
    Group { what: &'static str, reply: Reply },
    Transferred { amount: rust_decimal::Decimal, from_shard: i64, to_shard: i64, reply: Reply },
    /// (the day it is for, the read).
    DayPnl(i64, Result<BookRead, String>),
}

#[derive(Debug, Clone)]
pub struct Portfolio {
    pub balance: Balance,
    /// When the balance request was sent (fills after this are not in it).
    pub balance_requested_ms: i64,
    /// When the positions request was sent (fills before this are in the positions).
    pub positions_requested_ms: i64,
    pub resting: Vec<VenueOrder>,
    pub positions: Vec<VenuePosition>,
    pub settlements: Vec<VenueSettlement>,
    pub fills: Vec<VenueFill>,
    /// Deposits and withdrawals (best effort: a list that can't be read leaves its error
    /// here and the reconciliation shows the gap).
    pub cash_moves: Vec<VenueCashMove>,
    pub cash_moves_error: Option<String>,
}

#[derive(Clone)]
struct Worker {
    rest: Rest,
    key_id_path: PathBuf,
    private_key_path: PathBuf,
    kill_file: PathBuf,
    tx: mpsc::Sender<Input>,
    journal: Journal,
    permits: Arc<Semaphore>,
    /// Kalshi order id → its client id, from Kalshi's order list (REST fill records carry
    /// only the order id; the client id says whose book a fill is).
    owners: Arc<Mutex<HashMap<String, String>>>,
}

/// An order can rest this long before it fills (a manual order on an hourly ladder, which
/// opens a day ahead): the order list is read from this far before the oldest unknown fill.
const ORDER_LEAD_MS: i64 = 26 * 3_600_000;

pub fn spawn(
    rest: Rest,
    key_id_path: PathBuf,
    private_key_path: PathBuf,
    kill_file: PathBuf,
    tx: mpsc::Sender<Input>,
    journal: Journal,
) -> mpsc::Sender<ExecCmd> {
    let (cmd_tx, mut cmd_rx) = mpsc::channel::<ExecCmd>(1024);
    let worker = Worker { rest, key_id_path, private_key_path, kill_file, tx, journal, permits: Arc::new(Semaphore::new(8)), owners: Arc::default() };
    tokio::spawn(async move {
        while let Some(cmd) = cmd_rx.recv().await {
            let worker = worker.clone();
            tokio::spawn(async move {
                // A lookup's back-off wait happens before it takes a worker slot, so waits
                // can never hold up KILL, cancels or creates.
                if let ExecCmd::Lookup { attempt, .. } = &cmd {
                    tokio::time::sleep(lookup_wait(*attempt)).await;
                }
                let Ok(_permit) = worker.permits.clone().acquire_owned().await else { return };
                let result = worker.execute(cmd).await;
                let _ = worker.tx.send(Input::Exec(result)).await;
            });
        }
    });
    cmd_tx
}

impl Worker {
    fn signer(&self) -> Result<Signer, String> {
        Signer::load(&self.key_id_path, &self.private_key_path)
    }

    async fn call(&self, method: Method, path: &str, body: Option<&Value>) -> Reply {
        // Where an order's time goes on this machine :
        // when the worker began, how long the key files took to read and parse, the HTTP
        // round trip, and the whole call (the rest is signing).
        let (started_ms, started) = (crate::units::now_ms(), std::time::Instant::now());
        let signer = match self.signer() {
            Ok(signer) => signer,
            Err(error) => return Reply::Http { status: 0, reason: format!("credentials: {error}") },
        };
        let key_us = started.elapsed().as_micros();
        let (info, reply) = self.rest.signed(&signer, method.clone(), path, body).await;
        self.journal.note(
            "rest",
            json!({
                "method": method.as_str(),
                "path": path,
                "timing": {"started_ms": started_ms, "key_us": u64::try_from(key_us).unwrap_or(u64::MAX), "http_ms": info.latency_ms, "total_us": u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX)},
                "body": body,
                "status": match &reply { Reply::Ok(_) => json!(200), Reply::Http { status, .. } => json!(status), Reply::Network(_) => Value::Null },
                "reply": match &reply { Reply::Ok(text) => serde_json::from_str::<Value>(text).unwrap_or(Value::Null), other => json!(other.reason()) },
            }),
        );
        reply
    }

    async fn execute(&self, cmd: ExecCmd) -> ExecResult {
        match cmd {
            ExecCmd::Create(order) => {
                if self.kill_file.exists() {
                    return ExecResult::Refused { client_id: order.client_order_id, reason: "KILL file present".into() };
                }
                let reply = self.call(Method::POST, ORDERS_PATH, Some(&order.body())).await;
                ExecResult::Created { client_id: order.client_order_id, reply }
            }
            ExecCmd::Cancel { client_id, order_id, exchange_index } => {
                let path = format!("{ORDERS_PATH}/{order_id}?exchange_index={exchange_index}");
                let mut wait = Duration::from_millis(250);
                let mut reply = self.call(Method::DELETE, &path, None).await;
                for _ in 0..5 {
                    if !matches!(reply, Reply::Http { status: 429, .. }) && !reply.ambiguous() {
                        break;
                    }
                    tokio::time::sleep(wait).await;
                    wait *= 2;
                    reply = self.call(Method::DELETE, &path, None).await;
                }
                ExecResult::Canceled { client_id, reply }
            }
            ExecCmd::Amend { client_id, new_client_id, new_price, order_id, body } => {
                if self.kill_file.exists() {
                    let reply = Reply::Http { status: 0, reason: "not sent: KILL file present".into() };
                    return ExecResult::Amended { client_id, new_client_id, new_price, reply };
                }
                let reply = self.call(Method::POST, &format!("{ORDERS_PATH}/{order_id}/amend"), Some(&body)).await;
                ExecResult::Amended { client_id, new_client_id, new_price, reply }
            }
            ExecCmd::CancelAll { orders } => {
                let mut replies = Vec::new();
                for chunk in orders.chunks(20) {
                    let body = json!({"orders": chunk.iter().map(|(_, order_id, shard)| json!({"order_id": order_id, "exchange_index": shard})).collect::<Vec<_>>()});
                    let path = format!("{ORDERS_PATH}/batched");
                    let mut wait = Duration::from_millis(250);
                    let mut reply = self.call(Method::DELETE, &path, Some(&body)).await;
                    for _ in 0..5 {
                        if !matches!(reply, Reply::Http { status: 429, .. }) && !reply.ambiguous() {
                            break;
                        }
                        tokio::time::sleep(wait).await;
                        wait *= 2;
                        reply = self.call(Method::DELETE, &path, Some(&body)).await;
                    }
                    replies.extend(per_order_replies(chunk, &reply));
                }
                ExecResult::CanceledAll { replies }
            }
            ExecCmd::CancelEverything => {
                let mut wait = Duration::from_millis(250);
                let mut reply = self.call(Method::DELETE, ORDERS_PATH, None).await;
                for _ in 0..5 {
                    if !matches!(reply, Reply::Http { status: 429, .. }) && !reply.ambiguous() {
                        break;
                    }
                    tokio::time::sleep(wait).await;
                    wait *= 2;
                    reply = self.call(Method::DELETE, ORDERS_PATH, None).await;
                }
                ExecResult::CanceledEverything(reply)
            }
            ExecCmd::Lookup { client_id, ticker, attempt } => {
                let result = self.list(&format!("{API_PREFIX}/portfolio/orders?ticker={ticker}"), "orders").await;
                match result {
                    Ok(orders) => {
                        let order = orders.iter().filter_map(parse_order).find(|order| order.client_order_id == client_id);
                        ExecResult::Found { client_id, order, error: None, attempt }
                    }
                    Err(error) => ExecResult::Found { client_id, order: None, error: Some(error), attempt },
                }
            }
            ExecCmd::Portfolio { reason, since_ms, fills_since_ms } => {
                ExecResult::Portfolio { reason, snapshot: self.portfolio(since_ms, fills_since_ms).await }
            }
            ExecCmd::GroupCreate { contracts_limit, exchange_index } => {
                let body = json!({"contracts_limit": contracts_limit, "exchange_index": exchange_index});
                let reply = self.call(Method::POST, &format!("{API_PREFIX}/portfolio/order_groups/create"), Some(&body)).await;
                ExecResult::Group { what: "create", reply }
            }
            ExecCmd::GroupTrigger { group_id, exchange_index } => {
                let path = format!("{API_PREFIX}/portfolio/order_groups/{group_id}/trigger?exchange_index={exchange_index}");
                ExecResult::Group { what: "trigger", reply: self.call(Method::PUT, &path, Some(&json!({}))).await }
            }
            ExecCmd::DayPnl { day_start_ms, from_ms, attribute } => ExecResult::DayPnl(day_start_ms, self.book_read(day_start_ms, from_ms.min(day_start_ms), attribute).await),
            ExecCmd::Transfer { amount, from_shard, to_shard } => {
                if self.kill_file.exists() {
                    let reply = Reply::Http { status: 0, reason: "not sent: KILL file present".into() };
                    return ExecResult::Transferred { amount, from_shard, to_shard, reply };
                }
                // `amount` is in centicents ($0.0001).
                let centicents = (amount * rust_decimal::Decimal::from(10_000)).trunc();
                let body = json!({
                    "source": "event_contract",
                    "destination": "event_contract",
                    "amount": i64::try_from(centicents).unwrap_or(0),
                    "source_exchange_shard": from_shard,
                    "destination_exchange_shard": to_shard,
                });
                let reply = self.call(Method::POST, &format!("{API_PREFIX}/portfolio/intra_exchange_instance_transfer"), Some(&body)).await;
                ExecResult::Transferred { amount, from_shard, to_shard, reply }
            }
            ExecCmd::GroupReset { group_id, exchange_index } => {
                let path = format!("{API_PREFIX}/portfolio/order_groups/{group_id}/reset?exchange_index={exchange_index}");
                ExecResult::Group { what: "reset", reply: self.call(Method::PUT, &path, Some(&json!({}))).await }
            }
        }
    }

    async fn list(&self, path: &str, key: &str) -> Result<Vec<Value>, String> {
        let signer = self.signer()?;
        self.rest.list_all(&signer, path, key).await
    }

    /// Settlements and fills since `from_ms`, each fill with its order's client id.
    /// `from_ms` is 20 minutes before UTC midnight unless an option's count starts earlier
    /// (the 23:45–00:00 window fills yesterday and settles today).
    async fn book_read(&self, day_start_ms: i64, from_ms: i64, attribute: Option<Vec<String>>) -> Result<BookRead, String> {
        // No option's fills can lie in the read: the original's two requests exactly —
        // settlements since midnight, fills since 20 minutes before it — every fill the
        // main book's, and Kalshi's order list not read at all.
        let settlements_from_ms = if attribute.is_some() { from_ms } else { day_start_ms };
        let settlements = self.list(&format!("{API_PREFIX}/portfolio/settlements?min_ts={}", settlements_from_ms / 1000), "settlements").await;
        let fills = self.list(&format!("{API_PREFIX}/portfolio/fills?min_ts={}", from_ms / 1000), "fills").await;
        let settlements: Vec<VenueSettlement> = settlements?.iter().filter_map(parse_settlement).collect();
        let mut fills: Vec<VenueFill> = fills?.iter().filter_map(parse_fill).collect();
        let mut read = BookRead { from_ms, settlements_from_ms, settlements, fills: Vec::new(), attributed: attribute.is_some(), unattributed: 0, orders_error: None };
        let Some(series) = attribute else {
            read.fills = fills;
            return Ok(read);
        };
        // Whose fill: the client id of its order. Only fills on the series a book counts
        // need one (a fill on any other market is nobody's here). Orders not seen yet are
        // looked up in Kalshi's order list, once per read at most.
        let counted = |fill: &VenueFill| series.iter().any(|series| fill.ticker.strip_prefix(series.as_str()).is_some_and(|rest| rest.starts_with('-')));
        let oldest_unknown = {
            let owners = self.owners.lock().map_err(|_| "owner cache poisoned".to_owned())?;
            fills.iter().filter(|fill| fill.client_order_id.is_none() && counted(fill) && !owners.contains_key(&fill.order_id)).map(|fill| fill.ts_ms).min()
        };
        if let Some(oldest) = oldest_unknown {
            let min_ts = (oldest - ORDER_LEAD_MS) / 1000;
            match self.list(&format!("{API_PREFIX}/portfolio/orders?min_ts={min_ts}"), "orders").await {
                Ok(orders) => {
                    let mut owners = self.owners.lock().map_err(|_| "owner cache poisoned".to_owned())?;
                    for order in orders.iter().filter_map(parse_order) {
                        owners.insert(order.order_id, order.client_order_id);
                    }
                }
                // The engine decides what a fill without an owner means, and needs to
                // know the list could not be read.
                Err(error) => read.orders_error = Some(error),
            }
        }
        let owners = self.owners.lock().map_err(|_| "owner cache poisoned".to_owned())?;
        for fill in fills.iter_mut().filter(|fill| fill.client_order_id.is_none() && counted(fill)) {
            match owners.get(&fill.order_id) {
                Some(client_id) => fill.client_order_id = Some(client_id.clone()),
                None => read.unattributed += 1,
            }
        }
        read.fills = fills;
        Ok(read)
    }

    async fn portfolio(&self, since_ms: i64, fills_since_ms: i64) -> Result<Portfolio, String> {
        let signer = self.signer()?;
        // The balance first: a fill booked after this moment is not inside it.
        let balance_requested_ms = crate::units::now_ms();
        let (_, balance) = self.rest.balance(&signer).await;
        let balance = balance.map_err(|error| format!("balance: {error}"))?;
        let resting = self.list(&format!("{API_PREFIX}/portfolio/orders?status=resting"), "orders").await?.iter().filter_map(parse_order).collect();
        let positions_requested_ms = crate::units::now_ms();
        let positions = self
            .list(&format!("{API_PREFIX}/portfolio/positions?count_filter=position"), "market_positions")
            .await?
            .iter()
            .filter_map(parse_position)
            .collect();
        let settlements = self
            .list(&format!("{API_PREFIX}/portfolio/settlements?min_ts={}", since_ms / 1000), "settlements")
            .await?
            .iter()
            .filter_map(parse_settlement)
            .collect();
        let mut fills: Vec<VenueFill> = self
            .list(&format!("{API_PREFIX}/portfolio/fills?min_ts={}", fills_since_ms / 1000), "fills")
            .await?
            .iter()
            .filter_map(parse_fill)
            .collect();
        fills.sort_by_key(|fill| fill.ts_ms);
        let (mut cash_moves, mut cash_moves_error) = (Vec::new(), None);
        for (key, deposit) in [("deposits", true), ("withdrawals", false)] {
            match self.list(&format!("{API_PREFIX}/portfolio/{key}"), key).await {
                Ok(list) => cash_moves.extend(list.iter().filter_map(|value| parse_cash_move(value, deposit))),
                Err(error) => cash_moves_error = Some(format!("{key}: {error}")),
            }
        }
        Ok(Portfolio { balance, balance_requested_ms, positions_requested_ms, resting, positions, settlements, fills, cash_moves, cash_moves_error })
    }
}

fn lookup_wait(attempt: u32) -> Duration {
    Duration::from_millis(300u64.saturating_mul(1 << attempt.min(6))).min(Duration::from_secs(15))
}

/// One reply per order from a batch cancel. A 200 can still carry a per-order `error`
/// (and `reduced_by` 0); such orders, or orders missing from the reply, are not canceled.
fn per_order_replies(chunk: &[(String, String, i64)], reply: &Reply) -> Vec<(String, Reply)> {
    let Reply::Ok(body) = reply else {
        return chunk.iter().map(|(client_id, ..)| (client_id.clone(), reply.clone())).collect();
    };
    let entries: Vec<Value> = serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|value| value["orders"].as_array().cloned())
        .unwrap_or_default();
    chunk
        .iter()
        .map(|(client_id, order_id, _)| {
            let entry = entries.iter().find(|entry| entry["order_id"].as_str() == Some(order_id.as_str()));
            let reply = match entry {
                Some(entry) if entry["error"].is_null() => Reply::Ok(entry.to_string()),
                Some(entry) => Reply::Http {
                    status: 400,
                    reason: format!(
                        "cancel refused: {}",
                        entry["error"]["code"].as_str().or_else(|| entry["error"]["message"].as_str()).unwrap_or("error")
                    ),
                },
                None => Reply::Network("order missing from the batch reply".into()),
            };
            (client_id.clone(), reply)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A 200 batch reply can refuse individual orders.
    #[test]
    fn batch_cancel_reads_each_order() {
        let chunk = vec![("kh-a".to_owned(), "o-a".to_owned(), 2), ("kh-b".to_owned(), "o-b".to_owned(), 2), ("kh-c".to_owned(), "o-c".to_owned(), 2)];
        let body = r#"{"orders":[{"order_id":"o-a","reduced_by":"1.00","ts_ms":1},{"order_id":"o-b","reduced_by":"0.00","error":{"code":"not_found","message":"x"}}]}"#;
        let replies = per_order_replies(&chunk, &Reply::Ok(body.into()));
        assert!(matches!(replies[0].1, Reply::Ok(_)));
        assert!(matches!(&replies[1].1, Reply::Http { reason, .. } if reason.contains("not_found")));
        assert!(replies[2].1.ambiguous(), "an order missing from the reply is not assumed canceled");
    }
}
