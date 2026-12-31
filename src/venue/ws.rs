//! The one authenticated Kalshi websocket.
//!
//! - Channels: `cfbenchmarks_value` (all relayed indices), `market_lifecycle_v2`,
//!   `orderbook_delta` with `use_yes_price: true` set explicitly, and `trade` for the
//!   enabled markets; private `fill`, `user_orders`, `market_positions` and
//!   `order_group_updates` for the whole account.
//! - Every frame is stamped at socket read and journaled before parsing.
//! - Book `seq` is checked per subscription. A gap, or a change in the market set at
//!   rollover, replaces the book subscription with a fresh one (new sid, fresh
//!   snapshots); the engine keeps every book dark until its new snapshot arrives.
//! - Recovery, never on a timer: no frame at all for 25 s → reconnect; an error scoped to
//!   a live subscription (Kalshi ended it) → reconnect; no book frame for 60 s → fresh
//!   book subscription; a relayed enabled index silent past the limit → fresh index
//!   subscription (at most once a minute), and a reconnect only if every one is silent.
//! - The server pings every 10 s; each ping is answered with a pong.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    path::PathBuf,
    str::FromStr,
    time::{Duration, Instant},
};

use anyhow::{bail, Context};
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::tungstenite::{client::IntoClientRequest, http::HeaderValue, Message};

use super::auth::Signer;
use crate::engine::Input;
use crate::journal::Journal;
use crate::market::index::{IndexPrint, RelayAvg};
use crate::venue::orders::{parse_fill, parse_order, parse_position, VenueFill, VenueOrder, VenuePosition};
use crate::units::{now_ms, parse_px, parse_qty};

pub const WS_PATH: &str = "/trade-api/ws/v2";
const FRAME_SILENCE: Duration = Duration::from_secs(25);
const INDEX_GRACE: Duration = Duration::from_secs(30);
const SUBSCRIBE_TIMEOUT: Duration = Duration::from_secs(10);
const BOOK_RETRY: Duration = Duration::from_secs(5);
const BOOK_SILENCE: Duration = Duration::from_secs(60);
const INDEX_RESUBSCRIBE_EVERY: Duration = Duration::from_secs(60);

/// What the engine wants streamed. Changes at rollover.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Desired {
    pub tickers: Vec<String>,
    /// Index ids of the enabled series (silence on these triggers a reconnect).
    pub index_ids: Vec<String>,
    /// Bumped by the engine when a book went bad and needs a fresh snapshot.
    pub resnapshot: u64,
}

pub struct WsConfig {
    pub url: String,
    pub key_id_path: PathBuf,
    pub private_key_path: PathBuf,
    /// Series tickers whose lifecycle frames matter ("KXBTC15M", …).
    pub series: Vec<String>,
    pub index_silence: Duration,
}

#[derive(Debug, Clone)]
pub enum WsData {
    BookSnapshot { ticker: String, yes: Vec<(i64, i64)>, no: Vec<(i64, i64)>, source_ms: Option<i64> },
    BookDelta { ticker: String, yes_side: bool, price: i64, delta: i64, source_ms: Option<i64> },
    /// A public trade print on a streamed market (PICKUP checks its armed market on it).
    Trade { ticker: String, source_ms: Option<i64> },
    /// Every book is dark until its next snapshot (new subscription coming).
    BooksReset(String),
    Index(IndexPrint),
    IndexList(Vec<String>),
    Lifecycle(Lifecycle),
    Fill(VenueFill),
    UserOrder(VenueOrder),
    Position(VenuePosition),
    /// `order_group_updates`: (event type, group id).
    OrderGroup(String, String),
}

#[derive(Debug, Clone, Default)]
pub struct Lifecycle {
    pub ticker: Option<String>,
    pub event_ticker: Option<String>,
    pub event_type: String,
    pub close_ms: Option<i64>,
    pub is_deactivated: Option<bool>,
    pub result: Option<String>,
    pub floor_strike: Option<Decimal>,
    pub fee_type_override: Option<String>,
    pub fee_multiplier_override: Option<Decimal>,
}

#[derive(Debug, Clone)]
pub enum WsStatus {
    NoCredentials(String),
    Connected,
    Disconnected(String),
    Subscribed { channel: String, sid: u64 },
    VenueError(String),
}

pub async fn run(config: WsConfig, mut desired: watch::Receiver<Desired>, tx: mpsc::Sender<Input>, journal: Journal) {
    let mut backoff = Duration::from_secs(1);
    loop {
        let signer = match Signer::load(&config.key_id_path, &config.private_key_path) {
            Ok(signer) => signer,
            Err(error) => {
                if tx.send(Input::WsStatus(WsStatus::NoCredentials(error))).await.is_err() {
                    return;
                }
                tokio::time::sleep(Duration::from_secs(10)).await;
                continue;
            }
        };
        let started = Instant::now();
        let reason = match session(&config, &signer, &mut desired, &tx, &journal).await {
            Ok(reason) => reason,
            Err(error) => format!("{error:#}"),
        };
        if tx.send(Input::WsStatus(WsStatus::Disconnected(reason))).await.is_err() {
            return;
        }
        if started.elapsed() > Duration::from_secs(60) {
            backoff = Duration::from_secs(1);
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(30));
    }
}

/// One subscription the session is tracking.
#[derive(Default)]
struct Sub {
    sid: Option<u64>,
    pending: Option<(u64, Instant)>,
    last_seq: Option<u64>,
}

struct Session<'a> {
    tx: &'a mpsc::Sender<Input>,
    next_id: u64,
    /// Command id → channel, for subscribe acknowledgements.
    pending: HashMap<u64, &'static str>,
    book: Sub,
    trade: Sub,
    index_sid: Option<u64>,
    book_tickers: Vec<String>,
    book_retry_at: Option<Instant>,
    outbox: Vec<Value>,
    /// Every live subscription id → channel (to recognize subscription-scoped errors).
    sids: HashMap<u64, &'static str>,
    /// Index ids Kalshi says it relays (`indexlist` reply).
    relayed: Option<BTreeSet<String>>,
    last_book_frame: Instant,
    /// Set when Kalshi ends a subscription: the session reconnects.
    ended: Option<String>,
    /// The CF subscription being replaced: unsubscribed only once the new one is
    /// acknowledged, so no print is lost in between (prints dedupe by source time).
    index_retiring: Option<u64>,
}

impl Session<'_> {
    fn command(&mut self, cmd: &str, params: Value, channel: Option<&'static str>) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        if let Some(channel) = channel {
            self.pending.insert(id, channel);
        }
        self.outbox.push(json!({"id": id, "cmd": cmd, "params": params}));
        id
    }

    /// Drops the current book/trade subscriptions and starts fresh ones for `tickers`.
    async fn resubscribe_books(&mut self, tickers: Vec<String>, reason: &str) -> anyhow::Result<()> {
        self.tx.send(Input::ws(WsData::BooksReset(reason.to_owned()))).await?;
        let old: Vec<u64> = [self.book.sid, self.trade.sid].into_iter().flatten().collect();
        for sid in &old {
            self.sids.remove(sid);
        }
        self.last_book_frame = Instant::now();
        if !old.is_empty() {
            self.command("unsubscribe", json!({"sids": old}), None);
        }
        // Forget acknowledgements still in flight for the replaced subscriptions.
        self.pending.retain(|_, channel| *channel != "orderbook_delta" && *channel != "trade");
        self.book = Sub::default();
        self.trade = Sub::default();
        self.book_retry_at = None;
        self.book_tickers = tickers.clone();
        if !tickers.is_empty() {
            let id = self.command(
                "subscribe",
                json!({"channels": ["orderbook_delta"], "market_tickers": tickers, "use_yes_price": true}),
                Some("orderbook_delta"),
            );
            self.book.pending = Some((id, Instant::now()));
            let id = self.command("subscribe", json!({"channels": ["trade"], "market_tickers": tickers}), Some("trade"));
            self.trade.pending = Some((id, Instant::now()));
        }
        Ok(())
    }
}

async fn session(
    config: &WsConfig,
    signer: &Signer,
    desired: &mut watch::Receiver<Desired>,
    tx: &mpsc::Sender<Input>,
    journal: &Journal,
) -> anyhow::Result<String> {
    let timestamp = now_ms().to_string();
    let auth = signer.sign(&timestamp, "GET", WS_PATH);
    let mut request = config.url.as_str().into_client_request()?;
    let headers = request.headers_mut();
    for (name, value) in [
        ("KALSHI-ACCESS-KEY", auth.key_id),
        ("KALSHI-ACCESS-TIMESTAMP", auth.timestamp_ms),
        ("KALSHI-ACCESS-SIGNATURE", auth.signature),
    ] {
        let mut value = HeaderValue::from_str(&value).context("auth header")?;
        value.set_sensitive(true);
        headers.insert(name, value);
    }
    let (mut ws, _) = tokio::time::timeout(
        Duration::from_secs(15),
        tokio_tungstenite::connect_async_with_config(request, None, true),
    )
    .await
    .context("connect timed out")?
    .map_err(|error| anyhow::anyhow!("connect failed: {error}"))?;
    tx.send(Input::WsStatus(WsStatus::Connected)).await?;

    let connected_at = Instant::now();
    let mut state = Session {
        tx,
        next_id: 1,
        pending: HashMap::new(),
        book: Sub::default(),
        trade: Sub::default(),
        index_sid: None,
        book_tickers: Vec::new(),
        book_retry_at: None,
        outbox: Vec::new(),
        sids: HashMap::new(),
        relayed: None,
        last_book_frame: Instant::now(),
        ended: None,
        index_retiring: None,
    };
    state.command("subscribe", json!({"channels": ["cfbenchmarks_value"], "index_ids": ["all"]}), Some("cfbenchmarks_value"));
    state.command("subscribe", json!({"channels": ["market_lifecycle_v2"]}), Some("market_lifecycle_v2"));
    for channel in ["fill", "user_orders", "market_positions", "order_group_updates"] {
        state.command("subscribe", json!({"channels": [channel]}), Some(channel));
    }
    let initial = desired.borrow_and_update().clone();
    let mut watched_indices = initial.index_ids.clone();
    let mut resnapshot = initial.resnapshot;
    if !initial.tickers.is_empty() {
        state.resubscribe_books(initial.tickers, "connected").await?;
    }

    let mut last_frame = Instant::now();
    let mut index_seen: BTreeMap<String, Instant> = BTreeMap::new();
    let mut index_resubscribed: Option<Instant> = None;
    let mut watchdog = tokio::time::interval(Duration::from_secs(1));
    loop {
        for command in std::mem::take(&mut state.outbox) {
            ws.send(Message::Text(command.to_string().into())).await?;
        }
        tokio::select! {
            changed = desired.changed() => {
                changed.context("engine stopped")?;
                let next = desired.borrow_and_update().clone();
                watched_indices = next.index_ids.clone();
                if next.tickers != state.book_tickers {
                    state.resubscribe_books(next.tickers, "market set changed (rollover)").await?;
                } else if next.resnapshot != resnapshot {
                    state.resubscribe_books(next.tickers, "fresh snapshot requested by the engine").await?;
                }
                resnapshot = next.resnapshot;
            }
            message = ws.next() => {
                let Some(message) = message else { return Ok("Kalshi closed the connection".into()) };
                let recv = Instant::now();
                let recv_ms = now_ms();
                last_frame = recv;
                match message.context("websocket read")? {
                    Message::Text(text) => {
                        handle_text(text.as_str(), recv, recv_ms, config, &mut state, &mut index_seen, journal).await?;
                        if let Some(reason) = state.ended.take() {
                            return Ok(reason);
                        }
                    }
                    Message::Ping(payload) => ws.send(Message::Pong(payload)).await?,
                    Message::Close(frame) => return Ok(format!("Kalshi sent close {frame:?}")),
                    _ => {}
                }
            }
            _ = watchdog.tick() => {
                if last_frame.elapsed() > FRAME_SILENCE {
                    return Ok(format!("no frames for {} s — reconnecting", FRAME_SILENCE.as_secs()));
                }
                if connected_at.elapsed() > INDEX_GRACE {
                    // Only indices Kalshi relays count; an unrelayed one is shown on DATA.
                    let relevant: Vec<&String> = watched_indices
                        .iter()
                        .filter(|id| state.relayed.as_ref().is_none_or(|relayed| relayed.contains(*id)))
                        .collect();
                    let silent: Vec<&String> = relevant
                        .iter()
                        .copied()
                        .filter(|id| index_seen.get(*id).is_none_or(|at| at.elapsed() > config.index_silence))
                        .collect();
                    let all_quiet = !relevant.is_empty()
                        && relevant.iter().all(|id| index_seen.get(*id).is_none_or(|at| at.elapsed() > config.index_silence * 4));
                    if all_quiet {
                        return Ok(format!("no prints from any enabled index for {} s — reconnecting", (config.index_silence * 4).as_secs()));
                    }
                    let renewal_pending = state.pending.values().any(|channel| *channel == "cfbenchmarks_value");
                    if !silent.is_empty() && !renewal_pending && index_resubscribed.is_none_or(|at| at.elapsed() > INDEX_RESUBSCRIBE_EVERY) {
                        index_resubscribed = Some(Instant::now());
                        let names = silent.iter().map(|id| id.as_str()).collect::<Vec<_>>().join(", ");
                        if state.index_retiring.is_none() {
                            state.index_retiring = state.index_sid;
                        }
                        state.command("subscribe", json!({"channels": ["cfbenchmarks_value"], "index_ids": ["all"]}), Some("cfbenchmarks_value"));
                        let reason = format!("index {names} silent for {} s — CF subscription renewed", config.index_silence.as_secs());
                        state.tx.send(Input::WsStatus(WsStatus::VenueError(reason))).await?;
                    }
                }
                if state.book.sid.is_some() && state.last_book_frame.elapsed() > BOOK_SILENCE {
                    let tickers = state.book_tickers.clone();
                    state.resubscribe_books(tickers, "no book frames for 60 s").await?;
                }
                let stuck = [&state.book, &state.trade]
                    .iter()
                    .any(|sub| sub.pending.is_some_and(|(_, at)| at.elapsed() > SUBSCRIBE_TIMEOUT));
                let retry = state.book_retry_at.is_some_and(|at| Instant::now() >= at);
                if stuck || retry {
                    let tickers = state.book_tickers.clone();
                    let reason = if stuck { "book subscription not acknowledged in 10 s" } else { "retrying the refused book subscription" };
                    state.resubscribe_books(tickers, reason).await?;
                }
            }
        }
    }
}

async fn handle_text(
    text: &str,
    recv: Instant,
    recv_ms: i64,
    config: &WsConfig,
    state: &mut Session<'_>,
    index_seen: &mut BTreeMap<String, Instant>,
    journal: &Journal,
) -> anyhow::Result<()> {
    let envelope: Value = serde_json::from_str(text).context("frame is not JSON")?;
    let kind = envelope["type"].as_str().unwrap_or_default();
    let relevant_lifecycle = matches!(kind, "market_lifecycle_v2" | "event_lifecycle" | "event_fee_update");
    if relevant_lifecycle && !is_ours(&envelope["msg"], &config.series) {
        return Ok(()); // the lifecycle channel is exchange-wide; keep only our series
    }
    journal.frame("kalshi", recv_ms, text);
    let send = |data: WsData| Input::Ws { data, recv, recv_ms };
    match kind {
        "subscribed" => {
            let sid = envelope["msg"]["sid"].as_u64().context("subscribed without sid")?;
            let channel = envelope["msg"]["channel"].as_str().unwrap_or_default().to_owned();
            let id = envelope["id"].as_u64().unwrap_or_default();
            let pending = state.pending.remove(&id);
            if let Some(channel) = pending {
                state.sids.insert(sid, channel);
            }
            match pending {
                Some("orderbook_delta") => {
                    state.book = Sub { sid: Some(sid), pending: None, last_seq: None };
                }
                Some("trade") => state.trade = Sub { sid: Some(sid), pending: None, last_seq: None },
                Some("cfbenchmarks_value") => {
                    state.index_sid = Some(sid);
                    state.command("update_subscription", json!({"sid": sid, "action": "indexlist"}), None);
                    if let Some(old) = state.index_retiring.take() {
                        state.sids.remove(&old);
                        state.command("unsubscribe", json!({"sids": [old]}), None);
                    }
                }
                Some(_) => {}
                None => {
                    // An acknowledgement for a subscription already replaced: drop it.
                    state.command("unsubscribe", json!({"sids": [sid]}), None);
                    return Ok(());
                }
            }
            state.tx.send(Input::WsStatus(WsStatus::Subscribed { channel, sid })).await?;
        }
        "error" => {
            // An error scoped to a live subscription means Kalshi ended it (codes 10/25
            // are terminal): reconnect and resubscribe everything, books dark meanwhile.
            if let Some(channel) = envelope["sid"].as_u64().and_then(|sid| state.sids.get(&sid)) {
                state.ended = Some(format!(
                    "Kalshi ended the {channel} subscription (error {} {}) — reconnecting",
                    envelope["msg"]["code"],
                    envelope["msg"]["msg"].as_str().unwrap_or_default()
                ));
                return Ok(());
            }
            let id = envelope["id"].as_u64().unwrap_or_default();
            let channel = state.pending.remove(&id);
            match channel {
                Some("orderbook_delta") => {
                    state.book.pending = None;
                    state.book_retry_at = Some(Instant::now() + BOOK_RETRY);
                }
                Some("trade") => state.trade.pending = None,
                _ => {}
            }
            let reason = format!(
                "Kalshi websocket error {} ({}){}",
                envelope["msg"]["code"],
                envelope["msg"]["msg"].as_str().unwrap_or_default(),
                channel.map(|channel| format!(" on {channel}")).unwrap_or_default()
            );
            state.tx.send(Input::WsStatus(WsStatus::VenueError(reason))).await?;
        }
        "orderbook_snapshot" | "orderbook_delta" => {
            let sid = envelope["sid"].as_u64();
            if sid.is_none() || sid != state.book.sid {
                return Ok(()); // a frame from a replaced subscription
            }
            let seq = envelope["seq"].as_u64().context("book frame without seq")?;
            if let Some(previous) = state.book.last_seq {
                if seq != previous + 1 {
                    let tickers = state.book_tickers.clone();
                    let reason = format!("book sequence gap {previous} → {seq}");
                    return state.resubscribe_books(tickers, &reason).await;
                }
            }
            state.book.last_seq = Some(seq);
            state.last_book_frame = recv;
            let data = if kind == "orderbook_snapshot" { parse_snapshot(&envelope) } else { parse_delta(&envelope) };
            match data {
                Ok(data) => state.tx.send(send(data)).await?,
                Err(error) => {
                    let tickers = state.book_tickers.clone();
                    return state.resubscribe_books(tickers, &format!("unreadable book frame: {error:#}")).await;
                }
            }
        }
        "cfbenchmarks_value" => {
            if let Some(print) = parse_index(&envelope) {
                index_seen.insert(print.index_id.clone(), recv);
                state.tx.send(send(WsData::Index(print))).await?;
            }
        }
        "cfbenchmarks_value_indexlist" => {
            let ids: Vec<String> = envelope["msg"]["index_ids"]
                .as_array()
                .map(|ids| ids.iter().filter_map(|id| id.as_str().map(str::to_owned)).collect())
                .unwrap_or_default();
            state.relayed = Some(ids.iter().cloned().collect());
            state.tx.send(send(WsData::IndexList(ids))).await?;
        }
        "market_lifecycle_v2" | "event_fee_update" => {
            state.tx.send(send(WsData::Lifecycle(parse_lifecycle(kind, &envelope["msg"])))).await?;
        }
        "fill" => match parse_fill(&envelope["msg"]) {
            Some(fill) => state.tx.send(send(WsData::Fill(fill))).await?,
            None => state.tx.send(Input::WsStatus(WsStatus::VenueError(format!("unreadable fill frame: {text}")))).await?,
        },
        "user_order" => {
            if let Some(order) = parse_order(&envelope["msg"]) {
                state.tx.send(send(WsData::UserOrder(order))).await?;
            }
        }
        "market_position" => {
            if let Some(position) = parse_position(&envelope["msg"]) {
                state.tx.send(send(WsData::Position(position))).await?;
            }
        }
        "order_group_updates" => {
            let msg = &envelope["msg"];
            let event = msg["event_type"].as_str().unwrap_or_default().to_owned();
            let group = msg["order_group_id"].as_str().unwrap_or_default().to_owned();
            state.tx.send(send(WsData::OrderGroup(event, group))).await?;
        }
        "trade" => {
            // Prints of a replaced subscription are dropped, like its book frames.
            let ticker = envelope["msg"]["market_ticker"].as_str();
            if let (true, Some(ticker)) = (envelope["sid"].as_u64() == state.trade.sid && state.trade.sid.is_some(), ticker) {
                let source_ms = envelope["msg"]["ts_ms"].as_i64().or_else(|| envelope["msg"]["ts"].as_i64().map(|seconds| seconds.saturating_mul(1000)));
                state.tx.send(send(WsData::Trade { ticker: ticker.to_owned(), source_ms })).await?;
            }
        }
        _ => {} // ok, unsubscribed, event_lifecycle: journaled only
    }
    Ok(())
}

/// A journaled market-data frame as the engine's input, through the same parsers the live
/// session uses (the journal replay). Subscription bookkeeping — which book subscription
/// is current — is the caller's.
#[cfg(test)]
pub(crate) fn replay_data(envelope: &Value) -> Option<WsData> {
    let kind = envelope["type"].as_str()?;
    match kind {
        "orderbook_snapshot" => parse_snapshot(envelope).ok(),
        "orderbook_delta" => parse_delta(envelope).ok(),
        "cfbenchmarks_value" => parse_index(envelope).map(WsData::Index),
        "market_lifecycle_v2" | "event_fee_update" => Some(WsData::Lifecycle(parse_lifecycle(kind, &envelope["msg"]))),
        "trade" => Some(WsData::Trade {
            ticker: envelope["msg"]["market_ticker"].as_str()?.to_owned(),
            source_ms: envelope["msg"]["ts_ms"].as_i64().or_else(|| envelope["msg"]["ts"].as_i64().map(|seconds| seconds.saturating_mul(1000))),
        }),
        _ => None,
    }
}

fn is_ours(msg: &Value, series: &[String]) -> bool {
    let ticker = msg["market_ticker"].as_str().or_else(|| msg["event_ticker"].as_str()).unwrap_or_default();
    series.iter().any(|series| ticker.strip_prefix(series.as_str()).is_some_and(|rest| rest.starts_with('-')))
}

fn parse_levels(value: &Value) -> anyhow::Result<Vec<(i64, i64)>> {
    let Some(levels) = value.as_array() else { return Ok(Vec::new()) };
    levels
        .iter()
        .map(|level| {
            let price = level[0].as_str().and_then(parse_px).context("level price")?;
            let qty = level[1].as_str().and_then(parse_qty).context("level size")?;
            Ok((price, qty))
        })
        .collect()
}

fn parse_snapshot(envelope: &Value) -> anyhow::Result<WsData> {
    let msg = &envelope["msg"];
    Ok(WsData::BookSnapshot {
        ticker: msg["market_ticker"].as_str().context("snapshot without ticker")?.to_owned(),
        yes: parse_levels(&msg["yes_dollars_fp"])?,
        no: parse_levels(&msg["no_dollars_fp"])?,
        source_ms: envelope["sending_ts_ms"].as_i64(),
    })
}

fn parse_delta(envelope: &Value) -> anyhow::Result<WsData> {
    let msg = &envelope["msg"];
    let yes_side = match msg["side"].as_str() {
        Some("yes") => true,
        Some("no") => false,
        other => bail!("delta side {other:?}"),
    };
    Ok(WsData::BookDelta {
        ticker: msg["market_ticker"].as_str().context("delta without ticker")?.to_owned(),
        yes_side,
        price: msg["price_dollars"].as_str().and_then(parse_px).context("delta price")?,
        delta: msg["delta_fp"].as_str().and_then(parse_qty).context("delta size")?,
        source_ms: msg["ts_ms"].as_i64().or_else(|| envelope["sending_ts_ms"].as_i64()),
    })
}

/// `data` is a JSON string inside the JSON frame; `data.time` is the source time.
fn parse_index(envelope: &Value) -> Option<IndexPrint> {
    let msg = &envelope["msg"];
    let data: Value = serde_json::from_str(msg["data"].as_str()?).ok()?;
    let value = match &data["value"] {
        Value::String(text) => Decimal::from_str(text).ok()?,
        Value::Number(number) => Decimal::from_str(&number.to_string()).ok()?,
        _ => return None,
    };
    let quarter = msg.get("last_60s_windowed_average_15min").and_then(|relay| {
        Some(RelayAvg {
            value: Decimal::from_str(relay["value"].as_str()?).ok()?,
            window_size: u32::try_from(relay["window_size"].as_u64()?).ok()?,
        })
    });
    Some(IndexPrint {
        index_id: msg["index_id"].as_str()?.to_owned(),
        source_ms: data["time"].as_i64()?,
        value,
        relay_ms: msg["received_at"].as_i64(),
        quarter,
    })
}

fn parse_lifecycle(kind: &str, msg: &Value) -> Lifecycle {
    let decimal = |value: &Value| match value {
        Value::String(text) => Decimal::from_str(text).ok(),
        Value::Number(number) => Decimal::from_str(&number.to_string()).ok(),
        _ => None,
    };
    let text = |value: &Value| value.as_str().map(str::to_owned);
    Lifecycle {
        ticker: text(&msg["market_ticker"]),
        event_ticker: text(&msg["event_ticker"]),
        event_type: if kind == "event_fee_update" { "fee_update".into() } else { text(&msg["event_type"]).unwrap_or_default() },
        close_ms: msg["close_ts"].as_i64().map(|seconds| seconds * 1000),
        is_deactivated: msg["is_deactivated"].as_bool(),
        result: text(&msg["result"]).filter(|result| !result.is_empty()),
        floor_strike: decimal(&msg["custom_strike"]["floor_strike"])
            .or_else(|| decimal(&msg["additional_metadata"]["custom_strike"]["floor_strike"]))
            .or_else(|| decimal(&msg["floor_strike"]))
            .or_else(|| decimal(&msg["additional_metadata"]["floor_strike"])),
        fee_type_override: text(&msg["fee_type_override"]),
        fee_multiplier_override: decimal(&msg["fee_multiplier_override"]),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn index_frame_parses_source_time_from_the_inner_json() {
        let frame: Value = serde_json::from_str(r#"{"type":"cfbenchmarks_value","sid":1,"seq":3,"msg":{"index_id":"HYPEUSD_RTI","received_at":1787553722090,
 "data":"{\"type\":\"value\",\"time\":1787553722000,\"id\":\"HYPEUSD_RTI\",\"value\":\"79.2955\"}",
 "avg_60s_data":{"value":"79.29625000","window_size":2,"window_start_ts_ms":1787553662000,"window_end_ts_exclusive":1787553722000}}}"#).unwrap();
        let print = parse_index(&frame).unwrap();
        assert_eq!(print.source_ms, 1_787_553_722_000);
        assert_eq!(print.value, Decimal::from_str("79.2955").unwrap());
        assert_eq!(print.relay_ms, Some(1_787_553_722_090));
        assert!(print.quarter.is_none());
    }

    #[test]
    fn lifecycle_filter_keeps_only_our_series() {
        let series = vec!["KXBTC15M".to_owned()];
        assert!(is_ours(&json!({"market_ticker": "KXBTC15M-26OCT090415-15"}), &series));
        assert!(!is_ours(&json!({"market_ticker": "KXBTC15MX-1"}), &series));
        assert!(!is_ours(&json!({"market_ticker": "KXBTCD-26OCT0904-T1"}), &series));
    }
}
