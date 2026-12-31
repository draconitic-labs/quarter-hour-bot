//! Coinbase spot tickers for the crypto underlyings (the fast witness Mode S's quote
//! defense will use). Public feed, no credentials. Reconnects after silence.

use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

use crate::engine::Input;
use crate::journal::Journal;
use crate::units::{now_ms, parse_rfc3339_ms};

const URL: &str = "wss://ws-feed.exchange.coinbase.com";

#[derive(Debug, Clone)]
pub struct SpotTick {
    pub product: String,
    pub price: f64,
    pub bid: Option<f64>,
    pub ask: Option<f64>,
    /// Coinbase `time`, Unix ms.
    pub source_ms: Option<i64>,
}

#[derive(Debug, Clone)]
pub enum SpotStatus {
    Connected,
    Disconnected(String),
}

pub async fn run(products: Vec<String>, silence: Duration, tx: mpsc::Sender<Input>, journal: Journal) {
    if products.is_empty() {
        return;
    }
    let mut backoff = Duration::from_secs(1);
    loop {
        let started = Instant::now();
        let reason = match connect(&products, silence, &tx, &journal).await {
            Ok(reason) => reason,
            Err(error) => format!("{error:#}"),
        };
        if tx.send(Input::SpotStatus(SpotStatus::Disconnected(reason))).await.is_err() {
            return;
        }
        if started.elapsed() > Duration::from_secs(60) {
            backoff = Duration::from_secs(1);
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(30));
    }
}

async fn connect(products: &[String], silence: Duration, tx: &mpsc::Sender<Input>, journal: &Journal) -> anyhow::Result<String> {
    let (mut ws, _) = tokio_tungstenite::connect_async_with_config(URL, None, true).await?;
    let subscribe = serde_json::json!({"type": "subscribe", "product_ids": products, "channels": ["ticker"]});
    ws.send(Message::Text(subscribe.to_string().into())).await?;
    tx.send(Input::SpotStatus(SpotStatus::Connected)).await?;
    let mut last_useful = Instant::now();
    let mut watchdog = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            message = ws.next() => {
                let Some(message) = message else { return Ok("Coinbase closed the connection".into()) };
                match message? {
                    Message::Text(text) => {
                        let recv = Instant::now();
                        let recv_ms = now_ms();
                        journal.frame("coinbase", recv_ms, text.as_str());
                        if let Some(tick) = parse_ticker(text.as_str()) {
                            last_useful = recv;
                            tx.send(Input::Spot { tick, recv, recv_ms }).await?;
                        }
                    }
                    Message::Ping(payload) => ws.send(Message::Pong(payload)).await?,
                    Message::Close(_) => return Ok("Coinbase sent close".into()),
                    _ => {}
                }
            }
            _ = watchdog.tick() => {
                if last_useful.elapsed() > silence {
                    return Ok(format!("no ticker for {} s — reconnecting", silence.as_secs()));
                }
            }
        }
    }
}

pub(crate) fn parse_ticker(text: &str) -> Option<SpotTick> {
    let value: serde_json::Value = serde_json::from_str(text).ok()?;
    if value["type"] != "ticker" {
        return None;
    }
    let number = |key: &str| value[key].as_str().and_then(|text| text.parse::<f64>().ok());
    Some(SpotTick {
        product: value["product_id"].as_str()?.to_owned(),
        price: number("price")?,
        bid: number("best_bid"),
        ask: number("best_ask"),
        source_ms: value["time"].as_str().and_then(parse_rfc3339_ms),
    })
}
