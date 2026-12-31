//! Kalshi REST: balance (signed), market discovery and exchange state (public).

use std::{str::FromStr, time::Instant};

use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;

use super::auth::Signer;
use crate::market::identity::{MarketMeta, PriceRange, SeriesMeta};
use crate::market::index::{parse_index_id, parse_rounding_decimals, strike_is_open_average};
use crate::units::{now_ms, parse_px, parse_rfc3339_ms};

pub const API_PREFIX: &str = "/trade-api/v2";
pub const BALANCE_PATH: &str = "/trade-api/v2/portfolio/balance";

#[derive(Debug, Clone)]
pub struct Rest {
    base_url: String,
    client: reqwest::Client,
}

/// What one request did, for the DATA tab.
#[derive(Debug, Clone)]
pub struct CallInfo {
    pub status: Option<u16>,
    pub latency_ms: u64,
}

/// A signed call's outcome.
#[derive(Debug, Clone)]
pub enum Reply {
    Ok(String),
    /// Kalshi answered with an error status (the reason never contains secrets).
    Http { status: u16, reason: String },
    /// No answer: the request may or may not have reached Kalshi.
    Network(String),
}

impl Reply {
    /// We cannot tell whether the request took effect.
    pub fn ambiguous(&self) -> bool {
        matches!(self, Reply::Network(_)) || matches!(self, Reply::Http { status, .. } if *status >= 500)
    }

    pub fn reason(&self) -> String {
        match self {
            Reply::Ok(_) => "ok".into(),
            Reply::Http { reason, .. } => reason.clone(),
            Reply::Network(reason) => reason.clone(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Balance {
    /// Available balance in dollars (`balance_dollars`, else integer-cent `balance`).
    pub balance: Decimal,
    /// `portfolio_value` (integer cents in the spec) in dollars.
    pub portfolio_value: Option<Decimal>,
    /// Venue `updated_ts`, Unix seconds.
    pub updated_ts: Option<i64>,
    /// `balance_breakdown`: cash per exchange shard. Orders draw only on their market's
    /// shard (crypto = 2); a $55 deposit on shard 0 did not cover a $0.015 crypto order.
    pub shards: std::collections::BTreeMap<i64, Decimal>,
}

impl Balance {
    /// Cash an order on `shard` can use (the total when Kalshi sends no breakdown).
    pub fn for_shard(&self, shard: i64) -> Decimal {
        if self.shards.is_empty() {
            self.balance
        } else {
            self.shards.get(&shard).copied().unwrap_or_default()
        }
    }
}

#[derive(Deserialize)]
struct BalanceBody {
    balance: Option<i64>,
    balance_dollars: Option<String>,
    portfolio_value: Option<i64>,
    updated_ts: Option<i64>,
    #[serde(default)]
    balance_breakdown: Vec<ShardBalance>,
}

#[derive(Deserialize)]
struct ShardBalance {
    balance: String,
    exchange_index: i64,
}

impl Rest {
    pub fn new(base_url: &str) -> anyhow::Result<Self> {
        Ok(Self {
            base_url: base_url.trim_end_matches('/').to_owned(),
            client: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(10))
                .build()?,
        })
    }

    pub async fn balance(&self, signer: &Signer) -> (CallInfo, Result<Balance, String>) {
        let (info, body) = self.get(signer, BALANCE_PATH).await;
        let result = body.and_then(|text| {
            let body: BalanceBody =
                serde_json::from_str(&text).map_err(|_| "balance response did not match the spec".to_owned())?;
            let balance = match (body.balance_dollars.as_deref().map(str::trim), body.balance) {
                (Some(text), _) if !text.is_empty() => {
                    Decimal::from_str(text).map_err(|_| "balance_dollars is not a decimal".to_owned())?
                }
                (_, Some(cents)) => Decimal::new(cents, 2),
                _ => return Err("balance response has no balance field".to_owned()),
            };
            Ok(Balance {
                balance,
                portfolio_value: body.portfolio_value.map(|cents| Decimal::new(cents, 2)),
                updated_ts: body.updated_ts,
                shards: body
                    .balance_breakdown
                    .iter()
                    .filter_map(|shard| Some((shard.exchange_index, Decimal::from_str(shard.balance.trim()).ok()?)))
                    .collect(),
            })
        });
        (info, result)
    }

    /// `GET /series/{ticker}` (public).
    pub async fn series(&self, ticker: &str) -> (CallInfo, Result<SeriesMeta, String>) {
        let (info, body) = self.get_public(&format!("{API_PREFIX}/series/{ticker}")).await;
        let result = body.and_then(|text| {
            let value: Value = serde_json::from_str(&text).map_err(|_| "series response is not JSON".to_owned())?;
            parse_series(&value["series"]).ok_or_else(|| "series response did not match the spec".to_owned())
        });
        (info, result)
    }

    /// Markets of `series` closing between 2 minutes ago and ~32 minutes from now: the
    /// just-closed, the live and the next window (public, any status).
    pub async fn markets_near(&self, series: &str, now_ms: i64, signer: Option<&Signer>) -> (CallInfo, Result<Vec<MarketMeta>, String>) {
        let now = now_ms / 1000;
        let path = format!(
            "{API_PREFIX}/markets?series_ticker={series}&min_close_ts={}&max_close_ts={}&limit=20",
            now - 120,
            now + 1920
        );
        let (info, body) = self.get_maybe_signed(&path, signer).await;
        let result = body.and_then(|text| {
            let value: Value = serde_json::from_str(&text).map_err(|_| "markets response is not JSON".to_owned())?;
            let markets = value["markets"].as_array().ok_or_else(|| "markets response has no markets".to_owned())?;
            Ok(markets.iter().filter_map(parse_market).collect())
        });
        (info, result)
    }

    /// Every market of `series` closing exactly at `close_ms` (an hourly ladder event has
    /// 40–200 strikes).
    pub async fn markets_closing(&self, series: &str, close_ms: i64, signer: Option<&Signer>) -> (CallInfo, Result<Vec<MarketMeta>, String>) {
        let close = close_ms / 1000;
        let path = format!("{API_PREFIX}/markets?series_ticker={series}&min_close_ts={close}&max_close_ts={close}&limit=1000");
        let (info, body) = self.get_maybe_signed(&path, signer).await;
        let result = body.and_then(|text| {
            let value: Value = serde_json::from_str(&text).map_err(|_| "markets response is not JSON".to_owned())?;
            let markets = value["markets"].as_array().ok_or_else(|| "markets response has no markets".to_owned())?;
            Ok(markets.iter().filter_map(parse_market).filter(|market| market.close_ms == close_ms).collect())
        });
        (info, result)
    }

    /// `GET /markets/{ticker}` (public).
    pub async fn market(&self, ticker: &str, signer: Option<&Signer>) -> (CallInfo, Result<MarketMeta, String>) {
        let (info, body) = self.get_maybe_signed(&format!("{API_PREFIX}/markets/{ticker}"), signer).await;
        let result = body.and_then(|text| {
            let value: Value = serde_json::from_str(&text).map_err(|_| "market response is not JSON".to_owned())?;
            parse_market(&value["market"]).ok_or_else(|| "market response did not match the spec".to_owned())
        });
        (info, result)
    }

    /// Any public GET returning JSON (exchange status and schedule).
    pub async fn get_json(&self, path: &str) -> (CallInfo, Result<Value, String>) {
        let (info, body) = self.get_public(path).await;
        (info, body.and_then(|text| serde_json::from_str(&text).map_err(|_| format!("{path} returned non-JSON"))))
    }

    /// Signed request with a JSON body. Keeps the difference between "Kalshi said no"
    /// and "we don't know what happened" (timeout, network, 5xx), which drives order
    /// ambiguity handling.
    pub async fn signed(&self, signer: &Signer, method: reqwest::Method, path: &str, body: Option<&Value>) -> (CallInfo, Reply) {
        let timestamp_ms = now_ms().to_string();
        let headers = signer.sign(&timestamp_ms, method.as_str(), path);
        let mut request = self
            .client
            .request(method, join_url(&self.base_url, path))
            .header("KALSHI-ACCESS-KEY", headers.key_id)
            .header("KALSHI-ACCESS-TIMESTAMP", headers.timestamp_ms)
            .header("KALSHI-ACCESS-SIGNATURE", headers.signature);
        if let Some(body) = body {
            request = request.json(body);
        }
        let started = Instant::now();
        match request.send().await {
            Err(error) => {
                let reason = if error.is_timeout() { "request timed out" } else { "request failed (network)" };
                (CallInfo { status: None, latency_ms: elapsed_ms(started) }, Reply::Network(reason.into()))
            }
            Ok(response) => {
                let status = response.status().as_u16();
                let text = response.text().await.unwrap_or_default();
                let info = CallInfo { status: Some(status), latency_ms: elapsed_ms(started) };
                if (200..300).contains(&status) {
                    (info, Reply::Ok(text))
                } else {
                    (info, Reply::Http { status, reason: venue_error_reason(status, &text) })
                }
            }
        }
    }

    /// Signed GET of every page of a cursor-paginated list (`key` names the array).
    pub async fn list_all(&self, signer: &Signer, path: &str, key: &str) -> Result<Vec<Value>, String> {
        let mut items = Vec::new();
        let mut cursor = String::new();
        let separator = if path.contains('?') { '&' } else { '?' };
        for _ in 0..50 {
            let page = if cursor.is_empty() {
                format!("{path}{separator}limit=200")
            } else {
                format!("{path}{separator}limit=200&cursor={}", percent_encode(&cursor))
            };
            let (_, body) = self.get(signer, &page).await;
            let value: Value = serde_json::from_str(&body?).map_err(|_| format!("{key} page is not JSON"))?;
            items.extend(value[key].as_array().cloned().unwrap_or_default());
            cursor = value["cursor"].as_str().unwrap_or_default().to_owned();
            if cursor.is_empty() {
                return Ok(items);
            }
        }
        Err(format!("{key}: more than 50 pages"))
    }

    async fn get_maybe_signed(&self, path: &str, signer: Option<&Signer>) -> (CallInfo, Result<String, String>) {
        match signer {
            Some(signer) => self.get(signer, path).await,
            None => self.get_public(path).await,
        }
    }

    async fn get_public(&self, path: &str) -> (CallInfo, Result<String, String>) {
        self.send(self.client.get(join_url(&self.base_url, path))).await
    }

    /// Signed GET. Returns the body on 2xx, otherwise a short reason without secrets.
    async fn get(&self, signer: &Signer, path: &str) -> (CallInfo, Result<String, String>) {
        let timestamp_ms = now_ms().to_string();
        let headers = signer.sign(&timestamp_ms, "GET", path);
        let request = self
            .client
            .get(join_url(&self.base_url, path))
            .header("KALSHI-ACCESS-KEY", headers.key_id)
            .header("KALSHI-ACCESS-TIMESTAMP", headers.timestamp_ms)
            .header("KALSHI-ACCESS-SIGNATURE", headers.signature);
        self.send(request).await
    }

    async fn send(&self, request: reqwest::RequestBuilder) -> (CallInfo, Result<String, String>) {
        let started = Instant::now();
        let response = request.send().await;
        let response = match response {
            Ok(response) => response,
            Err(error) => {
                let reason = if error.is_timeout() { "request timed out" } else { "request failed (network)" };
                return (CallInfo { status: None, latency_ms: elapsed_ms(started) }, Err(reason.into()));
            }
        };
        let status = response.status().as_u16();
        let text = response.text().await.unwrap_or_default();
        let info = CallInfo { status: Some(status), latency_ms: elapsed_ms(started) };
        if (200..300).contains(&status) {
            (info, Ok(text))
        } else {
            (info, Err(venue_error_reason(status, &text)))
        }
    }
}

/// Percent-encodes everything but RFC 3986 unreserved characters (pagination cursors).
fn percent_encode(text: &str) -> String {
    text.bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => (byte as char).to_string(),
            other => format!("%{other:02X}"),
        })
        .collect()
}

fn decimal(value: &Value) -> Option<Decimal> {
    match value {
        Value::String(text) if !text.trim().is_empty() => Decimal::from_str(text.trim()).ok(),
        Value::Number(number) => Decimal::from_str(&number.to_string()).ok(),
        _ => None,
    }
}

fn parse_series(value: &Value) -> Option<SeriesMeta> {
    Some(SeriesMeta {
        ticker: value["ticker"].as_str()?.to_owned(),
        frequency: value["frequency"].as_str().unwrap_or_default().to_owned(),
        fee_type: value["fee_type"].as_str().unwrap_or_default().to_owned(),
        fee_multiplier: decimal(&value["fee_multiplier"]).unwrap_or(Decimal::ONE),
        exchange_index: value["exchange_index"].as_i64(),
    })
}

/// One market record → identity and settlement metadata. Rounding decimals and the CF
/// index id come from the rules text, never from a table in the code.
pub fn parse_market(value: &Value) -> Option<MarketMeta> {
    let ticker = value["ticker"].as_str()?.to_owned();
    let series = ticker.split('-').next()?.to_owned();
    let text = |key: &str| value[key].as_str().filter(|text| !text.is_empty()).map(str::to_owned);
    let price_ranges = value["price_ranges"]
        .as_array()
        .map(|ranges| {
            ranges
                .iter()
                .filter_map(|range| {
                    Some(PriceRange {
                        start: parse_px(range["start"].as_str()?)?,
                        end: parse_px(range["end"].as_str()?)?,
                        step: parse_px(range["step"].as_str()?)?,
                    })
                })
                .filter(|range| range.step > 0) // a zero step is unusable (and would divide by zero)
                .collect()
        })
        .unwrap_or_default();
    let open_ms = value["open_time"].as_str().and_then(parse_rfc3339_ms)?;
    Some(MarketMeta {
        open_ms,
        close_ms: value["close_time"].as_str().and_then(parse_rfc3339_ms)?,
        status: text("status").unwrap_or_default(),
        // `custom_strike.floor_strike` carries the strike at full settlement precision; the
        // top-level number is rounded (DOGE showed 0.08494 for a 0.0849406 strike).
        floor_strike: decimal(&value["custom_strike"]["floor_strike"]).or_else(|| decimal(&value["floor_strike"])),
        cap_strike: decimal(&value["custom_strike"]["cap_strike"]).or_else(|| decimal(&value["cap_strike"])),
        // A "custom" strike (DOGE's ladder) names its rule inside `custom_strike`.
        strike_type: match text("strike_type") {
            Some(kind) if kind == "custom" => value["custom_strike"]["strike_type"].as_str().filter(|kind| !kind.is_empty()).map(str::to_owned),
            other => other,
        },
        open_average_strike: text("rules_primary").is_some_and(|rules| strike_is_open_average(&rules, open_ms)),
        decimals: text("rules_secondary").as_deref().and_then(parse_rounding_decimals),
        index_id: text("rules_primary").as_deref().and_then(parse_index_id),
        exchange_index: value["exchange_index"].as_i64(),
        price_ranges,
        expiration_value: decimal(&value["expiration_value"]),
        result: text("result"),
        ticker,
        series,
    })
}

/// Join a base that already ends in `/trade-api/v2` with a signed path that starts
/// with `/trade-api/v2/...` without doubling the prefix (HYPE hit both a 401 from a
/// wrongly joined URL and a 404 from a doubled prefix).
pub fn join_url(base_url: &str, path: &str) -> String {
    let base = base_url.trim_end_matches('/');
    match (base.ends_with(API_PREFIX), path.strip_prefix(API_PREFIX)) {
        (true, Some(route)) => format!("{base}{route}"),
        _ => format!("{base}{path}"),
    }
}

/// Keep the venue error `code` and a short `message`; never echo anything that looks
/// like key material.
fn venue_error_reason(status: u16, body: &str) -> String {
    let value = serde_json::from_str::<serde_json::Value>(body.trim()).ok();
    let error = value.as_ref().map(|value| value.get("error").unwrap_or(value));
    let safe = |text: &str| {
        let upper = text.to_ascii_uppercase();
        (!text.is_empty() && !text.contains("-----") && !upper.contains("PRIVATE") && !upper.contains("KEY"))
            .then(|| text.chars().take(120).collect::<String>())
    };
    let code = error.and_then(|error| error.get("code")?.as_str()).and_then(safe);
    let message = error.and_then(|error| error.get("message")?.as_str()).and_then(safe);
    match (code, message) {
        (Some(code), Some(message)) => format!("HTTP {status} {code}: {message}"),
        (Some(code), None) => format!("HTTP {status} {code}"),
        (None, Some(message)) => format!("HTTP {status}: {message}"),
        (None, None) => format!("HTTP {status}"),
    }
}

fn elapsed_ms(started: Instant) -> u64 {
    started.elapsed().as_millis().try_into().unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::{join_url, parse_market};

    #[test]
    fn strike_comes_from_custom_strike_at_full_precision() {
        let market: serde_json::Value = serde_json::from_str(r#"{"ticker":"KXDOGE15M-26OCT090815-15","open_time":"2026-10-09T12:00:00Z","close_time":"2026-10-09T12:15:00Z",
            "floor_strike":0.08494,"custom_strike":{"floor_strike":"0.0849406","round_digits":"7","strike_type":"greater_or_equal"}}"#).unwrap();
        assert_eq!(parse_market(&market).unwrap().floor_strike.unwrap().to_string(), "0.0849406");
    }

    /// DOGE's hourly ladder: strike_type "custom", the rule and strike in `custom_strike`.
    #[test]
    fn custom_strike_type_comes_from_custom_strike() {
        let market: serde_json::Value = serde_json::from_str(r#"{"ticker":"KXDOGED-26OCT1004-T0.2649999","open_time":"2026-10-10T07:00:00Z","close_time":"2026-10-10T08:00:00Z",
            "strike_type":"custom","floor_strike":null,"custom_strike":{"cap_strike":"","floor_strike":"0.2649999","strike_type":"greater"}}"#).unwrap();
        let meta = parse_market(&market).unwrap();
        assert_eq!(meta.strike_type.as_deref(), Some("greater"));
        assert_eq!(meta.floor_strike.unwrap().to_string(), "0.2649999");
    }

    /// The hourly range ladder: "between" carries both strikes; its tails carry one.
    #[test]
    fn range_markets_carry_their_cap_strike() {
        let between: serde_json::Value = serde_json::from_str(r#"{"ticker":"KXBTC-26OCT1016-B82950","open_time":"2026-10-10T19:00:00Z","close_time":"2026-10-10T20:00:00Z",
            "strike_type":"between","floor_strike":82900,"cap_strike":82999.99,"custom_strike":null}"#).unwrap();
        let meta = parse_market(&between).unwrap();
        assert_eq!((meta.strike_type.as_deref(), meta.floor_strike.unwrap().to_string(), meta.cap_strike.unwrap().to_string()), (Some("between"), "82900".into(), "82999.99".into()));
        let tail: serde_json::Value = serde_json::from_str(r#"{"ticker":"KXSOLE-26OCT1016-T72.75","open_time":"2026-10-10T19:00:00Z","close_time":"2026-10-10T20:00:00Z",
            "strike_type":"less","floor_strike":null,"cap_strike":72.75,"custom_strike":null}"#).unwrap();
        let meta = parse_market(&tail).unwrap();
        assert_eq!((meta.strike_type.as_deref(), meta.floor_strike, meta.cap_strike.unwrap().to_string()), (Some("less"), None, "72.75".into()));
    }

    #[test]
    fn join_url_never_doubles_or_drops_the_api_prefix() {
        let path = "/trade-api/v2/portfolio/balance";
        let expected = "https://external-api.kalshi.com/trade-api/v2/portfolio/balance";
        assert_eq!(join_url("https://external-api.kalshi.com/trade-api/v2", path), expected);
        assert_eq!(join_url("https://external-api.kalshi.com/trade-api/v2/", path), expected);
        assert_eq!(join_url("https://external-api.kalshi.com", path), expected);
    }
}
