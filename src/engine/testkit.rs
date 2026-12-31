//! A whole engine for tests: no sockets, no exchange. Inputs are handed to it at chosen
//! times; the orders it would send land in a channel the test reads; its journal notes
//! are kept in memory. The journal replay builds on the same pieces.

use std::{
    collections::BTreeMap,
    path::PathBuf,
    str::FromStr,
    sync::{Arc, Mutex},
    time::Instant,
};

use rust_decimal::Decimal;
use serde_json::Value;
use tokio::sync::{mpsc, watch};

use super::{
    books::BookRead,
    boxes::Boxes,
    mode_l::ModeL,
    pickup::Pickup,
    scan::Scan,
    trading::{Controls, OptionControls, Trading},
    Engine, EngineView, Input,
};
use crate::config::{BoxConfig, ModeLConfig, PickupConfig, ScanConfig};
use crate::exec::{ExecCmd, ExecResult, Portfolio};
use crate::journal::{Captured, Journal};
use crate::log::Log;
use crate::market::identity::{MarketMeta, SeriesMeta};
use crate::market::index::IndexPrint;
use crate::market::spot::SpotTick;
use crate::venue::orders::{CreateOrder, VenueFill};
use crate::venue::rest::{Balance, Reply};
use crate::venue::ws::{Desired, WsData};

pub fn usd(text: &str) -> Decimal {
    Decimal::from_str(text).expect("decimal")
}

/// The window OFF, Mode L on, nothing funded: every decision is a shadow decision.
pub fn controls() -> Controls {
    Controls {
        kill: false,
        funds: usd("20"),
        on: false,
        mode_l: true,
        boxes: false,
        disabled_series: Vec::new(),
        loss_stop: None,
        pickup: OptionControls::default(),
        scan: OptionControls::default(),
    }
}

/// ALLOCATED was typed at this moment in the rig's options (2026-10-11 12:00 UTC).
pub const FUNDED_AT: i64 = 1_791_720_000_000;

/// An option switched on with its three dollar numbers set.
pub fn funded(allocated: &str, per_order: &str, loss_stop: &str) -> OptionControls {
    OptionControls { enabled: true, disabled: Vec::new(), allocated: usd(allocated), per_order: usd(per_order), loss_stop: usd(loss_stop), since_ms: FUNDED_AT }
}

/// Mode L as the tests use it: lock bar 0.985, buffer $0.005, one
/// market per quarter-hour, one entry per market.
pub fn installed_mode_l() -> ModeLConfig {
    ModeLConfig { concurrent_markets: 1, repeats_per_market: 1, min_lock: 0.985, buffer: Decimal::new(5, 3), ..ModeLConfig::default() }
}

pub struct Rig {
    pub engine: Engine,
    pub exec: mpsc::Receiver<ExecCmd>,
    pub notes: Captured,
    /// Held so the engine's sends have somewhere to go.
    _feeds: (watch::Receiver<Desired>, mpsc::Receiver<String>),
    scratch: PathBuf,
}

impl Drop for Rig {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.scratch);
    }
}

impl Rig {
    pub fn new(series: &[&str], controls: Controls, start_ms: i64) -> Self {
        Self::with(series, controls, start_ms, installed_mode_l(), PickupConfig::default(), ScanConfig::default())
    }

    pub fn with(series: &[&str], controls: Controls, start_ms: i64, mode_l: ModeLConfig, pickup: PickupConfig, scan: ScanConfig) -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let scratch = std::env::temp_dir().join(format!("kh-rig-{}-{}", std::process::id(), NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)));
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        // The balance step ($0.0001): sizing
        // depends on it (an unproven step adds a cent of margin per 0.01 contract).
        std::fs::write(scratch.join("account.json"), "{\"balance_step\": \"0.0001\", \"proven_by\": \"test rig\"}\n").expect("account file");
        let series: Vec<String> = series.iter().map(|series| (*series).to_owned()).collect();
        let (desired_tx, desired) = watch::channel(Desired::default());
        let (settle_tx, settle) = mpsc::channel(1024);
        let (exec_tx, exec) = mpsc::channel(4096);
        let (journal, notes) = Journal::capture();
        let log = Log::default();
        let trading = Trading::new(exec_tx, controls, 100, start_ms, scratch.clone(), log.clone());
        let engine = Engine::new(
            &series,
            (desired_tx, settle_tx),
            Arc::new(Mutex::new(EngineView::default())),
            log,
            journal,
            trading,
            ModeL::new(mode_l, &scratch, start_ms),
            Boxes::new(BoxConfig::default()),
            (Pickup::new(pickup, &scratch, start_ms), Scan::new(scan)),
        );
        Self { engine, exec, notes, _feeds: (desired, settle), scratch }
    }

    pub fn ws(&mut self, data: WsData, at: i64) {
        self.engine.handle_at(Input::Ws { data, recv: Instant::now(), recv_ms: at }, at);
    }

    pub fn clock(&mut self, at: i64) {
        self.engine.on_clock(at);
    }

    /// Discovery lists `metas` for `series`.
    pub fn markets(&mut self, series: &str, metas: Vec<MarketMeta>, at: i64) {
        self.engine.handle_at(Input::Markets { series: series.to_owned(), result: Ok(metas) }, at);
    }

    /// One CF print a second for `index_id` over [from_ms, to_ms], each handed over 90 ms
    /// after its source time.
    pub fn prints(&mut self, index_id: &str, from_ms: i64, to_ms: i64, value: impl Fn(i64) -> Decimal) {
        let mut at = from_ms;
        while at <= to_ms {
            let print = IndexPrint { index_id: index_id.to_owned(), source_ms: at, value: value(at), relay_ms: None, quarter: None };
            self.ws(WsData::Index(print), at + 90);
            at += 1_000;
        }
    }

    pub fn snapshot(&mut self, ticker: &str, yes: &[(i64, i64)], no: &[(i64, i64)], at: i64) {
        self.ws(WsData::BookSnapshot { ticker: ticker.to_owned(), yes: yes.to_vec(), no: no.to_vec(), source_ms: Some(at) }, at);
    }

    pub fn delta(&mut self, ticker: &str, yes_side: bool, price: i64, delta: i64, at: i64) {
        self.ws(WsData::BookDelta { ticker: ticker.to_owned(), yes_side, price, delta, source_ms: Some(at) }, at);
    }

    /// The startup reconcile and an armed order group: orders can be placed from here.
    /// `cash` is the crypto shard's (and the account's) balance.
    pub fn open_for_orders(&mut self, cash: &str, at: i64) {
        self.balance(cash, Some("startup"), at);
        self.exec_result(ExecResult::Group { what: "create", reply: Reply::Ok("{\"order_group_id\":\"group-1\"}".into()) }, at);
    }

    /// Kalshi's balance as requested at `at` (the startup reconcile when `reason` says so,
    /// else a refresh): nothing resting, no positions listed.
    pub fn balance(&mut self, cash: &str, reason: Option<&str>, at: i64) {
        let balance = Balance { balance: usd(cash), portfolio_value: None, updated_ts: None, shards: BTreeMap::from([(2, usd(cash))]) };
        let portfolio = Portfolio {
            balance,
            balance_requested_ms: at,
            positions_requested_ms: at,
            resting: Vec::new(),
            positions: Vec::new(),
            settlements: Vec::new(),
            fills: Vec::new(),
            cash_moves: Vec::new(),
            cash_moves_error: None,
        };
        self.exec_result(ExecResult::Portfolio { reason: reason.map(str::to_owned), snapshot: Ok(portfolio) }, at);
    }

    /// Discovery lists an hourly series' markets closing at `close_ms`.
    pub fn hourly(&mut self, series: &str, close_ms: i64, metas: Vec<MarketMeta>, at: i64) {
        self.engine.handle_at(Input::Ladders { series: series.to_owned(), close_ms, result: Ok(metas) }, at);
    }

    /// Discovery read a series record with the plain taker fee.
    pub fn fee_record(&mut self, series: &str, at: i64) {
        let meta = SeriesMeta { ticker: series.to_owned(), frequency: "hourly".into(), fee_type: "quadratic".into(), fee_multiplier: Decimal::ONE, exchange_index: Some(2) };
        self.engine.handle_at(Input::Series { ticker: series.to_owned(), result: Ok(meta) }, at);
    }

    /// A Coinbase tick.
    pub fn spot(&mut self, product: &str, price: f64, at: i64) {
        let tick = SpotTick { product: product.to_owned(), price, bid: None, ask: None, source_ms: Some(at) };
        self.engine.handle_at(Input::Spot { tick, recv: Instant::now(), recv_ms: at }, at);
    }

    /// Kalshi's records for the books, read at `at` (nothing traded unless given).
    pub fn book_read(&mut self, read: BookRead, at: i64) {
        self.exec_result(ExecResult::DayPnl(at - at.rem_euclid(86_400_000), Ok(read)), at);
    }

    pub fn exec_result(&mut self, result: ExecResult, at: i64) {
        self.engine.handle_at(Input::Exec(result), at);
    }

    /// Every command the engine has handed the exec task since the last call.
    pub fn commands(&mut self) -> Vec<ExecCmd> {
        std::iter::from_fn(|| self.exec.try_recv().ok()).collect()
    }

    /// The create orders sent since the last call.
    pub fn sent(&mut self) -> Vec<CreateOrder> {
        let mut orders = Vec::new();
        while let Ok(command) = self.exec.try_recv() {
            if let ExecCmd::Create(order) = command {
                orders.push(order);
            }
        }
        orders
    }

    /// Kalshi answers an IOC: `filled` of it matched (centi-contracts), the rest canceled.
    pub fn answer_ioc(&mut self, order: &CreateOrder, filled: i64, at: i64) {
        let body = serde_json::json!({"order": {"order_id": format!("o-{}", order.client_order_id), "fill_count": format!("{:.2}", filled as f64 / 100.0), "remaining_count": "0.00"}});
        self.exec_result(ExecResult::Created { client_id: order.client_order_id.clone(), reply: Reply::Ok(body.to_string()) }, at);
    }

    /// The websocket's fill frame for an answered IOC, filled at `yes_price`.
    pub fn fill(&mut self, order: &CreateOrder, filled: i64, yes_price: i64, fee: &str, at: i64) {
        let fill = VenueFill {
            trade_id: format!("t-{}-{at}", order.client_order_id),
            order_id: format!("o-{}", order.client_order_id),
            client_order_id: Some(order.client_order_id.clone()),
            ticker: order.ticker.clone(),
            outcome_yes: order.book_side == "bid",
            count: filled,
            yes_price,
            is_taker: true,
            fee_cost: usd(fee),
            ts_ms: at,
            post_position: None,
        };
        self.ws(WsData::Fill(fill), at);
    }

    /// The notes of `kind` written since the last call for that kind (others are kept).
    pub fn notes(&mut self, kind: &str) -> Vec<Value> {
        let mut notes = self.notes.lock().expect("notes");
        let (mine, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut *notes).into_iter().partition(|(note, _)| *note == kind);
        *notes = rest;
        mine.into_iter().map(|(_, body)| body).collect()
    }
}
