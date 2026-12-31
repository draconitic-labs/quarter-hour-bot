//! Runtime state and operator commands.
//! No HTTP call ever runs while the state lock is held.

use std::{io::ErrorKind, path::PathBuf, str::FromStr, sync::Arc, time::Duration};

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot, Mutex};

use crate::config::Config;
use crate::engine::{
    boxes::{BoxRow, BoxTradeRow},
    mode_l::{DecisionRow, GateRow, LockRow},
    pickup::{PickDecisionRow, PickRow},
    scan::ScanRow,
    trading::{Controls, FillRow, ManualOrder, OptionControls, OrderRow, PositionRow, TradeInput},
    EngineView, Input, MarketRow, SettleRow, SourceRow,
};
use crate::log::{Event, Log};
use crate::units::{now_ms, usd, utc};
use crate::venue::{
    auth::Signer,
    rest::{Balance, CallInfo, Rest},
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Off,
    On,
}

pub struct App {
    config: Config,
    rest: Rest,
    state: Mutex<State>,
    log: Log,
    engine_view: Arc<std::sync::Mutex<EngineView>>,
    engine: mpsc::Sender<Input>,
}

struct State {
    mode: Mode,
    kill: bool,
    funds: Decimal,
    mode_l: bool,
    boxes: bool,
    disabled_series: Vec<String>,
    loss_stop: Option<Decimal>,
    pickup: OptionControls,
    scan: OptionControls,
    credentials: String,
    balance: Option<Balance>,
    balance_read_at_ms: Option<i64>,
    balance_error: Option<String>,
    last_call: Option<(CallInfo, i64)>,
    started_at_ms: i64,
    log: Log,
}

/// Everything the window shows. Each field name equals the `data-bind` name in
/// `ui/web/index.html`; `None` renders as "—" (never a placeholder number).
#[derive(Default, Serialize)]
pub struct Snapshot {
    pub mode: String,
    pub kill: bool,
    pub kill_state: String,
    pub kill_file: String,
    pub readiness: String,
    pub credentials: String,
    pub credentials_short: String,
    pub environment: String,
    pub venue_last: String,
    pub balance: Option<String>,
    pub portfolio_value: Option<String>,
    pub balance_age: Option<String>,
    pub balance_venue_updated: Option<String>,
    pub balance_error: Option<String>,
    pub balance_poll: String,
    pub funds: String,
    pub next_order: Option<String>,
    pub rest_base_url: String,
    pub engine: String,
    pub uptime: String,
    pub event_count: String,
    pub events: Vec<Event>,
    pub exchange: String,
    pub exchange_paused: bool,
    pub ws_state: String,
    pub engine_lag: String,
    pub settle_start_inclusive: String,
    pub settle_end_inclusive: String,
    pub settle_decided: String,
    pub markets: Vec<MarketRow>,
    pub sources: Vec<SourceRow>,
    pub settlements: Vec<SettleRow>,
    pub orders: Vec<OrderRow>,
    pub fills: Vec<FillRow>,
    pub positions: Vec<PositionRow>,
    pub ledger_cash: String,
    pub venue_balance: String,
    pub reconciliation: String,
    pub reconciliation_ok: bool,
    pub balance_step: String,
    pub fuse: String,
    pub reconcile_note: String,
    pub live_tickers: Vec<String>,
    pub crypto_shard_balance: String,
    pub other_shards_balance: String,
    pub mode_l_enabled: bool,
    pub mode_l_state: String,
    pub series_toggles: Vec<SeriesToggle>,
    pub loss_stop: String,
    pub locks: Vec<LockRow>,
    pub decisions: Vec<DecisionRow>,
    pub gates: Vec<GateRow>,
    pub buffers: Vec<GateRow>,
    pub mode_l_live: String,
    pub mode_l_shadow: String,
    pub mode_l_day: String,
    pub mode_l_settings: String,
    pub box_enabled: bool,
    pub box_state: String,
    pub box_rows: Vec<BoxRow>,
    pub box_trades: Vec<BoxTradeRow>,
    pub box_summary: String,
    pub box_settings: String,
    pub pickup_enabled: bool,
    pub pickup_state: String,
    pub pickup_toggles: Vec<SeriesToggle>,
    pub pickup_allocated: String,
    pub pickup_per_order: String,
    pub pickup_loss_stop: String,
    pub pickup_day: String,
    pub pickup_settings: String,
    pub pickup_rows: Vec<PickRow>,
    pub pickup_decisions: Vec<PickDecisionRow>,
    pub pickup_live: String,
    pub pickup_shadow: String,
    pub scan_enabled: bool,
    pub scan_state: String,
    pub scan_toggles: Vec<SeriesToggle>,
    pub scan_allocated: String,
    pub scan_per_event: String,
    pub scan_loss_stop: String,
    pub scan_day: String,
    pub scan_settings: String,
    pub scan_rows: Vec<ScanRow>,
    pub scan_trades: Vec<BoxTradeRow>,
    pub scan_summary: String,
}

#[derive(Serialize, Deserialize)]
struct OperatorFile {
    funds: String,
    #[serde(default = "yes")]
    mode_l: bool,
    /// Off until switched on in the window (a new mode never arms itself).
    #[serde(default)]
    boxes: bool,
    #[serde(default)]
    disabled_series: Vec<String>,
    #[serde(default)]
    loss_stop: Option<String>,
    /// PICKUP and SCAN: off and $0 until the operator sets them in the window.
    #[serde(default)]
    pickup: OptionFile,
    #[serde(default)]
    scan: OptionFile,
}

fn yes() -> bool {
    true
}

/// One option's saved settings (dollar amounts as text, like `funds`).
#[derive(Serialize, Deserialize, Default)]
struct OptionFile {
    #[serde(default)]
    enabled: bool,
    #[serde(default)]
    disabled: Vec<String>,
    #[serde(default)]
    allocated: String,
    #[serde(default)]
    per_order: String,
    #[serde(default)]
    loss_stop: String,
    #[serde(default)]
    since_ms: i64,
}

impl OptionFile {
    fn controls(&self) -> OptionControls {
        let dollars = |text: &str| Decimal::from_str(text).ok().filter(|value| *value > Decimal::ZERO).unwrap_or_default();
        OptionControls {
            enabled: self.enabled,
            disabled: self.disabled.clone(),
            allocated: dollars(&self.allocated),
            per_order: dollars(&self.per_order),
            loss_stop: dollars(&self.loss_stop),
            since_ms: self.since_ms,
        }
    }

    fn of(controls: &OptionControls) -> Self {
        Self {
            enabled: controls.enabled,
            disabled: controls.disabled.clone(),
            allocated: controls.allocated.to_string(),
            per_order: controls.per_order.to_string(),
            loss_stop: controls.loss_stop.to_string(),
            since_ms: controls.since_ms,
        }
    }
}

/// Which option a control addresses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OptionName {
    Pickup,
    Scan,
}

impl OptionName {
    fn label(self) -> &'static str {
        match self {
            OptionName::Pickup => "PICKUP",
            OptionName::Scan => "SCAN",
        }
    }
}

/// One per-series switch on the TRADE tab.
#[derive(Clone, Serialize, Default)]
pub struct SeriesToggle {
    pub series: String,
    pub label: String,
    pub enabled: bool,
}

impl App {
    pub fn new(
        config: Config,
        log: Log,
        engine_view: Arc<std::sync::Mutex<EngineView>>,
        engine: mpsc::Sender<Input>,
    ) -> anyhow::Result<Arc<Self>> {
        let saved = load_operator(&config);
        let funds = saved.as_ref().and_then(|file| Decimal::from_str(&file.funds).ok()).filter(|value| *value > Decimal::ZERO).unwrap_or(config.default_funds);
        let kill = config.kill_file.exists();
        let mut state = State {
            mode: Mode::Off,
            kill,
            funds,
            mode_l: saved.as_ref().is_none_or(|file| file.mode_l),
            boxes: saved.as_ref().is_some_and(|file| file.boxes),
            disabled_series: saved.as_ref().map(|file| file.disabled_series.clone()).unwrap_or_default(),
            loss_stop: saved.as_ref().and_then(|file| file.loss_stop.as_deref().and_then(|text| Decimal::from_str(text).ok())),
            pickup: saved.as_ref().map(|file| file.pickup.controls()).unwrap_or_default(),
            scan: saved.as_ref().map(|file| file.scan.controls()).unwrap_or_default(),
            credentials: "NOT CHECKED YET".into(),
            balance: None,
            balance_read_at_ms: None,
            balance_error: None,
            last_call: None,
            started_at_ms: now_ms(),
            log: log.clone(),
        };
        state.push("Started OFF.".into());
        if kill {
            state.push(format!("KILL file present at start: {}", config.kill_file.display()));
        }
        Ok(Arc::new(Self { rest: Rest::new(&config.rest_base_url)?, config, state: Mutex::new(state), log, engine_view, engine }))
    }

    /// The controls the engine gates orders on (sent at start and after every change).
    pub async fn controls(&self) -> Controls {
        let state = self.state.lock().await;
        Controls {
            kill: state.kill,
            funds: state.funds,
            on: state.mode == Mode::On,
            mode_l: state.mode_l,
            boxes: state.boxes,
            disabled_series: state.disabled_series.clone(),
            loss_stop: state.loss_stop,
            pickup: state.pickup.clone(),
            scan: state.scan.clone(),
        }
    }

    /// The engine trips this when Mode L's daily loss stop is reached: SAFE STOP.
    pub fn watch_loss_stop(self: &Arc<Self>, tripped: Arc<std::sync::atomic::AtomicBool>) {
        let app = self.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_millis(250));
            loop {
                tick.tick().await;
                if tripped.swap(false, std::sync::atomic::Ordering::Relaxed) {
                    {
                        let mut state = app.state.lock().await;
                        state.mode = Mode::Off;
                        state.push("Daily loss stop reached — SAFE STOP: mode OFF, resting bot orders canceled, positions held.".into());
                    }
                    app.sync().await;
                    app.tell(TradeInput::Stop { kill: false }).await;
                }
            }
        });
    }

    fn save_operator(&self, state: &State) -> Result<(), String> {
        save_operator(
            &self.config,
            &OperatorFile {
                funds: state.funds.to_string(),
                mode_l: state.mode_l,
                boxes: state.boxes,
                disabled_series: state.disabled_series.clone(),
                loss_stop: state.loss_stop.map(|stop| stop.to_string()),
                pickup: OptionFile::of(&state.pickup),
                scan: OptionFile::of(&state.scan),
            },
        )
    }

    /// An option's master switch.
    pub async fn set_option_switch(&self, name: OptionName, enabled: bool) -> Result<String, String> {
        {
            let mut state = self.state.lock().await;
            state.option(name).enabled = enabled;
            self.save_operator(&state)?;
            let funded = state.option(name).funded();
            state.push(format!(
                "{} switched {}{}.",
                name.label(),
                if enabled { "on" } else { "off (shadow only)" },
                if enabled && !funded { " — it stays shadow until ALLOCATED, its per-order number and its LOSS STOP are all above $0" } else { "" }
            ));
        }
        self.sync().await;
        Ok("saved".into())
    }

    /// One market's switch for an option (`series` is the 15-minute series; for SCAN it
    /// stands for that coin).
    pub async fn set_option_market(&self, name: OptionName, series: String, enabled: bool) -> Result<String, String> {
        if !self.config.series.contains(&series) {
            return Err(format!("unknown series {series}"));
        }
        {
            let mut state = self.state.lock().await;
            let option = state.option(name);
            option.disabled.retain(|off| off != &series);
            if !enabled {
                option.disabled.push(series.clone());
            }
            self.save_operator(&state)?;
            state.push(format!("{}: {series} {}.", name.label(), if enabled { "enabled" } else { "disabled (shadow only)" }));
        }
        self.sync().await;
        Ok("saved".into())
    }

    /// One of an option's three dollar numbers: `allocated`, `per_order` or `loss_stop`.
    /// Blank or 0 means $0, which keeps the option from sending orders.
    pub async fn set_option_money(&self, name: OptionName, field: &str, text: &str) -> Result<String, String> {
        let value = match text.trim() {
            "" => Decimal::ZERO,
            text => Decimal::from_str(text)
                .ok()
                .filter(|value| *value >= Decimal::ZERO)
                .ok_or("Enter a dollar amount of 0 or more.")?
                .round_dp(2),
        };
        {
            let mut state = self.state.lock().await;
            let option = state.option(name);
            let what = match (field, name) {
                ("allocated", _) => {
                    // The option's loss count starts again from this moment: when the
                    // number changes, and when the same number is entered again over a
                    // count that never started (written into the file by hand) or that
                    // is too old to be read back.
                    let stale = option.since_ms == 0 || now_ms() - option.since_ms > crate::engine::books::LOSS_COUNT_MAX_MS;
                    if option.allocated != value || (value > Decimal::ZERO && stale) {
                        option.since_ms = now_ms();
                    }
                    option.allocated = value;
                    "ALLOCATED"
                }
                ("per_order", OptionName::Pickup) => {
                    option.per_order = value;
                    "PER ORDER"
                }
                ("per_order", OptionName::Scan) => {
                    option.per_order = value;
                    "PER EVENT"
                }
                ("loss_stop", _) => {
                    option.loss_stop = value;
                    "LOSS STOP"
                }
                _ => return Err(format!("unknown field {field}")),
            };
            self.save_operator(&state)?;
            state.push(format!("{} {what} set to {}.", name.label(), usd(value)));
        }
        self.sync().await;
        Ok("saved".into())
    }

    pub async fn set_mode_l(&self, enabled: bool) -> Result<String, String> {
        {
            let mut state = self.state.lock().await;
            state.mode_l = enabled;
            self.save_operator(&state)?;
            state.push(format!("Mode L switched {}.", if enabled { "on" } else { "off (shadow only)" }));
        }
        self.sync().await;
        Ok("saved".into())
    }

    pub async fn set_boxes(&self, enabled: bool) -> Result<String, String> {
        {
            let mut state = self.state.lock().await;
            state.boxes = enabled;
            self.save_operator(&state)?;
            state.push(format!("Box switched {}.", if enabled { "on" } else { "off (shadow only)" }));
        }
        self.sync().await;
        Ok("saved".into())
    }

    pub async fn set_series(&self, series: String, enabled: bool) -> Result<String, String> {
        if !self.config.series.contains(&series) {
            return Err(format!("unknown series {series}"));
        }
        {
            let mut state = self.state.lock().await;
            state.disabled_series.retain(|off| off != &series);
            if !enabled {
                state.disabled_series.push(series.clone());
            }
            self.save_operator(&state)?;
            state.push(format!("{series} {} for trading.", if enabled { "enabled" } else { "disabled (shadow only)" }));
        }
        self.sync().await;
        Ok("saved".into())
    }

    pub async fn set_loss_stop(&self, text: &str) -> Result<String, String> {
        let stop = match text.trim() {
            "" => None,
            text => Some(
                Decimal::from_str(text)
                    .ok()
                    .filter(|value| *value > Decimal::ZERO)
                    .ok_or("Loss stop must be a positive dollar amount, or blank for off.")?
                    .round_dp(2),
            ),
        };
        {
            let mut state = self.state.lock().await;
            state.loss_stop = stop;
            self.save_operator(&state)?;
            state.push(match stop {
                Some(stop) => format!("Daily loss stop set to {} (Mode L stops and SAFE STOP runs when today's realized loss reaches it).", usd(stop)),
                None => "Daily loss stop off.".into(),
            });
        }
        self.sync().await;
        Ok("saved".into())
    }

    /// Sends a command to the engine, waiting for queue space: KILL, SAFE STOP and
    /// control changes are never dropped.
    async fn tell(&self, input: TradeInput) {
        if self.engine.send(Input::Trade(input)).await.is_err() {
            self.log.push("Engine stopped — command not delivered.");
        }
    }

    async fn sync(&self) {
        let controls = self.controls().await;
        self.tell(TradeInput::Controls(controls)).await;
    }

    async fn ask(&self, make: impl FnOnce(oneshot::Sender<Result<String, String>>) -> TradeInput) -> Result<String, String> {
        let (reply, answer) = oneshot::channel();
        self.engine.send(Input::Trade(make(reply))).await.map_err(|_| "engine stopped".to_owned())?;
        answer.await.map_err(|_| "engine dropped the command".to_owned())?
    }

    pub async fn manual_order(&self, order: ManualOrder, preview: bool) -> Result<String, String> {
        self.ask(|reply| TradeInput::Manual { order, preview, reply }).await
    }

    pub async fn cancel_order(&self, client_id: String) -> Result<String, String> {
        self.ask(|reply| TradeInput::Cancel { client_id, reply }).await
    }

    pub async fn amend_order(&self, client_id: String, price: String) -> Result<String, String> {
        self.ask(|reply| TradeInput::Amend { client_id, price, reply }).await
    }

    pub async fn transfer(&self, amount: String) -> Result<String, String> {
        self.ask(|reply| TradeInput::Transfer { amount, reply }).await
    }

    pub async fn reset_fuse(&self) -> Result<String, String> {
        self.ask(|reply| TradeInput::ResetFuse { reply }).await
    }

    /// Background work: balance poller and KILL-file watcher.
    pub fn spawn_background(self: &Arc<Self>) {
        let app = self.clone();
        tokio::spawn(async move {
            loop {
                app.poll_balance().await;
                tokio::time::sleep(Duration::from_secs(app.config.balance_poll_seconds)).await;
            }
        });
        let app = self.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_millis(250));
            loop {
                tick.tick().await;
                let present = app.config.kill_file.exists();
                let changed = {
                    let mut state = app.state.lock().await;
                    let changed = present != state.kill;
                    if changed {
                        state.kill = present;
                        if present {
                            state.mode = Mode::Off;
                            state.push(format!("KILL file appeared — all orders blocked, mode OFF ({}).", app.config.kill_file.display()));
                        } else {
                            state.push("KILL file removed — KILL cleared.".into());
                        }
                    }
                    changed
                };
                if changed {
                    app.sync().await;
                    app.tell(if present { TradeInput::Stop { kill: true } } else { TradeInput::KillCleared }).await;
                }
            }
        });
    }

    async fn poll_balance(&self) {
        let signer = match Signer::load(&self.config.key_id_path, &self.config.private_key_path) {
            Ok(signer) => signer,
            Err(error) => {
                let mut state = self.state.lock().await;
                state.credentials = format!("MISSING — {error}");
                state.balance_error = Some(error);
                return;
            }
        };
        let requested_ms = now_ms();
        let (info, result) = self.rest.balance(&signer).await;
        if let Ok(balance) = &result {
            self.tell(TradeInput::Balance(balance.clone(), requested_ms)).await;
        }
        let mut state = self.state.lock().await;
        state.record(info, result);
    }

    pub async fn turn_on(&self) -> Result<String, String> {
        {
            let state = self.state.lock().await;
            if state.kill {
                return Err("KILL is active. Clear KILL before turning ON.".into());
            }
            if state.mode == Mode::On {
                return Ok("Already ON.".into());
            }
        }
        let signer = match Signer::load(&self.config.key_id_path, &self.config.private_key_path) {
            Ok(signer) => signer,
            Err(error) => {
                let mut state = self.state.lock().await;
                state.credentials = format!("MISSING — {error}");
                let message = format!("ON refused — {error}");
                state.push(message.clone());
                return Err(message);
            }
        };
        let requested_ms = now_ms();
        let (info, result) = self.rest.balance(&signer).await;
        if let Ok(balance) = &result {
            self.tell(TradeInput::Balance(balance.clone(), requested_ms)).await;
        }
        let mut state = self.state.lock().await;
        let accepted = result.is_ok();
        let reason = result.as_ref().err().cloned();
        state.record(info, result);
        if !accepted {
            let message = format!("ON refused — Kalshi rejected the credentials ({})", reason.unwrap_or_default());
            state.push(message.clone());
            return Err(message);
        }
        if state.kill {
            return Err("KILL became active while checking credentials. Staying OFF.".into());
        }
        state.mode = Mode::On;
        let mode_l = if state.mode_l { "live" } else { "switched off" };
        state.push(format!("ON — Kalshi accepted the credentials. Mode L is {mode_l}."));
        drop(state);
        self.sync().await;
        self.tell(TradeInput::Reconcile("ON".into())).await;
        Ok("ON".into())
    }

    pub async fn turn_off(&self) {
        {
            let mut state = self.state.lock().await;
            if state.mode == Mode::On {
                state.mode = Mode::Off;
                state.push("OFF.".into());
            }
        }
        self.sync().await;
    }

    pub async fn safe_stop(&self) {
        {
            let mut state = self.state.lock().await;
            state.mode = Mode::Off;
            state.push("SAFE STOP — mode OFF, resting bot orders being canceled; positions are held.".into());
        }
        self.sync().await;
        self.tell(TradeInput::Stop { kill: false }).await;
    }

    pub async fn kill(&self) -> Result<(), String> {
        let path = &self.config.kill_file;
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir).map_err(|error| format!("cannot create {}: {error}", dir.display()))?;
        }
        std::fs::write(path, format!("KILL set from the Harvest window at unix_ms {}\n", now_ms()))
            .map_err(|error| format!("cannot write KILL file {}: {error}", path.display()))?;
        {
            let mut state = self.state.lock().await;
            state.kill = true;
            state.mode = Mode::Off;
            state.push(format!("KILL pressed — file written, all orders blocked, mode OFF ({}).", path.display()));
        }
        self.sync().await;
        self.tell(TradeInput::Stop { kill: true }).await;
        Ok(())
    }

    pub async fn clear_kill(&self) -> Result<(), String> {
        let path = &self.config.kill_file;
        match std::fs::remove_file(path) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(format!("cannot remove KILL file {}: {error}", path.display())),
        }
        let was_killed = {
            let mut state = self.state.lock().await;
            let was_killed = state.kill;
            if was_killed {
                state.kill = false;
                state.push("KILL cleared from the window. Mode stays OFF until you press ON.".into());
            }
            was_killed
        };
        self.sync().await;
        if was_killed {
            self.tell(TradeInput::KillCleared).await;
        }
        Ok(())
    }

    pub async fn set_funds(&self, text: &str) -> Result<(), String> {
        let funds = Decimal::from_str(text.trim())
            .ok()
            .filter(|value| *value > Decimal::ZERO)
            .ok_or_else(|| "FUNDS must be a positive dollar amount".to_owned())?
            .round_dp(2);
        if funds <= Decimal::ZERO {
            return Err("FUNDS must be at least $0.01".into());
        }
        {
            let mut state = self.state.lock().await;
            state.funds = funds;
            self.save_operator(&state)?;
            state.push(format!("FUNDS set to {} per order (max fee-inclusive debit).", usd(funds)));
        }
        self.sync().await;
        Ok(())
    }

    pub async fn snapshot(&self) -> Snapshot {
        let engine = self.engine_view.lock().map(|view| view.clone()).unwrap_or_default();
        let toggles_from = engine.markets.clone();
        let events = self.log.events();
        let state = self.state.lock().await;
        let now = now_ms();
        // An option's chip: LIVE only when ON, switched on and its money set.
        let option_state = |option: &OptionControls| match (state.kill, state.mode == Mode::On, option.enabled, option.funded()) {
            (true, ..) => "KILL".to_owned(),
            (_, true, true, true) => "LIVE".to_owned(),
            (_, _, true, false) if option.unfunded_text() == "its money is $0" => "SHADOW ($0 set)".to_owned(),
            (_, _, true, false) => "SHADOW (press Enter on ALLOCATED)".to_owned(),
            (_, false, true, true) => "SHADOW (OFF)".to_owned(),
            (_, _, false, _) => "SHADOW (switched off)".to_owned(),
        };
        let listed: Vec<(String, String)> = toggles_from
            .iter()
            .filter(|row| row.state != "NO MARKETS LISTED")
            .filter_map(|row| Some((self.config.series.iter().find(|series| series.trim_start_matches("KX").trim_end_matches("15M") == row.series)?.clone(), row.series.clone())))
            .collect();
        let option_toggles = |option: &OptionControls, scan: bool| -> Vec<SeriesToggle> {
            listed
                .iter()
                // SCAN: only coins with an hourly ladder or range ladder.
                .filter(|(series, _)| !scan || self.config.scan.scans(series))
                .map(|(series, label)| SeriesToggle { series: series.clone(), label: label.clone(), enabled: !option.disabled.contains(series) })
                .collect()
        };
        let readiness = if state.kill {
            "KILL is active: every order is blocked. Remove the KILL file or press CLEAR KILL.".to_owned()
        } else if state.mode == Mode::On {
            if state.mode_l { "ON: live — Mode L trades locked markets in each final two minutes.".to_owned() } else { "ON, but Mode L is switched off: only manual orders trade.".to_owned() }
        } else if state.credentials == "ACCEPTED" {
            "OFF: Kalshi accepts the credentials. Press ON to go live.".to_owned()
        } else {
            format!("OFF: credentials {}", state.credentials)
        };
        Snapshot {
            mode: match state.mode {
                Mode::Off => "OFF".into(),
                Mode::On => "ON".into(),
            },
            kill: state.kill,
            kill_state: if state.kill { "KILL ACTIVE".into() } else { "CLEAR".into() },
            kill_file: self.config.kill_file.display().to_string(),
            readiness,
            credentials: state.credentials.clone(),
            credentials_short: state.credentials.split(" —").next().unwrap_or_default().to_owned(),
            environment: if self.config.rest_base_url.contains("external-api.kalshi.com")
                || self.config.rest_base_url.contains("api.elections.kalshi.com")
            {
                "PRODUCTION".into()
            } else if self.config.rest_base_url.contains("demo") {
                "DEMO".into()
            } else {
                "OTHER".into()
            },
            venue_last: match &state.last_call {
                Some((call, at)) => format!(
                    "{} · {} ms · {} s ago",
                    call.status.map_or("NO RESPONSE".to_owned(), |status| format!("HTTP {status}")),
                    call.latency_ms,
                    (now - *at) / 1000
                ),
                None => "NO REQUEST YET".into(),
            },
            balance: state.balance.as_ref().map(|balance| usd(balance.balance)),
            portfolio_value: state.balance.as_ref().and_then(|balance| balance.portfolio_value).map(usd),
            balance_age: state.balance_read_at_ms.map(|at| format!("{} s ago", (now - at) / 1000)),
            balance_venue_updated: state.balance.as_ref().and_then(|balance| balance.updated_ts).map(utc),
            balance_error: state.balance_error.clone(),
            balance_poll: format!("every {} s", self.config.balance_poll_seconds),
            funds: usd(state.funds),
            next_order: Some(engine.trade.last_preview.clone()).filter(|text| !text.is_empty()),
            rest_base_url: self.config.rest_base_url.clone(),
            engine: "RUNNING".into(),
            uptime: format!("{} s", (now - state.started_at_ms) / 1000),
            event_count: format!("{} EVENTS", events.len()),
            events,
            exchange: engine.exchange,
            exchange_paused: engine.exchange_paused,
            ws_state: engine.ws_state,
            engine_lag: engine.engine_lag,
            settle_start_inclusive: engine.settle_start_inclusive,
            settle_end_inclusive: engine.settle_end_inclusive,
            settle_decided: engine.settle_decided,
            markets: engine.markets,
            sources: engine.sources,
            settlements: engine.settlements,
            orders: engine.trade.orders,
            fills: engine.trade.fills,
            positions: engine.trade.positions,
            ledger_cash: engine.trade.ledger_cash,
            venue_balance: engine.trade.venue_balance,
            reconciliation: engine.trade.reconciliation,
            reconciliation_ok: engine.trade.reconciliation_ok,
            balance_step: engine.trade.balance_step,
            fuse: engine.trade.fuse,
            reconcile_note: engine.trade.reconcile_note,
            live_tickers: engine.trade.live_tickers,
            crypto_shard_balance: engine.trade.crypto_shard_balance,
            other_shards_balance: engine.trade.other_shards_balance,
            mode_l_enabled: state.mode_l,
            mode_l_state: match (state.mode == Mode::On, state.mode_l, state.kill) {
                (_, _, true) => "KILL".into(),
                (true, true, false) => "LIVE".into(),
                (false, true, false) => "SHADOW (OFF)".into(),
                (_, false, false) => "SHADOW (Mode L off)".into(),
            },
            series_toggles: toggles_from
                .iter()
                .filter(|row| row.state != "NO MARKETS LISTED")
                .filter_map(|row| {
                    let series = self.config.series.iter().find(|series| series.trim_start_matches("KX").trim_end_matches("15M") == row.series)?;
                    Some(SeriesToggle { series: series.clone(), label: row.series.clone(), enabled: !state.disabled_series.contains(series) })
                })
                .collect(),
            loss_stop: state.loss_stop.map(usd).unwrap_or_else(|| "off".into()),
            locks: engine.mode_l.locks,
            decisions: engine.mode_l.decisions,
            gates: engine.mode_l.gates,
            buffers: engine.mode_l.buffers,
            mode_l_live: engine.mode_l.live_summary,
            mode_l_shadow: engine.mode_l.shadow_summary,
            mode_l_day: engine.mode_l.day,
            mode_l_settings: engine.mode_l.settings,
            box_enabled: state.boxes,
            box_state: match (state.mode == Mode::On, state.boxes, state.kill) {
                (_, _, true) => "KILL".into(),
                (true, true, false) => "LIVE".into(),
                (false, true, false) => "SHADOW (OFF)".into(),
                (_, false, false) => "SHADOW (box off)".into(),
            },
            box_rows: engine.boxes.rows,
            box_trades: engine.boxes.trades,
            box_summary: engine.boxes.summary,
            box_settings: engine.boxes.settings,
            pickup_enabled: state.pickup.enabled,
            pickup_state: option_state(&state.pickup),
            pickup_toggles: option_toggles(&state.pickup, false),
            pickup_allocated: state.pickup.allocated.to_string(),
            pickup_per_order: state.pickup.per_order.to_string(),
            pickup_loss_stop: state.pickup.loss_stop.to_string(),
            pickup_day: engine.pickup.day,
            pickup_settings: engine.pickup.settings,
            pickup_rows: engine.pickup.rows,
            pickup_decisions: engine.pickup.decisions,
            pickup_live: engine.pickup.live_summary,
            pickup_shadow: engine.pickup.shadow_summary,
            scan_enabled: state.scan.enabled,
            scan_state: option_state(&state.scan),
            scan_toggles: option_toggles(&state.scan, true),
            scan_allocated: state.scan.allocated.to_string(),
            scan_per_event: state.scan.per_order.to_string(),
            scan_loss_stop: state.scan.loss_stop.to_string(),
            scan_day: engine.scan.day,
            scan_settings: engine.scan.settings,
            scan_rows: engine.scan.rows,
            scan_trades: engine.scan.trades,
            scan_summary: engine.scan.summary,
        }
    }
}

impl State {
    fn push(&mut self, text: String) {
        self.log.push(text);
    }

    fn option(&mut self, name: OptionName) -> &mut OptionControls {
        match name {
            OptionName::Pickup => &mut self.pickup,
            OptionName::Scan => &mut self.scan,
        }
    }

    fn record(&mut self, info: CallInfo, result: Result<Balance, String>) {
        let status = info.status;
        self.last_call = Some((info, now_ms()));
        match result {
            Ok(balance) => {
                if self.credentials != "ACCEPTED" {
                    self.push(format!("Kalshi accepted the credentials. Balance {}.", usd(balance.balance)));
                }
                self.credentials = "ACCEPTED".into();
                self.balance = Some(balance);
                self.balance_read_at_ms = Some(now_ms());
                self.balance_error = None;
            }
            Err(reason) => {
                let new = match status {
                    Some(401) | Some(403) => format!("REJECTED — {reason}"),
                    _ => format!("UNVERIFIED — {reason}"),
                };
                if self.credentials != new {
                    self.push(format!("Balance read failed: {reason}"));
                }
                self.credentials = new;
                self.balance_error = Some(reason);
            }
        }
    }
}

fn operator_path(config: &Config) -> PathBuf {
    config.data_dir.join("operator.json")
}

fn load_operator(config: &Config) -> Option<OperatorFile> {
    let text = std::fs::read_to_string(operator_path(config)).ok()?;
    serde_json::from_str(&text).ok()
}

fn save_operator(config: &Config, file: &OperatorFile) -> Result<(), String> {
    let path = operator_path(config);
    let tmp = path.with_extension("json.tmp");
    let body = serde_json::to_string_pretty(file).map_err(|error| error.to_string())?;
    std::fs::write(&tmp, body + "\n")
        .and_then(|()| std::fs::rename(&tmp, &path))
        .map_err(|error| format!("cannot save settings to {}: {error}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// P13: every `data-bind` label in the page must be a real snapshot field.
    #[test]
    fn every_label_in_the_page_binds_to_a_snapshot_field() {
        let page = include_str!("ui/web/index.html");
        let fields = serde_json::to_value(Snapshot::default()).unwrap();
        let fields = fields.as_object().unwrap();
        let mut seen = 0;
        for chunk in page.split("data-bind=\"").skip(1) {
            let name = chunk.split('"').next().unwrap();
            assert!(fields.contains_key(name), "label `{name}` has no snapshot field");
            seen += 1;
        }
        assert!(seen > 10, "expected the page to bind its labels");
    }

    /// P13 for tables: every `data-col` cell in a row template is a real row field.
    #[test]
    fn every_table_cell_binds_to_a_row_field() {
        let page = include_str!("ui/web/index.html");
        let templates = [
            ("market-row", serde_json::to_value(MarketRow::default()).unwrap()),
            ("settle-row", serde_json::to_value(SettleRow::default()).unwrap()),
            ("source-row", serde_json::to_value(SourceRow::default()).unwrap()),
            ("order-row", serde_json::to_value(OrderRow::default()).unwrap()),
            ("fill-row", serde_json::to_value(FillRow::default()).unwrap()),
            ("position-row", serde_json::to_value(PositionRow::default()).unwrap()),
            ("lock-row", serde_json::to_value(LockRow::default()).unwrap()),
            ("lock-math-row", serde_json::to_value(LockRow::default()).unwrap()),
            ("decision-row", serde_json::to_value(DecisionRow::default()).unwrap()),
            ("gate-row", serde_json::to_value(GateRow::default()).unwrap()),
            ("buffer-row", serde_json::to_value(GateRow::default()).unwrap()),
            ("box-row", serde_json::to_value(BoxRow::default()).unwrap()),
            ("box-trade-row", serde_json::to_value(BoxTradeRow::default()).unwrap()),
            ("pickup-row", serde_json::to_value(PickRow::default()).unwrap()),
            ("pickup-decision-row", serde_json::to_value(PickDecisionRow::default()).unwrap()),
            ("scan-row", serde_json::to_value(ScanRow::default()).unwrap()),
            ("scan-trade-row", serde_json::to_value(BoxTradeRow::default()).unwrap()),
        ];
        for (id, fields) in templates {
            let start = page.find(&format!("<template id=\"{id}\">")).unwrap_or_else(|| panic!("template {id} missing"));
            let template = &page[start..start + page[start..].find("</template>").unwrap()];
            let mut seen = 0;
            for chunk in template.split("data-col=\"").skip(1) {
                let name = chunk.split('"').next().unwrap();
                assert!(fields.as_object().unwrap().contains_key(name), "{id}: cell `{name}` has no row field");
                seen += 1;
            }
            assert!(seen >= 2, "{id}: expected bound cells");
        }
    }

}
