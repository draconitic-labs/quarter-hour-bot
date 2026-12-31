//! Window + local control server:
//! axum on 127.0.0.1 serving a static page, shown in a wisp window (wisp-webview).

use std::sync::Arc;

use anyhow::Context;
use axum::{
    extract::State,
    http::{header, HeaderMap},
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::{
    app::{App, OptionName},
    config::Config,
    engine::trading::ManualOrder,
};

#[derive(Clone)]
struct Ctx {
    app: Arc<App>,
    token: Arc<str>,
}

pub fn run(config: Config) -> anyhow::Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("tokio runtime")?;
    let log = crate::log::Log::default();
    let view = Arc::new(std::sync::Mutex::new(crate::engine::EngineView::default()));
    let (tx, rx) = tokio::sync::mpsc::channel(65_536);
    let app = App::new(config.clone(), log.clone(), view.clone(), tx.clone())?;
    let (addr, journal) = runtime.block_on(async {
        let controls = app.controls().await;
        let (journal, tripped) = crate::engine::start(&config, log, view, tx, rx, controls)?;
        app.watch_loss_stop(tripped);
        app.spawn_background();
        // SIGTERM / SIGINT (logout, `kill`): write the journal out, then exit.
        let on_signal = journal.clone();
        tokio::spawn(async move {
            use tokio::signal::unix::{signal, SignalKind};
            let (Ok(mut term), Ok(mut int)) = (signal(SignalKind::terminate()), signal(SignalKind::interrupt())) else { return };
            tokio::select! {
                _ = term.recv() => {}
                _ = int.recv() => {}
            }
            on_signal.flush(std::time::Duration::from_secs(2));
            std::process::exit(0);
        });
        anyhow::Ok((serve(app.clone()).await?, journal))
    })?;
    tracing::info!("control page at http://{addr}/");
    open_window(&format!("http://{addr}/"), move || journal.flush(std::time::Duration::from_secs(2)))
}

async fn serve(app: Arc<App>) -> anyhow::Result<std::net::SocketAddr> {
    let ctx = Ctx { app, token: Arc::from(uuid::Uuid::new_v4().to_string()) };
    let router = Router::new()
        .route("/", get(index))
        .route("/styles.css", get(styles))
        .route("/app.js", get(script))
        .route("/api/snapshot", get(snapshot))
        .route("/api/on", post(on))
        .route("/api/off", post(off))
        .route("/api/safe-stop", post(safe_stop))
        .route("/api/kill", post(kill))
        .route("/api/clear-kill", post(clear_kill))
        .route("/api/funds", post(funds))
        .route("/api/order", post(order))
        .route("/api/order/preview", post(order_preview))
        .route("/api/order/cancel", post(order_cancel))
        .route("/api/order/amend", post(order_amend))
        .route("/api/fuse/reset", post(fuse_reset))
        .route("/api/transfer", post(transfer))
        .route("/api/mode-l", post(mode_l))
        .route("/api/boxes", post(boxes))
        .route("/api/series", post(series))
        .route("/api/loss-stop", post(loss_stop))
        .route("/api/option/switch", post(option_switch))
        .route("/api/option/market", post(option_market))
        .route("/api/option/money", post(option_money))
        .with_state(ctx);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, router).await {
            tracing::error!(%error, "control server stopped");
        }
    });
    Ok(addr)
}

/// Pages and snapshots are served only to this machine's loopback host (no DNS
/// rebinding: a page on another name can't read balances or the token).
fn loopback_host(headers: &HeaderMap) -> bool {
    headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|host| host.starts_with("127.0.0.1:"))
}

async fn index(State(ctx): State<Ctx>, headers: HeaderMap) -> axum::response::Response {
    if !loopback_host(&headers) {
        return axum::http::StatusCode::FORBIDDEN.into_response();
    }
    (
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        include_str!("web/index.html").replace("__CONTROL_TOKEN__", &ctx.token),
    )
        .into_response()
}

async fn styles() -> impl IntoResponse {
    ([(header::CONTENT_TYPE, "text/css; charset=utf-8")], include_str!("web/styles.css"))
}

async fn script() -> impl IntoResponse {
    ([(header::CONTENT_TYPE, "application/javascript; charset=utf-8")], include_str!("web/app.js"))
}

async fn snapshot(State(ctx): State<Ctx>, headers: HeaderMap) -> axum::response::Response {
    if !loopback_host(&headers) {
        return axum::http::StatusCode::FORBIDDEN.into_response();
    }
    Json(ctx.app.snapshot().await).into_response()
}

/// Only this window's page may send controls: loopback host, same origin, session token.
fn authorized(headers: &HeaderMap, ctx: &Ctx) -> bool {
    let host = headers.get(header::HOST).and_then(|value| value.to_str().ok()).unwrap_or_default();
    let same_origin = headers
        .get(header::ORIGIN)
        .and_then(|value| value.to_str().ok())
        .is_none_or(|origin| origin == format!("http://{host}"));
    host.starts_with("127.0.0.1:")
        && same_origin
        && headers
            .get("x-harvest-control-token")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value == ctx.token.as_ref())
}

fn reply(result: Result<String, String>) -> Json<Value> {
    match result {
        Ok(message) => Json(json!({"ok": true, "message": message})),
        Err(error) => Json(json!({"ok": false, "error": error})),
    }
}

fn refused() -> Json<Value> {
    Json(json!({"ok": false, "error": "control request refused"}))
}

async fn on(State(ctx): State<Ctx>, headers: HeaderMap) -> Json<Value> {
    if !authorized(&headers, &ctx) {
        return refused();
    }
    reply(ctx.app.turn_on().await)
}

async fn off(State(ctx): State<Ctx>, headers: HeaderMap) -> Json<Value> {
    if !authorized(&headers, &ctx) {
        return refused();
    }
    ctx.app.turn_off().await;
    reply(Ok("OFF".into()))
}

async fn safe_stop(State(ctx): State<Ctx>, headers: HeaderMap) -> Json<Value> {
    if !authorized(&headers, &ctx) {
        return refused();
    }
    ctx.app.safe_stop().await;
    reply(Ok("SAFE STOP".into()))
}

async fn kill(State(ctx): State<Ctx>, headers: HeaderMap) -> Json<Value> {
    if !authorized(&headers, &ctx) {
        return refused();
    }
    reply(ctx.app.kill().await.map(|()| "KILL".into()))
}

async fn clear_kill(State(ctx): State<Ctx>, headers: HeaderMap) -> Json<Value> {
    if !authorized(&headers, &ctx) {
        return refused();
    }
    reply(ctx.app.clear_kill().await.map(|()| "KILL cleared".into()))
}

#[derive(Deserialize)]
struct FundsBody {
    value: String,
}

async fn funds(State(ctx): State<Ctx>, headers: HeaderMap, Json(body): Json<FundsBody>) -> Json<Value> {
    if !authorized(&headers, &ctx) {
        return refused();
    }
    reply(ctx.app.set_funds(&body.value).await.map(|()| "FUNDS saved".into()))
}

async fn order(State(ctx): State<Ctx>, headers: HeaderMap, Json(body): Json<ManualOrder>) -> Json<Value> {
    if !authorized(&headers, &ctx) {
        return refused();
    }
    reply(ctx.app.manual_order(body, false).await)
}

async fn order_preview(State(ctx): State<Ctx>, headers: HeaderMap, Json(body): Json<ManualOrder>) -> Json<Value> {
    if !authorized(&headers, &ctx) {
        return refused();
    }
    reply(ctx.app.manual_order(body, true).await)
}

#[derive(Deserialize)]
struct OrderRef {
    client_id: String,
    #[serde(default)]
    price: String,
}

async fn order_cancel(State(ctx): State<Ctx>, headers: HeaderMap, Json(body): Json<OrderRef>) -> Json<Value> {
    if !authorized(&headers, &ctx) {
        return refused();
    }
    reply(ctx.app.cancel_order(body.client_id).await)
}

async fn order_amend(State(ctx): State<Ctx>, headers: HeaderMap, Json(body): Json<OrderRef>) -> Json<Value> {
    if !authorized(&headers, &ctx) {
        return refused();
    }
    reply(ctx.app.amend_order(body.client_id, body.price).await)
}

#[derive(Deserialize)]
struct TransferBody {
    amount: String,
}

async fn transfer(State(ctx): State<Ctx>, headers: HeaderMap, Json(body): Json<TransferBody>) -> Json<Value> {
    if !authorized(&headers, &ctx) {
        return refused();
    }
    reply(ctx.app.transfer(body.amount).await)
}

#[derive(Deserialize)]
struct Toggle {
    #[serde(default)]
    series: String,
    enabled: bool,
}

async fn mode_l(State(ctx): State<Ctx>, headers: HeaderMap, Json(body): Json<Toggle>) -> Json<Value> {
    if !authorized(&headers, &ctx) {
        return refused();
    }
    reply(ctx.app.set_mode_l(body.enabled).await)
}

async fn boxes(State(ctx): State<Ctx>, headers: HeaderMap, Json(body): Json<Toggle>) -> Json<Value> {
    if !authorized(&headers, &ctx) {
        return refused();
    }
    reply(ctx.app.set_boxes(body.enabled).await)
}

async fn series(State(ctx): State<Ctx>, headers: HeaderMap, Json(body): Json<Toggle>) -> Json<Value> {
    if !authorized(&headers, &ctx) {
        return refused();
    }
    reply(ctx.app.set_series(body.series, body.enabled).await)
}

#[derive(Deserialize)]
struct LossStopBody {
    value: String,
}

async fn loss_stop(State(ctx): State<Ctx>, headers: HeaderMap, Json(body): Json<LossStopBody>) -> Json<Value> {
    if !authorized(&headers, &ctx) {
        return refused();
    }
    reply(ctx.app.set_loss_stop(&body.value).await)
}

/// A control for PICKUP or SCAN: `option` names it; the other fields depend on the route.
#[derive(Deserialize)]
struct OptionBody {
    option: OptionName,
    #[serde(default)]
    enabled: bool,
    #[serde(default)]
    series: String,
    #[serde(default)]
    field: String,
    #[serde(default)]
    value: String,
}

async fn option_switch(State(ctx): State<Ctx>, headers: HeaderMap, Json(body): Json<OptionBody>) -> Json<Value> {
    if !authorized(&headers, &ctx) {
        return refused();
    }
    reply(ctx.app.set_option_switch(body.option, body.enabled).await)
}

async fn option_market(State(ctx): State<Ctx>, headers: HeaderMap, Json(body): Json<OptionBody>) -> Json<Value> {
    if !authorized(&headers, &ctx) {
        return refused();
    }
    reply(ctx.app.set_option_market(body.option, body.series, body.enabled).await)
}

async fn option_money(State(ctx): State<Ctx>, headers: HeaderMap, Json(body): Json<OptionBody>) -> Json<Value> {
    if !authorized(&headers, &ctx) {
        return refused();
    }
    reply(ctx.app.set_option_money(body.option, &body.field, &body.value).await)
}

async fn fuse_reset(State(ctx): State<Ctx>, headers: HeaderMap) -> Json<Value> {
    if !authorized(&headers, &ctx) {
        return refused();
    }
    reply(ctx.app.reset_fuse().await)
}

fn open_window(url: &str, on_close: impl Fn() + 'static) -> anyhow::Result<()> {
    let window = HarvestWindow {
        url: url.to_owned(),
        on_close: Box::new(on_close),
        web: None,
    };
    wisp::run_until_quit(window).map_err(|error| anyhow::anyhow!("window: {error}"))?;
    std::process::exit(0);
}

/// The window: wisp with its wisp-webview add-on, showing the local control page.
struct HarvestWindow {
    url: String,
    on_close: Box<dyn Fn()>,
    web: Option<wisp_webview::Webview>,
}

impl wisp::App for HarvestWindow {
    type Message = wisp_webview::Event;

    fn init(&mut self, cx: &mut wisp::Ctx<wisp_webview::Event>) {
        let options = wisp_webview::WebviewOptions::new("Harvest", self.url.clone())
            .size(1440.0, 920.0)
            .min_size(960.0, 640.0)
            .background([5, 6, 7, 255])
            .app_id("harvest")
            .incognito(true);
        let origin = self.url.trim_end_matches('/').to_owned();
        let allow = move |url: &str| wisp_webview::same_origin(url, &origin);
        match wisp_webview::Webview::open(options, allow, cx.proxy(), |event| event) {
            Ok(web) => self.web = Some(web),
            Err(error) => {
                tracing::error!(%error, "harvest window");
                cx.quit();
            }
        }
    }

    /// The webview is the only window.
    fn view(&self, _window: wisp::WindowId) -> wisp::ui::Element<wisp_webview::Event> {
        wisp::ui::widgets::text("").into()
    }

    fn update(&mut self, event: wisp_webview::Event, cx: &mut wisp::Ctx<wisp_webview::Event>) {
        match event {
            // As before: closing the window ends the process at once.
            wisp_webview::Event::CloseRequested => {
                (self.on_close)();
                std::process::exit(0);
            }
            wisp_webview::Event::Failed(why) => {
                tracing::error!(%why, "harvest window: the web engine");
                cx.quit();
            }
            _ => {}
        }
    }
}
