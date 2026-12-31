//! Harvest: a trading bot for Kalshi's 15-minute crypto markets, with a window.

mod app;
mod config;
mod discovery;
mod engine;
mod exchange;
mod exec;
mod instance;
mod journal;
mod log;
mod market;
mod ui;
mod units;
mod venue;

use std::path::PathBuf;

use anyhow::{bail, Context};
use tracing_subscriber::EnvFilter;

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .with_writer(std::io::stderr)
        .init();

    let config = config::Config::load(config_arg()?.as_deref())?;
    let _lock = instance::InstanceLock::acquire(&config.data_dir)
        .context("Harvest is already running")?;
    ui::run(config)
}

fn config_arg() -> anyhow::Result<Option<PathBuf>> {
    let mut args = std::env::args().skip(1);
    let mut path = None;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--config" => path = Some(PathBuf::from(args.next().context("--config needs a path")?)),
            other => bail!("unknown argument: {other} (only --config <path> is accepted)"),
        }
    }
    Ok(path)
}
