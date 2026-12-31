//! Operator configuration (`config/harvest.toml`). Strategy numbers never live in source.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{ensure, Context};
use rust_decimal::Decimal;
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub rest_base_url: String,
    pub ws_url: String,
    pub key_id_path: PathBuf,
    pub private_key_path: PathBuf,
    pub data_dir: PathBuf,
    pub kill_file: PathBuf,
    pub default_funds: Decimal,
    pub balance_poll_seconds: u64,
    pub journal_dir: PathBuf,
    pub series: Vec<String>,
    pub index_silence_seconds: u64,
    pub spot_silence_seconds: u64,
    /// Order-group fuse: matched contracts per rolling 15 s before Kalshi blocks orders.
    pub fuse_contracts_per_15s: i64,
    /// Mode L (settlement lock) knobs, `[mode_l]` in harvest.toml.
    pub mode_l: ModeLConfig,
    /// Box (ladder ↔ 15-minute arbitrage) knobs, `[boxes]` in harvest.toml.
    pub boxes: BoxConfig,
    /// PICKUP knobs, `[pickup]` in harvest.toml (its money is set in the window).
    pub pickup: PickupConfig,
    /// SCAN knobs, `[scan]` in harvest.toml (its money is set in the window).
    pub scan: ScanConfig,
}

/// PICKUP: Mode L's taker rule with one added condition (the favored side offered at
/// `max_price` or less), checked on every book change and trade print. The band, the
/// last-seconds stop, the stale-index limit and the Coinbase guard are Mode L's own
/// (`[mode_l]`), by design: one piece of code, one set of values.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PickupConfig {
    /// The favored side must be offered at this price or less.
    pub max_price: Decimal,
    /// The favored side must be at least this likely by the fat-tailed bound.
    pub min_lock: f64,
    /// p_use = w · p_lock + (1 − w) · market mid of the favored side.
    pub shrink_weight: f64,
    /// Dollars per contract the edge must clear after the fee.
    pub buffer: Decimal,
    /// IOCs per market per window (the next only after the previous one is answered).
    pub attempts_per_window: u32,
    /// Markets with a PICKUP fill or an unanswered PICKUP order in one quarter-hour.
    pub concurrent_markets: u32,
    /// Live IOCs per UTC day.
    pub max_orders_per_day: u32,
    /// Shadow only: a would-fire IOC is filled from the book as it stands this long
    /// after the decision (the measured decision-to-reply time is 16–19 ms).
    pub shadow_latency_ms: i64,
}

impl Default for PickupConfig {
    fn default() -> Self {
        Self {
            max_price: Decimal::new(95, 2),
            min_lock: 0.985,
            shrink_weight: 0.7,
            buffer: Decimal::new(5, 3),
            attempts_per_window: 3,
            concurrent_markets: 1,
            max_orders_per_day: 40,
            shadow_latency_ms: 20,
        }
    }
}

/// SCAN: the box for every pair of contracts on one hourly settlement value — the
/// 15-minute market closing on the hour, the hourly "above K" ladder and the hourly
/// range ladder — whose two paying regions cover every value.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ScanConfig {
    /// Hourly "above K" ladders (KXETHD ↔ KXETH15M).
    pub ladders: Vec<String>,
    /// Hourly range ladders, each with the 15-minute series of its coin. Named in full:
    /// Kalshi's range series don't follow one pattern (SOL's is KXSOLE).
    pub ranges: BTreeMap<String, String>,
    /// "Above" strikes watched on each side of the 15-minute strike.
    pub above_neighbors: usize,
    /// Range contracts watched (those nearest the 15-minute strike).
    pub ranges_watched: usize,
    /// Dollars per pair a pair must lock after fees.
    pub min_profit: Decimal,
    /// Never start a pair in the last seconds (the second leg needs time).
    pub stop_seconds: i64,
    /// Pairs per coin per hourly close, and per UTC day.
    pub max_per_close: u32,
    pub max_per_day: u32,
    /// Orders sent to hedge one pair's first leg.
    pub hedge_tries: u32,
    /// Dollars a pair may lose, after fees, to finish its hedge (0: break even only).
    pub hedge_loss: Decimal,
    /// Shadow only: each leg of a would-fire pair is checked against the book as it
    /// stands this long after the order would have been sent.
    pub shadow_latency_ms: i64,
}

impl Default for ScanConfig {
    fn default() -> Self {
        let ranges = [("KXBTC", "KXBTC15M"), ("KXETH", "KXETH15M"), ("KXSOLE", "KXSOL15M"), ("KXXRP", "KXXRP15M"), ("KXDOGE", "KXDOGE15M"), ("KXBNB", "KXBNB15M"), ("KXHYPE", "KXHYPE15M")];
        Self {
            ladders: ["KXBTCD", "KXETHD", "KXSOLD", "KXXRPD", "KXDOGED", "KXBNBD", "KXHYPED"].iter().map(|name| (*name).to_owned()).collect(),
            ranges: ranges.iter().map(|(range, fifteen)| ((*range).to_owned(), (*fifteen).to_owned())).collect(),
            above_neighbors: 3,
            ranges_watched: 3,
            min_profit: Decimal::new(1, 2),
            stop_seconds: 10,
            max_per_close: 2,
            max_per_day: 20,
            hedge_tries: 5,
            hedge_loss: Decimal::new(3, 2),
            shadow_latency_ms: 20,
        }
    }
}

impl ScanConfig {
    /// The 15-minute series an hourly series pairs with (KXETHD → KXETH15M, KXSOLE →
    /// KXSOL15M), when it is one of this option's ladders or ranges.
    pub fn fifteen_of(&self, hourly: &str) -> Option<String> {
        if self.ladders.iter().any(|ladder| ladder == hourly) {
            Some(BoxConfig::fifteen_of(hourly))
        } else {
            self.ranges.get(hourly).cloned()
        }
    }

    /// Whether SCAN reads an hourly series for this 15-minute series.
    pub fn scans(&self, fifteen: &str) -> bool {
        self.ladders.iter().any(|ladder| BoxConfig::fifteen_of(ladder) == fifteen) || self.ranges.values().any(|series| series == fifteen)
    }
}

/// Box knobs (the hourly "above K" ladder and the 15-minute market closing
/// on the same hour settle on the same number).
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BoxConfig {
    /// Hourly ladder series, each paired with the 15-minute series of its coin
    /// (KXETHD ↔ KXETH15M).
    pub ladders: Vec<String>,
    /// Dollars per pair a box must lock after fees.
    pub min_profit: Decimal,
    /// Never start a box in the last seconds (the second leg needs time).
    pub stop_seconds: i64,
    /// Ladder strikes watched on each side of the 15-minute strike.
    pub neighbors: usize,
    /// Boxes per coin per hourly close, and per UTC day.
    pub max_per_close: u32,
    pub max_per_day: u32,
    /// Orders sent to hedge one box's first leg.
    pub hedge_tries: u32,
    /// Dollars a pair may lose, after fees, to finish its hedge once the second leg's
    /// price has moved (0: break even only). Bounds the cost of finishing a box instead
    /// of holding its first leg unhedged.
    pub hedge_loss: Decimal,
    /// Dollars a box may spend (both legs, hedge at its limit) when lower than FUNDS:
    /// keeps the box small while FUNDS grows, until its hedge has run live.
    pub max_funds: Option<Decimal>,
}

impl Default for BoxConfig {
    fn default() -> Self {
        Self {
            ladders: ["KXBTCD", "KXETHD", "KXSOLD", "KXXRPD", "KXDOGED", "KXBNBD", "KXHYPED"].iter().map(|series| (*series).to_owned()).collect(),
            min_profit: Decimal::new(1, 2),
            stop_seconds: 10,
            neighbors: 2,
            max_per_close: 2,
            max_per_day: 20,
            hedge_tries: 5,
            hedge_loss: Decimal::new(3, 2),
            max_funds: None,
        }
    }
}

impl BoxConfig {
    /// The 15-minute series a ladder pairs with (KXETHD → KXETH15M).
    pub fn fifteen_of(ladder: &str) -> String {
        format!("{}15M", ladder.strip_suffix('D').unwrap_or(ladder))
    }
}

/// Mode L knobs.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ModeLConfig {
    /// Look from this many seconds before close…
    pub band_start_seconds: i64,
    /// …until this many seconds before close (never act in the last seconds).
    pub stop_seconds: i64,
    /// Dollars per contract the edge must clear after the fee.
    pub buffer: Decimal,
    /// p_use = w · p_lock + (1 − w) · market mid of the favored side.
    pub shrink_weight: f64,
    /// The favored side must be at least this likely by the fat-tailed bound.
    pub min_lock: f64,
    /// Entries per market per window (each at a price no worse than the last).
    pub repeats_per_market: u32,
    /// Markets holding Mode L positions in the same quarter-hour.
    pub concurrent_markets: u32,
    /// Index print age limit (source time), ms.
    pub index_fresh_ms: i64,
    /// Book stream silence limit, ms.
    pub book_fresh_ms: i64,
    /// Minimum time between entries on one market, ms.
    pub entry_spacing_ms: i64,
    /// Live Mode L entries per UTC day.
    pub max_entries_per_day: u32,
    /// Maker entries: rest a post-only buy of the favored side one tick inside its
    /// ask (or above its best bid when nobody offers it) when buying at the ask doesn't
    /// clear the bar. Zero fee on these series.
    pub maker: bool,
    /// Dollars per contract a maker entry must clear (no fee to pay).
    pub maker_buffer: Decimal,
    /// Minimum time between amends of a resting maker order, ms.
    pub maker_min_life_ms: i64,
}

impl Default for ModeLConfig {
    fn default() -> Self {
        Self {
            band_start_seconds: 120,
            stop_seconds: 3,
            buffer: Decimal::new(1, 2),
            shrink_weight: 0.7,
            min_lock: 0.99,
            repeats_per_market: 3,
            concurrent_markets: 3,
            index_fresh_ms: 1_500,
            book_fresh_ms: 3_000,
            entry_spacing_ms: 1_000,
            max_entries_per_day: 40,
            maker: true,
            maker_buffer: Decimal::new(5, 3),
            maker_min_life_ms: 1_500,
        }
    }
}

/// The twelve crypto 15-minute series.
pub const CRYPTO_15M: [&str; 12] = [
    "KXBTC15M", "KXETH15M", "KXSOL15M", "KXXRP15M", "KXDOGE15M", "KXBNB15M",
    "KXHYPE15M", "KXNEAR15M", "KXZEC15M", "KXADA15M", "KXBCH15M", "KXTON15M",
];

impl Default for Config {
    fn default() -> Self {
        Self {
            rest_base_url: "https://external-api.kalshi.com/trade-api/v2".into(),
            ws_url: "wss://external-api-ws.kalshi.com/trade-api/ws/v2".into(),
            key_id_path: "~/.config/harvest/key-id".into(),
            private_key_path: "~/.config/harvest/private-key.pem".into(),
            data_dir: "~/.local/share/harvest".into(),
            kill_file: "~/.local/share/harvest/KILL".into(),
            default_funds: Decimal::ONE,
            balance_poll_seconds: 15,
            journal_dir: "~/.local/share/harvest/journal".into(),
            series: CRYPTO_15M.iter().map(|series| (*series).to_owned()).collect(),
            index_silence_seconds: 10,
            spot_silence_seconds: 30,
            fuse_contracts_per_15s: 100,
            mode_l: ModeLConfig::default(),
            boxes: BoxConfig::default(),
            pickup: PickupConfig::default(),
            scan: ScanConfig::default(),
        }
    }
}

impl Config {
    /// Loads `path`, or the built-in defaults when no `--config` was given.
    pub fn load(path: Option<&Path>) -> anyhow::Result<Self> {
        let mut config: Config = match path {
            Some(path) => {
                let text = std::fs::read_to_string(path)
                    .with_context(|| format!("reading config {}", path.display()))?;
                toml::from_str(&text).with_context(|| format!("parsing config {}", path.display()))?
            }
            None => Config::default(),
        };
        config.key_id_path = expand_home(&config.key_id_path)?;
        config.private_key_path = expand_home(&config.private_key_path)?;
        config.data_dir = expand_home(&config.data_dir)?;
        config.kill_file = expand_home(&config.kill_file)?;
        config.journal_dir = expand_home(&config.journal_dir)?;
        ensure!(config.rest_base_url.starts_with("https://"), "rest_base_url must be https");
        ensure!(config.ws_url.starts_with("wss://"), "ws_url must be wss");
        ensure!(!config.series.is_empty(), "series must list at least one series ticker");
        ensure!(config.index_silence_seconds >= 3, "index_silence_seconds must be at least 3");
        ensure!(config.spot_silence_seconds >= 3, "spot_silence_seconds must be at least 3");
        ensure!(config.fuse_contracts_per_15s >= 1, "fuse_contracts_per_15s must be at least 1");
        let mode_l = &config.mode_l;
        ensure!(mode_l.band_start_seconds > mode_l.stop_seconds && mode_l.stop_seconds >= 1, "mode_l: band_start_seconds must exceed stop_seconds ≥ 1");
        // The daily records read starts 20 minutes before UTC midnight on the footing that
        // no entry is earlier than that before its market's close (the books rest on it).
        ensure!(mode_l.band_start_seconds <= 900, "mode_l.band_start_seconds can't exceed 900 (a 15-minute window)");
        ensure!((0.0..=1.0).contains(&mode_l.shrink_weight), "mode_l.shrink_weight must be within 0..1");
        ensure!((0.5..1.0).contains(&mode_l.min_lock), "mode_l.min_lock must be within 0.5..1");
        ensure!(mode_l.buffer >= Decimal::ZERO, "mode_l.buffer can't be negative");
        ensure!(mode_l.maker_buffer >= Decimal::ZERO, "mode_l.maker_buffer can't be negative");
        ensure!(mode_l.maker_min_life_ms >= 0, "mode_l.maker_min_life_ms can't be negative");
        let boxes = &config.boxes;
        ensure!(boxes.min_profit > Decimal::ZERO, "boxes.min_profit must be positive");
        ensure!(boxes.stop_seconds >= 5, "boxes.stop_seconds must be at least 5 (the second leg needs time)");
        ensure!(boxes.neighbors >= 1, "boxes.neighbors must be at least 1");
        ensure!(boxes.hedge_tries >= 1, "boxes.hedge_tries must be at least 1 (0 would leave every first leg unhedged)");
        ensure!(boxes.hedge_loss >= Decimal::ZERO && boxes.hedge_loss <= Decimal::new(5, 2), "boxes.hedge_loss must be within 0..0.05 dollars a pair");
        ensure!(boxes.max_funds.is_none_or(|cap| cap > Decimal::ZERO), "boxes.max_funds must be above 0 (leave it out for FUNDS)");
        ensure!(
            boxes.ladders.iter().all(|ladder| ladder.ends_with('D') && config.series.contains(&BoxConfig::fifteen_of(ladder))),
            "boxes.ladders: each must be an hourly ladder (ends in D) whose 15-minute series is in `series`"
        );
        let pickup = &config.pickup;
        ensure!(pickup.max_price > Decimal::ZERO && pickup.max_price < Decimal::ONE, "pickup.max_price must be between 0 and 1");
        ensure!((0.5..1.0).contains(&pickup.min_lock), "pickup.min_lock must be within 0.5..1");
        ensure!((0.0..=1.0).contains(&pickup.shrink_weight), "pickup.shrink_weight must be within 0..1");
        ensure!(pickup.buffer >= Decimal::ZERO, "pickup.buffer can't be negative");
        ensure!((1..=10).contains(&pickup.attempts_per_window), "pickup.attempts_per_window must be within 1..10");
        ensure!(pickup.concurrent_markets >= 1, "pickup.concurrent_markets must be at least 1");
        ensure!((0..=1_000).contains(&pickup.shadow_latency_ms), "pickup.shadow_latency_ms must be within 0..1000");
        let scan = &config.scan;
        ensure!(scan.min_profit > Decimal::ZERO, "scan.min_profit must be positive");
        ensure!(scan.stop_seconds >= 5, "scan.stop_seconds must be at least 5 (the second leg needs time)");
        ensure!(scan.above_neighbors >= 1 && scan.ranges_watched >= 1, "scan: above_neighbors and ranges_watched must be at least 1");
        ensure!(scan.hedge_tries >= 1, "scan.hedge_tries must be at least 1 (0 would leave every first leg unhedged)");
        ensure!(scan.hedge_loss >= Decimal::ZERO && scan.hedge_loss <= Decimal::new(5, 2), "scan.hedge_loss must be within 0..0.05 dollars a pair");
        ensure!((0..=1_000).contains(&scan.shadow_latency_ms), "scan.shadow_latency_ms must be within 0..1000");
        ensure!(
            scan.ladders.iter().all(|ladder| ladder.ends_with('D') && config.series.contains(&BoxConfig::fifteen_of(ladder)))
                && scan.ranges.iter().all(|(range, fifteen)| config.series.contains(fifteen) && !config.series.contains(range) && !scan.ladders.contains(range)),
            "scan: each ladder must end in D with its 15-minute series in `series`; each range must name its 15-minute series (KXSOLE = \"KXSOL15M\")"
        );
        ensure!(config.default_funds > Decimal::ZERO, "default_funds must be positive");
        ensure!(config.balance_poll_seconds >= 1, "balance_poll_seconds must be at least 1");
        Ok(config)
    }
}

fn expand_home(path: &Path) -> anyhow::Result<PathBuf> {
    match path.strip_prefix("~") {
        Ok(rest) => Ok(PathBuf::from(std::env::var_os("HOME").context("HOME is not set")?).join(rest)),
        Err(_) => Ok(path.to_path_buf()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The template names every PICKUP and SCAN knob at its built-in value (an installed
    /// file without those sections runs on the same numbers), and it is a valid file.
    #[test]
    fn the_template_spells_out_the_defaults_of_both_options() {
        let template: Config = toml::from_str(include_str!("../config/harvest.toml")).expect("config/harvest.toml parses");
        assert_eq!(format!("{:?}", template.pickup), format!("{:?}", PickupConfig::default()));
        assert_eq!(format!("{:?}", template.scan), format!("{:?}", ScanConfig::default()));
        assert_eq!(template.series, Config::default().series);
    }

    /// Mode L's band (PICKUP's too) can't start more than 15 minutes before the close:
    /// the daily records read starts 20 minutes before midnight on that footing.
    #[test]
    fn the_band_cannot_start_before_its_window() {
        let dir = std::env::temp_dir().join(format!("kh-config-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("scratch dir");
        let load = |band: i64| {
            let path = dir.join(format!("band-{band}.toml"));
            std::fs::write(&path, format!("[mode_l]\nband_start_seconds = {band}\n")).expect("config file");
            Config::load(Some(&path)).map(|config| config.mode_l.band_start_seconds).map_err(|error| error.to_string())
        };
        assert_eq!(load(900), Ok(900));
        assert!(load(901).is_err_and(|error| error.contains("can't exceed 900")));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Every range ladder names its coin's 15-minute series; SOL's range series is KXSOLE.
    #[test]
    fn range_ladders_name_their_fifteen_minute_series() {
        let scan = ScanConfig::default();
        assert_eq!(scan.fifteen_of("KXSOLE").as_deref(), Some("KXSOL15M"));
        assert_eq!(scan.fifteen_of("KXSOLD").as_deref(), Some("KXSOL15M"));
        assert_eq!(scan.fifteen_of("KXSOL"), None, "a series record exists under that name, but the hourly range markets are KXSOLE's");
        assert_eq!(scan.fifteen_of("KXBTC").as_deref(), Some("KXBTC15M"));
        assert!(scan.scans("KXSOL15M") && scan.scans("KXHYPE15M"));
        assert!(!scan.scans("KXNEAR15M"), "NEAR has no hourly ladder");
        for fifteen in scan.ladders.iter().map(|ladder| BoxConfig::fifteen_of(ladder)).chain(scan.ranges.values().cloned()) {
            assert!(CRYPTO_15M.contains(&fifteen.as_str()), "{fifteen}");
        }
    }
}
