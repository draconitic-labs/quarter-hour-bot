//! Journal replay: the engine itself, fed the journal's raw frames at their recorded
//! receive times, with nothing live (OFF: every decision is a shadow decision). It is
//! how PICKUP is measured before any money: every recorded band, the real code path.
//!
//! What it reproduces: books (the same parsers and the same `Book`), CF prints, Coinbase
//! ticks, lifecycle events (strikes, pauses, results), trade prints, the 250 ms clock.
//! What it stands in for: REST discovery (the windows are built from the clock; a
//! window's strike comes from the journal's own `strike_check` notes, as REST gave it a
//! few seconds after the open) and the book subscription's bookkeeping (a new
//! `subscribed` acknowledgement darkens the books, as a resubscribe did live).
//! What it cannot know: what a real order would have done to the book. A shadow order
//! takes nothing, so other takers' fills stay in the record (a shadow fill is held back
//! from that window's later shadow orders, no more).
//!
//! Its limits, all of which flatter the result or leave it unchanged:
//! - a window's strike is known from its first second (live it comes a few seconds after
//!   the open, and during the 2026-10-09 outage not at all — Mode L then used its own);
//! - the engine handles each frame at its recorded receive time, with no lag of its own;
//! - the money rails (ALLOCATED, cash, the loss stop, the fuse) do not bind in the
//!   shadow: every decision is sized as if its money were there;
//! - what happened before the first replayed hour (the volatility estimate's history, a
//!   position held) is not there, and the recording run's restarts are not reproduced;
//! - discovery's records always say a market is active, so a websocket pause holds for
//!   30 s only and an exchange halt is never fed (no "paused" state occurred in the runs
//!   of 2026-10-12);
//! - the box is off, so SCAN's shadow also takes the pairs the live box would keep.
//!
//! A second source, `KH_REPLAY_SOURCE=recorder`: the simulator's all-markets recorder
//! (`kalshi-sim-store/raw/recorder`, the same line format). It streams every 15-minute,
//! hourly "above" and hourly range book, which is what SCAN needs. There the engine's own
//! subscription is stood in for: the replay keeps every book, and when the engine's
//! watched set changes it gets a snapshot of each watched book as it stands, as Kalshi
//! sends at subscribe time; the recorder's `market` and `event_markets` records stand in
//! for discovery (strikes, hourly listings). The recorder reads an hourly event's listing
//! only after its close, so the listings are gathered in a first pass over the files and
//! handed to the engine from 880 s before each close, as discovery reads them, every
//! market "active": which contracts an event has is known ahead here (a strike Kalshi
//! added during the hour is watched from the start), their results are not used.
//!
//! Run (release, or it takes hours):
//! `KH_REPLAY_JOURNAL=… KH_REPLAY_FROM=2026-10-09T11 KH_REPLAY_TO=2026-10-11T11
//!  KH_REPLAY_NOTES=notes.jsonl KH_REPLAY_OUT=out.jsonl KH_REPLAY_LATENCY_MS=20
//!  cargo test --release --offline replay_journal -- --ignored --nocapture`

use std::{
    collections::{BTreeMap, HashMap},
    io::{BufRead, BufReader, Write},
    path::PathBuf,
    str::FromStr,
    sync::{Arc, Mutex},
    time::Instant,
};

use rust_decimal::Decimal;
use serde_json::Value;
use tokio::sync::{mpsc, watch};

use super::{
    boxes::Boxes,
    mode_l::ModeL,
    pickup::Pickup,
    scan::Scan,
    trading::{Controls, OptionControls, Trading},
    Engine, EngineView, Input,
};
use crate::config::{BoxConfig, ModeLConfig, PickupConfig, ScanConfig};
use crate::journal::Journal;
use crate::log::Log;
use crate::market::book::Book;
use crate::market::identity::{MarketMeta, PriceRange};
use crate::units::{civil_from_days, days_from_civil};
use crate::venue::ws::{replay_data, Desired, WsData};

/// The nine crypto 15-minute series that list markets: (series, CF index, settlement
/// decimals). The live bot reads these from each market's rules text; the replay checks
/// this table against the journal's own `settle_check` notes as it goes.
const SERIES: [(&str, &str, u32); 9] = [
    ("KXBTC15M", "BRTI", 2),
    ("KXETH15M", "ETHUSD_RTI", 2),
    ("KXSOL15M", "SOLUSD_RTI", 4),
    ("KXXRP15M", "XRPUSD_RTI", 4),
    ("KXDOGE15M", "DOGEUSD_RTI", 7),
    ("KXBNB15M", "BNBUSD_RTI", 2),
    ("KXHYPE15M", "HYPEUSD_RTI", 4),
    ("KXNEAR15M", "NEARUSD_RTI", 4),
    ("KXZEC15M", "ZECUSD_RTI", 4),
];

const WINDOW_MS: i64 = 900_000;
const MONTHS: [&str; 12] = ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"];

/// "KXBTC15M-26OCT091145-45": the window of `series` closing at `close_ms` (Eastern time
/// in the name).
fn ticker(series: &str, close_ms: i64) -> String {
    let local = close_ms.div_euclid(1000) + crate::exchange::eastern_offset_hours(close_ms) * 3600;
    let (year, month, day) = civil_from_days(local.div_euclid(86_400));
    let minute_of_day = local.rem_euclid(86_400) / 60;
    let (hour, minute) = (minute_of_day / 60, minute_of_day % 60);
    format!("{series}-{:02}{}{day:02}{hour:02}{minute:02}-{minute:02}", year % 100, MONTHS[(month - 1) as usize])
}

/// The window of `series` open at `at_ms` and the next one, as discovery would list them.
fn windows(series: &(&str, &str, u32), at_ms: i64, strikes: &HashMap<String, Decimal>) -> Vec<MarketMeta> {
    let open = at_ms - at_ms.rem_euclid(WINDOW_MS);
    [open, open + WINDOW_MS]
        .into_iter()
        .map(|open_ms| {
            let close_ms = open_ms + WINDOW_MS;
            let ticker = ticker(series.0, close_ms);
            MarketMeta {
                floor_strike: strikes.get(&ticker).copied(),
                ticker,
                series: series.0.to_owned(),
                open_ms,
                close_ms,
                status: "active".into(),
                cap_strike: None,
                strike_type: Some("greater_or_equal".into()),
                open_average_strike: true,
                decimals: Some(series.2),
                index_id: Some(series.1.to_owned()),
                exchange_index: Some(2),
                // The 15-minute markets' tapered grid.
                price_ranges: vec![PriceRange { start: 0, end: 1_000, step: 10 }, PriceRange { start: 1_000, end: 9_000, step: 100 }, PriceRange { start: 9_000, end: 10_000, step: 10 }],
                expiration_value: None,
                result: None,
            }
        })
        .collect()
}

/// "2026-10-09T11" → the hour's start, Unix ms.
fn hour_ms(text: &str) -> i64 {
    let (date, hour) = text.split_once('T').expect("hour as YYYY-MM-DDTHH");
    let mut parts = date.split('-').map(|part| part.parse::<i64>().expect("date"));
    let (year, month, day) = (parts.next().unwrap(), parts.next().unwrap(), parts.next().unwrap());
    (days_from_civil(year, month, day) * 86_400 + hour.parse::<i64>().expect("hour") * 3_600) * 1000
}

/// The journal file of the hour starting at `hour_ms`: compressed, or the live one.
fn hour_file(dir: &std::path::Path, hour_ms: i64) -> Option<Box<dyn BufRead>> {
    let seconds = hour_ms / 1000;
    let (year, month, day) = civil_from_days(seconds.div_euclid(86_400));
    let base = dir.join(format!("{year:04}-{month:02}-{day:02}")).join(format!("{:02}.jsonl", seconds.rem_euclid(86_400) / 3600));
    let compressed = base.with_extension("jsonl.zst");
    if let Ok(file) = std::fs::File::open(&compressed) {
        return Some(Box::new(BufReader::with_capacity(1 << 20, zstd::stream::read::Decoder::new(file).ok()?)));
    }
    std::fs::File::open(&base).ok().map(|file| Box::new(BufReader::with_capacity(1 << 20, file)) as Box<dyn BufRead>)
}

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

#[test]
fn window_names_follow_eastern_time() {
    // 2026-10-10 16:30 UTC is 12:30 EDT.
    assert_eq!(ticker("KXXRP15M", hour_ms("2026-10-10T16") + 1_800_000), "KXXRP15M-26OCT101230-30");
    assert_eq!(ticker("KXBTC15M", hour_ms("2026-10-11T04")), "KXBTC15M-26OCT110000-00");
    assert_eq!(ticker("KXNEAR15M", hour_ms("2026-10-09T16")), "KXNEAR15M-26OCT091200-00");
}

#[test]
#[ignore = "needs the journal: see the module comment"]
fn replay_journal() {
    let (Some(dir), Some(from), Some(to), Some(out)) = (env("KH_REPLAY_JOURNAL"), env("KH_REPLAY_FROM"), env("KH_REPLAY_TO"), env("KH_REPLAY_OUT")) else {
        eprintln!("replay_journal: set KH_REPLAY_JOURNAL, KH_REPLAY_FROM, KH_REPLAY_TO and KH_REPLAY_OUT");
        return;
    };
    let dir = PathBuf::from(dir);
    let recorder = env("KH_REPLAY_SOURCE").as_deref() == Some("recorder");
    let latency: i64 = env("KH_REPLAY_LATENCY_MS").and_then(|text| text.parse().ok()).unwrap_or(20);
    let (first_hour, last_hour) = (hour_ms(&from), hour_ms(&to));
    // Each window's strike as Kalshi posted it (the recording run's own `strike_check` notes).
    let mut strikes: HashMap<String, Decimal> = HashMap::new();
    if let Some(notes) = env("KH_REPLAY_NOTES") {
        for line in BufReader::new(std::fs::File::open(&notes).expect("notes file")).lines().map_while(Result::ok) {
            let Ok(value) = serde_json::from_str::<Value>(&line) else { continue };
            if value["s"] == "strike_check" {
                if let (Some(ticker), Some(strike)) = (value["n"]["ticker"].as_str(), value["n"]["kalshi"].as_str().and_then(|text| Decimal::from_str(text).ok())) {
                    strikes.insert(ticker.to_owned(), strike);
                }
            }
        }
    }
    eprintln!("replay: {from} → {to}, shadow latency {latency} ms, {} posted strikes", strikes.len());

    // The engine, OFF: Mode L and PICKUP both record shadow decisions. PICKUP's money is
    // set so its shadow sizes like a $20 order; nothing can be sent (no exchange).
    let scratch = std::env::temp_dir().join(format!("kh-replay-{}", std::process::id()));
    std::fs::create_dir_all(&scratch).expect("scratch dir");
    // The balance step ($0.0001): sizing
    // depends on it (an unproven step adds a cent of margin per 0.01 contract).
    std::fs::write(scratch.join("account.json"), "{\"balance_step\": \"0.0001\", \"proven_by\": \"replay\"}\n").expect("account file");
    let series: Vec<String> = SERIES.iter().map(|(series, ..)| (*series).to_owned()).collect();
    let (desired_tx, mut desired_rx) = watch::channel(Desired::default());
    let (settle_tx, mut settle_rx) = mpsc::channel(1024);
    let (exec_tx, mut exec_rx) = mpsc::channel(1024);
    let (journal, captured) = Journal::capture();
    let money = |dollars: i64| Decimal::from(dollars);
    let controls = Controls {
        kill: false,
        funds: money(20),
        on: false,
        mode_l: true,
        boxes: false,
        disabled_series: Vec::new(),
        loss_stop: None,
        pickup: OptionControls { enabled: true, disabled: Vec::new(), allocated: money(100), per_order: money(20), loss_stop: money(30), since_ms: 0 },
        // SCAN's shadow sizes like a $4 event.
        scan: OptionControls { enabled: true, disabled: Vec::new(), allocated: money(100), per_order: money(4), loss_stop: money(8), since_ms: 0 },
    };
    let number = |name: &str, default: usize| env(name).and_then(|text| text.parse().ok()).unwrap_or(default);
    let scan_cfg = ScanConfig {
        above_neighbors: number("KH_REPLAY_SCAN_ABOVE", ScanConfig::default().above_neighbors),
        ranges_watched: number("KH_REPLAY_SCAN_RANGES", ScanConfig::default().ranges_watched),
        shadow_latency_ms: latency,
        ..ScanConfig::default()
    };
    // The hourly series either two-leg desk reads, and every series whose lifecycle counts.
    let hourly: Vec<String> = scan_cfg.ladders.iter().chain(scan_cfg.ranges.keys()).cloned().collect();
    let ours = |ticker: &str| {
        let series = ticker.split('-').next().unwrap_or_default();
        SERIES.iter().any(|(known, ..)| *known == series) || hourly.iter().any(|known| known == series)
    };
    // The installed Mode L values.
    let mode_l_cfg = ModeLConfig { concurrent_markets: 1, repeats_per_market: 1, min_lock: 0.985, buffer: Decimal::new(5, 3), ..ModeLConfig::default() };
    let pickup_cfg = PickupConfig { shadow_latency_ms: latency, ..PickupConfig::default() };
    let log = Log::default();
    let trading = Trading::new(exec_tx, controls, 100, first_hour, scratch.clone(), log.clone());
    let mut engine = Engine::new(
        &series,
        (desired_tx, settle_tx),
        Arc::new(Mutex::new(EngineView::default())),
        log,
        journal,
        trading,
        ModeL::new(mode_l_cfg, &scratch, first_hour),
        Boxes::new(BoxConfig::default()),
        (Pickup::new(pickup_cfg, &scratch, first_hour), Scan::new(scan_cfg.clone())),
    );
    // Each hourly series' fee record, as discovery reads it: the plain taker fee (Kalshi's
    // public series records, read 2026-10-12, say `quadratic` × 1 for all fourteen).
    for ticker in &hourly {
        let record = crate::market::identity::SeriesMeta { ticker: ticker.clone(), frequency: "hourly".into(), fee_type: "quadratic".into(), fee_multiplier: Decimal::ONE, exchange_index: Some(2) };
        engine.handle_at(Input::Series { ticker: ticker.clone(), result: Ok(record) }, first_hour);
    }
    // Recorder source only: every book the recorder streams, what the engine watches
    // now, and each hourly event's listing as the recorder last read it.
    let mut side: HashMap<String, Book> = HashMap::new();
    let mut watched = Desired::default();
    let mut listings: BTreeMap<(String, i64), Vec<MarketMeta>> = BTreeMap::new();
    let mut listing_sent: HashMap<(String, i64), i64> = HashMap::new();
    if recorder {
        let mut hour = first_hour;
        // Two more hours: an event's listing is read up to 15 minutes after its close.
        while hour <= last_hour + 2 * 3_600_000 {
            if let Some(reader) = hour_file(&dir, hour) {
                for line in reader.lines().map_while(Result::ok) {
                    if !line.get(..44).is_some_and(|head| head.contains("\"s\":\"event_markets\"")) {
                        continue;
                    }
                    let Ok(value) = serde_json::from_str::<Value>(&line) else { continue };
                    let mut metas: Vec<MarketMeta> = value["n"]["markets"].as_array().map(|markets| markets.iter().filter_map(crate::venue::rest::parse_market).collect()).unwrap_or_default();
                    for meta in &mut metas {
                        meta.status = "active".into();
                        meta.result = None;
                        meta.expiration_value = None;
                    }
                    if let Some(first) = metas.first().filter(|first| hourly.contains(&first.series)) {
                        listings.insert((first.series.clone(), first.close_ms), metas.clone());
                    }
                }
            }
            hour += 3_600_000;
        }
        eprintln!("replay: {} hourly listings gathered", listings.len());
    }

    let mut out = std::io::BufWriter::new(std::fs::File::create(&out).expect("output file"));
    let mut written = 0_u64;
    // Writes the notes the engine made while handling the input at replay time `at`.
    let drain = |at: i64, out: &mut std::io::BufWriter<std::fs::File>| -> u64 {
        let notes: Vec<(&'static str, Value)> = std::mem::take(&mut *captured.lock().expect("captured notes"));
        for (kind, body) in &notes {
            writeln!(out, "{}", serde_json::json!({"r": at, "s": kind, "n": body})).expect("write output");
        }
        notes.len() as u64
    };

    let started = Instant::now();
    let (mut clock_ms, mut book_sid, mut frames, mut mismatched_series) = (first_hour, None::<u64>, 0_u64, 0_u32);
    let mut hour = first_hour;
    while hour <= last_hour {
        let Some(reader) = hour_file(&dir, hour) else {
            // A gap in the journal (the bot was not running): the books and the index
            // history before it say nothing about what comes after.
            eprintln!("replay: no journal for the hour at {hour} — skipped");
            hour += 3_600_000;
            clock_ms = clock_ms.max(hour);
            book_sid = None;
            engine.handle_at(Input::ws(WsData::BooksReset("replay: gap in the journal".into())), clock_ms);
            continue;
        };
        for line in reader.lines().map_while(Result::ok) {
            // Only venue frames drive the engine; the recording run's own notes are its output.
            let venue = line.get(..40).is_some_and(|head| head.contains("\"s\":\"kalshi\"") || head.contains("\"s\":\"coinbase\""));
            if !venue && recorder {
                // The recorder's REST reads stand in for discovery.
                let head = line.get(..44).unwrap_or_default();
                if head.contains("\"s\":\"market\"") {
                    let meta = serde_json::from_str::<Value>(&line).ok().and_then(|value| crate::venue::rest::parse_market(&value["n"]));
                    if let Some((meta, strike)) = meta.and_then(|meta| Some((meta.clone(), meta.floor_strike?))) {
                        if SERIES.iter().any(|(series, ..)| *series == meta.series) {
                            strikes.insert(meta.ticker, strike);
                        }
                    }
                }
                continue;
            }
            if !venue {
                if line.get(..40).is_some_and(|head| head.contains("\"s\":\"settle_check\"")) {
                    // The table above against what the live bot read from the rules text.
                    if let Ok(value) = serde_json::from_str::<Value>(&line) {
                        let note = &value["n"];
                        let known = SERIES.iter().find(|(series, ..)| note["ticker"].as_str().is_some_and(|ticker| ticker.starts_with(&format!("{series}-"))));
                        if known.is_some_and(|(_, index, decimals)| note["index_id"] != *index || note["decimals"] != *decimals) {
                            mismatched_series += 1;
                        }
                    }
                }
                continue;
            }
            let Ok(value) = serde_json::from_str::<Value>(&line) else { continue };
            let Some(at) = value["r"].as_i64() else { continue };
            // The clock and discovery run up to this frame's time.
            while clock_ms <= at {
                if clock_ms.rem_euclid(5_000) == 0 {
                    for series in &SERIES {
                        engine.handle_at(Input::Markets { series: series.0.to_owned(), result: Ok(windows(series, clock_ms, &strikes)) }, clock_ms);
                    }
                }
                if recorder && clock_ms.rem_euclid(5_000) == 0 {
                    // Discovery's hourly reads: the next close's listings, from 880 s
                    // before it, again every two minutes.
                    let close = (clock_ms.div_euclid(3_600_000) + 1) * 3_600_000;
                    listings.retain(|(_, listed_close), _| *listed_close >= close);
                    if clock_ms >= close - 880_000 {
                        for ((series, listed_close), metas) in &listings {
                            let key = (series.clone(), *listed_close);
                            if *listed_close == close && listing_sent.get(&key).is_none_or(|sent| clock_ms - sent >= 120_000) {
                                listing_sent.insert(key, clock_ms);
                                engine.handle_at(Input::Ladders { series: series.clone(), close_ms: close, result: Ok(metas.clone()) }, clock_ms);
                            }
                        }
                    }
                }
                engine.on_clock(clock_ms);
                written += drain(clock_ms, &mut out);
                while exec_rx.try_recv().is_ok() {}
                while settle_rx.try_recv().is_ok() {}
                if recorder && desired_rx.has_changed().unwrap_or(false) {
                    // The engine asked for another set of books (or a fresh snapshot):
                    // live, that is a new subscription — every book dark, then a snapshot
                    // of each as it stands.
                    let next = desired_rx.borrow_and_update().clone();
                    if next != watched {
                        watched = next;
                        engine.handle_at(Input::Ws { data: WsData::BooksReset("replay: the watched set changed".into()), recv: Instant::now(), recv_ms: clock_ms }, clock_ms);
                        for ticker in &watched.tickers {
                            if let Some(book) = side.get(ticker) {
                                let [yes, no] = book.levels();
                                engine.handle_at(Input::Ws { data: WsData::BookSnapshot { ticker: ticker.clone(), yes, no, source_ms: None }, recv: Instant::now(), recv_ms: clock_ms }, clock_ms);
                            }
                        }
                        written += drain(clock_ms, &mut out);
                    }
                }
                clock_ms += 250;
            }
            let frame = &value["f"];
            if value["s"] == "coinbase" {
                if let Some(tick) = crate::market::spot::parse_ticker(&frame.to_string()) {
                    engine.handle_at(Input::Spot { tick, recv: Instant::now(), recv_ms: at }, at);
                }
            } else {
                match frame["type"].as_str() {
                    // A new book subscription: every book is dark until its snapshot.
                    Some("subscribed") if frame["msg"]["channel"] == "orderbook_delta" => {
                        book_sid = frame["msg"]["sid"].as_u64();
                        side.clear();
                        engine.handle_at(Input::Ws { data: WsData::BooksReset("replay: new book subscription".into()), recv: Instant::now(), recv_ms: at }, at);
                    }
                    // Frames of a replaced subscription were dropped live.
                    Some("orderbook_snapshot" | "orderbook_delta") if frame["sid"].as_u64() != book_sid => {}
                    // Recorder source: every book is kept here; the engine gets the frames
                    // of the books it watches.
                    Some("orderbook_snapshot" | "orderbook_delta") if recorder => {
                        let Some(data) = replay_data(frame) else { continue };
                        let ticker = match &data {
                            WsData::BookSnapshot { ticker, yes, no, .. } => {
                                match Book::from_snapshot(yes, no) {
                                    Ok(book) if !book.crossed() => side.insert(ticker.clone(), book),
                                    _ => side.remove(ticker),
                                };
                                ticker.clone()
                            }
                            WsData::BookDelta { ticker, yes_side, price, delta, .. } => {
                                if side.get_mut(ticker).is_some_and(|book| book.apply(*yes_side, *price, *delta).is_err() || book.crossed()) {
                                    side.remove(ticker);
                                }
                                ticker.clone()
                            }
                            _ => continue,
                        };
                        if watched.tickers.binary_search(&ticker).is_ok() {
                            engine.handle_at(Input::Ws { data, recv: Instant::now(), recv_ms: at }, at);
                        }
                    }
                    // The recorder hears every market's lifecycle; the bot only its own series'.
                    Some("market_lifecycle_v2" | "event_fee_update") if recorder && !frame["msg"]["market_ticker"].as_str().or_else(|| frame["msg"]["event_ticker"].as_str()).is_some_and(ours) => {}
                    _ => {
                        if let Some(data) = replay_data(frame) {
                            engine.handle_at(Input::Ws { data, recv: Instant::now(), recv_ms: at }, at);
                        }
                    }
                }
            }
            frames += 1;
            written += drain(at, &mut out);
        }
        eprintln!("replay: hour at {hour} done · {frames} frames · {written} notes · {:.0} s", started.elapsed().as_secs_f64());
        hour += 3_600_000;
    }
    out.flush().expect("flush output");
    let _ = std::fs::remove_dir_all(&scratch);
    eprintln!("replay: {frames} frames, {written} notes written, {mismatched_series} settle_check notes disagreeing with the series table");
    assert_eq!(mismatched_series, 0, "the series table must match what the live bot read");
    let _ = (&listing_sent, &watched);
}
