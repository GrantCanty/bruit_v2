//! Fast native Rust causal fixed-grid feature extractor (`causal-received-grid-v2`).
//!
//! Streams exact L3 and trade JSONL shards/checkpoints, enforces full Kraken L3
//! CRC validation on every message, merges both feeds causally in exchange time,
//! and emits one compact JSONL row per grid point matching `research/causal_features.py`.
use bruit_core::{book::Kind, capture::Record, l3};
use chrono::DateTime;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};
use serde_json::json;
use serde_json::value::RawValue;
use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    fs::File,
    io::{BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write},
    path::PathBuf,
    str::FromStr,
    time::Instant,
};

const MAX_RECORD: usize = 16 * 1024 * 1024;
const ALGORITHM: &str = "causal-received-grid-v2";

#[derive(Deserialize)]
#[serde(untagged)]
enum FileSpec {
    Path(PathBuf),
    Range {
        path: PathBuf,
        #[serde(default)]
        start_byte: u64,
    },
}

impl FileSpec {
    fn open(&self) -> Result<BufReader<File>, Box<dyn std::error::Error>> {
        let (path, start_byte) = match self {
            FileSpec::Path(p) => (p, 0),
            FileSpec::Range { path, start_byte } => (path, *start_byte),
        };
        let mut file = File::open(path)?;
        if start_byte > 0 {
            file.seek(SeekFrom::Start(start_byte))?;
        }
        Ok(BufReader::new(file))
    }
}

#[derive(Deserialize)]
struct Spec {
    symbol: String,
    depth: usize,
    depth_levels: usize,
    step_ns: i64,
    freshness_ns: i64,
    warmup_ns: i64,
    trade_lookback_ns: i64,
    coverage_start_ns: i64,
    coverage_end_ns: i64,
    start_ns: i64,
    end_ns: i64,
    l3_gen: u64,
    trade_gen: u64,
    epoch: String,
    l3_files: Vec<FileSpec>,
    trade_files: Vec<FileSpec>,
    output_path: PathBuf,
}

#[derive(Deserialize)]
struct TradeEnvelope {
    kind: String,
    generation: u64,
    source_frame_exchange_ns: Option<i64>,
    message: Option<TradeMessage>,
}

#[derive(Deserialize)]
struct TradeMessage {
    channel: Option<String>,
    #[serde(rename = "type")]
    msg_type: Option<String>,
    data: Option<Vec<TradeEvent>>,
}

#[derive(Deserialize)]
struct TradeEvent {
    symbol: String,
    trade_id: u64,
    side: String,
    qty: Box<RawValue>,
    price: Box<RawValue>,
    timestamp: String,
}

#[derive(Clone)]
struct BookSnap {
    mid: Decimal,
    top_depth: Decimal,
    spread_bps: f64,
    depth_imbalance: f64,
    microprice_offset_bps: f64,
}

#[derive(Serialize)]
struct GridRow {
    id: String,
    epoch: String,
    continuity_id: u64,
    symbol: String,
    decision_ns: i64,
    eligible: bool,
    excluded_reason: Option<&'static str>,
    features: Option<[f64; 6]>,
    mid: Option<String>,
}

fn parse_ts_ns(raw: &str) -> Result<i64, Box<dyn std::error::Error>> {
    let dt = DateTime::parse_from_rfc3339(raw)?;
    dt.timestamp_nanos_opt()
        .ok_or_else(|| "timestamp out of i64 range".into())
}

fn compute_book_snap(
    book: &l3::OrderBook,
    levels: usize,
) -> Result<BookSnap, Box<dyn std::error::Error>> {
    let (bid, ask, total_bid, total_ask) = book
        .top_depth_totals(levels)
        .ok_or("invalid/crossed book state during feature extraction")?;
    let two = Decimal::from(2);
    let ten_k = Decimal::from(10_000);
    let mid = (bid.price + ask.price) / two;
    let top_depth = total_bid + total_ask;
    let bq_aq = bid.quantity + ask.quantity;
    let micro = (ask.price * bid.quantity + bid.price * ask.quantity) / bq_aq;
    let spread_bps = (ten_k * (ask.price - bid.price) / mid)
        .to_f64()
        .ok_or("nonfinite spread_bps")?;
    let depth_imbalance = ((total_bid - total_ask) / top_depth)
        .to_f64()
        .ok_or("nonfinite depth_imbalance")?;
    let microprice_offset_bps = (ten_k * (micro - mid) / mid)
        .to_f64()
        .ok_or("nonfinite microprice_offset_bps")?;
    if !spread_bps.is_finite() || !depth_imbalance.is_finite() || !microprice_offset_bps.is_finite()
    {
        return Err("nonfinite book feature".into());
    }
    Ok(BookSnap {
        mid,
        top_depth,
        spread_bps,
        depth_imbalance,
        microprice_offset_bps,
    })
}

type TradeFrame = (i64, Decimal, Decimal);

fn load_trade_frames(
    spec: &Spec,
) -> Result<(VecDeque<TradeFrame>, usize), Box<dyn std::error::Error>> {
    let mut frames = VecDeque::new();
    let mut seen_ids = HashSet::new();
    let mut total_records = 0usize;
    let min_keep = spec.start_ns - spec.trade_lookback_ns;

    for file_spec in &spec.trade_files {
        let mut reader = file_spec.open()?;
        let mut line = Vec::new();
        loop {
            line.clear();
            let n = reader
                .by_ref()
                .take(MAX_RECORD as u64 + 1)
                .read_until(b'\n', &mut line)?;
            if n == 0 {
                break;
            }
            if line.len() > MAX_RECORD || line.last() != Some(&b'\n') {
                return Err("oversized or unterminated trade record".into());
            }
            total_records += 1;
            let env: TradeEnvelope = serde_json::from_slice(&line)?;
            if env.kind != "message" || env.generation != spec.trade_gen {
                continue;
            }
            let Some(msg) = env.message else {
                continue;
            };
            if msg.channel.as_deref() != Some("trade") || msg.msg_type.as_deref() != Some("update")
            {
                continue;
            }
            let Some(events) = msg.data else {
                continue;
            };
            if events.is_empty() {
                continue;
            }
            let mut bound: Option<i64> = env.source_frame_exchange_ns;
            let mut buy = Decimal::ZERO;
            let mut sell = Decimal::ZERO;
            for ev in &events {
                let ts = parse_ts_ns(&ev.timestamp)?;
                bound = Some(bound.map_or(ts, |b| b.max(ts)));
                if ev.symbol != spec.symbol {
                    continue;
                }
                let qty = Decimal::from_str(ev.qty.get().trim_matches('"'))?;
                let price = Decimal::from_str(ev.price.get().trim_matches('"'))?;
                if qty <= Decimal::ZERO || price <= Decimal::ZERO {
                    return Err("nonpositive trade qty/price".into());
                }
                if !seen_ids.insert(ev.trade_id) {
                    continue;
                }
                match ev.side.as_str() {
                    "buy" => buy += qty,
                    "sell" => sell += qty,
                    _ => return Err("unknown trade side".into()),
                }
            }
            if let Some(frame_at) = bound {
                if frame_at >= spec.end_ns {
                    continue;
                }
                if frame_at > min_keep && (buy > Decimal::ZERO || sell > Decimal::ZERO) {
                    frames.push_back((frame_at, buy, sell));
                }
            }
        }
    }
    Ok((frames, total_records))
}

struct GridState {
    next: i64,
    now: i64,
    book: Option<BookSnap>,
    high_water: Option<i64>,
    valid: bool,
    valid_since: Option<i64>,
    continuity: u64,
    trade_queue: VecDeque<(i64, Decimal, Decimal)>,
    rows_emitted: usize,
    eligible_rows: usize,
    book_notifications: usize,
    trade_notifications: usize,
}

impl GridState {
    fn new(spec: &Spec) -> Self {
        Self {
            next: spec.start_ns,
            now: spec.coverage_start_ns,
            book: None,
            high_water: None,
            valid: false,
            valid_since: None,
            continuity: 0,
            trade_queue: VecDeque::new(),
            rows_emitted: 0,
            eligible_rows: 0,
            book_notifications: 0,
            trade_notifications: 0,
        }
    }

    fn expire(&mut self, at: i64, spec: &Spec) {
        if self.valid
            && let Some(hw) = self.high_water
            && at > hw + spec.freshness_ns
        {
            self.valid = false;
            self.valid_since = None;
            self.continuity += 1;
        }
    }

    fn sample_one(
        &mut self,
        at: i64,
        spec: &Spec,
        out: &mut impl Write,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.expire(at, spec);
        let cutoff = at - spec.trade_lookback_ns;
        while let Some(&(t, _, _)) = self.trade_queue.front() {
            if t <= cutoff {
                self.trade_queue.pop_front();
            } else {
                break;
            }
        }
        let reason = if self.book.is_none() {
            Some("leading_missing")
        } else if !self.valid {
            Some("stale_book")
        } else if at - self.valid_since.unwrap_or(at) < spec.warmup_ns {
            Some("warmup")
        } else if at - spec.trade_lookback_ns < spec.coverage_start_ns {
            Some("trade_window_before_coverage")
        } else {
            None
        };

        let (features, mid) = if reason.is_none() {
            let snap = self.book.as_ref().unwrap();
            let mut buy = Decimal::ZERO;
            let mut sell = Decimal::ZERO;
            for &(_, b, s) in &self.trade_queue {
                buy += b;
                sell += s;
            }
            let total = buy + sell;
            let trade_pressure = if total > Decimal::ZERO {
                ((buy - sell) / total)
                    .to_f64()
                    .ok_or("nonfinite trade_pressure")?
            } else {
                0.0
            };
            let trade_to_depth = (total / snap.top_depth)
                .to_f64()
                .ok_or("nonfinite trade_to_depth_ratio")?;
            let book_age_ms = (at - self.high_water.unwrap()) as f64 / 1_000_000.0;
            let vals = [
                snap.spread_bps,
                snap.depth_imbalance,
                snap.microprice_offset_bps,
                trade_pressure,
                trade_to_depth,
                book_age_ms,
            ];
            if !vals.iter().all(|v| v.is_finite()) {
                return Err("nonfinite feature row".into());
            }
            self.eligible_rows += 1;
            (Some(vals), Some(snap.mid.normalize().to_string()))
        } else {
            (None, None)
        };

        let row = GridRow {
            id: format!("{}:{}:{}", spec.epoch, spec.symbol, at),
            epoch: spec.epoch.clone(),
            continuity_id: self.continuity,
            symbol: spec.symbol.clone(),
            decision_ns: at,
            eligible: reason.is_none(),
            excluded_reason: reason,
            features,
            mid,
        };
        serde_json::to_writer(&mut *out, &row)?;
        out.write_all(b"\n")?;
        self.rows_emitted += 1;
        Ok(())
    }

    fn flush_grid_before(
        &mut self,
        at: i64,
        spec: &Spec,
        out: &mut impl Write,
    ) -> Result<(), Box<dyn std::error::Error>> {
        while self.next < at && self.next < spec.end_ns {
            let t = self.next;
            self.sample_one(t, spec, out)?;
            self.next += spec.step_ns;
        }
        self.expire(at, spec);
        if at > self.now {
            self.now = at;
        }
        Ok(())
    }

    fn on_book(
        &mut self,
        at: i64,
        exchange_ns: i64,
        reset: bool,
        snap: BookSnap,
        spec: &Spec,
        out: &mut impl Write,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.flush_grid_before(at, spec, out)?;
        if reset {
            self.continuity += 1;
            self.valid = false;
            self.valid_since = None;
        }
        self.high_water = Some(
            self.high_water
                .map_or(exchange_ns, |hw| hw.max(exchange_ns)),
        );
        self.book = Some(snap);
        let fresh = at <= self.high_water.unwrap() + spec.freshness_ns;
        if fresh && !self.valid {
            self.valid_since = Some(at);
        }
        self.valid = fresh;
        self.book_notifications += 1;
        Ok(())
    }

    fn on_trade(
        &mut self,
        at: i64,
        buy: Decimal,
        sell: Decimal,
        spec: &Spec,
        out: &mut impl Write,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.flush_grid_before(at, spec, out)?;
        self.trade_queue.push_back((at, buy, sell));
        self.trade_notifications += 1;
        Ok(())
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let started = Instant::now();
    let spec_path = std::env::args().nth(1).ok_or("spec JSON path required")?;
    let spec: Spec = serde_json::from_slice(&std::fs::read(&spec_path)?)?;
    if spec.step_ns <= 0
        || spec.freshness_ns <= 0
        || spec.trade_lookback_ns <= 0
        || spec.depth_levels == 0
        || spec.start_ns >= spec.end_ns
        || spec.coverage_start_ns > spec.start_ns
        || spec.end_ns > spec.coverage_end_ns
    {
        return Err("invalid feature grid spec bounds".into());
    }

    let (mut pending_trades, trade_records) = load_trade_frames(&spec)?;
    let mut out = BufWriter::new(File::create(&spec.output_path)?);
    let mut grid = GridState::new(&spec);

    let mut books = BTreeMap::<String, l3::OrderBook>::new();
    let mut active_gen: Option<u64> = None;
    let mut l3_records = 0usize;
    let mut pending_preroll: Option<(i64, BookSnap)> = None;
    let mut preroll_flushed = false;
    let mut done_l3 = false;

    for file_spec in &spec.l3_files {
        if done_l3 {
            break;
        }
        let mut reader = file_spec.open()?;
        let mut line = Vec::new();
        loop {
            line.clear();
            let n = reader
                .by_ref()
                .take(MAX_RECORD as u64 + 1)
                .read_until(b'\n', &mut line)?;
            if n == 0 {
                break;
            }
            if line.len() > MAX_RECORD || line.last() != Some(&b'\n') {
                return Err("oversized or unterminated L3 record".into());
            }
            l3_records += 1;
            let record: Record = serde_json::from_slice(&line)?;
            match record {
                Record::Connected { generation, .. } => {
                    active_gen = Some(generation);
                    books.clear();
                }
                Record::Disconnected { generation, .. } => {
                    if active_gen != Some(generation) {
                        return Err("L3 disconnect generation mismatch".into());
                    }
                    active_gen = None;
                    books.clear();
                }
                Record::Message {
                    generation,
                    message,
                    ..
                } => {
                    if active_gen != Some(generation) {
                        return Err("L3 message outside active generation".into());
                    }
                    #[derive(Deserialize)]
                    struct Header {
                        channel: Option<String>,
                        success: Option<bool>,
                    }
                    let header: Header = serde_json::from_str(message.get())?;
                    if header.success == Some(false) {
                        return Err("recorded L3 rejection".into());
                    }
                    if header.channel.as_deref() != Some("level3") {
                        continue;
                    }
                    let decoded = l3::decode(message.get().as_bytes())?;
                    let is_snapshot = decoded.kind == Kind::Snapshot;
                    let symbol = decoded.data[0].symbol.clone();
                    let exchange_ns = decoded.data[0]
                        .timestamp
                        .timestamp_nanos_opt()
                        .ok_or("L3 exchange timestamp out of range")?;
                    let book = books
                        .entry(symbol.clone())
                        .or_insert(l3::OrderBook::new(&symbol, spec.depth)?);
                    book.apply(decoded)?;

                    if generation != spec.l3_gen || symbol != spec.symbol {
                        continue;
                    }
                    if exchange_ns >= spec.end_ns {
                        done_l3 = true;
                        break;
                    }
                    let snap = compute_book_snap(book, spec.depth_levels)?;
                    if exchange_ns < spec.coverage_start_ns {
                        pending_preroll = Some((exchange_ns, snap));
                        continue;
                    }
                    // Flush bootstrap/pre-roll state at coverage_start_ns before first active event
                    if !preroll_flushed {
                        preroll_flushed = true;
                        if let Some((pre_ex, pre_snap)) = pending_preroll.take() {
                            while let Some(&(t_at, b, s)) = pending_trades.front() {
                                if t_at < spec.coverage_start_ns {
                                    pending_trades.pop_front();
                                    grid.on_trade(t_at, b, s, &spec, &mut out)?;
                                } else {
                                    break;
                                }
                            }
                            grid.on_book(
                                spec.coverage_start_ns,
                                pre_ex,
                                true,
                                pre_snap,
                                &spec,
                                &mut out,
                            )?;
                        }
                    }
                    // Drain any trades strictly earlier than this L3 frame
                    while let Some(&(t_at, b, s)) = pending_trades.front() {
                        if t_at < exchange_ns {
                            pending_trades.pop_front();
                            grid.on_trade(t_at, b, s, &spec, &mut out)?;
                        } else {
                            break;
                        }
                    }
                    grid.on_book(exchange_ns, exchange_ns, is_snapshot, snap, &spec, &mut out)?;
                    // Drain any trades tied at exact exchange_ns before next grid tick
                    while let Some(&(t_at, b, s)) = pending_trades.front() {
                        if t_at == exchange_ns {
                            pending_trades.pop_front();
                            grid.on_trade(t_at, b, s, &spec, &mut out)?;
                        } else {
                            break;
                        }
                    }
                }
            }
        }
    }

    // Flush pre-roll if no L3 event occurred after coverage_start_ns
    if !preroll_flushed && let Some((pre_ex, pre_snap)) = pending_preroll.take() {
        grid.on_book(
            spec.coverage_start_ns,
            pre_ex,
            true,
            pre_snap,
            &spec,
            &mut out,
        )?;
    }
    // Drain all remaining trades before end_ns
    while let Some((t_at, b, s)) = pending_trades.pop_front() {
        grid.on_trade(t_at, b, s, &spec, &mut out)?;
    }
    // Emit all remaining grid samples up to end_ns
    while grid.next < spec.end_ns {
        let t = grid.next;
        grid.sample_one(t, &spec, &mut out)?;
        grid.next += spec.step_ns;
    }
    out.flush()?;

    println!(
        "{}",
        json!({
            "algorithm": ALGORITHM,
            "symbol": spec.symbol,
            "rows": grid.rows_emitted,
            "eligible": grid.eligible_rows,
            "l3_records": l3_records,
            "trade_records": trade_records,
            "book_notifications": grid.book_notifications,
            "trade_notifications": grid.trade_notifications,
            "elapsed_ms": started.elapsed().as_millis(),
        })
    );
    Ok(())
}
