//! Fast native Rust causal fixed-grid feature extractor (`causal-received-grid-v2` / `multiscale-v3`).
//!
//! Streams exact L3 and trade JSONL shards/checkpoints, enforces full Kraken L3
//! CRC validation on every message, merges both feeds causally in exchange time,
//! and emits compact JSONL or CSV rows matching `research/causal_features.py`.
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
const ALGORITHM_BASE: &str = "causal-received-grid-v2";
const ALGORITHM_V3: &str = "causal-multiscale-v3";

const V3_NAMES: [&str; 29] = [
    "spread_bps",
    "depth_imbalance",
    "microprice_offset_bps",
    "trade_pressure",
    "trade_to_depth_ratio",
    "book_age_ms",
    "l1_imbalance",
    "deep_imbalance",
    "order_count_imbalance",
    "avg_order_size_imbalance",
    "l1_share_of_depth",
    "ofi_ewma_500ms",
    "ofi_ewma_1s",
    "ofi_ewma_5s",
    "ofi_ewma_30s",
    "imbalance_delta_1s",
    "imbalance_delta_5s",
    "imbalance_delta_30s",
    "microprice_delta_5s",
    "spread_ratio_30s",
    "ret_500ms_bps",
    "ret_1s_bps",
    "ret_5s_bps",
    "ret_30s_bps",
    "rv_5s_bps",
    "trade_pressure_5s",
    "trade_to_depth_5s",
    "trade_pressure_30s",
    "trade_to_depth_30s",
];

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
    fn open(&self) -> Result<BufReader<Box<dyn Read>>, Box<dyn std::error::Error>> {
        let (path, start_byte) = match self {
            FileSpec::Path(p) => (p, 0),
            FileSpec::Range { path, start_byte } => (path, *start_byte),
        };
        let mut file = File::open(path)?;
        if path.extension().and_then(|e| e.to_str()) == Some("zst") {
            let mut dec = ruzstd::StreamingDecoder::new(BufReader::new(file))?;
            if start_byte > 0 {
                let skipped =
                    std::io::copy(&mut dec.by_ref().take(start_byte), &mut std::io::sink())?;
                if skipped != start_byte {
                    return Err("unexpected EOF while seeking zstd shard".into());
                }
            }
            return Ok(BufReader::new(Box::new(dec)));
        }
        if start_byte > 0 {
            file.seek(SeekFrom::Start(start_byte))?;
        }
        Ok(BufReader::new(Box::new(file)))
    }
}

fn default_mode() -> String {
    "base_v2".to_string()
}

fn default_format() -> String {
    "jsonl".to_string()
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
    #[serde(default = "default_mode")]
    mode: String,
    #[serde(default = "default_format")]
    output_format: String,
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
    data: Option<Box<RawValue>>,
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
    bid_price: Decimal,
    ask_price: Decimal,
    bid_qty: Decimal,
    ask_qty: Decimal,
    mid: Decimal,
    mid_f64: f64,
    top_depth: Decimal,
    top_depth_f64: f64,
    spread_bps: f64,
    depth_imbalance: f64,
    microprice_offset_bps: f64,
    l1_imbalance: f64,
    deep_imbalance: f64,
    order_count_imbalance: f64,
    avg_order_size_imbalance: f64,
    l1_share_of_depth: f64,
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
    features: Option<Vec<f64>>,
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
    let (bid, ask, total_bid, total_ask, bid_orders, ask_orders) = book
        .top_book_stats(levels)
        .ok_or("invalid/crossed book state during feature extraction")?;
    let two = Decimal::from(2);
    let ten_k = Decimal::from(10_000);
    let mid = (bid.price + ask.price) / two;
    let mid_f64 = mid.to_f64().ok_or("nonfinite mid")?;
    let top_depth = total_bid + total_ask;
    let top_depth_f64 = top_depth.to_f64().ok_or("nonfinite top_depth")?;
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

    let l1_imbalance = ((bid.quantity - ask.quantity) / bq_aq)
        .to_f64()
        .ok_or("nonfinite l1_imbalance")?;
    let deep_bid = total_bid - bid.quantity;
    let deep_ask = total_ask - ask.quantity;
    let deep_total = deep_bid + deep_ask;
    let deep_imbalance = if deep_total > Decimal::ZERO {
        ((deep_bid - deep_ask) / deep_total)
            .to_f64()
            .ok_or("nonfinite deep_imbalance")?
    } else {
        0.0
    };
    let total_orders = (bid_orders + ask_orders) as f64;
    let order_count_imbalance = if total_orders > 0.0 {
        (bid_orders as f64 - ask_orders as f64) / total_orders
    } else {
        0.0
    };
    let avg_bid = total_bid.to_f64().unwrap_or(0.0) / (bid_orders.max(1) as f64);
    let avg_ask = total_ask.to_f64().unwrap_or(0.0) / (ask_orders.max(1) as f64);
    let avg_order_size_imbalance = if avg_bid + avg_ask > 0.0 {
        (avg_bid - avg_ask) / (avg_bid + avg_ask)
    } else {
        0.0
    };
    let l1_share_of_depth = (bq_aq / top_depth)
        .to_f64()
        .ok_or("nonfinite l1_share_of_depth")?;

    if !spread_bps.is_finite()
        || !depth_imbalance.is_finite()
        || !microprice_offset_bps.is_finite()
        || !l1_imbalance.is_finite()
        || !deep_imbalance.is_finite()
        || !order_count_imbalance.is_finite()
        || !avg_order_size_imbalance.is_finite()
        || !l1_share_of_depth.is_finite()
    {
        return Err("nonfinite book feature".into());
    }
    Ok(BookSnap {
        bid_price: bid.price,
        ask_price: ask.price,
        bid_qty: bid.quantity,
        ask_qty: ask.quantity,
        mid,
        mid_f64,
        top_depth,
        top_depth_f64,
        spread_bps,
        depth_imbalance,
        microprice_offset_bps,
        l1_imbalance,
        deep_imbalance,
        order_count_imbalance,
        avg_order_size_imbalance,
        l1_share_of_depth,
    })
}

type TradeFrame = (i64, Decimal, Decimal);

fn load_trade_frames(
    spec: &Spec,
) -> Result<(VecDeque<TradeFrame>, usize), Box<dyn std::error::Error>> {
    let mut frames = VecDeque::new();
    let mut seen_ids = HashSet::new();
    let mut total_records = 0usize;
    // Keep up to 120s before start_ns when multiscale_v3 needs 30s EWMA warm-up.
    let lookback_keep = if spec.mode == "multiscale_v3" {
        spec.trade_lookback_ns.max(120 * 1_000_000_000)
    } else {
        spec.trade_lookback_ns
    };
    let min_keep = spec.start_ns - lookback_keep;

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
            let Some(raw_data) = msg.data else {
                continue;
            };
            let events: Vec<TradeEvent> = serde_json::from_str(raw_data.get())?;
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

/// Causal continuous-time EWMA / OFI / lag state, strictly reset on continuity change.
struct MultiScaleState {
    last_ofi_ns: Option<i64>,
    ofi_500ms: f64,
    ofi_1s: f64,
    ofi_5s: f64,
    ofi_30s: f64,

    last_book_ewma_ns: Option<i64>,
    imb_1s: f64,
    imb_5s: f64,
    imb_30s: f64,
    micro_5s: f64,
    spread_30s: f64,

    last_tr_ewma_ns: Option<i64>,
    tr_buy_5s: f64,
    tr_sell_5s: f64,
    tr_buy_30s: f64,
    tr_sell_30s: f64,

    mid_history: VecDeque<(i64, f64)>,
    rv2_5s: f64,
    last_grid_mid: Option<f64>,
}

impl MultiScaleState {
    fn new() -> Self {
        Self {
            last_ofi_ns: None,
            ofi_500ms: 0.0,
            ofi_1s: 0.0,
            ofi_5s: 0.0,
            ofi_30s: 0.0,
            last_book_ewma_ns: None,
            imb_1s: 0.0,
            imb_5s: 0.0,
            imb_30s: 0.0,
            micro_5s: 0.0,
            spread_30s: 0.0,
            last_tr_ewma_ns: None,
            tr_buy_5s: 0.0,
            tr_sell_5s: 0.0,
            tr_buy_30s: 0.0,
            tr_sell_30s: 0.0,
            mid_history: VecDeque::new(),
            rv2_5s: 0.0,
            last_grid_mid: None,
        }
    }

    fn reset(&mut self) {
        *self = Self::new();
    }

    fn decay(dt_ns: i64, tau_s: f64) -> f64 {
        if dt_ns <= 0 {
            1.0
        } else {
            (-(dt_ns as f64) / (tau_s * 1e9)).exp()
        }
    }

    fn decay_ofi(&mut self, at: i64) {
        if let Some(prev) = self.last_ofi_ns {
            let dt = at - prev;
            if dt > 0 {
                self.ofi_500ms *= Self::decay(dt, 0.5);
                self.ofi_1s *= Self::decay(dt, 1.0);
                self.ofi_5s *= Self::decay(dt, 5.0);
                self.ofi_30s *= Self::decay(dt, 30.0);
            }
        }
        self.last_ofi_ns = Some(at);
    }

    fn on_book_update(&mut self, at: i64, prev: Option<&BookSnap>, curr: &BookSnap) {
        self.decay_ofi(at);
        if let Some(p) = prev {
            let d_bid = if curr.bid_price > p.bid_price {
                curr.bid_qty
            } else if curr.bid_price == p.bid_price {
                curr.bid_qty - p.bid_qty
            } else {
                -p.bid_qty
            };
            let d_ask = if curr.ask_price < p.ask_price {
                curr.ask_qty
            } else if curr.ask_price == p.ask_price {
                curr.ask_qty - p.ask_qty
            } else {
                -p.ask_qty
            };
            let ofi = ((d_bid - d_ask) / curr.top_depth).to_f64().unwrap_or(0.0);
            if ofi.is_finite() {
                self.ofi_500ms += ofi;
                self.ofi_1s += ofi;
                self.ofi_5s += ofi;
                self.ofi_30s += ofi;
            }
        }
        match self.last_book_ewma_ns {
            None => {
                self.imb_1s = curr.depth_imbalance;
                self.imb_5s = curr.depth_imbalance;
                self.imb_30s = curr.depth_imbalance;
                self.micro_5s = curr.microprice_offset_bps;
                self.spread_30s = curr.spread_bps;
            }
            Some(prev_t) => {
                let dt = at - prev_t;
                let d1 = Self::decay(dt, 1.0);
                let d5 = Self::decay(dt, 5.0);
                let d30 = Self::decay(dt, 30.0);
                self.imb_1s = d1 * self.imb_1s + (1.0 - d1) * curr.depth_imbalance;
                self.imb_5s = d5 * self.imb_5s + (1.0 - d5) * curr.depth_imbalance;
                self.imb_30s = d30 * self.imb_30s + (1.0 - d30) * curr.depth_imbalance;
                self.micro_5s = d5 * self.micro_5s + (1.0 - d5) * curr.microprice_offset_bps;
                self.spread_30s = d30 * self.spread_30s + (1.0 - d30) * curr.spread_bps;
            }
        }
        self.last_book_ewma_ns = Some(at);
    }

    fn decay_trades(&mut self, at: i64) {
        if let Some(prev) = self.last_tr_ewma_ns {
            let dt = at - prev;
            if dt > 0 {
                let d5 = Self::decay(dt, 5.0);
                let d30 = Self::decay(dt, 30.0);
                self.tr_buy_5s *= d5;
                self.tr_sell_5s *= d5;
                self.tr_buy_30s *= d30;
                self.tr_sell_30s *= d30;
            }
        }
        self.last_tr_ewma_ns = Some(at);
    }

    fn on_trade(&mut self, at: i64, buy: Decimal, sell: Decimal) {
        self.decay_trades(at);
        self.tr_buy_5s += buy.to_f64().unwrap_or(0.0);
        self.tr_sell_5s += sell.to_f64().unwrap_or(0.0);
        self.tr_buy_30s += buy.to_f64().unwrap_or(0.0);
        self.tr_sell_30s += sell.to_f64().unwrap_or(0.0);
    }

    fn lag_return_bps(&self, at: i64, curr_mid: f64, lag_ns: i64) -> f64 {
        let target = at - lag_ns;
        for &(t, m) in self.mid_history.iter().rev() {
            if t <= target {
                if m > 0.0 && curr_mid > 0.0 {
                    return 10_000.0 * (curr_mid / m).ln();
                }
                return 0.0;
            }
        }
        0.0
    }

    fn on_grid_sample(&mut self, at: i64, curr: &BookSnap, step_ns: i64) -> [f64; 23] {
        self.decay_ofi(at);
        self.decay_trades(at);
        // Update book EWMAs to sample time `at` with latest book state
        if let Some(prev_t) = self.last_book_ewma_ns {
            let dt = at - prev_t;
            if dt > 0 {
                let d1 = Self::decay(dt, 1.0);
                let d5 = Self::decay(dt, 5.0);
                let d30 = Self::decay(dt, 30.0);
                self.imb_1s = d1 * self.imb_1s + (1.0 - d1) * curr.depth_imbalance;
                self.imb_5s = d5 * self.imb_5s + (1.0 - d5) * curr.depth_imbalance;
                self.imb_30s = d30 * self.imb_30s + (1.0 - d30) * curr.depth_imbalance;
                self.micro_5s = d5 * self.micro_5s + (1.0 - d5) * curr.microprice_offset_bps;
                self.spread_30s = d30 * self.spread_30s + (1.0 - d30) * curr.spread_bps;
                self.last_book_ewma_ns = Some(at);
            }
        }

        let ret_500ms = self.lag_return_bps(at, curr.mid_f64, 500_000_000);
        let ret_1s = self.lag_return_bps(at, curr.mid_f64, 1_000_000_000);
        let ret_5s = self.lag_return_bps(at, curr.mid_f64, 5_000_000_000);
        let ret_30s = self.lag_return_bps(at, curr.mid_f64, 30_000_000_000);

        if let Some(prev_mid) = self.last_grid_mid
            && prev_mid > 0.0
            && curr.mid_f64 > 0.0
        {
            let r_step = 10_000.0 * (curr.mid_f64 / prev_mid).ln();
            let d_rv = Self::decay(step_ns, 5.0);
            self.rv2_5s = d_rv * self.rv2_5s + (1.0 - d_rv) * r_step * r_step;
        }
        self.last_grid_mid = Some(curr.mid_f64);
        self.mid_history.push_back((at, curr.mid_f64));
        let keep_after = at - 35_000_000_000;
        while let Some(&(t, _)) = self.mid_history.front() {
            if t < keep_after {
                self.mid_history.pop_front();
            } else {
                break;
            }
        }

        let tot_5s = self.tr_buy_5s + self.tr_sell_5s;
        let tp_5s = if tot_5s > 0.0 {
            (self.tr_buy_5s - self.tr_sell_5s) / tot_5s
        } else {
            0.0
        };
        let ttd_5s = tot_5s / curr.top_depth_f64;

        let tot_30s = self.tr_buy_30s + self.tr_sell_30s;
        let tp_30s = if tot_30s > 0.0 {
            (self.tr_buy_30s - self.tr_sell_30s) / tot_30s
        } else {
            0.0
        };
        let ttd_30s = tot_30s / curr.top_depth_f64;

        [
            curr.l1_imbalance,
            curr.deep_imbalance,
            curr.order_count_imbalance,
            curr.avg_order_size_imbalance,
            curr.l1_share_of_depth,
            self.ofi_500ms,
            self.ofi_1s,
            self.ofi_5s,
            self.ofi_30s,
            curr.depth_imbalance - self.imb_1s,
            curr.depth_imbalance - self.imb_5s,
            curr.depth_imbalance - self.imb_30s,
            curr.microprice_offset_bps - self.micro_5s,
            curr.spread_bps / self.spread_30s.max(1e-6),
            ret_500ms,
            ret_1s,
            ret_5s,
            ret_30s,
            self.rv2_5s.max(0.0).sqrt(),
            tp_5s,
            ttd_5s,
            tp_30s,
            ttd_30s,
        ]
    }
}

struct GridState {
    next: i64,
    now: i64,
    book: Option<BookSnap>,
    high_water: Option<i64>,
    valid: bool,
    valid_since: Option<i64>,
    continuity: u64,
    trade_queue: VecDeque<TradeFrame>,
    ms: MultiScaleState,
    multiscale: bool,
    csv: bool,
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
            ms: MultiScaleState::new(),
            multiscale: spec.mode == "multiscale_v3",
            csv: spec.output_format == "csv",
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
            self.ms.reset();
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
            let mut vals = vec![
                snap.spread_bps,
                snap.depth_imbalance,
                snap.microprice_offset_bps,
                trade_pressure,
                trade_to_depth,
                book_age_ms,
            ];
            if self.multiscale {
                let extra = self.ms.on_grid_sample(at, snap, spec.step_ns);
                vals.extend_from_slice(&extra);
            }
            if !vals.iter().all(|v| v.is_finite()) {
                return Err("nonfinite feature row".into());
            }
            self.eligible_rows += 1;
            (Some(vals), Some(snap.mid.normalize().to_string()))
        } else {
            (None, None)
        };

        if self.csv {
            let elig = if reason.is_none() { 1 } else { 0 };
            let mid_str = mid.as_deref().unwrap_or("");
            write!(out, "{},{},{},{}", at, self.continuity, elig, mid_str)?;
            let n_feat = if self.multiscale { V3_NAMES.len() } else { 6 };
            if let Some(vals) = &features {
                for v in vals {
                    write!(out, ",{}", v)?;
                }
            } else {
                for _ in 0..n_feat {
                    out.write_all(b",")?;
                }
            }
            out.write_all(b"\n")?;
        } else {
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
        }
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
            self.ms.reset();
        }
        self.high_water = Some(
            self.high_water
                .map_or(exchange_ns, |hw| hw.max(exchange_ns)),
        );
        if self.multiscale {
            let prev = if reset { None } else { self.book.as_ref() };
            self.ms.on_book_update(at, prev, &snap);
        }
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
        if self.multiscale {
            self.ms.on_trade(at, buy, sell);
        }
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
        || !matches!(spec.mode.as_str(), "base_v2" | "multiscale_v3")
        || !matches!(spec.output_format.as_str(), "jsonl" | "csv")
    {
        return Err("invalid feature grid spec bounds/mode/format".into());
    }

    let (mut pending_trades, trade_records) = load_trade_frames(&spec)?;
    let mut out = BufWriter::new(File::create(&spec.output_path)?);
    if spec.output_format == "csv" {
        let names = if spec.mode == "multiscale_v3" {
            &V3_NAMES[..]
        } else {
            &V3_NAMES[..6]
        };
        write!(out, "decision_ns,continuity_id,eligible,mid")?;
        for name in names {
            write!(out, ",{}", name)?;
        }
        out.write_all(b"\n")?;
    }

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
                    while let Some(&(t_at, b, s)) = pending_trades.front() {
                        if t_at < exchange_ns {
                            pending_trades.pop_front();
                            grid.on_trade(t_at, b, s, &spec, &mut out)?;
                        } else {
                            break;
                        }
                    }
                    grid.on_book(exchange_ns, exchange_ns, is_snapshot, snap, &spec, &mut out)?;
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
    while let Some((t_at, b, s)) = pending_trades.pop_front() {
        grid.on_trade(t_at, b, s, &spec, &mut out)?;
    }
    while grid.next < spec.end_ns {
        let t = grid.next;
        grid.sample_one(t, &spec, &mut out)?;
        grid.next += spec.step_ns;
    }
    out.flush()?;

    let alg = if spec.mode == "multiscale_v3" {
        ALGORITHM_V3
    } else {
        ALGORITHM_BASE
    };
    let names = if spec.mode == "multiscale_v3" {
        &V3_NAMES[..]
    } else {
        &V3_NAMES[..6]
    };
    println!(
        "{}",
        json!({
            "algorithm": alg,
            "mode": spec.mode,
            "features": names,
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
