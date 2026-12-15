//! Event-level L3 + Trade Colocation Market-Making & Cancel-Race Simulator.
//!
//! Streams raw CRC-verified Kraken L3 shards/checkpoints and public trade shards
//! in exact exchange nanosecond order, runs `StreamingTcn16` (`0.3-0.5 us`) +
//! event-driven L1 book-collapse protection, and evaluates multiple latency
//! profiles (`0us`, `200us +/- 25us`, `1ms`, `5ms`, `20ms`, `100ms`) in a single
//! pass with exact nanosecond cancel-race semantics and visible L1 queue tracking.

use bruit_core::{
    book::Kind,
    capture::Record,
    encoders::{IN_DIM, StreamingTcn16},
    l3,
};
use chrono::DateTime;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    fs::File,
    io::{BufRead, BufReader, Read, Seek, SeekFrom},
    path::PathBuf,
    str::FromStr,
    time::Instant,
};

const MAX_RECORD: usize = 16 * 1024 * 1024;
const STEP_NS: i64 = 100_000_000;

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

#[derive(Deserialize)]
struct Spec {
    symbol: String,
    depth: usize,
    depth_levels: usize,
    coverage_start_ns: i64,
    start_ns: i64,
    end_ns: i64,
    l3_gen: u64,
    trade_gen: u64,
    l3_files: Vec<FileSpec>,
    trade_files: Vec<FileSpec>,
    tcn_weights_path: PathBuf,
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
struct TradeTick {
    ts_ns: i64,
    is_buy: bool,
    price: f64,
    qty: f64,
}

#[derive(Clone)]
struct BookSnap {
    bid_px: f64,
    ask_px: f64,
    bid_qty: f64,
    ask_qty: f64,
    mid: f64,
    top_depth: f64,
    spread_bps: f64,
    depth_imbalance: f64,
    microprice_offset_bps: f64,
    l1_imbalance: f64,
    deep_imbalance: f64,
    order_count_imbalance: f64,
    avg_order_size_imbalance: f64,
    l1_share_of_depth: f64,
}

fn parse_ts_ns(raw: &str) -> Result<i64, Box<dyn std::error::Error>> {
    let dt = DateTime::parse_from_rfc3339(raw)?;
    dt.timestamp_nanos_opt()
        .ok_or_else(|| "timestamp out of i64 range".into())
}

fn compute_book_snap(book: &l3::OrderBook, levels: usize) -> Option<BookSnap> {
    let (bid, ask, total_bid, total_ask, bid_orders, ask_orders) = book.top_book_stats(levels)?;
    let bid_px = bid.price.to_f64()?;
    let ask_px = ask.price.to_f64()?;
    let bid_qty = bid.quantity.to_f64()?;
    let ask_qty = ask.quantity.to_f64()?;
    let tb = total_bid.to_f64()?;
    let ta = total_ask.to_f64()?;
    let mid = 0.5 * (bid_px + ask_px);
    let top_depth = tb + ta;
    let bq_aq = bid_qty + ask_qty;
    if !(mid > 0.0 && top_depth > 0.0 && bq_aq > 0.0 && ask_px >= bid_px) {
        return None;
    }
    let micro = (ask_px * bid_qty + bid_px * ask_qty) / bq_aq;
    let spread_bps = 10_000.0 * (ask_px - bid_px) / mid;
    let depth_imbalance = (tb - ta) / top_depth;
    let microprice_offset_bps = 10_000.0 * (micro - mid) / mid;
    let l1_imbalance = (bid_qty - ask_qty) / bq_aq;
    let deep_bid = tb - bid_qty;
    let deep_ask = ta - ask_qty;
    let deep_tot = deep_bid + deep_ask;
    let deep_imbalance = if deep_tot > 0.0 {
        (deep_bid - deep_ask) / deep_tot
    } else {
        0.0
    };
    let tot_ord = (bid_orders + ask_orders) as f64;
    let order_count_imbalance = if tot_ord > 0.0 {
        (bid_orders as f64 - ask_orders as f64) / tot_ord
    } else {
        0.0
    };
    let avg_b = tb / (bid_orders.max(1) as f64);
    let avg_a = ta / (ask_orders.max(1) as f64);
    let avg_order_size_imbalance = if avg_b + avg_a > 0.0 {
        (avg_b - avg_a) / (avg_b + avg_a)
    } else {
        0.0
    };
    let l1_share_of_depth = bq_aq / top_depth;
    Some(BookSnap {
        bid_px,
        ask_px,
        bid_qty,
        ask_qty,
        mid,
        top_depth,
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

/// Deterministic event-keyed jitter matching `research/latency.py` semantics.
#[inline]
fn sample_delay_ns(seed: u64, seq: u64, nominal_ns: i64, jitter_ns: i64) -> i64 {
    if jitter_ns <= 0 {
        return nominal_ns.max(0);
    }
    let mut z = seed ^ seq.wrapping_mul(0x9e3779b97f4a7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
    z ^= z >> 31;
    let span = (2 * jitter_ns + 1) as u64;
    let j = (z % span) as i64 - jitter_ns;
    (nominal_ns + j).max(0)
}

#[derive(Clone, Copy)]
struct LatencyProfile {
    name: &'static str,
    one_way_ns: i64,
    jitter_one_way_ns: i64,
    compute_ns: i64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PolicyMode {
    BaselineSymmetric,
    TcnPlusEventReactive,
    TcnL1Cross,
    TcnL1CrossInvSkew,
}

#[derive(Clone, Copy, Default)]
struct CrossSignal {
    other_ret_500ms_bps: f64,
    other_l1_imb: f64,
    kalman_eps_bps: f64,
    valid: bool,
}

/// Causal cross-asset lead-lag (`BTC <-> ETH`) + 2-state online Kalman spread filter.
struct CrossAssetState {
    target_is_btc: bool,
    other_hist: VecDeque<(i64, f64)>,
    other_mid: Option<f64>,
    other_l1_imb: f64,
    // 2-state Kalman for log(ETH) = theta0 + theta1 * log(BTC) + eps
    x0: Option<f64>,
    y0: Option<f64>,
    theta0: f64,
    theta1: f64,
    p00: f64,
    p01: f64,
    p11: f64,
    warm: u64,
    kalman_eps_bps: f64,
}

impl CrossAssetState {
    fn new(target_is_btc: bool) -> Self {
        Self {
            target_is_btc,
            other_hist: VecDeque::new(),
            other_mid: None,
            other_l1_imb: 0.0,
            x0: None,
            y0: None,
            theta0: 0.0,
            theta1: 1.0,
            p00: 1e-2,
            p01: 0.0,
            p11: 1e-2,
            warm: 0,
            kalman_eps_bps: 0.0,
        }
    }

    fn on_other_book(&mut self, at: i64, snap: &BookSnap) {
        self.other_mid = Some(snap.mid);
        self.other_l1_imb = snap.l1_imbalance;
        self.other_hist.push_back((at, snap.mid));
        while let Some(&(t, _)) = self.other_hist.front() {
            if t < at - 2_000_000_000 {
                self.other_hist.pop_front();
            } else {
                break;
            }
        }
    }

    fn on_grid_step(&mut self, target_mid: f64) {
        let Some(om) = self.other_mid else {
            return;
        };
        let (btc_mid, eth_mid) = if self.target_is_btc {
            (target_mid, om)
        } else {
            (om, target_mid)
        };
        if !(btc_mid > 0.0 && eth_mid > 0.0) {
            return;
        }
        let lb = btc_mid.ln();
        let le = eth_mid.ln();
        let x0 = *self.x0.get_or_insert(lb);
        let y0 = *self.y0.get_or_insert(le);
        let x = lb - x0;
        let y = le - y0;
        let (q0, q1, r_obs) = (1e-11, 1e-11, 1e-7);
        self.p00 += q0;
        self.p11 += q1;
        let innov = y - (self.theta0 + self.theta1 * x);
        let s0 = self.p00 + self.p01 * x;
        let s1 = self.p01 + self.p11 * x;
        let inv_s = 1.0 / (s0 + x * s1 + r_obs);
        let k0 = s0 * inv_s;
        let k1 = s1 * inv_s;
        self.theta0 += k0 * innov;
        self.theta1 += k1 * innov;
        self.p00 -= k0 * s0;
        self.p01 -= k0 * s1;
        self.p11 -= k1 * s1;
        self.warm += 1;
        if self.warm >= 600 {
            // Positive innov = ETH high vs BTC => BTC undervalued (+), ETH overvalued (-)
            let sign = if self.target_is_btc { 1.0 } else { -1.0 };
            self.kalman_eps_bps = sign * innov * 10_000.0;
        }
    }

    fn signal(&self, at: i64) -> CrossSignal {
        let Some(cur) = self.other_mid else {
            return CrossSignal::default();
        };
        let tgt = at - 500_000_000;
        let mut r500 = 0.0;
        for &(t, m) in self.other_hist.iter().rev() {
            if t <= tgt && m > 0.0 {
                r500 = 10_000.0 * (cur / m).ln();
                break;
            }
        }
        CrossSignal {
            other_ret_500ms_bps: r500,
            other_l1_imb: self.other_l1_imb,
            kalman_eps_bps: self.kalman_eps_bps,
            valid: true,
        }
    }
}

#[derive(Clone, Copy)]
struct PendingAction {
    eff_ns: i64,
    is_bid: bool,
    /// `Some(px)` = post/replace resting quote at `px`; `None` = cancel resting quote.
    target_px: Option<f64>,
}

#[derive(Clone, Copy)]
struct LiveQuote {
    px: f64,
    queue_ahead: f64,
}

struct MmAgent {
    profile: LatencyProfile,
    policy: PolicyMode,
    fill_fifo: bool,
    q_max: i32,
    tcn_cancel_bps: f64,
    l1_imb_cancel: f64,
    inv: i32,
    bid_q: Option<LiveQuote>,
    ask_q: Option<LiveQuote>,
    pending: VecDeque<PendingAction>,
    desired_bid: Option<f64>,
    desired_ask: Option<f64>,
    seq: u64,
    last_mid: Option<f64>,
    mtm_pnl_bps: f64,
    fills: u64,
    buy_fills: u64,
    sell_fills: u64,
    cancels_sent: u64,
    cancels_won_race: u64,
    cancels_lost_race: u64,
    // Track 5s post-fill markout via queue of (fill_ts + 5s, side, fill_px)
    pending_mk5: VecDeque<(i64, f64, f64)>,
    mk5_sum: f64,
    mk5_cnt: u64,
    /// Per-15-minute block (pnl_bps, fills) for exact block-bootstrap p-values.
    blk_15m: BTreeMap<i64, (f64, u64)>,
}

impl MmAgent {
    fn new(
        profile: LatencyProfile,
        policy: PolicyMode,
        fill_fifo: bool,
        tcn_cancel_bps: f64,
        l1_imb_cancel: f64,
    ) -> Self {
        Self {
            profile,
            policy,
            fill_fifo,
            q_max: if policy == PolicyMode::TcnL1CrossInvSkew {
                1
            } else {
                3
            },
            tcn_cancel_bps,
            l1_imb_cancel,
            inv: 0,
            bid_q: None,
            ask_q: None,
            pending: VecDeque::new(),
            desired_bid: None,
            desired_ask: None,
            seq: 0,
            last_mid: None,
            mtm_pnl_bps: 0.0,
            fills: 0,
            buy_fills: 0,
            sell_fills: 0,
            cancels_sent: 0,
            cancels_won_race: 0,
            cancels_lost_race: 0,
            pending_mk5: VecDeque::new(),
            mk5_sum: 0.0,
            mk5_cnt: 0,
            blk_15m: BTreeMap::new(),
        }
    }

    fn reset_on_gap(&mut self) {
        self.inv = 0;
        self.bid_q = None;
        self.ask_q = None;
        self.pending.clear();
        self.desired_bid = None;
        self.desired_ask = None;
        self.last_mid = None;
        self.pending_mk5.clear();
    }

    fn flush_pending_until(&mut self, now_ns: i64, book: &BookSnap) {
        while let Some(act) = self.pending.front() {
            if act.eff_ns > now_ns {
                break;
            }
            let act = self.pending.pop_front().unwrap();
            if act.is_bid {
                match act.target_px {
                    None => {
                        if self.bid_q.is_some() {
                            self.bid_q = None;
                            self.cancels_won_race += 1;
                        }
                    }
                    Some(px) => {
                        if self.inv < self.q_max && px < book.ask_px {
                            let qa = if (px - book.bid_px).abs() < 1e-9 {
                                book.bid_qty
                            } else if px > book.bid_px {
                                0.0
                            } else {
                                book.bid_qty * 2.0
                            };
                            self.bid_q = Some(LiveQuote {
                                px,
                                queue_ahead: qa,
                            });
                        }
                    }
                }
            } else {
                match act.target_px {
                    None => {
                        if self.ask_q.is_some() {
                            self.ask_q = None;
                            self.cancels_won_race += 1;
                        }
                    }
                    Some(px) => {
                        if self.inv > -self.q_max && px > book.bid_px {
                            let qa = if (px - book.ask_px).abs() < 1e-9 {
                                book.ask_qty
                            } else if px < book.ask_px {
                                0.0
                            } else {
                                book.ask_qty * 2.0
                            };
                            self.ask_q = Some(LiveQuote {
                                px,
                                queue_ahead: qa,
                            });
                        }
                    }
                }
            }
        }
    }

    fn update_mtm(&mut self, now_ns: i64, mid: f64) {
        if let Some(pm) = self.last_mid
            && self.inv != 0
            && pm > 0.0
        {
            let dm = (self.inv as f64) * 10_000.0 * (mid / pm).ln();
            self.mtm_pnl_bps += dm;
            let bkey = now_ns / 900_000_000_000;
            self.blk_15m.entry(bkey).or_insert((0.0, 0)).0 += dm;
        }
        self.last_mid = Some(mid);
        while let Some(&(due_ns, side, fpx)) = self.pending_mk5.front() {
            if due_ns <= now_ns {
                self.pending_mk5.pop_front();
                self.mk5_sum += side * 10_000.0 * (mid / fpx).ln();
                self.mk5_cnt += 1;
            } else {
                break;
            }
        }
    }

    fn record_fill(&mut self, now_ns: i64, is_bid: bool, fill_px: f64, cur_mid: f64) {
        // Check if we had an in-flight cancel for this side -> cancel lost the race!
        if self
            .pending
            .iter()
            .any(|a| a.is_bid == is_bid && a.target_px.is_none())
        {
            self.cancels_lost_race += 1;
        }
        self.fills += 1;
        let bkey = now_ns / 900_000_000_000;
        let edge = if is_bid {
            self.inv += 1;
            self.buy_fills += 1;
            self.bid_q = None;
            self.desired_bid = None;
            let e = 10_000.0 * (cur_mid / fill_px).ln();
            self.pending_mk5
                .push_back((now_ns + 5_000_000_000, 1.0, fill_px));
            e
        } else {
            self.inv -= 1;
            self.sell_fills += 1;
            self.ask_q = None;
            self.desired_ask = None;
            let e = 10_000.0 * (fill_px / cur_mid).ln();
            self.pending_mk5
                .push_back((now_ns + 5_000_000_000, -1.0, fill_px));
            e
        };
        self.mtm_pnl_bps += edge;
        let ent = self.blk_15m.entry(bkey).or_insert((0.0, 0));
        ent.0 += edge;
        ent.1 += 1;
    }

    fn on_trade(&mut self, tr: &TradeTick, book: &BookSnap) {
        self.flush_pending_until(tr.ts_ns, book);
        if !tr.is_buy {
            // Sell trade hits resting bids
            if let Some(mut q) = self.bid_q {
                if tr.price < q.px {
                    self.record_fill(tr.ts_ns, true, q.px, book.mid);
                } else if self.fill_fifo && (tr.price - q.px).abs() < 1e-9 {
                    q.queue_ahead -= tr.qty;
                    if q.queue_ahead <= 0.0 {
                        self.record_fill(tr.ts_ns, true, q.px, book.mid);
                    } else {
                        self.bid_q = Some(q);
                    }
                }
            }
        } else {
            // Buy trade lifts resting asks
            if let Some(mut q) = self.ask_q {
                if tr.price > q.px {
                    self.record_fill(tr.ts_ns, false, q.px, book.mid);
                } else if self.fill_fifo && (tr.price - q.px).abs() < 1e-9 {
                    q.queue_ahead -= tr.qty;
                    if q.queue_ahead <= 0.0 {
                        self.record_fill(tr.ts_ns, false, q.px, book.mid);
                    } else {
                        self.ask_q = Some(q);
                    }
                }
            }
        }
    }

    fn on_book_event(
        &mut self,
        now_ns: i64,
        book: &BookSnap,
        tcn_sig_bps: f64,
        cross: CrossSignal,
        warm: bool,
    ) {
        self.flush_pending_until(now_ns, book);
        self.update_mtm(now_ns, book.mid);

        // Book-cross fill check (strict through)
        if let Some(q) = self.bid_q
            && book.ask_px <= q.px
        {
            self.record_fill(now_ns, true, q.px, book.mid);
        }
        if let Some(q) = self.ask_q
            && book.bid_px >= q.px
        {
            self.record_fill(now_ns, false, q.px, book.mid);
        }

        if !warm {
            return;
        }
        self.evaluate_quotes(now_ns, book, tcn_sig_bps, cross);
    }

    fn on_cross_event(
        &mut self,
        now_ns: i64,
        book: &BookSnap,
        tcn_sig_bps: f64,
        cross: CrossSignal,
        warm: bool,
    ) {
        if !warm
            || !matches!(
                self.policy,
                PolicyMode::TcnL1Cross | PolicyMode::TcnL1CrossInvSkew
            )
        {
            return;
        }
        self.flush_pending_until(now_ns, book);
        self.evaluate_quotes(now_ns, book, tcn_sig_bps, cross);
    }

    fn evaluate_quotes(
        &mut self,
        now_ns: i64,
        book: &BookSnap,
        tcn_sig_bps: f64,
        cross: CrossSignal,
    ) {
        let cross_bear = cross.valid
            && (cross.other_ret_500ms_bps < -0.5
                || cross.other_l1_imb < -0.7
                || cross.kalman_eps_bps < -2.0);
        let cross_bull = cross.valid
            && (cross.other_ret_500ms_bps > 0.5
                || cross.other_l1_imb > 0.7
                || cross.kalman_eps_bps > 2.0);

        let (want_bid, want_ask) = match self.policy {
            PolicyMode::BaselineSymmetric => (
                if self.inv < self.q_max {
                    Some(book.bid_px)
                } else {
                    None
                },
                if self.inv > -self.q_max {
                    Some(book.ask_px)
                } else {
                    None
                },
            ),
            PolicyMode::TcnPlusEventReactive => {
                let wb = self.inv < self.q_max
                    && tcn_sig_bps >= -self.tcn_cancel_bps
                    && book.l1_imbalance >= -self.l1_imb_cancel;
                let wa = self.inv > -self.q_max
                    && tcn_sig_bps <= self.tcn_cancel_bps
                    && book.l1_imbalance <= self.l1_imb_cancel;
                (
                    if wb { Some(book.bid_px) } else { None },
                    if wa { Some(book.ask_px) } else { None },
                )
            }
            PolicyMode::TcnL1Cross => {
                let wb = self.inv < self.q_max
                    && tcn_sig_bps >= -self.tcn_cancel_bps
                    && book.l1_imbalance >= -self.l1_imb_cancel
                    && !cross_bear;
                let wa = self.inv > -self.q_max
                    && tcn_sig_bps <= self.tcn_cancel_bps
                    && book.l1_imbalance <= self.l1_imb_cancel
                    && !cross_bull;
                (
                    if wb { Some(book.bid_px) } else { None },
                    if wa { Some(book.ask_px) } else { None },
                )
            }
            PolicyMode::TcnL1CrossInvSkew => {
                // Tight q_max=1 + eager inventory-flattening: when holding +1, allow ask
                // to flatten unless strong bullish surge; when holding -1, allow bid to flatten.
                let wb = self.inv < self.q_max
                    && if self.inv < 0 {
                        // Flattening short: keep bid unless extreme crash
                        tcn_sig_bps >= -1.0 && !cross_bear
                    } else {
                        tcn_sig_bps >= -self.tcn_cancel_bps
                            && book.l1_imbalance >= -self.l1_imb_cancel
                            && !cross_bear
                    };
                let wa = self.inv > -self.q_max
                    && if self.inv > 0 {
                        // Flattening long: keep ask unless extreme spike
                        tcn_sig_bps <= 1.0 && !cross_bull
                    } else {
                        tcn_sig_bps <= self.tcn_cancel_bps
                            && book.l1_imbalance <= self.l1_imb_cancel
                            && !cross_bull
                    };
                (
                    if wb { Some(book.bid_px) } else { None },
                    if wa { Some(book.ask_px) } else { None },
                )
            }
        };

        self.schedule_if_changed(now_ns, true, want_bid);
        self.schedule_if_changed(now_ns, false, want_ask);
    }

    fn schedule_if_changed(&mut self, now_ns: i64, is_bid: bool, target: Option<f64>) {
        let cur_des = if is_bid {
            self.desired_bid
        } else {
            self.desired_ask
        };
        let same = match (cur_des, target) {
            (None, None) => true,
            (Some(a), Some(b)) => (a - b).abs() < 1e-9,
            _ => false,
        };
        if same {
            return;
        }
        if is_bid {
            self.desired_bid = target;
        } else {
            self.desired_ask = target;
        }
        if target.is_none() {
            self.cancels_sent += 1;
        }
        self.seq += 1;
        let d_in = sample_delay_ns(
            11,
            self.seq,
            self.profile.one_way_ns,
            self.profile.jitter_one_way_ns,
        );
        let d_out = sample_delay_ns(
            29,
            self.seq,
            self.profile.one_way_ns,
            self.profile.jitter_one_way_ns,
        );
        let eff = now_ns + d_in + self.profile.compute_ns + d_out;
        self.pending.push_back(PendingAction {
            eff_ns: eff,
            is_bid,
            target_px: target,
        });
    }

    fn report(&self) -> AgentSummary {
        let per_fill = if self.fills > 0 {
            self.mtm_pnl_bps / (self.fills as f64)
        } else {
            0.0
        };
        let mk5 = if self.mk5_cnt > 0 {
            self.mk5_sum / (self.mk5_cnt as f64)
        } else {
            0.0
        };
        let total_races = self.cancels_won_race + self.cancels_lost_race;
        let win_rate = if total_races > 0 {
            self.cancels_won_race as f64 / total_races as f64
        } else {
            0.0
        };
        AgentSummary {
            profile: self.profile.name,
            policy: match self.policy {
                PolicyMode::BaselineSymmetric => "baseline_symmetric",
                PolicyMode::TcnPlusEventReactive => "tcn_plus_event_l1_reactive",
                PolicyMode::TcnL1Cross => "tcn_l1_plus_cross_eth_btc",
                PolicyMode::TcnL1CrossInvSkew => "tcn_l1_cross_plus_inv_skew",
            },
            fill_model: if self.fill_fifo {
                "fifo_queue"
            } else {
                "strict_through"
            },
            fills: self.fills,
            buy_fills: self.buy_fills,
            sell_fills: self.sell_fills,
            mtm_pnl_0fee_bps_per_fill: (per_fill * 1e4).round() / 1e4,
            mtm_pnl_0fee_total_bps: (self.mtm_pnl_bps * 1e2).round() / 1e2,
            mean_5s_markout_bps: (mk5 * 1e4).round() / 1e4,
            cancels_sent: self.cancels_sent,
            cancels_won_race: self.cancels_won_race,
            cancels_lost_race: self.cancels_lost_race,
            cancel_win_rate: (win_rate * 1e4).round() / 1e4,
            blk_15m: self.blk_15m.clone(),
        }
    }
}

#[derive(Serialize)]
struct AgentSummary {
    profile: &'static str,
    policy: &'static str,
    fill_model: &'static str,
    fills: u64,
    buy_fills: u64,
    sell_fills: u64,
    mtm_pnl_0fee_bps_per_fill: f64,
    mtm_pnl_0fee_total_bps: f64,
    mean_5s_markout_bps: f64,
    cancels_sent: u64,
    cancels_won_race: u64,
    cancels_lost_race: u64,
    cancel_win_rate: f64,
    blk_15m: BTreeMap<i64, (f64, u64)>,
}

/// Compact `multiscale-v3` causal state matching `l3_feature_grid.rs`.
struct V3State {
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
    tr_1s: VecDeque<(i64, f64, f64)>,
    mid_hist: VecDeque<(i64, f64)>,
    rv2_5s: f64,
    last_grid_mid: Option<f64>,
}

impl V3State {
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
            tr_1s: VecDeque::new(),
            mid_hist: VecDeque::new(),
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

    fn on_book(&mut self, at: i64, prev: Option<&BookSnap>, curr: &BookSnap) {
        if let Some(p_ns) = self.last_ofi_ns {
            let dt = at - p_ns;
            if dt > 0 {
                self.ofi_500ms *= Self::decay(dt, 0.5);
                self.ofi_1s *= Self::decay(dt, 1.0);
                self.ofi_5s *= Self::decay(dt, 5.0);
                self.ofi_30s *= Self::decay(dt, 30.0);
            }
        }
        self.last_ofi_ns = Some(at);
        if let Some(p) = prev {
            let db = if curr.bid_px > p.bid_px {
                curr.bid_qty
            } else if (curr.bid_px - p.bid_px).abs() < 1e-9 {
                curr.bid_qty - p.bid_qty
            } else {
                -p.bid_qty
            };
            let da = if curr.ask_px < p.ask_px {
                curr.ask_qty
            } else if (curr.ask_px - p.ask_px).abs() < 1e-9 {
                curr.ask_qty - p.ask_qty
            } else {
                -p.ask_qty
            };
            let ofi = (db - da) / curr.top_depth;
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
            Some(pt) => {
                let dt = at - pt;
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

    fn on_trade(&mut self, tr: &TradeTick) {
        if let Some(pt) = self.last_tr_ewma_ns {
            let dt = tr.ts_ns - pt;
            if dt > 0 {
                let d5 = Self::decay(dt, 5.0);
                let d30 = Self::decay(dt, 30.0);
                self.tr_buy_5s *= d5;
                self.tr_sell_5s *= d5;
                self.tr_buy_30s *= d30;
                self.tr_sell_30s *= d30;
            }
        }
        self.last_tr_ewma_ns = Some(tr.ts_ns);
        let (b, s) = if tr.is_buy {
            (tr.qty, 0.0)
        } else {
            (0.0, tr.qty)
        };
        self.tr_buy_5s += b;
        self.tr_sell_5s += s;
        self.tr_buy_30s += b;
        self.tr_sell_30s += s;
        self.tr_1s.push_back((tr.ts_ns, b, s));
    }

    fn lag_ret(&self, at: i64, cur: f64, lag_ns: i64) -> f64 {
        let tgt = at - lag_ns;
        for &(t, m) in self.mid_hist.iter().rev() {
            if t <= tgt && m > 0.0 {
                return 10_000.0 * (cur / m).ln();
            }
        }
        0.0
    }

    fn sample_features(&mut self, at: i64, book: &BookSnap, hw_ns: i64) -> [f32; IN_DIM] {
        while let Some(&(t, _, _)) = self.tr_1s.front() {
            if t <= at - 1_000_000_000 {
                self.tr_1s.pop_front();
            } else {
                break;
            }
        }
        let (mut b1, mut s1) = (0.0, 0.0);
        for &(_, b, s) in &self.tr_1s {
            b1 += b;
            s1 += s;
        }
        let tot1 = b1 + s1;
        let tp1 = if tot1 > 0.0 { (b1 - s1) / tot1 } else { 0.0 };
        let ttd1 = tot1 / book.top_depth;
        let age_ms = (at - hw_ns).max(0) as f64 / 1e6;

        let r500 = self.lag_ret(at, book.mid, 500_000_000);
        let r1s = self.lag_ret(at, book.mid, 1_000_000_000);
        let r5s = self.lag_ret(at, book.mid, 5_000_000_000);
        let r30s = self.lag_ret(at, book.mid, 30_000_000_000);
        if let Some(pm) = self.last_grid_mid {
            let rs = 10_000.0 * (book.mid / pm).ln();
            let d = Self::decay(STEP_NS, 5.0);
            self.rv2_5s = d * self.rv2_5s + (1.0 - d) * rs * rs;
        }
        self.last_grid_mid = Some(book.mid);
        self.mid_hist.push_back((at, book.mid));
        while let Some(&(t, _)) = self.mid_hist.front() {
            if t < at - 35_000_000_000 {
                self.mid_hist.pop_front();
            } else {
                break;
            }
        }
        let tot5 = self.tr_buy_5s + self.tr_sell_5s;
        let tp5 = if tot5 > 0.0 {
            (self.tr_buy_5s - self.tr_sell_5s) / tot5
        } else {
            0.0
        };
        let tot30 = self.tr_buy_30s + self.tr_sell_30s;
        let tp30 = if tot30 > 0.0 {
            (self.tr_buy_30s - self.tr_sell_30s) / tot30
        } else {
            0.0
        };

        [
            book.spread_bps as f32,
            book.depth_imbalance as f32,
            book.microprice_offset_bps as f32,
            tp1 as f32,
            ttd1 as f32,
            age_ms as f32,
            book.l1_imbalance as f32,
            book.deep_imbalance as f32,
            book.order_count_imbalance as f32,
            book.avg_order_size_imbalance as f32,
            book.l1_share_of_depth as f32,
            self.ofi_500ms as f32,
            self.ofi_1s as f32,
            self.ofi_5s as f32,
            self.ofi_30s as f32,
            (book.depth_imbalance - self.imb_1s) as f32,
            (book.depth_imbalance - self.imb_5s) as f32,
            (book.depth_imbalance - self.imb_30s) as f32,
            (book.microprice_offset_bps - self.micro_5s) as f32,
            (book.spread_bps / self.spread_30s.max(1e-6)) as f32,
            r500 as f32,
            r1s as f32,
            r5s as f32,
            r30s as f32,
            self.rv2_5s.max(0.0).sqrt() as f32,
            tp5 as f32,
            (tot5 / book.top_depth) as f32,
            tp30 as f32,
            (tot30 / book.top_depth) as f32,
        ]
    }
}

fn load_trades(spec: &Spec) -> Result<VecDeque<TradeTick>, Box<dyn std::error::Error>> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let min_keep = spec.start_ns - 120_000_000_000;
    for fs in &spec.trade_files {
        let mut reader = fs.open()?;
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
            let env: TradeEnvelope = serde_json::from_slice(&line)?;
            if env.kind != "message" || env.generation != spec.trade_gen {
                continue;
            }
            let Some(msg) = env.message else { continue };
            if msg.channel.as_deref() != Some("trade") || msg.msg_type.as_deref() != Some("update")
            {
                continue;
            }
            let Some(raw) = msg.data else { continue };
            let events: Vec<TradeEvent> = serde_json::from_str(raw.get())?;
            for ev in events {
                if ev.symbol != spec.symbol || !seen.insert(ev.trade_id) {
                    continue;
                }
                let ts_ns =
                    parse_ts_ns(&ev.timestamp)?.max(env.source_frame_exchange_ns.unwrap_or(0));
                if ts_ns < min_keep || ts_ns >= spec.end_ns {
                    continue;
                }
                let price = Decimal::from_str(ev.price.get().trim_matches('"'))?
                    .to_f64()
                    .unwrap_or(0.0);
                let qty = Decimal::from_str(ev.qty.get().trim_matches('"'))?
                    .to_f64()
                    .unwrap_or(0.0);
                if price > 0.0 && qty > 0.0 {
                    out.push(TradeTick {
                        ts_ns,
                        is_buy: ev.side == "buy",
                        price,
                        qty,
                    });
                }
            }
        }
    }
    out.sort_by_key(|t| t.ts_ns);
    Ok(out.into())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let started = Instant::now();
    let spec_path = std::env::args().nth(1).ok_or("spec JSON path required")?;
    let spec: Spec = serde_json::from_slice(&std::fs::read(&spec_path)?)?;
    let tcn_json = std::fs::read_to_string(&spec.tcn_weights_path)?;
    let mut tcn = StreamingTcn16::from_json(&tcn_json)?;

    let mut trades = load_trades(&spec)?;
    let total_trades = trades.len();

    let profiles = [
        LatencyProfile {
            name: "idealized_0us",
            one_way_ns: 0,
            jitter_one_way_ns: 0,
            compute_ns: 0,
        },
        LatencyProfile {
            name: "coloc_200us_j25us",
            one_way_ns: 100_000,
            jitter_one_way_ns: 25_000,
            compute_ns: 500,
        },
        LatencyProfile {
            name: "coloc_1ms_j100us",
            one_way_ns: 500_000,
            jitter_one_way_ns: 100_000,
            compute_ns: 500,
        },
        LatencyProfile {
            name: "coloc_5ms_j500us",
            one_way_ns: 2_500_000,
            jitter_one_way_ns: 500_000,
            compute_ns: 500,
        },
        LatencyProfile {
            name: "cloud_20ms_j2ms",
            one_way_ns: 10_000_000,
            jitter_one_way_ns: 2_000_000,
            compute_ns: 500,
        },
        LatencyProfile {
            name: "grid_100ms_j5ms",
            one_way_ns: 50_000_000,
            jitter_one_way_ns: 5_000_000,
            compute_ns: 500,
        },
    ];

    let mut agents = Vec::new();
    // Baseline symmetric (only needs 200us & 100ms for reference)
    agents.push(MmAgent::new(
        profiles[1],
        PolicyMode::BaselineSymmetric,
        true,
        0.3,
        0.6,
    ));
    agents.push(MmAgent::new(
        profiles[1],
        PolicyMode::BaselineSymmetric,
        false,
        0.3,
        0.6,
    ));
    for p in profiles {
        agents.push(MmAgent::new(
            p,
            PolicyMode::TcnPlusEventReactive,
            true,
            0.3,
            0.6,
        ));
        agents.push(MmAgent::new(p, PolicyMode::TcnL1Cross, true, 0.3, 0.6));
        agents.push(MmAgent::new(p, PolicyMode::TcnL1Cross, false, 0.3, 0.6));
        agents.push(MmAgent::new(
            p,
            PolicyMode::TcnL1CrossInvSkew,
            true,
            0.3,
            0.6,
        ));
        agents.push(MmAgent::new(
            p,
            PolicyMode::TcnL1CrossInvSkew,
            false,
            0.3,
            0.6,
        ));
    }

    let other_symbol = if spec.symbol == "BTC/USD" {
        "ETH/USD"
    } else {
        "BTC/USD"
    };
    let mut cross_state = CrossAssetState::new(spec.symbol == "BTC/USD");
    let mut books = BTreeMap::<String, l3::OrderBook>::new();
    let mut active_gen: Option<u64> = None;
    let mut v3 = V3State::new();
    let mut cur_snap: Option<BookSnap> = None;
    let mut next_grid = spec.start_ns;
    let mut tcn_sig_bps = 0.0f64;
    let mut l3_events = 0u64;
    let mut done = false;

    for fs in &spec.l3_files {
        if done {
            break;
        }
        let mut reader = fs.open()?;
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
            let record: Record = serde_json::from_slice(&line)?;
            match record {
                Record::Connected { generation, .. } => {
                    active_gen = Some(generation);
                    books.clear();
                }
                Record::Disconnected { generation, .. } => {
                    if active_gen == Some(generation) {
                        active_gen = None;
                        books.clear();
                    }
                }
                Record::Message {
                    generation,
                    message,
                    ..
                } => {
                    if active_gen != Some(generation) {
                        continue;
                    }
                    #[derive(Deserialize)]
                    struct Header {
                        channel: Option<String>,
                        success: Option<bool>,
                    }
                    let h: Header = serde_json::from_str(message.get())?;
                    if h.success == Some(false) {
                        return Err("recorded L3 rejection".into());
                    }
                    if h.channel.as_deref() != Some("level3") {
                        continue;
                    }
                    let decoded = l3::decode(message.get().as_bytes())?;
                    let is_snap = decoded.kind == Kind::Snapshot;
                    let sym = decoded.data[0].symbol.clone();
                    let ex_ns = decoded.data[0]
                        .timestamp
                        .timestamp_nanos_opt()
                        .ok_or("ts out of range")?;
                    let book = books
                        .entry(sym.clone())
                        .or_insert(l3::OrderBook::new(&sym, spec.depth)?);
                    book.apply(decoded)?;

                    if generation != spec.l3_gen {
                        continue;
                    }
                    if ex_ns >= spec.end_ns {
                        if sym == spec.symbol {
                            done = true;
                            break;
                        }
                        continue;
                    }
                    if sym == other_symbol {
                        if let Some(osnap) = compute_book_snap(book, spec.depth_levels) {
                            cross_state.on_other_book(ex_ns, &osnap);
                            if ex_ns >= spec.start_ns
                                && let Some(ref b) = cur_snap
                            {
                                let cs = cross_state.signal(ex_ns);
                                let warm = tcn.is_warm();
                                for ag in &mut agents {
                                    ag.on_cross_event(ex_ns, b, tcn_sig_bps, cs, warm);
                                }
                            }
                        }
                        continue;
                    }
                    if sym != spec.symbol {
                        continue;
                    }
                    let Some(snap) = compute_book_snap(book, spec.depth_levels) else {
                        continue;
                    };
                    if ex_ns < spec.coverage_start_ns {
                        cur_snap = Some(snap);
                        continue;
                    }

                    // Drain trades strictly before this L3 event
                    while let Some(tr) = trades.front() {
                        if tr.ts_ns < ex_ns {
                            let tr = trades.pop_front().unwrap();
                            v3.on_trade(&tr);
                            if tr.ts_ns >= spec.start_ns
                                && let Some(ref b) = cur_snap
                            {
                                for ag in &mut agents {
                                    ag.on_trade(&tr, b);
                                }
                            }
                        } else {
                            break;
                        }
                    }

                    // Advance 100ms StreamingTcn16 grid up to ex_ns
                    while next_grid < ex_ns && next_grid < spec.end_ns {
                        if let Some(ref b) = cur_snap {
                            let feats = v3.sample_features(next_grid, b, ex_ns);
                            let out = tcn.step(&feats);
                            // Combined 1s + 5s TCN prediction in bps
                            tcn_sig_bps = 0.5 * (out[1] as f64 + out[2] as f64) * 10_000.0;
                            cross_state.on_grid_step(b.mid);
                        }
                        next_grid += STEP_NS;
                    }

                    if is_snap {
                        v3.reset();
                        tcn.reset();
                        for ag in &mut agents {
                            ag.reset_on_gap();
                        }
                    }
                    v3.on_book(ex_ns, if is_snap { None } else { cur_snap.as_ref() }, &snap);
                    cur_snap = Some(snap);
                    l3_events += 1;

                    if ex_ns >= spec.start_ns {
                        let b = cur_snap.as_ref().unwrap();
                        let cs = cross_state.signal(ex_ns);
                        let warm = tcn.is_warm();
                        for ag in &mut agents {
                            ag.on_book_event(ex_ns, b, tcn_sig_bps, cs, warm);
                        }
                    }
                }
            }
        }
    }

    let out = serde_json::json!({
        "symbol": spec.symbol,
        "l3_events": l3_events,
        "trades_loaded": total_trades,
        "elapsed_ms": started.elapsed().as_millis(),
        "results": agents.iter().map(|a| a.report()).collect::<Vec<_>>(),
    });
    println!("{}", serde_json::to_string_pretty(&out)?);
    Ok(())
}
