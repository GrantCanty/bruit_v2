//! 1-Command Execution Realism POC (Track 2 — Phase 0).
//!
//! Compares the same market-making strategy on a bundled CRC32-verified L3 +
//! public trade + asynchronous cross-asset signal fixture across three regimes:
//!   1. Naive backtest (fill-on-touch, 0 us latency, flat 0 bps fee)
//!   2. Realistic L3 (FIFO queue, 200 us +/- 25 us cancel-race, DynamicFeeAccount)
//!   3. Causal cross-signal + inventory skew (RiskManager + async signal)
//!
//! Usage:
//!   cargo run --release --manifest-path rust/Cargo.toml -p bruit-core --example execution_realism_poc

use bruit_core::{
    execution::{DynamicFeeAccount, FillEvent, FillMode, LatencyModel, QuoteLifecycle, QuoteSide},
    l3::{OrderBook, Side},
    risk::{RiskConfig, RiskDecision, RiskManager},
};
use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::{
    collections::{BTreeMap, VecDeque},
    env,
    fs::File,
    io::{BufRead, BufReader, Read},
    path::{Path, PathBuf},
    time::Instant,
};

const BLOCK_NS: i64 = 60_000_000_000; // 60s blocks for block-bootstrap CI
const BOOTSTRAP_REPS: usize = 2_000;
const ORDER_QTY: f64 = 0.1;

#[derive(Deserialize)]
struct RawRecord {
    kind: String,
    #[allow(dead_code)]
    exchange_ns: i64,
    received_ns: i64,
    payload: Option<Box<RawValue>>,
    price: Option<f64>,
    qty: Option<f64>,
    alpha_bps: Option<f64>,
    vol_bps: Option<f64>,
}

enum StreamRecord {
    L3 {
        received_ns: i64,
        payload: Box<RawValue>,
    },
    Trade {
        received_ns: i64,
        price: f64,
        qty: f64,
    },
    Signal {
        received_ns: i64,
        alpha_bps: f64,
        vol_bps: f64,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Regime {
    Naive,
    RealisticL3,
    CausalCrossRisk,
}

impl Regime {
    fn label(self) -> &'static str {
        match self {
            Regime::Naive => "1. Naive Backtest",
            Regime::RealisticL3 => "2. Realistic L3",
            Regime::CausalCrossRisk => "3. Causal Signal + Risk",
        }
    }
}

struct PendingMarkout {
    due_ns: i64,
    side: QuoteSide,
    fill_price: f64,
}

struct MarkoutTracker {
    horizon_ns: i64,
    queue: VecDeque<PendingMarkout>,
    sum_bps: f64,
    count: u64,
}

impl MarkoutTracker {
    fn new(horizon_ns: i64) -> Self {
        Self {
            horizon_ns,
            queue: VecDeque::new(),
            sum_bps: 0.0,
            count: 0,
        }
    }

    fn record_fill(&mut self, fill: &FillEvent) {
        self.queue.push_back(PendingMarkout {
            due_ns: fill.fill_ns + self.horizon_ns,
            side: fill.side,
            fill_price: fill.price,
        });
    }

    fn resolve_until(&mut self, now_ns: i64, mid_price: f64) {
        while let Some(front) = self.queue.front() {
            if front.due_ns > now_ns {
                break;
            }
            let item = self.queue.pop_front().expect("front checked");
            let sign = match item.side {
                QuoteSide::Bid => 1.0,
                QuoteSide::Ask => -1.0,
            };
            let mk_bps = sign * (mid_price - item.fill_price) / item.fill_price * 10_000.0;
            self.sum_bps += mk_bps;
            self.count += 1;
        }
    }

    fn mean_bps(&self) -> f64 {
        if self.count == 0 {
            0.0
        } else {
            self.sum_bps / self.count as f64
        }
    }
}

#[derive(Serialize)]
struct RegimeResult {
    label: &'static str,
    fills: u64,
    cancel_win_pct: f64,
    mk_100ms_bps: f64,
    mk_1s_bps: f64,
    mk_5s_bps: f64,
    net_pnl_usd: f64,
    ci_95_low: f64,
    ci_95_high: f64,
    ticks_per_sec: f64,
    fees_usd: f64,
    tier_transitions: usize,
    ending_tier: String,
}

#[derive(Serialize)]
struct PocReport {
    fixture: String,
    events: usize,
    latency_us: i64,
    jitter_us: i64,
    provenance_note: &'static str,
    regimes: Vec<RegimeResult>,
}

fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

fn block_bootstrap_ci(block_pnls: &[f64]) -> (f64, f64) {
    if block_pnls.is_empty() {
        return (0.0, 0.0);
    }
    let n = block_pnls.len();
    let mut rng = 0x517c_c1b7_2722_0a95_u64;
    let mut totals = Vec::with_capacity(BOOTSTRAP_REPS);
    for _ in 0..BOOTSTRAP_REPS {
        let mut sum = 0.0;
        for _ in 0..n {
            let idx = (splitmix64(&mut rng) as usize) % n;
            sum += block_pnls[idx];
        }
        totals.push(sum);
    }
    totals.sort_by(|a, b| a.total_cmp(b));
    let lo_idx = ((BOOTSTRAP_REPS as f64) * 0.025).floor() as usize;
    let hi_idx = ((BOOTSTRAP_REPS as f64) * 0.975).ceil() as usize;
    (
        totals[lo_idx.min(BOOTSTRAP_REPS - 1)],
        totals[hi_idx.min(BOOTSTRAP_REPS - 1)],
    )
}

fn open_fixture(path: &Path) -> Result<Vec<StreamRecord>, Box<dyn std::error::Error>> {
    let file = File::open(path)?;
    let reader: Box<dyn Read> = if path.extension().and_then(|e| e.to_str()) == Some("zst") {
        Box::new(ruzstd::StreamingDecoder::new(BufReader::new(file))?)
    } else {
        Box::new(file)
    };
    let buf = BufReader::new(reader);
    let mut records = Vec::new();
    for line in buf.lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let raw: RawRecord = serde_json::from_str(&line)?;
        let rec = match raw.kind.as_str() {
            "l3" => StreamRecord::L3 {
                received_ns: raw.received_ns,
                payload: raw.payload.ok_or("missing l3 payload")?,
            },
            "trade" => StreamRecord::Trade {
                received_ns: raw.received_ns,
                price: raw.price.ok_or("missing trade price")?,
                qty: raw.qty.ok_or("missing trade qty")?,
            },
            "signal" => StreamRecord::Signal {
                received_ns: raw.received_ns,
                alpha_bps: raw.alpha_bps.ok_or("missing signal alpha_bps")?,
                vol_bps: raw.vol_bps.ok_or("missing signal vol_bps")?,
            },
            other => return Err(format!("unknown record kind: {other}").into()),
        };
        records.push(rec);
    }
    Ok(records)
}

fn resolve_default_fixture() -> PathBuf {
    let candidates = [
        PathBuf::from("rust/fixtures/realism_poc_stream.jsonl.zst"),
        PathBuf::from("fixtures/realism_poc_stream.jsonl.zst"),
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../fixtures/realism_poc_stream.jsonl.zst"),
    ];
    for c in &candidates {
        if c.exists() {
            return c.clone();
        }
    }
    candidates[0].clone()
}

#[allow(clippy::too_many_arguments)]
fn record_fill(
    regime: Regime,
    fill: FillEvent,
    cancel_pending: &mut bool,
    account: &mut DynamicFeeAccount,
    risk: &mut RiskManager,
    pos_tracker: &mut RiskManager,
    mk_100ms: &mut MarkoutTracker,
    mk_1s: &mut MarkoutTracker,
    mk_5s: &mut MarkoutTracker,
    fills: &mut u64,
    cancels_lost: &mut u64,
) {
    *fills += 1;
    if fill.lost_cancel_race {
        *cancels_lost += 1;
    }
    *cancel_pending = false;

    let notional = fill.price * fill.qty;
    let fee_usd = match regime {
        Regime::Naive => 0.0,
        Regime::RealisticL3 | Regime::CausalCrossRisk => {
            account.record_fill(fill.fill_ns, notional, true, 0.0)
        }
    };

    if regime == Regime::CausalCrossRisk {
        risk.on_fill(&fill, fee_usd);
    } else {
        pos_tracker.on_fill(&fill, fee_usd);
    }
    mk_100ms.record_fill(&fill);
    mk_1s.record_fill(&fill);
    mk_5s.record_fill(&fill);
}

fn run_regime(
    records: &[StreamRecord],
    regime: Regime,
    latency_ns: i64,
    jitter_ns: i64,
) -> Result<RegimeResult, Box<dyn std::error::Error>> {
    let t_start = Instant::now();
    let mut book = OrderBook::new("BTC/USD", 100)?;

    let latency = match regime {
        Regime::Naive => LatencyModel::zero(),
        Regime::RealisticL3 | Regime::CausalCrossRisk => {
            LatencyModel::with_jitter(latency_ns, jitter_ns, 42)
        }
    };
    let mut bid_ql = QuoteLifecycle::new(FillMode::FifoQueue, latency);
    let mut ask_ql = QuoteLifecycle::new(FillMode::FifoQueue, latency);

    let mut account = DynamicFeeAccount::kraken_pro(50_000.0, 9_950_000.0);
    let mut risk = RiskManager::new(RiskConfig {
        max_inventory_units: 0.5,
        max_notional_usd: 50_000.0,
        max_hold_ns: 0,
        max_drawdown_usd: 500.0,
        max_volatility_bps: 25.0,
        inventory_skew_bps_per_unit: 4.0,
        order_size_units: ORDER_QTY,
    });

    // Separate lightweight position tracker for Regimes 1 & 2 (same MTM math)
    let mut pos_tracker = RiskManager::new(RiskConfig {
        max_inventory_units: 100.0,
        max_notional_usd: 10_000_000.0,
        max_hold_ns: 0,
        max_drawdown_usd: 0.0,
        max_volatility_bps: 0.0,
        inventory_skew_bps_per_unit: 0.0,
        order_size_units: ORDER_QTY,
    });

    let mut mk_100ms = MarkoutTracker::new(100_000_000);
    let mut mk_1s = MarkoutTracker::new(1_000_000_000);
    let mut mk_5s = MarkoutTracker::new(5_000_000_000);

    let mut fills: u64 = 0;
    let mut cancels_won: u64 = 0;
    let mut cancels_lost: u64 = 0;
    let mut bid_cancel_pending = false;
    let mut ask_cancel_pending = false;

    let mut latest_alpha_bps = 0.0_f64;
    let mut latest_vol_bps = 8.0_f64;
    let mut last_mid = 45_000.0_f64;

    let mut block_pnl_map: BTreeMap<i64, f64> = BTreeMap::new();
    let mut prev_total_pnl = 0.0_f64;

    for rec in records {
        let now_ns = match rec {
            StreamRecord::L3 { received_ns, .. }
            | StreamRecord::Trade { received_ns, .. }
            | StreamRecord::Signal { received_ns, .. } => *received_ns,
        };

        // Check if any pending cancel completed cleanly before this event
        bid_ql.advance_time(now_ns);
        if bid_cancel_pending && bid_ql.active_order().is_none() {
            cancels_won += 1;
            bid_cancel_pending = false;
        }
        ask_ql.advance_time(now_ns);
        if ask_cancel_pending && ask_ql.active_order().is_none() {
            cancels_won += 1;
            ask_cancel_pending = false;
        }

        match rec {
            StreamRecord::L3 { payload, .. } => {
                book.process(payload.get().as_bytes())?;
            }
            StreamRecord::Trade { price, qty, .. } => {
                if let Some(fill) = bid_ql.on_trade(now_ns, *price, *qty) {
                    record_fill(
                        regime,
                        fill,
                        &mut bid_cancel_pending,
                        &mut account,
                        &mut risk,
                        &mut pos_tracker,
                        &mut mk_100ms,
                        &mut mk_1s,
                        &mut mk_5s,
                        &mut fills,
                        &mut cancels_lost,
                    );
                }
                if let Some(fill) = ask_ql.on_trade(now_ns, *price, *qty) {
                    record_fill(
                        regime,
                        fill,
                        &mut ask_cancel_pending,
                        &mut account,
                        &mut risk,
                        &mut pos_tracker,
                        &mut mk_100ms,
                        &mut mk_1s,
                        &mut mk_5s,
                        &mut fills,
                        &mut cancels_lost,
                    );
                }
            }
            StreamRecord::Signal {
                alpha_bps, vol_bps, ..
            } => {
                if regime == Regime::CausalCrossRisk {
                    latest_alpha_bps = *alpha_bps;
                    latest_vol_bps = *vol_bps;
                }
            }
        }

        if let (Some(best_bid), Some(best_ask)) = (book.best_bid(), book.best_ask()) {
            let bid_px = best_bid.price.to_f64().unwrap_or(last_mid);
            let ask_px = best_ask.price.to_f64().unwrap_or(last_mid);
            let bid_l1_qty = best_bid.quantity.to_f64().unwrap_or(0.0);
            let ask_l1_qty = best_ask.quantity.to_f64().unwrap_or(0.0);
            last_mid = 0.5 * (bid_px + ask_px);

            mk_100ms.resolve_until(now_ns, last_mid);
            mk_1s.resolve_until(now_ns, last_mid);
            mk_5s.resolve_until(now_ns, last_mid);

            // Record per-block MTM PnL attribution
            let cur_pnl = if regime == Regime::CausalCrossRisk {
                risk.total_pnl_usd(last_mid)
            } else {
                pos_tracker.total_pnl_usd(last_mid)
            };
            let blk = now_ns / BLOCK_NS;
            *block_pnl_map.entry(blk).or_insert(0.0) += cur_pnl - prev_total_pnl;
            prev_total_pnl = cur_pnl;

            // Detect L1 liquidity collapse (only visible on L3 book update)
            let bid_collapse = bid_l1_qty < 0.08;
            let ask_collapse = ask_l1_qty < 0.08;

            let (mut want_bid, mut want_ask, shift_bps, size_units) =
                if regime == Regime::CausalCrossRisk {
                    match risk.evaluate(now_ns, last_mid, latest_vol_bps) {
                        RiskDecision::Quote {
                            bid_allowed,
                            ask_allowed,
                            reservation_shift_bps,
                            size_units,
                        } => (bid_allowed, ask_allowed, reservation_shift_bps, size_units),
                        RiskDecision::Flatten { side, qty, .. } => {
                            let flatten_px = match side {
                                QuoteSide::Bid => ask_px,
                                QuoteSide::Ask => bid_px,
                            };
                            let fill = FillEvent {
                                order_id: 0,
                                side,
                                price: flatten_px,
                                qty,
                                fill_ns: now_ns,
                                lost_cancel_race: false,
                            };
                            let fee_usd = account.record_fill(now_ns, flatten_px * qty, false, 0.0);
                            risk.on_fill(&fill, fee_usd);
                            mk_100ms.record_fill(&fill);
                            mk_1s.record_fill(&fill);
                            mk_5s.record_fill(&fill);
                            fills += 1;
                            (false, false, 0.0, ORDER_QTY)
                        }
                        RiskDecision::Halt { .. } => (false, false, 0.0, ORDER_QTY),
                    }
                } else {
                    (true, true, 0.0, ORDER_QTY)
                };

            // Toxic directional protection:
            // - Regimes 1 & 2 react to L1 collapse on the book.
            // - Regime 3 also reacts causally to the async cross-signal.
            if bid_collapse || (regime == Regime::CausalCrossRisk && latest_alpha_bps <= -2.0) {
                want_bid = false;
            }
            if ask_collapse || (regime == Regime::CausalCrossRisk && latest_alpha_bps >= 2.0) {
                want_ask = false;
            }

            // Apply RiskManager reservation skew: when holding long inventory (shift_bps < 0),
            // back off the bid by 1 tick ($0.5) and keep ask at best_ask; vice versa for short.
            let target_bid_px = if shift_bps < -0.2 {
                bid_px - 0.5
            } else {
                bid_px
            };
            let target_ask_px = if shift_bps > 0.2 {
                ask_px + 0.5
            } else {
                ask_px
            };

            let bid_queue_ahead = match regime {
                Regime::Naive => 0.0,
                Regime::RealisticL3 | Regime::CausalCrossRisk => {
                    let q = book
                        .orders(Side::Bid, best_bid.price)
                        .map(|orders| {
                            orders
                                .iter()
                                .map(|o| o.quantity.to_f64().unwrap_or(0.0))
                                .sum::<f64>()
                        })
                        .unwrap_or(bid_l1_qty);
                    q.max(0.0)
                }
            };
            let ask_queue_ahead = match regime {
                Regime::Naive => 0.0,
                Regime::RealisticL3 | Regime::CausalCrossRisk => {
                    let q = book
                        .orders(Side::Ask, best_ask.price)
                        .map(|orders| {
                            orders
                                .iter()
                                .map(|o| o.quantity.to_f64().unwrap_or(0.0))
                                .sum::<f64>()
                        })
                        .unwrap_or(ask_l1_qty);
                    q.max(0.0)
                }
            };

            // Manage Bid Quote
            if !want_bid {
                if bid_ql.request_cancel(now_ns) {
                    if bid_ql.active_order().is_none() {
                        cancels_won += 1;
                    } else {
                        bid_cancel_pending = true;
                    }
                }
            } else if let Some(active) = bid_ql.active_order() {
                if (active.price - target_bid_px).abs() > 0.2 && bid_ql.request_cancel(now_ns) {
                    if bid_ql.active_order().is_none() {
                        cancels_won += 1;
                    } else {
                        bid_cancel_pending = true;
                    }
                }
            } else {
                bid_ql.submit(
                    now_ns,
                    QuoteSide::Bid,
                    target_bid_px,
                    size_units,
                    bid_queue_ahead,
                );
            }

            // Manage Ask Quote
            if !want_ask {
                if ask_ql.request_cancel(now_ns) {
                    if ask_ql.active_order().is_none() {
                        cancels_won += 1;
                    } else {
                        ask_cancel_pending = true;
                    }
                }
            } else if let Some(active) = ask_ql.active_order() {
                if (active.price - target_ask_px).abs() > 0.2 && ask_ql.request_cancel(now_ns) {
                    if ask_ql.active_order().is_none() {
                        cancels_won += 1;
                    } else {
                        ask_cancel_pending = true;
                    }
                }
            } else {
                ask_ql.submit(
                    now_ns,
                    QuoteSide::Ask,
                    target_ask_px,
                    size_units,
                    ask_queue_ahead,
                );
            }
        }
    }

    let elapsed_s = t_start.elapsed().as_secs_f64().max(1e-9);
    let ticks_per_sec = records.len() as f64 / elapsed_s;

    let net_pnl_usd = if regime == Regime::CausalCrossRisk {
        risk.total_pnl_usd(last_mid)
    } else {
        pos_tracker.total_pnl_usd(last_mid)
    };

    let total_races = cancels_won + cancels_lost;
    let cancel_win_pct = if total_races > 0 {
        100.0 * cancels_won as f64 / total_races as f64
    } else {
        100.0
    };

    let block_pnls: Vec<f64> = block_pnl_map.values().copied().collect();
    let (ci_95_low, ci_95_high) = block_bootstrap_ci(&block_pnls);

    let acct_summary = account.summary();
    let fees_usd = if regime == Regime::Naive {
        0.0
    } else {
        acct_summary.fees_usd
    };

    Ok(RegimeResult {
        label: regime.label(),
        fills,
        cancel_win_pct,
        mk_100ms_bps: mk_100ms.mean_bps(),
        mk_1s_bps: mk_1s.mean_bps(),
        mk_5s_bps: mk_5s.mean_bps(),
        net_pnl_usd,
        ci_95_low,
        ci_95_high,
        ticks_per_sec,
        fees_usd,
        tier_transitions: acct_summary.tier_transitions,
        ending_tier: acct_summary.ending_tier,
    })
}

fn print_usage() {
    println!(
        "Usage: execution_realism_poc [OPTIONS]\n\
         \n\
         Options:\n\
         \x20 --fixture <PATH>      Path to .jsonl or .jsonl.zst fixture (default: bundled fixture)\n\
         \x20 --latency-us <INT>    One-way base latency in microseconds for Regimes 2 & 3 (default: 200)\n\
         \x20 --jitter-us <INT>     Symmetric +/- jitter in microseconds for Regimes 2 & 3 (default: 25)\n\
         \x20 --json                Output machine-readable JSON report instead of ASCII table\n\
         \x20 -h, --help            Print this help message"
    );
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().collect();
    if args.iter().any(|a| a == "-h" || a == "--help") {
        print_usage();
        return Ok(());
    }

    let mut fixture_path = resolve_default_fixture();
    let mut latency_us: i64 = 200;
    let mut jitter_us: i64 = 25;
    let mut json_output = false;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--fixture" => {
                i += 1;
                fixture_path = PathBuf::from(args.get(i).ok_or("missing path after --fixture")?);
            }
            "--latency-us" => {
                i += 1;
                latency_us = args
                    .get(i)
                    .ok_or("missing value after --latency-us")?
                    .parse()?;
                if latency_us < 0 {
                    return Err("--latency-us must be non-negative".into());
                }
            }
            "--jitter-us" => {
                i += 1;
                jitter_us = args
                    .get(i)
                    .ok_or("missing value after --jitter-us")?
                    .parse()?;
                if jitter_us < 0 {
                    return Err("--jitter-us must be non-negative".into());
                }
            }
            "--json" => {
                json_output = true;
            }
            other => {
                return Err(format!("unknown argument: {other} (use --help)").into());
            }
        }
        i += 1;
    }

    let latency_ns = latency_us.saturating_mul(1_000);
    let jitter_ns = jitter_us.saturating_mul(1_000);
    let provenance_note = "Bundled fixture is synthetic CRC32-verified L3 + trade + async-signal data for execution-realism demonstration (not live exchange alpha).";

    let records = open_fixture(&fixture_path)?;
    let results = vec![
        run_regime(&records, Regime::Naive, latency_ns, jitter_ns)?,
        run_regime(&records, Regime::RealisticL3, latency_ns, jitter_ns)?,
        run_regime(&records, Regime::CausalCrossRisk, latency_ns, jitter_ns)?,
    ];

    if json_output {
        let report = PocReport {
            fixture: fixture_path.display().to_string(),
            events: records.len(),
            latency_us,
            jitter_us,
            provenance_note,
            regimes: results,
        };
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }

    println!(
        "Bruit v2 — Execution Realism POC | Fixture: {} ({} events, latency={}us +/- {}us)",
        fixture_path.display(),
        records.len(),
        latency_us,
        jitter_us
    );
    println!();

    println!(
        "{:<25} | {:>5} | {:>10} | {:>10} | {:>8} | {:>8} | {:>9} | {:>21} | {:>10}",
        "Regime",
        "Fills",
        "Cancel-Win",
        "100ms Mk",
        "1s Mk",
        "5s Mk",
        "Net PnL",
        "95% Block-Boot CI",
        "Ticks/sec"
    );
    println!("{}", "-".repeat(126));

    for r in &results {
        let ci_str = format!("[{:+.1}, {:+.1}]", r.ci_95_low, r.ci_95_high);
        println!(
            "{:<25} | {:>5} | {:>9.1}% | {:>+8.2}bp | {:>+6.2}bp | {:>+6.2}bp | {:>+8.2}$ | {:>21} | {:>10.0}",
            r.label,
            r.fills,
            r.cancel_win_pct,
            r.mk_100ms_bps,
            r.mk_1s_bps,
            r.mk_5s_bps,
            r.net_pnl_usd,
            ci_str,
            r.ticks_per_sec
        );
    }

    println!();
    println!(
        "DynamicFeeAccount (Regime 2): fees=${:.2}, ending_tier={}, transitions={}",
        results[1].fees_usd, results[1].ending_tier, results[1].tier_transitions
    );
    println!(
        "DynamicFeeAccount (Regime 3): fees=${:.2}, ending_tier={}, transitions={}",
        results[2].fees_usd, results[2].ending_tier, results[2].tier_transitions
    );
    println!("Note: {provenance_note}");

    Ok(())
}
