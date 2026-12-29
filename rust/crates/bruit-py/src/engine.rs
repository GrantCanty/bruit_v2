//! Native-speed Rust backtest engine with a generic Python strategy callback.
//!
//! Keeps exact L3/MBO book reconstruction, FIFO queue tracking, cancel-race
//! simulation, dynamic fee tiers, multi-horizon markout TCA, and Layer-3 risk
//! inside Rust while letting Python researchers plug in arbitrary models or rules.

use crate::{
    PyDynamicFeeAccount, PyFillEvent, PyLatencyModel, PyLatencyProfile, PyRiskConfig,
    parse_fill_mode,
};
use bruit_core::{
    databento::{DbnMboReader, F_LAST, FIXED_PRICE_SCALE, MboAction, MboBook, MboSide},
    execution::{
        DynamicFeeAccount, FillEvent, FillMode, LatencyModel, LatencyProfile, QuoteLifecycle,
        QuoteSide, round_to_tick,
    },
    l3::{OrderBook, Side},
    risk::{RiskConfig, RiskDecision, RiskManager},
};
use pyo3::{
    exceptions::{PyIOError, PyValueError},
    prelude::*,
    types::PyDict,
};
use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::{
    collections::{BTreeMap, VecDeque},
    fs::File,
    io::{BufRead, BufReader, Read},
    path::Path,
    time::Instant,
};

const DEFAULT_MARKOUT_HORIZONS_NS: [i64; 4] =
    [100_000_000, 1_000_000_000, 5_000_000_000, 30_000_000_000];
const BLOCK_15M_NS: i64 = 900_000_000_000;

#[derive(Debug, Clone, Deserialize)]
struct ExternalEvent {
    received_ns: i64,
    #[serde(default)]
    exchange_ns: i64,
    #[serde(default = "default_ext_stream", alias = "kind")]
    stream: String,
    alpha_bps: Option<f64>,
    vol_bps: Option<f64>,
}

fn default_ext_stream() -> String {
    "external".to_string()
}

#[derive(Deserialize)]
struct RawJsonlRecord {
    kind: String,
    #[serde(default)]
    exchange_ns: i64,
    received_ns: i64,
    payload: Option<Box<RawValue>>,
    price: Option<f64>,
    qty: Option<f64>,
    alpha_bps: Option<f64>,
    vol_bps: Option<f64>,
}

struct PendingMarkout {
    due_ns: i64,
    side: QuoteSide,
    fill_price: f64,
}

struct MarkoutTracker {
    label: String,
    horizon_ns: i64,
    queue: VecDeque<PendingMarkout>,
    sum_bps: f64,
    count: u64,
}

impl MarkoutTracker {
    fn new(horizon_ns: i64) -> Self {
        Self {
            label: format_horizon(horizon_ns),
            horizon_ns,
            queue: VecDeque::new(),
            sum_bps: 0.0,
            count: 0,
        }
    }

    fn record_fill(&mut self, fill: &FillEvent) {
        self.queue.push_back(PendingMarkout {
            due_ns: fill.fill_ns.saturating_add(self.horizon_ns),
            side: fill.side,
            fill_price: fill.price,
        });
    }

    fn resolve_until(&mut self, now_ns: i64, mid_price: f64) {
        if mid_price <= 0.0 {
            return;
        }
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

fn format_horizon(ns: i64) -> String {
    if ns >= 1_000_000_000 && ns % 1_000_000_000 == 0 {
        format!("{}s", ns / 1_000_000_000)
    } else if ns >= 1_000_000 && ns % 1_000_000 == 0 {
        format!("{}ms", ns / 1_000_000)
    } else if ns >= 1_000 && ns % 1_000 == 0 {
        format!("{}us", ns / 1_000)
    } else {
        format!("{ns}ns")
    }
}

/// Snapshot of current causal market, book, signal, and risk state passed to Python strategy callbacks.
#[pyclass(name = "MarketState")]
#[derive(Debug, Clone)]
pub struct PyMarketState {
    #[pyo3(get)]
    pub ts_ns: i64,
    #[pyo3(get)]
    pub exchange_ts_ns: i64,
    #[pyo3(get)]
    pub event_kind: String,
    #[pyo3(get)]
    pub best_bid: f64,
    #[pyo3(get)]
    pub best_bid_qty: f64,
    #[pyo3(get)]
    pub best_ask: f64,
    #[pyo3(get)]
    pub best_ask_qty: f64,
    #[pyo3(get)]
    pub mid_price: f64,
    #[pyo3(get)]
    pub spread_bps: f64,
    #[pyo3(get)]
    pub imbalance: f64,
    #[pyo3(get)]
    pub inventory_units: f64,
    #[pyo3(get)]
    pub total_pnl_usd: f64,
    #[pyo3(get)]
    pub active_bid_price: Option<f64>,
    #[pyo3(get)]
    pub active_ask_price: Option<f64>,
    #[pyo3(get)]
    pub alpha_bps: f64,
    #[pyo3(get)]
    pub vol_bps: f64,
    #[pyo3(get)]
    pub bid_allowed: bool,
    #[pyo3(get)]
    pub ask_allowed: bool,
    #[pyo3(get)]
    pub reservation_shift_bps: f64,
    #[pyo3(get)]
    pub risk_size_units: f64,
}

#[pymethods]
impl PyMarketState {
    fn __repr__(&self) -> String {
        format!(
            "MarketState(ts_ns={}, mid={:.4}, spread_bps={:.2}, imb={:.3}, inv={:.4}, alpha_bps={:.2})",
            self.ts_ns,
            self.mid_price,
            self.spread_bps,
            self.imbalance,
            self.inventory_units,
            self.alpha_bps
        )
    }
}

#[derive(Debug, Clone)]
enum ActionKind {
    Hold,
    CancelAll,
    Quote {
        bid_price: Option<f64>,
        ask_price: Option<f64>,
        bid_qty: Option<f64>,
        ask_qty: Option<f64>,
    },
}

/// Desired quoting action returned by a Python strategy callback.
#[pyclass(name = "QuoteAction")]
#[derive(Debug, Clone)]
pub struct PyQuoteAction {
    kind: ActionKind,
}

#[pymethods]
impl PyQuoteAction {
    /// Keep current resting quotes unchanged.
    #[staticmethod]
    fn hold() -> Self {
        Self {
            kind: ActionKind::Hold,
        }
    }

    /// Request cancellation of all active resting quotes.
    #[staticmethod]
    fn cancel_all() -> Self {
        Self {
            kind: ActionKind::CancelAll,
        }
    }

    /// Set desired passive bid/ask prices and optional sizes (`None` cancels that side).
    #[staticmethod]
    #[pyo3(signature = (bid_price = None, ask_price = None, bid_qty = None, ask_qty = None))]
    fn quote(
        bid_price: Option<f64>,
        ask_price: Option<f64>,
        bid_qty: Option<f64>,
        ask_qty: Option<f64>,
    ) -> Self {
        Self {
            kind: ActionKind::Quote {
                bid_price,
                ask_price,
                bid_qty,
                ask_qty,
            },
        }
    }

    fn __repr__(&self) -> String {
        format!("QuoteAction({:?})", self.kind)
    }
}

fn parse_strategy_action(obj: &Bound<'_, PyAny>) -> PyResult<ActionKind> {
    if obj.is_none() {
        return Ok(ActionKind::Hold);
    }
    if let Ok(action) = obj.extract::<PyRef<'_, PyQuoteAction>>() {
        return Ok(action.kind.clone());
    }
    if let Ok(dict) = obj.cast::<PyDict>() {
        let kind_str: String = match dict.get_item("action")? {
            Some(v) => v.extract()?,
            None => "quote".to_string(),
        };
        return match kind_str.to_ascii_lowercase().as_str() {
            "hold" => Ok(ActionKind::Hold),
            "cancel" | "cancel_all" => Ok(ActionKind::CancelAll),
            "quote" => {
                let bid_price = dict
                    .get_item("bid_price")?
                    .map(|v| v.extract::<Option<f64>>())
                    .transpose()?
                    .flatten();
                let ask_price = dict
                    .get_item("ask_price")?
                    .map(|v| v.extract::<Option<f64>>())
                    .transpose()?
                    .flatten();
                let bid_qty = dict
                    .get_item("bid_qty")?
                    .map(|v| v.extract::<Option<f64>>())
                    .transpose()?
                    .flatten();
                let ask_qty = dict
                    .get_item("ask_qty")?
                    .map(|v| v.extract::<Option<f64>>())
                    .transpose()?
                    .flatten();
                Ok(ActionKind::Quote {
                    bid_price,
                    ask_price,
                    bid_qty,
                    ask_qty,
                })
            }
            other => Err(PyValueError::new_err(format!(
                "invalid action '{other}'; expected 'hold', 'cancel_all', or 'quote'"
            ))),
        };
    }
    Err(PyValueError::new_err(
        "strategy callback must return None, QuoteAction, or dict",
    ))
}

#[derive(Debug, Clone, Serialize)]
struct BacktestSummaryPayload {
    events_processed: u64,
    callbacks_invoked: u64,
    fills: u64,
    passive_fills: u64,
    cancel_race_lost_fills: u64,
    flatten_fills: u64,
    cancel_requests: u64,
    lost_cancel_races: u64,
    cancel_win_pct: f64,
    gross_pnl_usd: f64,
    passive_realized_pnl_usd: f64,
    cancel_race_lost_realized_pnl_usd: f64,
    flatten_realized_pnl_usd: f64,
    unrealized_pnl_usd: f64,
    fees_usd: f64,
    net_pnl_usd: f64,
    ending_equity_usd: f64,
    ending_inventory_units: f64,
    max_drawdown_usd: f64,
    maker_volume_usd: f64,
    taker_volume_usd: f64,
    ending_tier: String,
    tier_transitions: usize,
    markouts_bps: BTreeMap<String, f64>,
    block_bootstrap_ci_95_usd: [f64; 2],
    block_bootstrap_p_value: f64,
    elapsed_sec: f64,
    events_per_sec: f64,
}

/// Structured output returned by `BacktestEngine.run_jsonl` and `BacktestEngine.run_dbn`.
#[pyclass(name = "BacktestResult")]
#[derive(Debug, Clone)]
pub struct PyBacktestResult {
    payload: BacktestSummaryPayload,
    fills_list: Vec<FillEvent>,
}

#[pymethods]
impl PyBacktestResult {
    #[getter]
    fn events_processed(&self) -> u64 {
        self.payload.events_processed
    }

    #[getter]
    fn callbacks_invoked(&self) -> u64 {
        self.payload.callbacks_invoked
    }

    #[getter]
    fn fills(&self) -> u64 {
        self.payload.fills
    }

    #[getter]
    fn passive_fills(&self) -> u64 {
        self.payload.passive_fills
    }

    #[getter]
    fn cancel_race_lost_fills(&self) -> u64 {
        self.payload.cancel_race_lost_fills
    }

    #[getter]
    fn flatten_fills(&self) -> u64 {
        self.payload.flatten_fills
    }

    #[getter]
    fn cancel_requests(&self) -> u64 {
        self.payload.cancel_requests
    }

    #[getter]
    fn lost_cancel_races(&self) -> u64 {
        self.payload.lost_cancel_races
    }

    #[getter]
    fn cancel_win_pct(&self) -> f64 {
        self.payload.cancel_win_pct
    }

    #[getter]
    fn gross_pnl_usd(&self) -> f64 {
        self.payload.gross_pnl_usd
    }

    #[getter]
    fn passive_realized_pnl_usd(&self) -> f64 {
        self.payload.passive_realized_pnl_usd
    }

    #[getter]
    fn cancel_race_lost_realized_pnl_usd(&self) -> f64 {
        self.payload.cancel_race_lost_realized_pnl_usd
    }

    #[getter]
    fn flatten_realized_pnl_usd(&self) -> f64 {
        self.payload.flatten_realized_pnl_usd
    }

    #[getter]
    fn unrealized_pnl_usd(&self) -> f64 {
        self.payload.unrealized_pnl_usd
    }

    #[getter]
    fn maker_volume_usd(&self) -> f64 {
        self.payload.maker_volume_usd
    }

    #[getter]
    fn taker_volume_usd(&self) -> f64 {
        self.payload.taker_volume_usd
    }

    #[getter]
    fn block_bootstrap_ci_95_usd(&self) -> [f64; 2] {
        self.payload.block_bootstrap_ci_95_usd
    }

    #[getter]
    fn block_bootstrap_p_value(&self) -> f64 {
        self.payload.block_bootstrap_p_value
    }

    #[getter]
    fn fees_usd(&self) -> f64 {
        self.payload.fees_usd
    }

    #[getter]
    fn net_pnl_usd(&self) -> f64 {
        self.payload.net_pnl_usd
    }

    #[getter]
    fn ending_equity_usd(&self) -> f64 {
        self.payload.ending_equity_usd
    }

    #[getter]
    fn ending_inventory_units(&self) -> f64 {
        self.payload.ending_inventory_units
    }

    #[getter]
    fn max_drawdown_usd(&self) -> f64 {
        self.payload.max_drawdown_usd
    }

    #[getter]
    fn ending_tier(&self) -> &str {
        &self.payload.ending_tier
    }

    #[getter]
    fn tier_transitions(&self) -> usize {
        self.payload.tier_transitions
    }

    #[getter]
    fn markouts_bps(&self) -> BTreeMap<String, f64> {
        self.payload.markouts_bps.clone()
    }

    #[getter]
    fn elapsed_sec(&self) -> f64 {
        self.payload.elapsed_sec
    }

    #[getter]
    fn events_per_sec(&self) -> f64 {
        self.payload.events_per_sec
    }

    #[getter]
    fn fill_events(&self) -> Vec<PyFillEvent> {
        self.fills_list
            .iter()
            .copied()
            .map(|inner| PyFillEvent { inner })
            .collect()
    }

    fn to_dict<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let dict = PyDict::new(py);
        dict.set_item("events_processed", self.payload.events_processed)?;
        dict.set_item("callbacks_invoked", self.payload.callbacks_invoked)?;
        dict.set_item("fills", self.payload.fills)?;
        dict.set_item("passive_fills", self.payload.passive_fills)?;
        dict.set_item(
            "cancel_race_lost_fills",
            self.payload.cancel_race_lost_fills,
        )?;
        dict.set_item("flatten_fills", self.payload.flatten_fills)?;
        dict.set_item("cancel_requests", self.payload.cancel_requests)?;
        dict.set_item("lost_cancel_races", self.payload.lost_cancel_races)?;
        dict.set_item("cancel_win_pct", self.payload.cancel_win_pct)?;
        dict.set_item("gross_pnl_usd", self.payload.gross_pnl_usd)?;
        dict.set_item(
            "passive_realized_pnl_usd",
            self.payload.passive_realized_pnl_usd,
        )?;
        dict.set_item(
            "cancel_race_lost_realized_pnl_usd",
            self.payload.cancel_race_lost_realized_pnl_usd,
        )?;
        dict.set_item(
            "flatten_realized_pnl_usd",
            self.payload.flatten_realized_pnl_usd,
        )?;
        dict.set_item("unrealized_pnl_usd", self.payload.unrealized_pnl_usd)?;
        dict.set_item("fees_usd", self.payload.fees_usd)?;
        dict.set_item("net_pnl_usd", self.payload.net_pnl_usd)?;
        dict.set_item("ending_equity_usd", self.payload.ending_equity_usd)?;
        dict.set_item(
            "ending_inventory_units",
            self.payload.ending_inventory_units,
        )?;
        dict.set_item("max_drawdown_usd", self.payload.max_drawdown_usd)?;
        dict.set_item("maker_volume_usd", self.payload.maker_volume_usd)?;
        dict.set_item("taker_volume_usd", self.payload.taker_volume_usd)?;
        dict.set_item("ending_tier", &self.payload.ending_tier)?;
        dict.set_item("tier_transitions", self.payload.tier_transitions)?;
        dict.set_item("markouts_bps", &self.payload.markouts_bps)?;
        dict.set_item(
            "block_bootstrap_ci_95_usd",
            self.payload.block_bootstrap_ci_95_usd,
        )?;
        dict.set_item(
            "block_bootstrap_p_value",
            self.payload.block_bootstrap_p_value,
        )?;
        dict.set_item("elapsed_sec", self.payload.elapsed_sec)?;
        dict.set_item("events_per_sec", self.payload.events_per_sec)?;
        Ok(dict)
    }

    fn to_json(&self) -> PyResult<String> {
        serde_json::to_string_pretty(&self.payload)
            .map_err(|e| PyValueError::new_err(e.to_string()))
    }

    /// Render a standalone HTML Transaction Cost Analysis (TCA) report.
    fn to_tca_html(&self) -> String {
        render_tca_html(&self.payload)
    }

    /// Write the standalone HTML TCA report (and optional JSON summary) to disk.
    #[pyo3(signature = (html_path, json_path = None))]
    fn save_tca_report(&self, html_path: &str, json_path: Option<&str>) -> PyResult<()> {
        if let Some(parent) = Path::new(html_path).parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).map_err(|e| PyIOError::new_err(e.to_string()))?;
        }
        std::fs::write(html_path, render_tca_html(&self.payload))
            .map_err(|e| PyIOError::new_err(e.to_string()))?;
        if let Some(jp) = json_path {
            if let Some(parent) = Path::new(jp).parent()
                && !parent.as_os_str().is_empty()
            {
                std::fs::create_dir_all(parent).map_err(|e| PyIOError::new_err(e.to_string()))?;
            }
            let j = self.to_json()?;
            std::fs::write(jp, j).map_err(|e| PyIOError::new_err(e.to_string()))?;
        }
        Ok(())
    }

    fn __repr__(&self) -> String {
        format!(
            "BacktestResult(events={}, fills={}, net_pnl_usd={:.2}, fees_usd={:.2}, cancel_win_pct={:.1}%, events_per_sec={:.0})",
            self.payload.events_processed,
            self.payload.fills,
            self.payload.net_pnl_usd,
            self.payload.fees_usd,
            self.payload.cancel_win_pct,
            self.payload.events_per_sec
        )
    }
}

struct RunState {
    bid_quote: QuoteLifecycle,
    ask_quote: QuoteLifecycle,
    latency_profile: LatencyProfile,
    tick_size: f64,
    risk: RiskManager,
    account: DynamicFeeAccount,
    markouts: Vec<MarkoutTracker>,
    fills: Vec<FillEvent>,
    events_processed: u64,
    callbacks_invoked: u64,
    cancel_requests: u64,
    lost_cancel_races: u64,
    passive_fills: u64,
    cancel_race_lost_fills: u64,
    flatten_fills: u64,
    passive_realized_pnl_usd: f64,
    cancel_race_lost_realized_pnl_usd: f64,
    flatten_realized_pnl_usd: f64,
    maker_volume_usd: f64,
    taker_volume_usd: f64,
    blk_15m_pnl_usd: BTreeMap<i64, f64>,
    last_callback_ns: Option<i64>,
    last_mid: f64,
    alpha_bps: f64,
    vol_bps: f64,
}

impl RunState {
    fn new(
        fill_mode: FillMode,
        latency_profile: LatencyProfile,
        tick_size: f64,
        risk_config: RiskConfig,
        account: DynamicFeeAccount,
        horizons_ns: &[i64],
    ) -> Self {
        Self {
            // QuoteLifecycle operates on the exchange clock; two-leg inbound + outbound
            // delays are passed explicitly via `*_with_delay`.
            bid_quote: QuoteLifecycle::new(fill_mode, LatencyModel::zero()),
            ask_quote: QuoteLifecycle::new(fill_mode, LatencyModel::zero()),
            latency_profile,
            tick_size,
            risk: RiskManager::new(risk_config),
            account,
            markouts: horizons_ns
                .iter()
                .copied()
                .map(MarkoutTracker::new)
                .collect(),
            fills: Vec::new(),
            events_processed: 0,
            callbacks_invoked: 0,
            cancel_requests: 0,
            lost_cancel_races: 0,
            passive_fills: 0,
            cancel_race_lost_fills: 0,
            flatten_fills: 0,
            passive_realized_pnl_usd: 0.0,
            cancel_race_lost_realized_pnl_usd: 0.0,
            flatten_realized_pnl_usd: 0.0,
            maker_volume_usd: 0.0,
            taker_volume_usd: 0.0,
            blk_15m_pnl_usd: BTreeMap::new(),
            last_callback_ns: None,
            last_mid: 0.0,
            alpha_bps: 0.0,
            vol_bps: 0.0,
        }
    }

    fn resolve_markouts(&mut self, now_ns: i64, mid_price: f64) {
        self.last_mid = mid_price;
        for tracker in &mut self.markouts {
            tracker.resolve_until(now_ns, mid_price);
        }
    }

    fn record_passive_fill(&mut self, fill: FillEvent) {
        let prev_realized = self.risk.realized_pnl_usd;
        let mut temp_risk = self.risk.clone();
        temp_risk.on_fill(&fill, 0.0);
        let delta_realized = temp_risk.realized_pnl_usd - prev_realized;
        let fee_usd =
            self.account
                .record_fill_qty(fill.fill_ns, fill.price, fill.qty, true, delta_realized);
        self.risk.on_fill(&fill, fee_usd);
        self.maker_volume_usd += fill.price * fill.qty;
        if fill.lost_cancel_race {
            self.lost_cancel_races += 1;
            self.cancel_race_lost_fills += 1;
            self.cancel_race_lost_realized_pnl_usd += delta_realized;
        } else {
            self.passive_fills += 1;
            self.passive_realized_pnl_usd += delta_realized;
        }
        let blk = fill.fill_ns.div_euclid(BLOCK_15M_NS);
        *self.blk_15m_pnl_usd.entry(blk).or_insert(0.0) += delta_realized - fee_usd;
        for tracker in &mut self.markouts {
            tracker.record_fill(&fill);
        }
        self.fills.push(fill);
    }

    fn process_trade(&mut self, trade_ns: i64, trade_price: f64, trade_qty: f64) {
        if let Some(fill) = self.bid_quote.on_trade(trade_ns, trade_price, trade_qty) {
            self.record_passive_fill(fill);
        }
        if let Some(fill) = self.ask_quote.on_trade(trade_ns, trade_price, trade_qty) {
            self.record_passive_fill(fill);
        }
    }

    fn cancel_both(&mut self, exchange_ns: i64, inbound_delay_ns: i64) {
        let bid_delay = inbound_delay_ns.saturating_add(self.latency_profile.sample_outbound_ns());
        if self
            .bid_quote
            .request_cancel_with_delay(exchange_ns, bid_delay)
        {
            self.cancel_requests += 1;
        }
        let ask_delay = inbound_delay_ns.saturating_add(self.latency_profile.sample_outbound_ns());
        if self
            .ask_quote
            .request_cancel_with_delay(exchange_ns, ask_delay)
        {
            self.cancel_requests += 1;
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn maybe_step_strategy<F>(
        &mut self,
        callback_interval_ns: i64,
        recorded_recv_ns: i64,
        exchange_ts_ns: i64,
        event_kind: &str,
        best_bid: f64,
        best_bid_qty: f64,
        best_ask: f64,
        best_ask_qty: f64,
        queue_ahead_fn: F,
        callable: &Bound<'_, PyAny>,
    ) -> PyResult<()>
    where
        F: Fn(QuoteSide, f64) -> f64,
    {
        if best_bid <= 0.0 || best_ask <= 0.0 || best_ask < best_bid {
            return Ok(());
        }
        let exchange_clock_ns = if exchange_ts_ns > 0 {
            exchange_ts_ns
        } else {
            recorded_recv_ns
        };
        let mid_price = 0.5 * (best_bid + best_ask);
        self.resolve_markouts(exchange_clock_ns, mid_price);
        self.bid_quote.advance_time(exchange_clock_ns);
        self.ask_quote.advance_time(exchange_clock_ns);

        let (strategy_ts_ns, inbound_delay_ns) = self
            .latency_profile
            .sample_inbound_ns(exchange_clock_ns, recorded_recv_ns);

        if callback_interval_ns > 0
            && let Some(prev) = self.last_callback_ns
            && strategy_ts_ns.saturating_sub(prev) < callback_interval_ns
        {
            return Ok(());
        }

        let decision = self.risk.evaluate(strategy_ts_ns, mid_price, self.vol_bps);
        match decision {
            RiskDecision::Halt { .. } => {
                self.cancel_both(exchange_clock_ns, inbound_delay_ns);
                return Ok(());
            }
            RiskDecision::Flatten { side, qty, .. } => {
                self.cancel_both(exchange_clock_ns, inbound_delay_ns);
                let px = match side {
                    QuoteSide::Bid => best_ask,
                    QuoteSide::Ask => best_bid,
                };
                if px > 0.0 && qty > 0.0 {
                    let fill_ns = exchange_clock_ns
                        .saturating_add(inbound_delay_ns)
                        .saturating_add(self.latency_profile.sample_outbound_ns());
                    let fill = FillEvent {
                        order_id: 0,
                        side,
                        price: px,
                        qty,
                        fill_ns,
                        lost_cancel_race: false,
                    };
                    let prev_realized = self.risk.realized_pnl_usd;
                    let mut temp_risk = self.risk.clone();
                    temp_risk.on_fill(&fill, 0.0);
                    let delta_realized = temp_risk.realized_pnl_usd - prev_realized;
                    let fee_usd =
                        self.account
                            .record_fill_qty(fill_ns, px, qty, false, delta_realized);
                    self.risk.on_fill(&fill, fee_usd);
                    self.taker_volume_usd += px * qty;
                    self.flatten_fills += 1;
                    self.flatten_realized_pnl_usd += delta_realized;
                    let blk = fill_ns.div_euclid(BLOCK_15M_NS);
                    *self.blk_15m_pnl_usd.entry(blk).or_insert(0.0) += delta_realized - fee_usd;
                    self.fills.push(fill);
                }
                return Ok(());
            }
            RiskDecision::Quote {
                bid_allowed,
                ask_allowed,
                reservation_shift_bps,
                size_units,
            } => {
                self.last_callback_ns = Some(strategy_ts_ns);
                self.callbacks_invoked += 1;

                let spread_bps = (best_ask - best_bid) / mid_price * 10_000.0;
                let denom = best_bid_qty + best_ask_qty;
                let imbalance = if denom > 0.0 {
                    (best_bid_qty - best_ask_qty) / denom
                } else {
                    0.0
                };
                let state = PyMarketState {
                    ts_ns: strategy_ts_ns,
                    exchange_ts_ns: exchange_clock_ns,
                    event_kind: event_kind.to_string(),
                    best_bid,
                    best_bid_qty,
                    best_ask,
                    best_ask_qty,
                    mid_price,
                    spread_bps,
                    imbalance,
                    inventory_units: self.risk.inventory_units,
                    total_pnl_usd: self.risk.total_pnl_usd(mid_price),
                    active_bid_price: self.bid_quote.active_order().map(|o| o.price),
                    active_ask_price: self.ask_quote.active_order().map(|o| o.price),
                    alpha_bps: self.alpha_bps,
                    vol_bps: self.vol_bps,
                    bid_allowed,
                    ask_allowed,
                    reservation_shift_bps,
                    risk_size_units: size_units,
                };

                let py_res = callable.call1((state,))?;
                let action = parse_strategy_action(&py_res)?;

                match action {
                    ActionKind::Hold => {}
                    ActionKind::CancelAll => {
                        self.cancel_both(exchange_clock_ns, inbound_delay_ns);
                    }
                    ActionKind::Quote {
                        bid_price,
                        ask_price,
                        bid_qty,
                        ask_qty,
                    } => {
                        // Bid side
                        if let Some(raw_px) = bid_price.filter(|&p| p > 0.0 && bid_allowed) {
                            let px = round_to_tick(raw_px, self.tick_size, QuoteSide::Bid);
                            let qty = bid_qty.unwrap_or(size_units).min(size_units).max(0.0);
                            if px > 0.0 && qty > 0.0 {
                                if let Some(active) = self.bid_quote.active_order()
                                    && (active.price - px).abs() > 1e-9
                                {
                                    let c_delay = inbound_delay_ns
                                        .saturating_add(self.latency_profile.sample_outbound_ns());
                                    if self
                                        .bid_quote
                                        .request_cancel_with_delay(exchange_clock_ns, c_delay)
                                    {
                                        self.cancel_requests += 1;
                                    }
                                }
                                if self.bid_quote.active_order().is_none() {
                                    let q_ahead = queue_ahead_fn(QuoteSide::Bid, px);
                                    let s_delay = inbound_delay_ns
                                        .saturating_add(self.latency_profile.sample_outbound_ns());
                                    self.bid_quote.submit_with_delay(
                                        exchange_clock_ns,
                                        s_delay,
                                        QuoteSide::Bid,
                                        px,
                                        qty,
                                        q_ahead,
                                    );
                                }
                            }
                        } else {
                            let c_delay = inbound_delay_ns
                                .saturating_add(self.latency_profile.sample_outbound_ns());
                            if self
                                .bid_quote
                                .request_cancel_with_delay(exchange_clock_ns, c_delay)
                            {
                                self.cancel_requests += 1;
                            }
                        }

                        // Ask side
                        if let Some(raw_px) = ask_price.filter(|&p| p > 0.0 && ask_allowed) {
                            let px = round_to_tick(raw_px, self.tick_size, QuoteSide::Ask);
                            let qty = ask_qty.unwrap_or(size_units).min(size_units).max(0.0);
                            if px > 0.0 && qty > 0.0 {
                                if let Some(active) = self.ask_quote.active_order()
                                    && (active.price - px).abs() > 1e-9
                                {
                                    let c_delay = inbound_delay_ns
                                        .saturating_add(self.latency_profile.sample_outbound_ns());
                                    if self
                                        .ask_quote
                                        .request_cancel_with_delay(exchange_clock_ns, c_delay)
                                    {
                                        self.cancel_requests += 1;
                                    }
                                }
                                if self.ask_quote.active_order().is_none() {
                                    let q_ahead = queue_ahead_fn(QuoteSide::Ask, px);
                                    let s_delay = inbound_delay_ns
                                        .saturating_add(self.latency_profile.sample_outbound_ns());
                                    self.ask_quote.submit_with_delay(
                                        exchange_clock_ns,
                                        s_delay,
                                        QuoteSide::Ask,
                                        px,
                                        qty,
                                        q_ahead,
                                    );
                                }
                            }
                        } else {
                            let c_delay = inbound_delay_ns
                                .saturating_add(self.latency_profile.sample_outbound_ns());
                            if self
                                .ask_quote
                                .request_cancel_with_delay(exchange_clock_ns, c_delay)
                            {
                                self.cancel_requests += 1;
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn finish(mut self, elapsed_sec: f64) -> PyBacktestResult {
        let acct = self.account.summary();
        let unrealized = if self.last_mid > 0.0 {
            self.risk.unrealized_pnl_usd(self.last_mid)
        } else {
            0.0
        };
        let gross_pnl_usd = self.risk.realized_pnl_usd + unrealized;
        let net_pnl_usd = gross_pnl_usd - acct.fees_usd;
        let ending_equity_usd = acct.initial_balance_usd + net_pnl_usd;
        let cancel_win_pct = if self.cancel_requests == 0 {
            100.0
        } else {
            100.0 * (self.cancel_requests.saturating_sub(self.lost_cancel_races) as f64)
                / (self.cancel_requests as f64)
        };
        let mut markouts_bps = BTreeMap::new();
        for tracker in &self.markouts {
            markouts_bps.insert(tracker.label.clone(), tracker.mean_bps());
        }
        let events_per_sec = if elapsed_sec > 0.0 {
            self.events_processed as f64 / elapsed_sec
        } else {
            0.0
        };
        let (ci_low, ci_high, p_value) = block_bootstrap_15m(&self.blk_15m_pnl_usd);
        let payload = BacktestSummaryPayload {
            events_processed: self.events_processed,
            callbacks_invoked: self.callbacks_invoked,
            fills: self.fills.len() as u64,
            passive_fills: self.passive_fills,
            cancel_race_lost_fills: self.cancel_race_lost_fills,
            flatten_fills: self.flatten_fills,
            cancel_requests: self.cancel_requests,
            lost_cancel_races: self.lost_cancel_races,
            cancel_win_pct,
            gross_pnl_usd,
            passive_realized_pnl_usd: self.passive_realized_pnl_usd,
            cancel_race_lost_realized_pnl_usd: self.cancel_race_lost_realized_pnl_usd,
            flatten_realized_pnl_usd: self.flatten_realized_pnl_usd,
            unrealized_pnl_usd: unrealized,
            fees_usd: acct.fees_usd,
            net_pnl_usd,
            ending_equity_usd,
            ending_inventory_units: self.risk.inventory_units,
            max_drawdown_usd: self.risk.max_drawdown_usd.max(acct.max_drawdown_usd),
            maker_volume_usd: self.maker_volume_usd,
            taker_volume_usd: self.taker_volume_usd,
            ending_tier: acct.ending_tier,
            tier_transitions: acct.tier_transitions,
            markouts_bps,
            block_bootstrap_ci_95_usd: [ci_low, ci_high],
            block_bootstrap_p_value: p_value,
            elapsed_sec,
            events_per_sec,
        };
        PyBacktestResult {
            payload,
            fills_list: self.fills,
        }
    }
}

fn resolve_strategy_callable<'py>(strategy: Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
    if strategy.is_callable() {
        Ok(strategy)
    } else if strategy.hasattr("on_state")? {
        strategy.getattr("on_state")
    } else {
        Err(PyValueError::new_err(
            "strategy must be callable or define an on_state(state) method",
        ))
    }
}

fn open_jsonl_reader(path: &Path) -> PyResult<BufReader<Box<dyn Read>>> {
    let file = File::open(path).map_err(|e| PyIOError::new_err(e.to_string()))?;
    let reader: Box<dyn Read> = if path.extension().and_then(|e| e.to_str()) == Some("zst") {
        let dec = ruzstd::StreamingDecoder::new(BufReader::new(file))
            .map_err(|e| PyIOError::new_err(format!("zstd init failed: {e}")))?;
        Box::new(dec)
    } else {
        Box::new(file)
    };
    Ok(BufReader::new(reader))
}

fn l3_queue_ahead(book: &OrderBook, side: QuoteSide, price: f64) -> f64 {
    let book_side = match side {
        QuoteSide::Bid => Side::Bid,
        QuoteSide::Ask => Side::Ask,
    };
    if let Some(top) = match side {
        QuoteSide::Bid => book.best_bid(),
        QuoteSide::Ask => book.best_ask(),
    } && let Some(top_px) = top.price.to_f64()
        && (top_px - price).abs() <= 1e-6
    {
        return top.quantity.to_f64().unwrap_or(0.0);
    }
    if let Ok(dec_px) = rust_decimal::Decimal::try_from(price)
        && let Some(orders) = book.orders(book_side, dec_px)
    {
        let total: rust_decimal::Decimal = orders.iter().map(|o| o.quantity).sum();
        return total.to_f64().unwrap_or(0.0);
    }
    0.0
}

fn mbo_queue_ahead(book: &MboBook, side: QuoteSide, price: f64) -> f64 {
    let mbo_side = match side {
        QuoteSide::Bid => MboSide::Bid,
        QuoteSide::Ask => MboSide::Ask,
    };
    let price_fixed = (price * FIXED_PRICE_SCALE as f64).round() as i64;
    book.level_qty(mbo_side, price_fixed) as f64
}

/// High-speed native Rust backtest engine with Python strategy callback.
///
/// Replays either Bruit L3+trade+signal `.jsonl`/`.jsonl.zst` streams or
/// Databento `.dbn`/`.dbn.zst` MBO streams while keeping book reconstruction,
/// FIFO queue tracking, cancel-race simulation, dynamic fees, and Layer-3 risk
/// in Rust.
#[pyclass(name = "BacktestEngine")]
#[derive(Debug, Clone)]
pub struct PyBacktestEngine {
    risk_config: RiskConfig,
    fee_account: DynamicFeeAccount,
    latency_profile: LatencyProfile,
    tick_size: f64,
    fill_mode: FillMode,
    callback_interval_ns: i64,
    markout_horizons_ns: Vec<i64>,
}

#[pymethods]
impl PyBacktestEngine {
    #[new]
    #[pyo3(signature = (
        risk_config,
        fee_account = None,
        latency = None,
        fill_mode = "fifo",
        callback_interval_ns = 0,
        markout_horizons_ns = None,
        latency_profile = None,
        tick_size = 0.0,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        risk_config: &PyRiskConfig,
        fee_account: Option<&PyDynamicFeeAccount>,
        latency: Option<&PyLatencyModel>,
        fill_mode: &str,
        callback_interval_ns: i64,
        markout_horizons_ns: Option<Vec<i64>>,
        latency_profile: Option<&PyLatencyProfile>,
        tick_size: f64,
    ) -> PyResult<Self> {
        let mode = parse_fill_mode(fill_mode)?;
        if callback_interval_ns < 0 {
            return Err(PyValueError::new_err("callback_interval_ns must be >= 0"));
        }
        if tick_size < 0.0 || !tick_size.is_finite() {
            return Err(PyValueError::new_err("tick_size must be finite and >= 0.0"));
        }
        if latency.is_some() && latency_profile.is_some() {
            return Err(PyValueError::new_err(
                "pass either latency or latency_profile, not both",
            ));
        }
        let horizons = markout_horizons_ns.unwrap_or_else(|| DEFAULT_MARKOUT_HORIZONS_NS.to_vec());
        if horizons.iter().any(|&h| h <= 0) {
            return Err(PyValueError::new_err("all markout_horizons_ns must be > 0"));
        }
        let account = fee_account
            .map(|a| a.inner.clone())
            .unwrap_or_else(|| DynamicFeeAccount::kraken_pro(100_000.0, 0.0));
        let profile = if let Some(p) = latency_profile {
            p.inner
        } else if let Some(l) = latency {
            LatencyProfile::recorded_inbound(l.inner)
        } else {
            LatencyProfile::zero()
        };

        Ok(Self {
            risk_config: risk_config.inner,
            fee_account: account,
            latency_profile: profile,
            tick_size,
            fill_mode: mode,
            callback_interval_ns,
            markout_horizons_ns: horizons,
        })
    }

    /// Replay a Bruit `.jsonl` or `.jsonl.zst` L3 + trade + async signal stream.
    #[pyo3(signature = (path, strategy, symbol = "BTC/USD", depth = 100, external_streams = None))]
    fn run_jsonl(
        &self,
        path: &str,
        strategy: Bound<'_, PyAny>,
        symbol: &str,
        depth: usize,
        external_streams: Option<Bound<'_, PyAny>>,
    ) -> PyResult<PyBacktestResult> {
        let callable = resolve_strategy_callable(strategy)?;
        let ext_events = parse_external_streams(external_streams)?;
        let mut ext_idx = 0usize;
        let reader = open_jsonl_reader(Path::new(path))?;

        let t0 = Instant::now();
        let mut book = OrderBook::new(symbol, depth)
            .map_err(|e| PyValueError::new_err(format!("OrderBook init error: {e}")))?;
        let mut run = RunState::new(
            self.fill_mode,
            self.latency_profile,
            self.tick_size,
            self.risk_config,
            self.fee_account.clone(),
            &self.markout_horizons_ns,
        );

        for line_res in reader.lines() {
            let line = line_res.map_err(|e| PyIOError::new_err(e.to_string()))?;
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let rec: RawJsonlRecord = serde_json::from_str(trimmed)
                .map_err(|e| PyValueError::new_err(format!("JSONL parse error: {e}")))?;

            while ext_idx < ext_events.len() && ext_events[ext_idx].received_ns <= rec.received_ns {
                let ext = &ext_events[ext_idx];
                ext_idx += 1;
                run.events_processed += 1;
                if let Some(a) = ext.alpha_bps {
                    run.alpha_bps = a;
                }
                if let Some(v) = ext.vol_bps {
                    run.vol_bps = v;
                }
                if let (Some(b), Some(a)) = (book.best_bid(), book.best_ask())
                    && let (Some(bid_px), Some(bid_qty), Some(ask_px), Some(ask_qty)) = (
                        b.price.to_f64(),
                        b.quantity.to_f64(),
                        a.price.to_f64(),
                        a.quantity.to_f64(),
                    )
                {
                    let ext_ex = if ext.exchange_ns > 0 {
                        ext.exchange_ns
                    } else {
                        ext.received_ns
                    };
                    run.maybe_step_strategy(
                        self.callback_interval_ns,
                        ext.received_ns,
                        ext_ex,
                        &ext.stream,
                        bid_px,
                        bid_qty,
                        ask_px,
                        ask_qty,
                        |side, px| l3_queue_ahead(&book, side, px),
                        &callable,
                    )?;
                }
            }

            run.events_processed += 1;

            let exchange_clock_ns = if rec.exchange_ns > 0 {
                rec.exchange_ns
            } else {
                rec.received_ns
            };

            match rec.kind.as_str() {
                "l3" => {
                    if let Some(payload) = rec.payload {
                        book.process(payload.get().as_bytes()).map_err(|e| {
                            PyValueError::new_err(format!("L3 book apply error: {e}"))
                        })?;
                    }
                }
                "trade" => {
                    if let (Some(px), Some(qty)) = (rec.price, rec.qty) {
                        run.process_trade(exchange_clock_ns, px, qty);
                    }
                }
                "signal" => {
                    if let Some(a) = rec.alpha_bps {
                        run.alpha_bps = a;
                    }
                    if let Some(v) = rec.vol_bps {
                        run.vol_bps = v;
                    }
                }
                _ => continue,
            }

            if let (Some(b), Some(a)) = (book.best_bid(), book.best_ask())
                && let (Some(bid_px), Some(bid_qty), Some(ask_px), Some(ask_qty)) = (
                    b.price.to_f64(),
                    b.quantity.to_f64(),
                    a.price.to_f64(),
                    a.quantity.to_f64(),
                )
            {
                let event_kind = if rec.kind == "l3" { "book" } else { &rec.kind };
                run.maybe_step_strategy(
                    self.callback_interval_ns,
                    rec.received_ns,
                    exchange_clock_ns,
                    event_kind,
                    bid_px,
                    bid_qty,
                    ask_px,
                    ask_qty,
                    |side, px| l3_queue_ahead(&book, side, px),
                    &callable,
                )?;
            }
        }

        while ext_idx < ext_events.len() {
            let ext = &ext_events[ext_idx];
            ext_idx += 1;
            run.events_processed += 1;
            if let Some(a) = ext.alpha_bps {
                run.alpha_bps = a;
            }
            if let Some(v) = ext.vol_bps {
                run.vol_bps = v;
            }
            if let (Some(b), Some(a)) = (book.best_bid(), book.best_ask())
                && let (Some(bid_px), Some(bid_qty), Some(ask_px), Some(ask_qty)) = (
                    b.price.to_f64(),
                    b.quantity.to_f64(),
                    a.price.to_f64(),
                    a.quantity.to_f64(),
                )
            {
                let ext_ex = if ext.exchange_ns > 0 {
                    ext.exchange_ns
                } else {
                    ext.received_ns
                };
                run.maybe_step_strategy(
                    self.callback_interval_ns,
                    ext.received_ns,
                    ext_ex,
                    &ext.stream,
                    bid_px,
                    bid_qty,
                    ask_px,
                    ask_qty,
                    |side, px| l3_queue_ahead(&book, side, px),
                    &callable,
                )?;
            }
        }

        Ok(run.finish(t0.elapsed().as_secs_f64()))
    }

    /// Replay a Databento `.dbn` or `.dbn.zst` Market-By-Order (MBO) stream.
    #[pyo3(signature = (path, strategy, instrument_id = None, external_streams = None))]
    fn run_dbn(
        &self,
        path: &str,
        strategy: Bound<'_, PyAny>,
        instrument_id: Option<u32>,
        external_streams: Option<Bound<'_, PyAny>>,
    ) -> PyResult<PyBacktestResult> {
        let callable = resolve_strategy_callable(strategy)?;
        let ext_events = parse_external_streams(external_streams)?;
        let mut ext_idx = 0usize;
        let reader =
            DbnMboReader::open(Path::new(path)).map_err(|e| PyIOError::new_err(e.to_string()))?;

        let t0 = Instant::now();
        let mut book = MboBook::new();
        let mut run = RunState::new(
            self.fill_mode,
            self.latency_profile,
            self.tick_size,
            self.risk_config,
            self.fee_account.clone(),
            &self.markout_horizons_ns,
        );

        for rec_res in reader {
            let rec = rec_res.map_err(|e| PyIOError::new_err(e.to_string()))?;
            if let Some(target_id) = instrument_id
                && rec.instrument_id != target_id
            {
                continue;
            }
            let ts_recv = rec.ts_recv as i64;
            let ts_event = rec.ts_event as i64;

            while ext_idx < ext_events.len() && ext_events[ext_idx].received_ns <= ts_recv {
                let ext = &ext_events[ext_idx];
                ext_idx += 1;
                run.events_processed += 1;
                if let Some(a) = ext.alpha_bps {
                    run.alpha_bps = a;
                }
                if let Some(v) = ext.vol_bps {
                    run.vol_bps = v;
                }
                if let (Some((bid_fixed, bid_qty)), Some((ask_fixed, ask_qty))) =
                    (book.best_bid(), book.best_ask())
                {
                    let bid_px = bid_fixed as f64 / FIXED_PRICE_SCALE as f64;
                    let ask_px = ask_fixed as f64 / FIXED_PRICE_SCALE as f64;
                    let ext_ex = if ext.exchange_ns > 0 {
                        ext.exchange_ns
                    } else {
                        ext.received_ns
                    };
                    run.maybe_step_strategy(
                        self.callback_interval_ns,
                        ext.received_ns,
                        ext_ex,
                        &ext.stream,
                        bid_px,
                        bid_qty as f64,
                        ask_px,
                        ask_qty as f64,
                        |side, px| mbo_queue_ahead(&book, side, px),
                        &callable,
                    )?;
                }
            }

            run.events_processed += 1;

            if rec.action == MboAction::Trade {
                if let Some(px) = rec.price_f64() {
                    run.process_trade(ts_event, px, rec.size as f64);
                }
            } else {
                book.apply(&rec);
            }

            // Invoke strategy on packet boundaries (`F_LAST`) or trades when book is two-sided.
            let is_boundary = (rec.flags & F_LAST) != 0 || rec.action == MboAction::Trade;
            if !is_boundary {
                continue;
            }

            if let (Some((bid_fixed, bid_qty)), Some((ask_fixed, ask_qty))) =
                (book.best_bid(), book.best_ask())
            {
                let bid_px = bid_fixed as f64 / FIXED_PRICE_SCALE as f64;
                let ask_px = ask_fixed as f64 / FIXED_PRICE_SCALE as f64;
                let event_kind = if rec.action == MboAction::Trade {
                    "trade"
                } else {
                    "book"
                };
                run.maybe_step_strategy(
                    self.callback_interval_ns,
                    ts_recv,
                    ts_event,
                    event_kind,
                    bid_px,
                    bid_qty as f64,
                    ask_px,
                    ask_qty as f64,
                    |side, px| mbo_queue_ahead(&book, side, px),
                    &callable,
                )?;
            }
        }

        while ext_idx < ext_events.len() {
            let ext = &ext_events[ext_idx];
            ext_idx += 1;
            run.events_processed += 1;
            if let Some(a) = ext.alpha_bps {
                run.alpha_bps = a;
            }
            if let Some(v) = ext.vol_bps {
                run.vol_bps = v;
            }
            if let (Some((bid_fixed, bid_qty)), Some((ask_fixed, ask_qty))) =
                (book.best_bid(), book.best_ask())
            {
                let bid_px = bid_fixed as f64 / FIXED_PRICE_SCALE as f64;
                let ask_px = ask_fixed as f64 / FIXED_PRICE_SCALE as f64;
                let ext_ex = if ext.exchange_ns > 0 {
                    ext.exchange_ns
                } else {
                    ext.received_ns
                };
                run.maybe_step_strategy(
                    self.callback_interval_ns,
                    ext.received_ns,
                    ext_ex,
                    &ext.stream,
                    bid_px,
                    bid_qty as f64,
                    ask_px,
                    ask_qty as f64,
                    |side, px| mbo_queue_ahead(&book, side, px),
                    &callable,
                )?;
            }
        }

        Ok(run.finish(t0.elapsed().as_secs_f64()))
    }
}

fn parse_external_streams(obj: Option<Bound<'_, PyAny>>) -> PyResult<Vec<ExternalEvent>> {
    let Some(val) = obj else {
        return Ok(Vec::new());
    };
    let mut events = Vec::new();
    if let Ok(path_str) = val.extract::<String>() {
        load_external_jsonl(Path::new(&path_str), &mut events)?;
    } else if let Ok(seq) = val.try_iter() {
        for item_res in seq {
            let item = item_res?;
            if let Ok(path_str) = item.extract::<String>() {
                load_external_jsonl(Path::new(&path_str), &mut events)?;
            } else if let Ok(dict) = item.cast::<PyDict>() {
                let received_ns: i64 = dict
                    .get_item("received_ns")?
                    .ok_or_else(|| {
                        PyValueError::new_err("external event dict missing 'received_ns'")
                    })?
                    .extract()?;
                let exchange_ns: i64 = dict
                    .get_item("exchange_ns")?
                    .map(|v| v.extract())
                    .transpose()?
                    .unwrap_or(0);
                let stream: String = if let Some(s) = dict.get_item("stream")? {
                    s.extract()?
                } else if let Some(k) = dict.get_item("kind")? {
                    k.extract()?
                } else {
                    default_ext_stream()
                };
                let alpha_bps: Option<f64> = dict
                    .get_item("alpha_bps")?
                    .map(|v| v.extract())
                    .transpose()?;
                let vol_bps: Option<f64> =
                    dict.get_item("vol_bps")?.map(|v| v.extract()).transpose()?;
                events.push(ExternalEvent {
                    received_ns,
                    exchange_ns,
                    stream,
                    alpha_bps,
                    vol_bps,
                });
            } else {
                return Err(PyValueError::new_err(
                    "external_streams items must be file paths (str) or event dicts",
                ));
            }
        }
    } else {
        return Err(PyValueError::new_err(
            "external_streams must be a file path (str) or an iterable of paths/dicts",
        ));
    }
    // Stable sort by causal arrival time (received_ns) so look-ahead is impossible.
    events.sort_by_key(|e| e.received_ns);
    Ok(events)
}

fn load_external_jsonl(path: &Path, out: &mut Vec<ExternalEvent>) -> PyResult<()> {
    let reader = open_jsonl_reader(path)?;
    for line_res in reader.lines() {
        let line = line_res.map_err(|e| PyIOError::new_err(e.to_string()))?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let ev: ExternalEvent = serde_json::from_str(trimmed)
            .map_err(|e| PyValueError::new_err(format!("External JSONL parse error: {e}")))?;
        out.push(ev);
    }
    Ok(())
}

fn block_bootstrap_15m(blk_map: &BTreeMap<i64, f64>) -> (f64, f64, f64) {
    let vals: Vec<f64> = blk_map.values().copied().collect();
    if vals.is_empty() {
        return (0.0, 0.0, 1.0);
    }
    let n = vals.len();
    let n_boot = 1000usize;
    let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut means = Vec::with_capacity(n_boot);
    let mut le_zero = 0usize;
    for _ in 0..n_boot {
        let mut sum = 0.0;
        for _ in 0..n {
            state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^= z >> 31;
            let idx = (z as usize) % n;
            sum += vals[idx];
        }
        let m = sum / (n as f64);
        if m <= 0.0 {
            le_zero += 1;
        }
        means.push(m);
    }
    means.sort_by(|a, b| a.total_cmp(b));
    let lo = means[(0.025 * (n_boot as f64)) as usize];
    let hi = means[((0.975 * (n_boot as f64)) as usize).min(n_boot - 1)];
    (lo, hi, le_zero as f64 / n_boot as f64)
}

fn render_tca_html(p: &BacktestSummaryPayload) -> String {
    let mut markout_rows = String::new();
    for (k, v) in &p.markouts_bps {
        markout_rows.push_str(&format!("<tr><td>{k}</td><td>{v:+.4} bps</td></tr>"));
    }
    format!(
        "<!DOCTYPE html><html><head><meta charset=\"utf-8\"><title>Bruit TCA Report</title>\
<style>body{{font-family:system-ui,-apple-system,sans-serif;max-width:860px;margin:2rem auto;padding:0 1rem;color:#111}}\
table{{border-collapse:collapse;width:100%;margin:1rem 0}}th,td{{border:1px solid #ddd;padding:8px;text-align:left}}\
th{{background:#f5f5f5}}h1,h2{{margin-top:1.5rem}}</style></head><body>\
<h1>Bruit Transaction Cost Analysis (TCA)</h1>\
<h2>Execution &amp; PnL Summary</h2><table>\
<tr><th>Metric</th><th>Value</th></tr>\
<tr><td>Events / Callbacks</td><td>{} / {} ({:.0} ev/s)</td></tr>\
<tr><td>Fills (Passive / Cancel-Lost / Flatten)</td><td>{} ({} / {} / {})</td></tr>\
<tr><td>Cancel Requests / Lost / Win %</td><td>{} / {} ({:.2}%)</td></tr>\
<tr><td>Gross PnL (USD)</td><td>${:+.2}</td></tr>\
<tr><td>Fees (USD)</td><td>${:.2}</td></tr>\
<tr><td>Net PnL (USD)</td><td>${:+.2}</td></tr>\
<tr><td>Ending Equity / Max Drawdown</td><td>${:.2} / ${:.2}</td></tr>\
<tr><td>15m Block-Bootstrap 95% CI (USD/block)</td><td>[${:+.2}, ${:+.2}] (p={:.3})</td></tr>\
<tr><td>Volume (Maker / Taker) &amp; Ending Tier</td><td>${:.2} / ${:.2} ({}, {} transitions)</td></tr>\
</table>\
<h2>PnL Decomposition (Realized + Unrealized)</h2><table>\
<tr><th>Component</th><th>USD</th></tr>\
<tr><td>Passive Maker Fills (Realized)</td><td>${:+.2}</td></tr>\
<tr><td>Cancel-Race Lost Fills (Realized)</td><td>${:+.2}</td></tr>\
<tr><td>Risk Flatten Taker Fills (Realized)</td><td>${:+.2}</td></tr>\
<tr><td>Open Inventory (Unrealized)</td><td>${:+.2}</td></tr>\
</table>\
<h2>Post-Fill Markouts</h2><table><tr><th>Horizon</th><th>Mean Markout</th></tr>{markout_rows}</table>\
</body></html>",
        p.events_processed,
        p.callbacks_invoked,
        p.events_per_sec,
        p.fills,
        p.passive_fills,
        p.cancel_race_lost_fills,
        p.flatten_fills,
        p.cancel_requests,
        p.lost_cancel_races,
        p.cancel_win_pct,
        p.gross_pnl_usd,
        p.fees_usd,
        p.net_pnl_usd,
        p.ending_equity_usd,
        p.max_drawdown_usd,
        p.block_bootstrap_ci_95_usd[0],
        p.block_bootstrap_ci_95_usd[1],
        p.block_bootstrap_p_value,
        p.maker_volume_usd,
        p.taker_volume_usd,
        p.ending_tier,
        p.tier_transitions,
        p.passive_realized_pnl_usd,
        p.cancel_race_lost_realized_pnl_usd,
        p.flatten_realized_pnl_usd,
        p.unrealized_pnl_usd,
    )
}
