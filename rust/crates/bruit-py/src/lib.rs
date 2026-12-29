//! Python bindings (`PyO3`) for `bruit-core`.
//!
//! Exposes exact L3/MBO order-book reconstruction, cancel-race quote lifecycle,
//! multi-asset dynamic fee schedules, Layer-3 risk management, and a native-speed
//! `BacktestEngine` with a generic Python strategy callback.

mod engine;

use bruit_core::{
    databento::{DbnMboReader, F_LAST, F_SNAPSHOT, MboAction, MboBook, MboRecord, MboSide},
    execution::{
        DynamicFeeAccount, FillEvent, FillMode, LatencyModel, LatencyProfile, QuoteLifecycle,
        QuoteSide,
    },
    risk::{HaltReason, RiskConfig, RiskDecision, RiskManager},
};
use pyo3::{
    exceptions::{PyIOError, PyValueError},
    prelude::*,
    types::PyDict,
};
use std::path::Path;

pub use engine::{PyBacktestEngine, PyBacktestResult, PyMarketState, PyQuoteAction};

pub(crate) fn parse_quote_side(side: &str) -> PyResult<QuoteSide> {
    match side.to_ascii_lowercase().as_str() {
        "bid" | "buy" | "b" => Ok(QuoteSide::Bid),
        "ask" | "sell" | "a" => Ok(QuoteSide::Ask),
        other => Err(PyValueError::new_err(format!(
            "invalid quote side '{other}'; expected 'bid' or 'ask'"
        ))),
    }
}

pub(crate) fn quote_side_str(side: QuoteSide) -> &'static str {
    match side {
        QuoteSide::Bid => "bid",
        QuoteSide::Ask => "ask",
    }
}

pub(crate) fn parse_fill_mode(mode: &str) -> PyResult<FillMode> {
    match mode.to_ascii_lowercase().as_str() {
        "fifo" | "fifo_queue" => Ok(FillMode::FifoQueue),
        "strict" | "strict_through" => Ok(FillMode::StrictThrough),
        other => Err(PyValueError::new_err(format!(
            "invalid fill_mode '{other}'; expected 'fifo' or 'strict_through'"
        ))),
    }
}

fn parse_mbo_side(side: &str) -> PyResult<MboSide> {
    match side.to_ascii_lowercase().as_str() {
        "bid" | "buy" | "b" => Ok(MboSide::Bid),
        "ask" | "sell" | "a" => Ok(MboSide::Ask),
        "none" | "n" => Ok(MboSide::None),
        other => Err(PyValueError::new_err(format!(
            "invalid MBO side '{other}'; expected 'bid', 'ask', or 'none'"
        ))),
    }
}

fn mbo_action_str(action: MboAction) -> &'static str {
    match action {
        MboAction::Add => "add",
        MboAction::Cancel => "cancel",
        MboAction::Modify => "modify",
        MboAction::Clear => "clear",
        MboAction::Trade => "trade",
        MboAction::Fill => "fill",
        MboAction::None => "none",
    }
}

fn mbo_side_str(side: MboSide) -> &'static str {
    match side {
        MboSide::Bid => "bid",
        MboSide::Ask => "ask",
        MboSide::None => "none",
    }
}

fn halt_reason_str(reason: HaltReason) -> &'static str {
    match reason {
        HaltReason::MaxDrawdownExceeded => "max_drawdown_exceeded",
        HaltReason::VolatilityGate => "volatility_gate",
        HaltReason::ManualHalt => "manual_halt",
    }
}

/// Deterministic one-way order/cancel transport latency model with optional SplitMix64 jitter.
#[pyclass(name = "LatencyModel")]
#[derive(Debug, Clone)]
pub struct PyLatencyModel {
    pub(crate) inner: LatencyModel,
}

#[pymethods]
impl PyLatencyModel {
    #[staticmethod]
    fn zero() -> Self {
        Self {
            inner: LatencyModel::zero(),
        }
    }

    #[staticmethod]
    fn fixed(one_way_ns: i64) -> Self {
        Self {
            inner: LatencyModel::fixed(one_way_ns),
        }
    }

    #[staticmethod]
    #[pyo3(signature = (base_one_way_ns, jitter_ns, seed = 1))]
    fn with_jitter(base_one_way_ns: i64, jitter_ns: i64, seed: u64) -> Self {
        Self {
            inner: LatencyModel::with_jitter(base_one_way_ns, jitter_ns, seed),
        }
    }

    fn sample_ns(&mut self) -> i64 {
        self.inner.sample_ns()
    }

    #[getter]
    fn base_one_way_ns(&self) -> i64 {
        self.inner.base_one_way_ns
    }

    #[getter]
    fn jitter_ns(&self) -> i64 {
        self.inner.jitter_ns
    }

    fn __repr__(&self) -> String {
        format!(
            "LatencyModel(base_one_way_ns={}, jitter_ns={})",
            self.inner.base_one_way_ns, self.inner.jitter_ns
        )
    }
}

/// Two-leg latency profile separating inbound market-data delay (`ts_event` -> strategy)
/// from outbound order/cancel + compute delay (strategy -> exchange matching engine).
#[pyclass(name = "LatencyProfile")]
#[derive(Debug, Clone)]
pub struct PyLatencyProfile {
    pub(crate) inner: LatencyProfile,
}

#[pymethods]
impl PyLatencyProfile {
    #[staticmethod]
    fn zero() -> Self {
        Self {
            inner: LatencyProfile::zero(),
        }
    }

    #[staticmethod]
    fn recorded_inbound(order_latency: &PyLatencyModel) -> Self {
        Self {
            inner: LatencyProfile::recorded_inbound(order_latency.inner),
        }
    }

    #[staticmethod]
    #[pyo3(signature = (one_way_ns, jitter_ns = 0, seed = 1))]
    fn symmetric(one_way_ns: i64, jitter_ns: i64, seed: u64) -> Self {
        Self {
            inner: LatencyProfile::symmetric(one_way_ns, jitter_ns, seed),
        }
    }

    #[staticmethod]
    fn asymmetric(md_latency: &PyLatencyModel, order_latency: &PyLatencyModel) -> Self {
        Self {
            inner: LatencyProfile::asymmetric(md_latency.inner, order_latency.inner),
        }
    }

    #[pyo3(signature = (exchange_ns, recorded_recv_ns = 0))]
    fn sample_inbound_ns(&mut self, exchange_ns: i64, recorded_recv_ns: i64) -> (i64, i64) {
        self.inner.sample_inbound_ns(exchange_ns, recorded_recv_ns)
    }

    fn sample_outbound_ns(&mut self) -> i64 {
        self.inner.sample_outbound_ns()
    }

    fn __repr__(&self) -> String {
        format!("LatencyProfile({:?})", self.inner)
    }
}

/// Multi-asset fee & rolling 30-day volume tier account (crypto bps tiers, equities per-share, futures per-contract).
#[pyclass(name = "DynamicFeeAccount")]
#[derive(Debug, Clone)]
pub struct PyDynamicFeeAccount {
    pub(crate) inner: DynamicFeeAccount,
}

#[pymethods]
impl PyDynamicFeeAccount {
    #[staticmethod]
    #[pyo3(signature = (initial_balance_usd, starting_30d_volume_usd = 0.0))]
    fn kraken_pro(initial_balance_usd: f64, starting_30d_volume_usd: f64) -> PyResult<Self> {
        if initial_balance_usd <= 0.0 || starting_30d_volume_usd < 0.0 {
            return Err(PyValueError::new_err(
                "initial_balance_usd must be > 0 and starting_30d_volume_usd must be >= 0",
            ));
        }
        Ok(Self {
            inner: DynamicFeeAccount::kraken_pro(initial_balance_usd, starting_30d_volume_usd),
        })
    }

    #[staticmethod]
    #[pyo3(signature = (initial_balance_usd, maker_per_share_usd, taker_per_share_usd, clearing_per_share_usd = 0.0))]
    fn equities(
        initial_balance_usd: f64,
        maker_per_share_usd: f64,
        taker_per_share_usd: f64,
        clearing_per_share_usd: f64,
    ) -> PyResult<Self> {
        if initial_balance_usd <= 0.0 {
            return Err(PyValueError::new_err("initial_balance_usd must be > 0"));
        }
        Ok(Self {
            inner: DynamicFeeAccount::equities(
                initial_balance_usd,
                maker_per_share_usd,
                taker_per_share_usd,
                clearing_per_share_usd,
            ),
        })
    }

    #[staticmethod]
    #[pyo3(signature = (initial_balance_usd, maker_per_contract_usd, taker_per_contract_usd, clearing_per_contract_usd = 0.0))]
    fn futures(
        initial_balance_usd: f64,
        maker_per_contract_usd: f64,
        taker_per_contract_usd: f64,
        clearing_per_contract_usd: f64,
    ) -> PyResult<Self> {
        if initial_balance_usd <= 0.0 {
            return Err(PyValueError::new_err("initial_balance_usd must be > 0"));
        }
        Ok(Self {
            inner: DynamicFeeAccount::futures(
                initial_balance_usd,
                maker_per_contract_usd,
                taker_per_contract_usd,
                clearing_per_contract_usd,
            ),
        })
    }

    #[pyo3(signature = (ts_ns, price, qty, is_maker, gross_pnl_usd = 0.0))]
    fn record_fill_qty(
        &mut self,
        ts_ns: i64,
        price: f64,
        qty: f64,
        is_maker: bool,
        gross_pnl_usd: f64,
    ) -> PyResult<f64> {
        if price <= 0.0 || qty <= 0.0 {
            return Err(PyValueError::new_err("price and qty must be > 0"));
        }
        Ok(self
            .inner
            .record_fill_qty(ts_ns, price, qty, is_maker, gross_pnl_usd))
    }

    #[pyo3(signature = (now_ns = 0))]
    fn current_tier<'py>(&mut self, py: Python<'py>, now_ns: i64) -> PyResult<Bound<'py, PyDict>> {
        let tier = self.inner.current_tier(now_ns);
        let dict = PyDict::new(py);
        dict.set_item("name", tier.name)?;
        dict.set_item("min_usd", tier.min_usd)?;
        dict.set_item("maker_bps", tier.maker_bps)?;
        dict.set_item("taker_bps", tier.taker_bps)?;
        Ok(dict)
    }

    fn summary<'py>(&mut self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let s = self.inner.summary();
        let dict = PyDict::new(py);
        dict.set_item("initial_balance_usd", s.initial_balance_usd)?;
        dict.set_item("starting_30d_volume_usd", s.starting_30d_volume_usd)?;
        dict.set_item("ending_equity_usd", s.ending_equity_usd)?;
        dict.set_item("total_traded_usd", s.total_traded_usd)?;
        dict.set_item("ending_30d_volume_usd", s.ending_30d_volume_usd)?;
        dict.set_item("ending_tier", s.ending_tier)?;
        dict.set_item("ending_maker_bps", s.ending_maker_bps)?;
        dict.set_item("ending_taker_bps", s.ending_taker_bps)?;
        dict.set_item("gross_pnl_usd", s.gross_pnl_usd)?;
        dict.set_item("fees_usd", s.fees_usd)?;
        dict.set_item("net_pnl_usd", s.net_pnl_usd)?;
        dict.set_item("net_return_pct", s.net_return_pct)?;
        dict.set_item("max_drawdown_usd", s.max_drawdown_usd)?;
        dict.set_item("tier_transitions", s.tier_transitions)?;
        Ok(dict)
    }

    #[getter]
    fn equity_usd(&self) -> f64 {
        self.inner.equity_usd
    }

    #[getter]
    fn total_fees_usd(&self) -> f64 {
        self.inner.total_fees_usd
    }

    #[getter]
    fn total_traded_usd(&self) -> f64 {
        self.inner.total_traded_usd
    }

    #[getter]
    fn rolling_30d_volume_usd(&self) -> f64 {
        self.inner.rolling_30d_volume_usd()
    }

    #[getter]
    fn max_drawdown_usd(&self) -> f64 {
        self.inner.max_drawdown_usd
    }

    #[getter]
    fn tier_transitions(&self) -> usize {
        self.inner.tier_transitions()
    }
}

/// Caller-supplied Layer-3 risk, inventory, and volatility limits.
#[pyclass(name = "RiskConfig")]
#[derive(Debug, Clone)]
pub struct PyRiskConfig {
    pub(crate) inner: RiskConfig,
}

#[pymethods]
impl PyRiskConfig {
    #[new]
    #[pyo3(signature = (
        max_inventory_units,
        max_notional_usd = 0.0,
        max_hold_ns = 0,
        max_drawdown_usd = 0.0,
        max_volatility_bps = 0.0,
        inventory_skew_bps_per_unit = 0.0,
        order_size_units = 1.0,
    ))]
    fn new(
        max_inventory_units: f64,
        max_notional_usd: f64,
        max_hold_ns: i64,
        max_drawdown_usd: f64,
        max_volatility_bps: f64,
        inventory_skew_bps_per_unit: f64,
        order_size_units: f64,
    ) -> PyResult<Self> {
        if max_inventory_units <= 0.0 || order_size_units <= 0.0 {
            return Err(PyValueError::new_err(
                "max_inventory_units and order_size_units must be > 0",
            ));
        }
        Ok(Self {
            inner: RiskConfig {
                max_inventory_units,
                max_notional_usd,
                max_hold_ns,
                max_drawdown_usd,
                max_volatility_bps,
                inventory_skew_bps_per_unit,
                order_size_units,
            },
        })
    }

    #[getter]
    fn max_inventory_units(&self) -> f64 {
        self.inner.max_inventory_units
    }

    #[getter]
    fn max_notional_usd(&self) -> f64 {
        self.inner.max_notional_usd
    }

    #[getter]
    fn max_hold_ns(&self) -> i64 {
        self.inner.max_hold_ns
    }

    #[getter]
    fn max_drawdown_usd(&self) -> f64 {
        self.inner.max_drawdown_usd
    }

    #[getter]
    fn max_volatility_bps(&self) -> f64 {
        self.inner.max_volatility_bps
    }

    #[getter]
    fn inventory_skew_bps_per_unit(&self) -> f64 {
        self.inner.inventory_skew_bps_per_unit
    }

    #[getter]
    fn order_size_units(&self) -> f64 {
        self.inner.order_size_units
    }
}

/// Stateful Layer-3 risk, inventory skew, volatility gating, and kill-switch engine.
#[pyclass(name = "RiskManager")]
#[derive(Debug, Clone)]
pub struct PyRiskManager {
    inner: RiskManager,
}

#[pymethods]
impl PyRiskManager {
    #[new]
    fn new(config: &PyRiskConfig) -> Self {
        Self {
            inner: RiskManager::new(config.inner),
        }
    }

    #[pyo3(signature = (now_ns, mid_price, volatility_bps = 0.0))]
    fn evaluate<'py>(
        &mut self,
        py: Python<'py>,
        now_ns: i64,
        mid_price: f64,
        volatility_bps: f64,
    ) -> PyResult<Bound<'py, PyDict>> {
        let dict = PyDict::new(py);
        match self.inner.evaluate(now_ns, mid_price, volatility_bps) {
            RiskDecision::Quote {
                bid_allowed,
                ask_allowed,
                reservation_shift_bps,
                size_units,
            } => {
                dict.set_item("decision", "quote")?;
                dict.set_item("bid_allowed", bid_allowed)?;
                dict.set_item("ask_allowed", ask_allowed)?;
                dict.set_item("reservation_shift_bps", reservation_shift_bps)?;
                dict.set_item("size_units", size_units)?;
            }
            RiskDecision::Flatten {
                side,
                qty,
                hold_elapsed_ns,
            } => {
                dict.set_item("decision", "flatten")?;
                dict.set_item("side", quote_side_str(side))?;
                dict.set_item("qty", qty)?;
                dict.set_item("hold_elapsed_ns", hold_elapsed_ns)?;
            }
            RiskDecision::Halt { reason } => {
                dict.set_item("decision", "halt")?;
                dict.set_item("reason", halt_reason_str(reason))?;
            }
        }
        Ok(dict)
    }

    #[pyo3(signature = (side, price, qty, fill_ns, fee_usd = 0.0, order_id = 0, lost_cancel_race = false))]
    #[allow(clippy::too_many_arguments)]
    fn on_fill(
        &mut self,
        side: &str,
        price: f64,
        qty: f64,
        fill_ns: i64,
        fee_usd: f64,
        order_id: u64,
        lost_cancel_race: bool,
    ) -> PyResult<()> {
        let fill = FillEvent {
            order_id,
            side: parse_quote_side(side)?,
            price,
            qty,
            fill_ns,
            lost_cancel_race,
        };
        self.inner.on_fill(&fill, fee_usd);
        Ok(())
    }

    fn unrealized_pnl_usd(&self, mid_price: f64) -> f64 {
        self.inner.unrealized_pnl_usd(mid_price)
    }

    fn total_pnl_usd(&self, mid_price: f64) -> f64 {
        self.inner.total_pnl_usd(mid_price)
    }

    fn trigger_manual_halt(&mut self) {
        self.inner.trigger_manual_halt();
    }

    #[getter]
    fn inventory_units(&self) -> f64 {
        self.inner.inventory_units
    }

    #[getter]
    fn avg_entry_price(&self) -> f64 {
        self.inner.avg_entry_price
    }

    #[getter]
    fn realized_pnl_usd(&self) -> f64 {
        self.inner.realized_pnl_usd
    }

    #[getter]
    fn total_fees_usd(&self) -> f64 {
        self.inner.total_fees_usd
    }

    #[getter]
    fn max_drawdown_usd(&self) -> f64 {
        self.inner.max_drawdown_usd
    }

    #[getter]
    fn halted(&self) -> Option<&'static str> {
        self.inner.halted.map(halt_reason_str)
    }
}

/// Passive fill event emitted by `QuoteLifecycle` or `BacktestEngine`.
#[pyclass(name = "FillEvent")]
#[derive(Debug, Clone)]
pub struct PyFillEvent {
    pub(crate) inner: FillEvent,
}

#[pymethods]
impl PyFillEvent {
    #[getter]
    fn order_id(&self) -> u64 {
        self.inner.order_id
    }

    #[getter]
    fn side(&self) -> &'static str {
        quote_side_str(self.inner.side)
    }

    #[getter]
    fn price(&self) -> f64 {
        self.inner.price
    }

    #[getter]
    fn qty(&self) -> f64 {
        self.inner.qty
    }

    #[getter]
    fn fill_ns(&self) -> i64 {
        self.inner.fill_ns
    }

    #[getter]
    fn lost_cancel_race(&self) -> bool {
        self.inner.lost_cancel_race
    }

    fn to_dict<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let dict = PyDict::new(py);
        dict.set_item("order_id", self.inner.order_id)?;
        dict.set_item("side", quote_side_str(self.inner.side))?;
        dict.set_item("price", self.inner.price)?;
        dict.set_item("qty", self.inner.qty)?;
        dict.set_item("fill_ns", self.inner.fill_ns)?;
        dict.set_item("lost_cancel_race", self.inner.lost_cancel_race)?;
        Ok(dict)
    }

    fn __repr__(&self) -> String {
        format!(
            "FillEvent(id={}, side='{}', price={}, qty={}, fill_ns={}, lost_cancel_race={})",
            self.inner.order_id,
            quote_side_str(self.inner.side),
            self.inner.price,
            self.inner.qty,
            self.inner.fill_ns,
            self.inner.lost_cancel_race
        )
    }
}

/// Passive quote lifecycle and cancel-race simulator.
#[pyclass(name = "QuoteLifecycle")]
#[derive(Debug, Clone)]
pub struct PyQuoteLifecycle {
    inner: QuoteLifecycle,
}

#[pymethods]
impl PyQuoteLifecycle {
    #[new]
    #[pyo3(signature = (fill_mode = "fifo", latency = None))]
    fn new(fill_mode: &str, latency: Option<&PyLatencyModel>) -> PyResult<Self> {
        let mode = parse_fill_mode(fill_mode)?;
        let lat = latency.map(|l| l.inner).unwrap_or_else(LatencyModel::zero);
        Ok(Self {
            inner: QuoteLifecycle::new(mode, lat),
        })
    }

    #[pyo3(signature = (now_ns, side, price, qty, queue_ahead = 0.0))]
    fn submit(
        &mut self,
        now_ns: i64,
        side: &str,
        price: f64,
        qty: f64,
        queue_ahead: f64,
    ) -> PyResult<Option<u64>> {
        let s = parse_quote_side(side)?;
        Ok(self.inner.submit(now_ns, s, price, qty, queue_ahead))
    }

    fn request_cancel(&mut self, now_ns: i64) -> bool {
        self.inner.request_cancel(now_ns)
    }

    fn advance_time(&mut self, now_ns: i64) {
        self.inner.advance_time(now_ns);
    }

    fn on_trade(&mut self, trade_ns: i64, trade_price: f64, trade_qty: f64) -> Option<PyFillEvent> {
        self.inner
            .on_trade(trade_ns, trade_price, trade_qty)
            .map(|inner| PyFillEvent { inner })
    }

    fn active_order<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        let Some(order) = self.inner.active_order() else {
            return Ok(None);
        };
        let dict = PyDict::new(py);
        dict.set_item("id", order.id)?;
        dict.set_item("side", quote_side_str(order.side))?;
        dict.set_item("price", order.price)?;
        dict.set_item("qty", order.qty)?;
        dict.set_item("queue_ahead", order.queue_ahead)?;
        dict.set_item("submitted_ns", order.submitted_ns)?;
        dict.set_item("live_at_ns", order.live_at_ns)?;
        dict.set_item("cancel_effective_ns", order.cancel_effective_ns)?;
        Ok(Some(dict))
    }
}

/// One decoded Databento DBN Market-By-Order (`MboMsg`) record.
#[pyclass(name = "MboRecord")]
#[derive(Debug, Clone)]
pub struct PyMboRecord {
    pub(crate) inner: MboRecord,
}

#[pymethods]
impl PyMboRecord {
    #[getter]
    fn publisher_id(&self) -> u16 {
        self.inner.publisher_id
    }

    #[getter]
    fn instrument_id(&self) -> u32 {
        self.inner.instrument_id
    }

    #[getter]
    fn ts_event(&self) -> u64 {
        self.inner.ts_event
    }

    #[getter]
    fn ts_recv(&self) -> u64 {
        self.inner.ts_recv
    }

    #[getter]
    fn ts_in_delta(&self) -> i32 {
        self.inner.ts_in_delta
    }

    #[getter]
    fn order_id(&self) -> u64 {
        self.inner.order_id
    }

    #[getter]
    fn price_fixed(&self) -> i64 {
        self.inner.price_fixed
    }

    #[getter]
    fn price(&self) -> Option<f64> {
        self.inner.price_f64()
    }

    #[getter]
    fn size(&self) -> u32 {
        self.inner.size
    }

    #[getter]
    fn flags(&self) -> u8 {
        self.inner.flags
    }

    #[getter]
    fn channel_id(&self) -> u8 {
        self.inner.channel_id
    }

    #[getter]
    fn action(&self) -> &'static str {
        mbo_action_str(self.inner.action)
    }

    #[getter]
    fn side(&self) -> &'static str {
        mbo_side_str(self.inner.side)
    }

    #[getter]
    fn sequence(&self) -> u32 {
        self.inner.sequence
    }

    #[getter]
    fn is_last(&self) -> bool {
        (self.inner.flags & F_LAST) != 0
    }

    #[getter]
    fn is_snapshot(&self) -> bool {
        (self.inner.flags & F_SNAPSHOT) != 0
    }
}

/// Exact fixed-point FIFO Market-By-Order (L3) book for Databento MBO streams.
#[pyclass(name = "MboBook")]
#[derive(Debug, Default, Clone)]
pub struct PyMboBook {
    inner: MboBook,
}

#[pymethods]
impl PyMboBook {
    #[new]
    fn new() -> Self {
        Self {
            inner: MboBook::new(),
        }
    }

    fn apply(&mut self, record: &PyMboRecord) {
        self.inner.apply(&record.inner);
    }

    fn clear(&mut self) {
        self.inner.clear();
    }

    fn order_count(&self) -> usize {
        self.inner.order_count()
    }

    fn best_bid(&self) -> Option<(i64, u64)> {
        self.inner.best_bid()
    }

    fn best_ask(&self) -> Option<(i64, u64)> {
        self.inner.best_ask()
    }

    fn mid_price(&self) -> Option<f64> {
        self.inner.mid_price_f64()
    }

    fn level_qty(&self, side: &str, price_fixed: i64) -> PyResult<u64> {
        Ok(self.inner.level_qty(parse_mbo_side(side)?, price_fixed))
    }

    fn queue_ahead(&self, order_id: u64) -> Option<(usize, u64)> {
        self.inner.queue_ahead(order_id)
    }
}

/// Streaming reader for Databento `.dbn` and `.dbn.zst` MBO files.
#[pyclass(name = "DbnMboReader", unsendable)]
pub struct PyDbnMboReader {
    inner: DbnMboReader,
}

#[pymethods]
impl PyDbnMboReader {
    #[new]
    fn new(path: &str) -> PyResult<Self> {
        let reader =
            DbnMboReader::open(Path::new(path)).map_err(|e| PyIOError::new_err(e.to_string()))?;
        Ok(Self { inner: reader })
    }

    fn metadata<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let m = self.inner.metadata();
        let dict = PyDict::new(py);
        dict.set_item("version", m.version)?;
        dict.set_item("dataset", &m.dataset)?;
        dict.set_item("schema", m.schema)?;
        dict.set_item("start_ns", m.start_ns)?;
        dict.set_item("end_ns", m.end_ns)?;
        dict.set_item("limit", m.limit)?;
        Ok(dict)
    }

    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&mut self) -> PyResult<Option<PyMboRecord>> {
        match self.inner.next() {
            Some(Ok(rec)) => Ok(Some(PyMboRecord { inner: rec })),
            Some(Err(e)) => Err(PyIOError::new_err(e.to_string())),
            None => Ok(None),
        }
    }
}

/// Python extension module for `bruit-core`.
#[pymodule]
fn bruit_py(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyLatencyModel>()?;
    m.add_class::<PyLatencyProfile>()?;
    m.add_class::<PyDynamicFeeAccount>()?;
    m.add_class::<PyRiskConfig>()?;
    m.add_class::<PyRiskManager>()?;
    m.add_class::<PyFillEvent>()?;
    m.add_class::<PyQuoteLifecycle>()?;
    m.add_class::<PyMboRecord>()?;
    m.add_class::<PyMboBook>()?;
    m.add_class::<PyDbnMboReader>()?;
    m.add_class::<PyMarketState>()?;
    m.add_class::<PyQuoteAction>()?;
    m.add_class::<PyBacktestResult>()?;
    m.add_class::<PyBacktestEngine>()?;
    Ok(())
}
