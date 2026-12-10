use crate::error::{Error, Result};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub symbols: Vec<String>,
    pub depth: usize,
    pub trades: bool,
    pub candle_interval: Option<u32>,
    pub websocket_url: String,
    /// Dedicated authenticated market-data endpoint; not the order-entry socket.
    pub l3_websocket_url: String,
    /// Optional diagnostic JSON ping; zero disables extra application traffic.
    pub l3_application_ping_interval_ms: u64,
    pub private_websocket_url: String,
    pub rest_url: String,
    pub queue_capacity: usize,
    /// Optional bounded in-memory receive timestamps for latency experiments.
    pub arrival_trace_capacity: usize,
    /// Optional per-book timing trace, recorded before freshness filtering.
    pub stage_trace_capacity: usize,
    /// Keep the collect executor active while idle; uses one CPU core.
    pub busy_poll: bool,
    pub latency_trace_capacity: usize,
    /// Disable per-book samples for long probe-only captures; keep RTT/startup samples.
    pub latency_trace_freshness: bool,
    pub tcp_nodelay: bool,
    /// Zero disables active WebSocket control-frame probes.
    pub latency_probe_interval_ms: u64,
    /// Diagnostic-only alternation of active/parked executor periods.
    pub latency_polling_cycle_ms: u64,
    pub idle_timeout_ms: u64,
    pub snapshot_timeout_ms: u64,
    pub max_event_age_ms: u64,
    pub reconnect_min_ms: u64,
    pub reconnect_max_ms: u64,
    pub metrics_interval_secs: u64,
    pub record_path: Option<PathBuf>,
    pub strategy: StrategyConfig,
    pub risk: RiskConfig,
    pub simulation: SimulationConfig,
    pub live: LiveConfig,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StrategyConfig {
    pub enabled: bool,
    pub imbalance_threshold: Decimal,
    pub quantity: Decimal,
    pub cooldown_ms: u64,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RiskConfig {
    pub max_order_notional: Decimal,
    pub max_position: Decimal,
    pub max_daily_loss: Decimal,
    pub max_spread_bps: Decimal,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SimulationConfig {
    /// Optional durable paper account; ignored by collect, live and raw replay.
    pub state_path: Option<PathBuf>,
    pub initial_cash: Decimal,
    pub fee_bps: Decimal,
    pub slippage_bps: Decimal,
    pub latency_ms: u64,
    pub max_fill_delay_ms: u64,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LiveConfig {
    pub enabled: bool,
    pub journal_path: PathBuf,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            symbols: vec!["BTC/USD".into()],
            depth: 10,
            trades: false,
            candle_interval: None,
            websocket_url: "wss://ws.kraken.com/v2".into(),
            l3_websocket_url: "wss://ws-l3.kraken.com/v2".into(),
            l3_application_ping_interval_ms: 0,
            private_websocket_url: "wss://ws-auth.kraken.com/v2".into(),
            rest_url: "https://api.kraken.com".into(),
            queue_capacity: 1024,
            arrival_trace_capacity: 0,
            stage_trace_capacity: 0,
            busy_poll: false,
            latency_trace_capacity: 0,
            latency_trace_freshness: true,
            tcp_nodelay: false,
            latency_probe_interval_ms: 0,
            latency_polling_cycle_ms: 0,
            idle_timeout_ms: 15_000,
            snapshot_timeout_ms: 15_000,
            max_event_age_ms: 1000,
            reconnect_min_ms: 1000,
            reconnect_max_ms: 60_000,
            metrics_interval_secs: 30,
            record_path: None,
            strategy: StrategyConfig::default(),
            risk: RiskConfig::default(),
            simulation: SimulationConfig::default(),
            live: LiveConfig::default(),
        }
    }
}
impl Default for StrategyConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            imbalance_threshold: Decimal::new(6, 1),
            quantity: Decimal::new(1, 3),
            cooldown_ms: 1000,
        }
    }
}
impl Default for RiskConfig {
    fn default() -> Self {
        Self {
            max_order_notional: 100.into(),
            max_position: Decimal::new(1, 2),
            max_daily_loss: 50.into(),
            max_spread_bps: 100.into(),
        }
    }
}
impl Default for SimulationConfig {
    fn default() -> Self {
        Self {
            state_path: None,
            initial_cash: 10_000.into(),
            fee_bps: 26.into(),
            slippage_bps: 5.into(),
            latency_ms: 10,
            max_fill_delay_ms: 1000,
        }
    }
}
impl Default for LiveConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            journal_path: "orders.jsonl".into(),
        }
    }
}
impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)?;
        let config: Self = toml::from_str(&text).map_err(|e| Error::Config(e.to_string()))?;
        config.validate()?;
        Ok(config)
    }
    pub fn validate(&self) -> Result<()> {
        let bad = |s: &str| Error::Config(s.into());
        if self.symbols.is_empty()
            || self.symbols.iter().collect::<HashSet<_>>().len() != self.symbols.len()
        {
            return Err(bad("symbols must be nonempty and unique"));
        }
        let mut quote_currency = None;
        for symbol in &self.symbols {
            let (base, quote) = symbol
                .split_once('/')
                .ok_or_else(|| bad("symbols must use BASE/QUOTE"))?;
            if base.is_empty() || quote.is_empty() || quote.contains('/') {
                return Err(bad("invalid symbol"));
            }
            if quote_currency.is_some_and(|q| q != quote) {
                return Err(bad(
                    "all symbols must share a quote currency for portfolio accounting",
                ));
            }
            quote_currency = Some(quote);
        }
        if self
            .candle_interval
            .is_some_and(|i| ![1, 5, 15, 30, 60, 240, 1440, 10080, 21600].contains(&i))
        {
            return Err(bad("unsupported candle interval"));
        }
        if ![10, 25, 100, 500, 1000].contains(&self.depth) {
            return Err(bad("unsupported book depth"));
        }
        if self.latency_polling_cycle_ms > 0
            && (!self.busy_poll
                || self.latency_trace_capacity == 0
                || !(1000..=60000).contains(&self.latency_polling_cycle_ms))
        {
            return Err(bad(
                "polling cycle requires busy_poll, latency trace, and 1000..=60000 ms periods",
            ));
        }
        if self.latency_trace_capacity > 1_000_000 {
            return Err(bad("latency trace capacity must be 0..=1000000"));
        }
        if self.latency_probe_interval_ms > 0
            && (self.latency_probe_interval_ms < 100
                || self.latency_probe_interval_ms > 60000
                || self.latency_trace_capacity == 0)
        {
            return Err(bad(
                "latency probes require a trace and interval 100..=60000 ms",
            ));
        }
        if self.stage_trace_capacity > 1_000_000 {
            return Err(bad("stage trace capacity must be 0..=1000000"));
        }
        if self.arrival_trace_capacity > 1_000_000 {
            return Err(bad("arrival trace capacity must be 0..=1000000"));
        }
        if self.queue_capacity == 0 || self.queue_capacity > 1_000_000 {
            return Err(bad("queue capacity must be 1..=1000000"));
        }
        if [
            self.idle_timeout_ms,
            self.snapshot_timeout_ms,
            self.max_event_age_ms,
            self.reconnect_min_ms,
            self.metrics_interval_secs,
        ]
        .contains(&0)
            || self.reconnect_max_ms < self.reconnect_min_ms
        {
            return Err(bad("invalid timeout or reconnect bounds"));
        }
        if self.strategy.quantity <= Decimal::ZERO
            || self.strategy.imbalance_threshold <= Decimal::ZERO
            || self.strategy.imbalance_threshold >= Decimal::ONE
        {
            return Err(bad(
                "strategy quantity must be positive and imbalance threshold between 0 and 1",
            ));
        }
        if [
            self.risk.max_order_notional,
            self.risk.max_position,
            self.risk.max_daily_loss,
            self.risk.max_spread_bps,
            self.simulation.initial_cash,
        ]
        .iter()
        .any(|v| *v <= Decimal::ZERO)
        {
            return Err(bad("risk limits and initial cash must be positive"));
        }
        if self.simulation.max_fill_delay_ms == 0 {
            return Err(bad("maximum simulation fill delay must be positive"));
        }
        if [self.simulation.fee_bps, self.simulation.slippage_bps]
            .iter()
            .any(|v| *v < Decimal::ZERO || *v >= Decimal::from(10_000))
        {
            return Err(bad("fee/slippage must be in [0,10000) basis points"));
        }
        for (text, scheme) in [
            (&self.websocket_url, "wss"),
            (&self.private_websocket_url, "wss"),
            (&self.rest_url, "https"),
        ] {
            let url = url::Url::parse(text).map_err(|_| bad("invalid endpoint URL"))?;
            let local = matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
            if url.scheme() != scheme && !(local && matches!(url.scheme(), "http" | "ws")) {
                return Err(bad("endpoints must use TLS except loopback test servers"));
            }
            if !url.username().is_empty() || url.password().is_some() {
                return Err(bad("credentials must not appear in endpoint URLs"));
            }
        }
        if self
            .simulation
            .state_path
            .as_ref()
            .is_some_and(|p| p.as_os_str().is_empty())
        {
            return Err(bad("paper state path is empty"));
        }
        if self.live.journal_path.as_os_str().is_empty() {
            return Err(bad("journal path is empty"));
        }
        Ok(())
    }
}
