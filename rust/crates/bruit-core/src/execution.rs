//! Generic Layer-2 execution infrastructure: dynamic fee-tier tracking,
//! configurable order/cancel latency, and passive quote cancel-race lifecycle.
//!
//! Contains only venue-level mechanics and reusable execution primitives —
//! no proprietary alpha signals, weights, or tuned strategy parameters.

use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

/// 30 days expressed in nanoseconds.
pub const THIRTY_DAYS_NS: i64 = 30 * 86_400 * 1_000_000_000;

/// One tier in a volume- or balance-based spot fee schedule.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct FeeTier {
    pub name: &'static str,
    pub min_usd: f64,
    pub maker_bps: f64,
    pub taker_bps: f64,
}

/// Candidate public Kraken Pro spot fee schedule (maker/taker in basis points;
/// 1% = 100 bps). Actual account eligibility, regional rules, and custom
/// rebates remain unverified until live account validation.
pub const KRAKEN_PRO_SPOT_TIERS: [FeeTier; 17] = [
    FeeTier {
        name: "Tier 1",
        min_usd: 0.0,
        maker_bps: 40.0,
        taker_bps: 80.0,
    },
    FeeTier {
        name: "Tier 2",
        min_usd: 2_500.0,
        maker_bps: 30.0,
        taker_bps: 60.0,
    },
    FeeTier {
        name: "Tier 3",
        min_usd: 10_000.0,
        maker_bps: 22.0,
        taker_bps: 38.0,
    },
    FeeTier {
        name: "Tier 4",
        min_usd: 25_000.0,
        maker_bps: 20.0,
        taker_bps: 35.0,
    },
    FeeTier {
        name: "Tier 5",
        min_usd: 50_000.0,
        maker_bps: 15.0,
        taker_bps: 30.0,
    },
    FeeTier {
        name: "Tier 6",
        min_usd: 100_000.0,
        maker_bps: 12.0,
        taker_bps: 25.0,
    },
    FeeTier {
        name: "Tier 7",
        min_usd: 250_000.0,
        maker_bps: 10.0,
        taker_bps: 22.0,
    },
    FeeTier {
        name: "Tier 8",
        min_usd: 500_000.0,
        maker_bps: 8.0,
        taker_bps: 20.0,
    },
    FeeTier {
        name: "Tier 9",
        min_usd: 1_000_000.0,
        maker_bps: 6.0,
        taker_bps: 18.0,
    },
    FeeTier {
        name: "Tier 10",
        min_usd: 2_500_000.0,
        maker_bps: 4.0,
        taker_bps: 15.0,
    },
    FeeTier {
        name: "Tier 11",
        min_usd: 5_000_000.0,
        maker_bps: 2.0,
        taker_bps: 12.0,
    },
    FeeTier {
        name: "Tier 12",
        min_usd: 10_000_000.0,
        maker_bps: 0.0,
        taker_bps: 10.0,
    },
    FeeTier {
        name: "Pro 1",
        min_usd: 50_000_000.0,
        maker_bps: 0.0,
        taker_bps: 9.0,
    },
    FeeTier {
        name: "Pro 2",
        min_usd: 100_000_000.0,
        maker_bps: 0.0,
        taker_bps: 8.0,
    },
    FeeTier {
        name: "Pro 3",
        min_usd: 250_000_000.0,
        maker_bps: 0.0,
        taker_bps: 7.0,
    },
    FeeTier {
        name: "Pro 4",
        min_usd: 400_000_000.0,
        maker_bps: 0.0,
        taker_bps: 6.0,
    },
    FeeTier {
        name: "Pro 5",
        min_usd: 500_000_000.0,
        maker_bps: 0.0,
        taker_bps: 5.0,
    },
];

/// Return the most favorable fee tier for `max(rolling_30d_volume_usd, assets_on_platform_usd)`.
pub fn lookup_tier(
    rolling_30d_volume_usd: f64,
    assets_on_platform_usd: f64,
    tiers: &[FeeTier],
) -> FeeTier {
    assert!(!tiers.is_empty(), "fee tier schedule must not be empty");
    assert!(
        rolling_30d_volume_usd >= 0.0 && assets_on_platform_usd >= 0.0,
        "volume and assets_on_platform must be non-negative"
    );
    let basis = rolling_30d_volume_usd.max(assets_on_platform_usd);
    let mut active = tiers[0];
    for &tier in tiers {
        if basis >= tier.min_usd {
            active = tier;
        } else {
            break;
        }
    }
    active
}

/// Generalized multi-asset fee schedule supporting crypto/FX notional bps tiers,
/// equities per-share + venue maker/taker mil rebates, and futures/options per-contract fees.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum FeeSchedule {
    /// Rolling 30-day notional USD volume / AoP tier schedule (maker/taker in bps).
    NotionalBpsTiers(&'static [FeeTier]),
    /// Equities cost-plus DMA / exchange per-share schedule.
    /// Negative `maker_per_share_usd` represents a liquidity-adding rebate (e.g. `-0.0020`).
    PerShare {
        maker_per_share_usd: f64,
        taker_per_share_usd: f64,
        clearing_per_share_usd: f64,
    },
    /// Futures / options per-contract schedule (exchange + clearing per contract).
    PerContract {
        maker_per_contract_usd: f64,
        taker_per_contract_usd: f64,
        clearing_per_contract_usd: f64,
    },
}

/// Summary snapshot of a `DynamicFeeAccount`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AccountSummary {
    pub initial_balance_usd: f64,
    pub starting_30d_volume_usd: f64,
    pub ending_equity_usd: f64,
    pub total_traded_usd: f64,
    pub ending_30d_volume_usd: f64,
    pub ending_tier: String,
    pub ending_maker_bps: f64,
    pub ending_taker_bps: f64,
    pub gross_pnl_usd: f64,
    pub fees_usd: f64,
    pub net_pnl_usd: f64,
    pub net_return_pct: f64,
    pub max_drawdown_usd: f64,
    pub tier_transitions: usize,
}

/// Tracks account equity, rolling 30-day traded volume, and live fee schedule/tier.
#[derive(Debug, Clone)]
pub struct DynamicFeeAccount {
    pub initial_balance_usd: f64,
    pub equity_usd: f64,
    pub peak_equity_usd: f64,
    pub max_drawdown_usd: f64,
    pub starting_30d_volume_usd: f64,
    schedule: FeeSchedule,
    window: VecDeque<(i64, f64)>,
    window_vol_usd: f64,
    pub total_traded_usd: f64,
    pub total_maker_usd: f64,
    pub total_taker_usd: f64,
    pub total_fees_usd: f64,
    pub total_gross_pnl_usd: f64,
    tier_history: Vec<(i64, &'static str)>,
}

impl DynamicFeeAccount {
    /// Create a new account using the public Kraken Pro spot tier schedule.
    pub fn kraken_pro(initial_balance_usd: f64, starting_30d_volume_usd: f64) -> Self {
        Self::new(
            initial_balance_usd,
            starting_30d_volume_usd,
            &KRAKEN_PRO_SPOT_TIERS,
        )
    }

    /// Create a new account with a custom static notional-bps tier schedule.
    pub fn new(
        initial_balance_usd: f64,
        starting_30d_volume_usd: f64,
        tiers: &'static [FeeTier],
    ) -> Self {
        assert!(!tiers.is_empty(), "fee tier schedule must not be empty");
        Self::with_schedule(
            initial_balance_usd,
            starting_30d_volume_usd,
            FeeSchedule::NotionalBpsTiers(tiers),
        )
    }

    /// Create an equities account with per-share maker/taker rates (negative maker = rebate)
    /// plus per-share clearing/regulatory fees.
    pub fn equities(
        initial_balance_usd: f64,
        maker_per_share_usd: f64,
        taker_per_share_usd: f64,
        clearing_per_share_usd: f64,
    ) -> Self {
        Self::with_schedule(
            initial_balance_usd,
            0.0,
            FeeSchedule::PerShare {
                maker_per_share_usd,
                taker_per_share_usd,
                clearing_per_share_usd,
            },
        )
    }

    /// Create a futures/options account with per-contract maker/taker and clearing fees.
    pub fn futures(
        initial_balance_usd: f64,
        maker_per_contract_usd: f64,
        taker_per_contract_usd: f64,
        clearing_per_contract_usd: f64,
    ) -> Self {
        Self::with_schedule(
            initial_balance_usd,
            0.0,
            FeeSchedule::PerContract {
                maker_per_contract_usd,
                taker_per_contract_usd,
                clearing_per_contract_usd,
            },
        )
    }

    /// Create an account with an arbitrary `FeeSchedule`.
    pub fn with_schedule(
        initial_balance_usd: f64,
        starting_30d_volume_usd: f64,
        schedule: FeeSchedule,
    ) -> Self {
        assert!(
            initial_balance_usd > 0.0,
            "initial_balance_usd must be positive"
        );
        assert!(
            starting_30d_volume_usd >= 0.0,
            "starting_30d_volume_usd must be non-negative"
        );
        if let FeeSchedule::NotionalBpsTiers(tiers) = schedule {
            assert!(!tiers.is_empty(), "fee tier schedule must not be empty");
        }
        Self {
            initial_balance_usd,
            equity_usd: initial_balance_usd,
            peak_equity_usd: initial_balance_usd,
            max_drawdown_usd: 0.0,
            starting_30d_volume_usd,
            schedule,
            window: VecDeque::new(),
            window_vol_usd: 0.0,
            total_traded_usd: 0.0,
            total_maker_usd: 0.0,
            total_taker_usd: 0.0,
            total_fees_usd: 0.0,
            total_gross_pnl_usd: 0.0,
            tier_history: Vec::new(),
        }
    }

    pub fn schedule(&self) -> FeeSchedule {
        self.schedule
    }

    fn expire(&mut self, now_ns: i64) {
        let cutoff = now_ns.saturating_sub(THIRTY_DAYS_NS);
        while let Some(&(ts, vol)) = self.window.front() {
            if ts < cutoff {
                self.window.pop_front();
                self.window_vol_usd = (self.window_vol_usd - vol).max(0.0);
            } else {
                break;
            }
        }
    }

    /// Current rolling 30-day traded volume in USD (including starting volume).
    pub fn rolling_30d_volume_usd(&self) -> f64 {
        self.starting_30d_volume_usd + self.window_vol_usd
    }

    /// Active fee tier at `now_ns` (pass `0` to skip window expiration).
    /// For per-share or per-contract schedules, returns a descriptive label with `0.0` bps.
    pub fn current_tier(&mut self, now_ns: i64) -> FeeTier {
        if now_ns > 0 {
            self.expire(now_ns);
        }
        match self.schedule {
            FeeSchedule::NotionalBpsTiers(tiers) => lookup_tier(
                self.rolling_30d_volume_usd(),
                self.equity_usd.max(0.0),
                tiers,
            ),
            FeeSchedule::PerShare { .. } => FeeTier {
                name: "PerShare",
                min_usd: 0.0,
                maker_bps: 0.0,
                taker_bps: 0.0,
            },
            FeeSchedule::PerContract { .. } => FeeTier {
                name: "PerContract",
                min_usd: 0.0,
                maker_bps: 0.0,
                taker_bps: 0.0,
            },
        }
    }

    /// Record a fill using `(price, qty)` across any `FeeSchedule` (bps tiers, per-share,
    /// or per-contract). Returns the net fee charged in USD (negative = maker rebate earned).
    pub fn record_fill_qty(
        &mut self,
        ts_ns: i64,
        price: f64,
        qty: f64,
        is_maker: bool,
        gross_pnl_usd: f64,
    ) -> f64 {
        assert!(price > 0.0 && qty > 0.0, "price and qty must be positive");
        let notional_usd = price * qty;
        let fee_usd = match self.schedule {
            FeeSchedule::NotionalBpsTiers(_) => {
                let tier = self.current_tier(ts_ns);
                let fee_bps = if is_maker {
                    tier.maker_bps
                } else {
                    tier.taker_bps
                };
                notional_usd * (fee_bps / 10_000.0)
            }
            FeeSchedule::PerShare {
                maker_per_share_usd,
                taker_per_share_usd,
                clearing_per_share_usd,
            } => {
                if ts_ns > 0 {
                    self.expire(ts_ns);
                }
                let base = if is_maker {
                    maker_per_share_usd
                } else {
                    taker_per_share_usd
                };
                qty * (base + clearing_per_share_usd)
            }
            FeeSchedule::PerContract {
                maker_per_contract_usd,
                taker_per_contract_usd,
                clearing_per_contract_usd,
            } => {
                if ts_ns > 0 {
                    self.expire(ts_ns);
                }
                let base = if is_maker {
                    maker_per_contract_usd
                } else {
                    taker_per_contract_usd
                };
                qty * (base + clearing_per_contract_usd)
            }
        };
        self.apply_fill_accounting(ts_ns, notional_usd, is_maker, gross_pnl_usd, fee_usd);
        fee_usd
    }

    /// Record a notional-USD fill on a bps-tier schedule, charge fee at the active tier,
    /// and update equity & 30d volume. Returns the fee charged in USD.
    pub fn record_fill(
        &mut self,
        ts_ns: i64,
        notional_usd: f64,
        is_maker: bool,
        gross_pnl_usd: f64,
    ) -> f64 {
        assert!(notional_usd > 0.0, "notional_usd must be positive");
        let tier = self.current_tier(ts_ns);
        let fee_bps = if is_maker {
            tier.maker_bps
        } else {
            tier.taker_bps
        };
        let fee_usd = notional_usd * (fee_bps / 10_000.0);
        self.apply_fill_accounting(ts_ns, notional_usd, is_maker, gross_pnl_usd, fee_usd);
        fee_usd
    }

    fn apply_fill_accounting(
        &mut self,
        ts_ns: i64,
        notional_usd: f64,
        is_maker: bool,
        gross_pnl_usd: f64,
        fee_usd: f64,
    ) {
        self.window.push_back((ts_ns, notional_usd));
        self.window_vol_usd += notional_usd;
        self.total_traded_usd += notional_usd;
        if is_maker {
            self.total_maker_usd += notional_usd;
        } else {
            self.total_taker_usd += notional_usd;
        }

        self.total_fees_usd += fee_usd;
        self.total_gross_pnl_usd += gross_pnl_usd;
        self.equity_usd += gross_pnl_usd - fee_usd;
        if self.equity_usd > self.peak_equity_usd {
            self.peak_equity_usd = self.equity_usd;
        }
        let dd = self.peak_equity_usd - self.equity_usd;
        if dd > self.max_drawdown_usd {
            self.max_drawdown_usd = dd;
        }

        let new_tier = self.current_tier(ts_ns);
        if self
            .tier_history
            .last()
            .is_none_or(|&(_, name)| name != new_tier.name)
        {
            self.tier_history.push((ts_ns, new_tier.name));
        }
    }

    /// Number of tier transitions observed so far.
    pub fn tier_transitions(&self) -> usize {
        self.tier_history.len()
    }

    /// Produce a serializable summary snapshot.
    pub fn summary(&mut self) -> AccountSummary {
        let end_tier = self.current_tier(0);
        let net_pnl = self.equity_usd - self.initial_balance_usd;
        AccountSummary {
            initial_balance_usd: self.initial_balance_usd,
            starting_30d_volume_usd: self.starting_30d_volume_usd,
            ending_equity_usd: self.equity_usd,
            total_traded_usd: self.total_traded_usd,
            ending_30d_volume_usd: self.rolling_30d_volume_usd(),
            ending_tier: end_tier.name.to_string(),
            ending_maker_bps: end_tier.maker_bps,
            ending_taker_bps: end_tier.taker_bps,
            gross_pnl_usd: self.total_gross_pnl_usd,
            fees_usd: self.total_fees_usd,
            net_pnl_usd: net_pnl,
            net_return_pct: 100.0 * net_pnl / self.initial_balance_usd,
            max_drawdown_usd: self.max_drawdown_usd,
            tier_transitions: self.tier_history.len(),
        }
    }
}

/// One-way order/cancel transport latency model with optional deterministic jitter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LatencyModel {
    pub base_one_way_ns: i64,
    pub jitter_ns: i64,
    rng_state: u64,
}

impl LatencyModel {
    pub const fn zero() -> Self {
        Self {
            base_one_way_ns: 0,
            jitter_ns: 0,
            rng_state: 0x9e37_79b9_7f4a_7c15,
        }
    }

    pub const fn fixed(one_way_ns: i64) -> Self {
        Self {
            base_one_way_ns: one_way_ns,
            jitter_ns: 0,
            rng_state: 0x9e37_79b9_7f4a_7c15,
        }
    }

    pub const fn with_jitter(base_one_way_ns: i64, jitter_ns: i64, seed: u64) -> Self {
        Self {
            base_one_way_ns,
            jitter_ns,
            rng_state: if seed == 0 {
                0x9e37_79b9_7f4a_7c15
            } else {
                seed
            },
        }
    }

    /// Sample one deterministic one-way delay in nanoseconds (never negative).
    pub fn sample_ns(&mut self) -> i64 {
        if self.jitter_ns <= 0 {
            return self.base_one_way_ns.max(0);
        }
        // SplitMix64 step for fast, reproducible jitter.
        self.rng_state = self.rng_state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.rng_state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        let span = (self.jitter_ns as u64).saturating_mul(2).saturating_add(1);
        let delta = (z % span) as i64 - self.jitter_ns;
        (self.base_one_way_ns + delta).max(0)
    }
}

/// How inbound market-data latency (exchange `ts_event` -> strategy receive) is modeled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum InboundLatency {
    /// Use the feed's recorded capture receive timestamp (`ts_recv`), suitable for
    /// colocated or pre-recorded captures where `ts_recv - ts_event` is the wire delay.
    RecordedWire,
    /// Model inbound market-data delay explicitly from `ts_event` using a user-verified
    /// `LatencyModel` (e.g., 5 ms +/- 1 ms for a remote cloud/VPC deployment).
    Model(LatencyModel),
}

/// Two-leg latency profile separating inbound market-data delay (`ts_event` -> strategy)
/// from outbound order/cancel + local compute delay (strategy -> exchange matching engine).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LatencyProfile {
    pub inbound: InboundLatency,
    pub outbound: LatencyModel,
}

impl LatencyProfile {
    /// Zero inbound and zero outbound latency.
    pub const fn zero() -> Self {
        Self {
            inbound: InboundLatency::Model(LatencyModel::zero()),
            outbound: LatencyModel::zero(),
        }
    }

    /// Use the stream's recorded `ts_recv` as inbound time, plus `outbound` order/cancel latency.
    pub const fn recorded_inbound(outbound: LatencyModel) -> Self {
        Self {
            inbound: InboundLatency::RecordedWire,
            outbound,
        }
    }

    /// Symmetric inbound and outbound one-way latency with decorrelated deterministic jitter.
    pub const fn symmetric(one_way_ns: i64, jitter_ns: i64, seed: u64) -> Self {
        let out_seed = seed ^ 0x9e37_79b9_7f4a_7c15;
        Self {
            inbound: InboundLatency::Model(LatencyModel::with_jitter(one_way_ns, jitter_ns, seed)),
            outbound: LatencyModel::with_jitter(one_way_ns, jitter_ns, out_seed),
        }
    }

    /// Explicit asymmetric inbound market-data latency and outbound order/cancel latency.
    pub const fn asymmetric(md_latency: LatencyModel, order_latency: LatencyModel) -> Self {
        Self {
            inbound: InboundLatency::Model(md_latency),
            outbound: order_latency,
        }
    }

    /// Compute `(strategy_ts_ns, inbound_delay_ns)` for an exchange event at `exchange_ns`
    /// with optional recorded capture timestamp `recorded_recv_ns`.
    pub fn sample_inbound_ns(&mut self, exchange_ns: i64, recorded_recv_ns: i64) -> (i64, i64) {
        match &mut self.inbound {
            InboundLatency::RecordedWire => {
                let recv = if recorded_recv_ns > 0 {
                    recorded_recv_ns
                } else {
                    exchange_ns
                };
                let delay = if exchange_ns > 0 {
                    recv.saturating_sub(exchange_ns).max(0)
                } else {
                    0
                };
                (recv, delay)
            }
            InboundLatency::Model(model) => {
                let base = if exchange_ns > 0 {
                    exchange_ns
                } else {
                    recorded_recv_ns
                };
                let delay = model.sample_ns();
                (base.saturating_add(delay), delay)
            }
        }
    }

    /// Sample one outbound order/cancel transport + compute delay in nanoseconds.
    pub fn sample_outbound_ns(&mut self) -> i64 {
        self.outbound.sample_ns()
    }
}

/// Round a passive quote price conservatively to `tick_size`:
/// - `QuoteSide::Bid` rounds **down** to the nearest valid tick.
/// - `QuoteSide::Ask` rounds **up** to the nearest valid tick.
///
/// If `tick_size <= 0.0` or non-finite, returns `price` unchanged.
pub fn round_to_tick(price: f64, tick_size: f64, side: QuoteSide) -> f64 {
    if tick_size <= 0.0 || !tick_size.is_finite() || !price.is_finite() {
        return price;
    }
    let ticks = price / tick_size;
    let rounded_ticks = match side {
        QuoteSide::Bid => (ticks + 1e-9).floor(),
        QuoteSide::Ask => (ticks - 1e-9).ceil(),
    };
    rounded_ticks * tick_size
}

/// Passive quote fill realism model.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FillMode {
    /// Order fills only when a public trade prints strictly through the quote price.
    StrictThrough,
    /// Order fills when trades strictly cross, or when cumulative trade volume at
    /// the quote price depletes the resting queue ahead of our order.
    FifoQueue,
}

/// Side of a resting limit order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum QuoteSide {
    Bid,
    Ask,
}

/// State of a single resting or in-flight passive limit order.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct PassiveOrder {
    pub id: u64,
    pub side: QuoteSide,
    pub price: f64,
    pub qty: f64,
    pub queue_ahead: f64,
    pub submitted_ns: i64,
    pub live_at_ns: i64,
    pub cancel_effective_ns: Option<i64>,
}

/// Emitted when a resting passive order is filled by a trade print.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct FillEvent {
    pub order_id: u64,
    pub side: QuoteSide,
    pub price: f64,
    pub qty: f64,
    pub fill_ns: i64,
    /// True if a cancel had already been sent (`cancel_effective_ns.is_some()`),
    /// meaning we lost the cancel race.
    pub lost_cancel_race: bool,
}

/// Generic single-order passive quote lifecycle and cancel-race simulator.
///
/// Supports posting, cancelling with transport delay, and matching against
/// incoming trade prints under either `FillMode::StrictThrough` or `FillMode::FifoQueue`.
#[derive(Debug, Clone)]
pub struct QuoteLifecycle {
    pub fill_mode: FillMode,
    pub latency: LatencyModel,
    next_order_id: u64,
    active: Option<PassiveOrder>,
}

impl QuoteLifecycle {
    pub fn new(fill_mode: FillMode, latency: LatencyModel) -> Self {
        Self {
            fill_mode,
            latency,
            next_order_id: 1,
            active: None,
        }
    }

    pub fn active_order(&self) -> Option<&PassiveOrder> {
        self.active.as_ref()
    }

    /// Submit a new passive quote if no order is currently active (or after a
    /// previous cancel has already taken effect at `now_ns`).
    pub fn submit(
        &mut self,
        now_ns: i64,
        side: QuoteSide,
        price: f64,
        qty: f64,
        queue_ahead: f64,
    ) -> Option<u64> {
        let delay = self.latency.sample_ns();
        self.submit_with_delay(now_ns, delay, side, price, qty, queue_ahead)
    }

    /// Submit a new passive quote at exchange time `now_ns` that becomes live at
    /// `now_ns + delay_ns` (allowing explicit inbound + outbound reaction delay).
    pub fn submit_with_delay(
        &mut self,
        now_ns: i64,
        delay_ns: i64,
        side: QuoteSide,
        price: f64,
        qty: f64,
        queue_ahead: f64,
    ) -> Option<u64> {
        self.advance_time(now_ns);
        if self.active.is_some() {
            return None;
        }
        let id = self.next_order_id;
        self.next_order_id += 1;
        self.active = Some(PassiveOrder {
            id,
            side,
            price,
            qty,
            queue_ahead: queue_ahead.max(0.0),
            submitted_ns: now_ns,
            live_at_ns: now_ns.saturating_add(delay_ns.max(0)),
            cancel_effective_ns: None,
        });
        Some(id)
    }

    /// Request cancellation of the active order; takes effect after one-way latency.
    pub fn request_cancel(&mut self, now_ns: i64) -> bool {
        let delay = self.latency.sample_ns();
        self.request_cancel_with_delay(now_ns, delay)
    }

    /// Request cancellation at exchange time `now_ns` taking effect at `now_ns + delay_ns`.
    pub fn request_cancel_with_delay(&mut self, now_ns: i64, delay_ns: i64) -> bool {
        self.advance_time(now_ns);
        if let Some(order) = self.active.as_mut()
            && order.cancel_effective_ns.is_none()
        {
            let eff = now_ns.saturating_add(delay_ns.max(0)).max(order.live_at_ns);
            order.cancel_effective_ns = Some(eff);
            if eff <= now_ns {
                self.active = None;
            }
            return true;
        }
        false
    }

    /// Expire any order whose pending cancel has reached the venue by `now_ns`.
    pub fn advance_time(&mut self, now_ns: i64) {
        if let Some(order) = self.active
            && let Some(eff) = order.cancel_effective_ns
            && now_ns >= eff
        {
            self.active = None;
        }
    }

    /// Process a public trade print `(trade_ns, trade_price, trade_qty)` and
    /// return a `FillEvent` if our active resting order is filled.
    pub fn on_trade(
        &mut self,
        trade_ns: i64,
        trade_price: f64,
        trade_qty: f64,
    ) -> Option<FillEvent> {
        self.advance_time(trade_ns);
        let order = self.active.as_mut()?;
        if trade_ns < order.live_at_ns {
            return None;
        }

        let strictly_through = match order.side {
            QuoteSide::Bid => trade_price < order.price,
            QuoteSide::Ask => trade_price > order.price,
        };
        let at_price = (trade_price - order.price).abs() <= 1e-12;

        let filled = if strictly_through {
            true
        } else if at_price && self.fill_mode == FillMode::FifoQueue {
            order.queue_ahead -= trade_qty.max(0.0);
            order.queue_ahead <= 0.0
        } else {
            false
        };

        if filled {
            let filled_order = self.active.take()?;
            Some(FillEvent {
                order_id: filled_order.id,
                side: filled_order.side,
                price: filled_order.price,
                qty: filled_order.qty,
                fill_ns: trade_ns,
                lost_cancel_race: filled_order.cancel_effective_ns.is_some(),
            })
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fee_tier_lookup_uses_max_of_volume_and_aop() {
        assert_eq!(lookup_tier(0.0, 0.0, &KRAKEN_PRO_SPOT_TIERS).name, "Tier 1");
        assert_eq!(
            lookup_tier(0.0, 50_000.0, &KRAKEN_PRO_SPOT_TIERS).name,
            "Tier 5"
        );
        assert_eq!(
            lookup_tier(10_000_000.0, 50_000.0, &KRAKEN_PRO_SPOT_TIERS).maker_bps,
            0.0
        );
        assert_eq!(
            lookup_tier(500_000_000.0, 0.0, &KRAKEN_PRO_SPOT_TIERS).taker_bps,
            5.0
        );
    }

    #[test]
    fn dynamic_fee_account_tracks_rolling_window_and_transitions() {
        let mut acct = DynamicFeeAccount::kraken_pro(50_000.0, 0.0);
        // Starts at Tier 5 (AoP = $50k => 15 bps maker)
        assert_eq!(acct.current_tier(1_000).maker_bps, 15.0);

        let fee1 = acct.record_fill(1_000, 100_000.0, true, 0.0);
        assert!((fee1 - 150.0).abs() < 1e-6);
        // After $100k volume => Tier 6 (12 bps maker)
        assert_eq!(acct.current_tier(2_000).name, "Tier 6");

        // After 31 days, the $100k fill expires and drops back to AoP-governed tier
        let later = 1_000 + THIRTY_DAYS_NS + 1_000_000;
        assert_eq!(acct.current_tier(later).name, "Tier 4"); // equity is $49,850 (< $50k)
    }

    #[test]
    fn cancel_race_fills_when_trade_arrives_before_cancel_effective() {
        let mut ql = QuoteLifecycle::new(FillMode::StrictThrough, LatencyModel::fixed(200_000));
        let id = ql
            .submit(1_000_000, QuoteSide::Bid, 100.0, 1.0, 5.0)
            .unwrap();
        assert_eq!(id, 1);

        // Trade before order is live at 1_200_000 does not fill
        assert!(ql.on_trade(1_100_000, 99.0, 1.0).is_none());

        // Cancel sent at 1_500_000 -> effective at 1_700_000
        assert!(ql.request_cancel(1_500_000));
        // Adverse trade arrives at 1_600_000 -> loses cancel race!
        let fill = ql.on_trade(1_600_000, 99.5, 1.0).unwrap();
        assert!(fill.lost_cancel_race);
        assert_eq!(fill.price, 100.0);
        assert!(ql.active_order().is_none());
    }

    #[test]
    fn cancel_succeeds_before_late_trade() {
        let mut ql = QuoteLifecycle::new(FillMode::FifoQueue, LatencyModel::fixed(200_000));
        ql.submit(1_000_000, QuoteSide::Ask, 100.0, 1.0, 2.0)
            .unwrap();
        // Partial trade at ask price depletes queue from 2.0 -> 0.5 (no fill yet)
        assert!(ql.on_trade(1_300_000, 100.0, 1.5).is_none());
        // Cancel sent at 1_400_000 -> effective at 1_600_000
        assert!(ql.request_cancel(1_400_000));
        // Trade arrives at 1_650_000 -> already cancelled!
        assert!(ql.on_trade(1_650_000, 101.0, 5.0).is_none());
        assert!(ql.active_order().is_none());
    }

    #[test]
    fn fifo_queue_fills_when_queue_depleted_at_price() {
        let mut ql = QuoteLifecycle::new(FillMode::FifoQueue, LatencyModel::zero());
        ql.submit(1_000, QuoteSide::Bid, 50.0, 0.5, 3.0).unwrap();
        assert!(ql.on_trade(1_001, 50.0, 2.0).is_none());
        let fill = ql.on_trade(1_002, 50.0, 1.0).unwrap();
        assert!(!fill.lost_cancel_race);
        assert_eq!(fill.qty, 0.5);
    }

    #[test]
    fn equities_per_share_schedule_supports_maker_rebates_and_taker_fees() {
        // Nasdaq-style: -20 mils ($-0.0020/sh) maker rebate, +30 mils ($0.0030/sh) taker, +$0.0002 clearing
        let mut acct = DynamicFeeAccount::equities(100_000.0, -0.0020, 0.0030, 0.0002);
        // 1,000 shares maker -> net rebate -$1.80 -> equity increases to $100,001.80
        let maker_fee = acct.record_fill_qty(1_000, 150.0, 1_000.0, true, 0.0);
        assert!((maker_fee - (-1.80)).abs() < 1e-9);
        assert!((acct.equity_usd - 100_001.80).abs() < 1e-9);

        // 1,000 shares taker -> net fee +$3.20 -> equity drops to $99,998.60
        let taker_fee = acct.record_fill_qty(2_000, 150.0, 1_000.0, false, 0.0);
        assert!((taker_fee - 3.20).abs() < 1e-9);
        assert!((acct.equity_usd - 99_998.60).abs() < 1e-9);
        assert_eq!(acct.summary().ending_tier, "PerShare");
    }

    #[test]
    fn futures_per_contract_schedule_charges_exchange_and_clearing() {
        let mut acct = DynamicFeeAccount::futures(100_000.0, 0.85, 0.85, 0.40);
        let fee = acct.record_fill_qty(1_000, 5_000.0, 10.0, false, 250.0);
        assert!((fee - 12.50).abs() < 1e-9);
        assert!((acct.equity_usd - 100_237.50).abs() < 1e-9);
        assert_eq!(acct.summary().ending_tier, "PerContract");
    }

    #[test]
    fn latency_jitter_is_bounded_and_deterministic() {
        let mut a = LatencyModel::with_jitter(200_000, 25_000, 42);
        let mut b = LatencyModel::with_jitter(200_000, 25_000, 42);
        for _ in 0..64 {
            let va = a.sample_ns();
            let vb = b.sample_ns();
            assert_eq!(va, vb);
            assert!((175_000..=225_000).contains(&va));
        }
    }

    #[test]
    fn latency_profile_models_two_leg_rtt_on_exchange_clock() {
        // Non-colocated desk: 10 ms inbound MD + 10 ms outbound order = 20 ms RTT
        let mut profile = LatencyProfile::symmetric(10_000_000, 0, 1);
        let mut ql = QuoteLifecycle::new(FillMode::StrictThrough, LatencyModel::zero());

        let t0 = 1_000_000_000;
        // Order submitted at exchange t0, live at t0 + 20ms
        let (strat_ts, in_delay) = profile.sample_inbound_ns(t0, t0 + 100_000);
        assert_eq!(strat_ts, t0 + 10_000_000);
        assert_eq!(in_delay, 10_000_000);
        let total_delay = in_delay + profile.sample_outbound_ns();
        assert_eq!(total_delay, 20_000_000);
        ql.submit_with_delay(t0, total_delay, QuoteSide::Bid, 100.0, 1.0, 0.0)
            .unwrap();

        // At exchange t0 + 100ms, strategy reacts and sends cancel -> lands at t0 + 120ms
        let t1 = t0 + 100_000_000;
        let (_, in_d) = profile.sample_inbound_ns(t1, t1 + 100_000);
        let cancel_delay = in_d + profile.sample_outbound_ns();
        assert!(ql.request_cancel_with_delay(t1, cancel_delay));

        // Trade at exchange t0 + 115ms (inside 20ms RTT, even though past 10ms one-way) -> lost cancel race!
        let fill = ql.on_trade(t0 + 115_000_000, 99.99, 1.0).unwrap();
        assert!(fill.lost_cancel_race);

        // Colocated RecordedWire profile uses recorded ts_recv - ts_event as inbound delay
        let mut colo = LatencyProfile::recorded_inbound(LatencyModel::fixed(200_000));
        let (colo_ts, colo_in) = colo.sample_inbound_ns(t1, t1 + 80_000);
        assert_eq!(colo_ts, t1 + 80_000);
        assert_eq!(colo_in, 80_000);
        assert_eq!(colo.sample_outbound_ns(), 200_000);
    }

    #[test]
    fn round_to_tick_is_conservative_and_exact_on_grid() {
        // Exact grid values stay unchanged (no float-representation drift)
        assert!((round_to_tick(150.01, 0.01, QuoteSide::Bid) - 150.01).abs() < 1e-12);
        assert!((round_to_tick(150.01, 0.01, QuoteSide::Ask) - 150.01).abs() < 1e-12);

        // Off-grid values: bid rounds down, ask rounds up
        assert!((round_to_tick(150.0037, 0.01, QuoteSide::Bid) - 150.00).abs() < 1e-12);
        assert!((round_to_tick(150.0037, 0.01, QuoteSide::Ask) - 150.01).abs() < 1e-12);
        assert!((round_to_tick(95_000.15, 0.10, QuoteSide::Bid) - 95_000.10).abs() < 1e-9);
        assert!((round_to_tick(95_000.15, 0.10, QuoteSide::Ask) - 95_000.20).abs() < 1e-9);

        // Disabled when tick_size <= 0
        assert_eq!(round_to_tick(150.0037, 0.0, QuoteSide::Bid), 150.0037);
    }
}
