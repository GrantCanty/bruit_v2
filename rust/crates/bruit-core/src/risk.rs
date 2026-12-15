//! Generic Layer-3 risk, inventory skew, volatility gating, and kill-switch engine.
//!
//! All thresholds are supplied by the caller via `RiskConfig`; no proprietary
//! strategy parameters or alpha signals live in this module.

use crate::execution::{FillEvent, QuoteSide};
use serde::{Deserialize, Serialize};

/// Caller-supplied risk and sizing limits for Layer 3.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct RiskConfig {
    /// Maximum absolute inventory in base asset units (e.g., BTC or ETH).
    pub max_inventory_units: f64,
    /// Maximum absolute inventory notional in quote currency (USD).
    pub max_notional_usd: f64,
    /// Maximum time (ns) an open position may be held before flattening; 0 disables.
    pub max_hold_ns: i64,
    /// Maximum peak-to-trough PnL drawdown (USD) before triggering kill-switch; 0 disables.
    pub max_drawdown_usd: f64,
    /// Maximum permitted realized/forecast volatility (bps) for opening new risk; 0 disables.
    pub max_volatility_bps: f64,
    /// Linear reservation-price skew in bps per unit of signed inventory.
    pub inventory_skew_bps_per_unit: f64,
    /// Default quote size in base asset units.
    pub order_size_units: f64,
}

/// Reason Layer 3 halted new quoting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HaltReason {
    MaxDrawdownExceeded,
    VolatilityGate,
    ManualHalt,
}

/// Actionable output from Layer 3 for the execution engine.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum RiskDecision {
    /// Permit passive quoting on the allowed sides with signed reservation-price skew.
    /// A positive `inventory_units` yields negative `reservation_shift_bps` (shift both
    /// bid and ask down to discourage adding and encourage unloading).
    Quote {
        bid_allowed: bool,
        ask_allowed: bool,
        reservation_shift_bps: f64,
        size_units: f64,
    },
    /// Position exceeded `max_hold_ns`; flatten `qty` on `side`.
    Flatten {
        side: QuoteSide,
        qty: f64,
        hold_elapsed_ns: i64,
    },
    /// Trading halted; cancel all resting orders.
    Halt { reason: HaltReason },
}

/// Stateful Layer-3 risk and inventory manager.
#[derive(Debug, Clone)]
pub struct RiskManager {
    pub config: RiskConfig,
    pub inventory_units: f64,
    pub avg_entry_price: f64,
    pub position_opened_ns: Option<i64>,
    pub realized_pnl_usd: f64,
    pub total_fees_usd: f64,
    pub peak_total_pnl_usd: f64,
    pub max_drawdown_usd: f64,
    pub halted: Option<HaltReason>,
}

impl RiskManager {
    pub fn new(config: RiskConfig) -> Self {
        assert!(
            config.max_inventory_units > 0.0 && config.order_size_units > 0.0,
            "inventory and order size limits must be positive"
        );
        Self {
            config,
            inventory_units: 0.0,
            avg_entry_price: 0.0,
            position_opened_ns: None,
            realized_pnl_usd: 0.0,
            total_fees_usd: 0.0,
            peak_total_pnl_usd: 0.0,
            max_drawdown_usd: 0.0,
            halted: None,
        }
    }

    /// Manually engage the kill-switch.
    pub fn trigger_manual_halt(&mut self) {
        self.halted = Some(HaltReason::ManualHalt);
    }

    /// Unrealized mark-to-market PnL at `mid_price`.
    pub fn unrealized_pnl_usd(&self, mid_price: f64) -> f64 {
        if self.inventory_units.abs() <= 1e-12 {
            0.0
        } else {
            self.inventory_units * (mid_price - self.avg_entry_price)
        }
    }

    /// Total net PnL (realized + unrealized - fees) at `mid_price`.
    pub fn total_pnl_usd(&self, mid_price: f64) -> f64 {
        self.realized_pnl_usd + self.unrealized_pnl_usd(mid_price) - self.total_fees_usd
    }

    fn update_drawdown(&mut self, mid_price: f64) {
        let total = self.total_pnl_usd(mid_price);
        if total > self.peak_total_pnl_usd {
            self.peak_total_pnl_usd = total;
        }
        let dd = self.peak_total_pnl_usd - total;
        if dd > self.max_drawdown_usd {
            self.max_drawdown_usd = dd;
        }
        if self.config.max_drawdown_usd > 0.0 && dd >= self.config.max_drawdown_usd {
            self.halted = Some(HaltReason::MaxDrawdownExceeded);
        }
    }

    /// Update position, VWAP entry price, realized PnL, and drawdown after a fill.
    pub fn on_fill(&mut self, fill: &FillEvent, fee_usd: f64) {
        self.total_fees_usd += fee_usd;
        let signed_qty = match fill.side {
            QuoteSide::Bid => fill.qty,
            QuoteSide::Ask => -fill.qty,
        };
        let old_inv = self.inventory_units;
        let new_inv = old_inv + signed_qty;

        if old_inv.abs() <= 1e-12 {
            // Opening from flat
            self.avg_entry_price = fill.price;
            self.position_opened_ns = Some(fill.fill_ns);
        } else if old_inv.signum() == signed_qty.signum() {
            // Adding to existing position: update VWAP entry
            let total_abs = old_inv.abs() + signed_qty.abs();
            self.avg_entry_price =
                (old_inv.abs() * self.avg_entry_price + signed_qty.abs() * fill.price) / total_abs;
        } else {
            // Reducing or flipping position: realize PnL on closed portion
            let closed = old_inv.abs().min(signed_qty.abs());
            let pnl_per_unit = if old_inv > 0.0 {
                fill.price - self.avg_entry_price
            } else {
                self.avg_entry_price - fill.price
            };
            self.realized_pnl_usd += closed * pnl_per_unit;

            if new_inv.abs() <= 1e-12 {
                self.avg_entry_price = 0.0;
                self.position_opened_ns = None;
            } else if new_inv.signum() != old_inv.signum() {
                // Flipped across zero
                self.avg_entry_price = fill.price;
                self.position_opened_ns = Some(fill.fill_ns);
            }
        }

        self.inventory_units = if new_inv.abs() <= 1e-12 { 0.0 } else { new_inv };
        self.update_drawdown(fill.price);
    }

    /// Evaluate current market state and return Layer-3 quoting/flattening/halt decision.
    pub fn evaluate(&mut self, now_ns: i64, mid_price: f64, current_vol_bps: f64) -> RiskDecision {
        self.update_drawdown(mid_price);
        if let Some(reason) = self.halted {
            return RiskDecision::Halt { reason };
        }

        // Max-hold flattening takes priority over passive quoting when holding inventory.
        if self.inventory_units.abs() > 1e-12
            && self.config.max_hold_ns > 0
            && let Some(opened_ns) = self.position_opened_ns
        {
            let elapsed = now_ns.saturating_sub(opened_ns);
            if elapsed >= self.config.max_hold_ns {
                let side = if self.inventory_units > 0.0 {
                    QuoteSide::Ask
                } else {
                    QuoteSide::Bid
                };
                return RiskDecision::Flatten {
                    side,
                    qty: self.inventory_units.abs(),
                    hold_elapsed_ns: elapsed,
                };
            }
        }

        let shift_bps = -self.inventory_units * self.config.inventory_skew_bps_per_unit;

        // Volatility / tail gate: halt if flat, or restrict strictly to inventory-reducing side.
        if self.config.max_volatility_bps > 0.0 && current_vol_bps > self.config.max_volatility_bps
        {
            if self.inventory_units.abs() <= 1e-12 {
                return RiskDecision::Halt {
                    reason: HaltReason::VolatilityGate,
                };
            }
            return RiskDecision::Quote {
                bid_allowed: self.inventory_units < 0.0,
                ask_allowed: self.inventory_units > 0.0,
                reservation_shift_bps: shift_bps,
                size_units: self.config.order_size_units.min(self.inventory_units.abs()),
            };
        }

        let sz = self.config.order_size_units;
        let next_long = (self.inventory_units + sz).abs();
        let next_short = (self.inventory_units - sz).abs();

        let bid_allowed = next_long <= self.config.max_inventory_units + 1e-12
            && (self.config.max_notional_usd <= 0.0
                || next_long * mid_price <= self.config.max_notional_usd + 1e-9);
        let ask_allowed = next_short <= self.config.max_inventory_units + 1e-12
            && (self.config.max_notional_usd <= 0.0
                || next_short * mid_price <= self.config.max_notional_usd + 1e-9);

        RiskDecision::Quote {
            bid_allowed,
            ask_allowed,
            reservation_shift_bps: shift_bps,
            size_units: sz,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_cfg() -> RiskConfig {
        RiskConfig {
            max_inventory_units: 2.0,
            max_notional_usd: 200_000.0,
            max_hold_ns: 10_000_000_000, // 10s
            max_drawdown_usd: 500.0,
            max_volatility_bps: 30.0,
            inventory_skew_bps_per_unit: 1.5,
            order_size_units: 1.0,
        }
    }

    fn fill(side: QuoteSide, price: f64, qty: f64, ts: i64) -> FillEvent {
        FillEvent {
            order_id: 1,
            side,
            price,
            qty,
            fill_ns: ts,
            lost_cancel_race: false,
        }
    }

    #[test]
    fn inventory_cap_and_skew_behave_as_expected() {
        let mut rm = RiskManager::new(sample_cfg());
        assert_eq!(
            rm.evaluate(1_000, 100.0, 5.0),
            RiskDecision::Quote {
                bid_allowed: true,
                ask_allowed: true,
                reservation_shift_bps: 0.0,
                size_units: 1.0,
            }
        );

        rm.on_fill(&fill(QuoteSide::Bid, 100.0, 2.0, 1_000), 0.0);
        // At max long inventory (2.0): bid blocked, ask allowed, negative reservation shift (-3.0 bps)
        assert_eq!(
            rm.evaluate(2_000, 100.0, 5.0),
            RiskDecision::Quote {
                bid_allowed: false,
                ask_allowed: true,
                reservation_shift_bps: -3.0,
                size_units: 1.0,
            }
        );
    }

    #[test]
    fn max_hold_triggers_flatten_on_reducing_side() {
        let mut rm = RiskManager::new(sample_cfg());
        rm.on_fill(&fill(QuoteSide::Ask, 100.0, 1.0, 1_000_000_000), 0.0);
        assert_eq!(
            rm.evaluate(12_000_000_000, 100.0, 5.0),
            RiskDecision::Flatten {
                side: QuoteSide::Bid,
                qty: 1.0,
                hold_elapsed_ns: 11_000_000_000,
            }
        );
    }

    #[test]
    fn volatility_gate_halts_when_flat_and_reduces_only_when_positioned() {
        let mut rm = RiskManager::new(sample_cfg());
        assert_eq!(
            rm.evaluate(1_000, 100.0, 45.0),
            RiskDecision::Halt {
                reason: HaltReason::VolatilityGate,
            }
        );
        rm.on_fill(&fill(QuoteSide::Bid, 100.0, 1.0, 1_000), 0.0);
        assert_eq!(
            rm.evaluate(2_000, 100.0, 45.0),
            RiskDecision::Quote {
                bid_allowed: false,
                ask_allowed: true,
                reservation_shift_bps: -1.5,
                size_units: 1.0,
            }
        );
    }

    #[test]
    fn drawdown_kill_switch_triggers_permanently() {
        let mut rm = RiskManager::new(sample_cfg());
        rm.on_fill(&fill(QuoteSide::Bid, 10_000.0, 1.0, 1_000), 0.0);
        // Price drops $600 -> exceeds $500 max drawdown
        assert_eq!(
            rm.evaluate(2_000, 9_400.0, 5.0),
            RiskDecision::Halt {
                reason: HaltReason::MaxDrawdownExceeded,
            }
        );
        // Stays halted even if price rebounds
        assert_eq!(
            rm.evaluate(3_000, 10_500.0, 5.0),
            RiskDecision::Halt {
                reason: HaltReason::MaxDrawdownExceeded,
            }
        );
    }
}
