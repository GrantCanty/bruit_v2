use crate::{config::StrategyConfig, market::MarketView};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Buy,
    Sell,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderIntent {
    pub symbol: String,
    pub side: Side,
    pub quantity: Decimal,
    pub limit_price: Decimal,
}
/// Strategies express intent; execution and risk own account state and exchange I/O.
pub trait Strategy: Send {
    fn on_market(&mut self, view: &MarketView, position: Decimal) -> Option<OrderIntent>;
}
pub struct Noop;
impl Strategy for Noop {
    fn on_market(&mut self, _: &MarketView, _: Decimal) -> Option<OrderIntent> {
        None
    }
}
/// Demonstration only: enter long on bid liquidity imbalance, exit on the reverse.
#[derive(Clone, Serialize, Deserialize)]
pub struct Imbalance {
    pub(crate) config: StrategyConfig,
    last_signal: BTreeMap<String, u64>,
}
impl Imbalance {
    pub fn new(config: StrategyConfig) -> Self {
        Self {
            config,
            last_signal: BTreeMap::new(),
        }
    }
}
impl Strategy for Imbalance {
    fn on_market(&mut self, v: &MarketView, position: Decimal) -> Option<OrderIntent> {
        if !self.config.enabled
            || self
                .last_signal
                .get(&v.symbol)
                .is_some_and(|t| v.received_ms.saturating_sub(*t) < self.config.cooldown_ms)
        {
            return None;
        }
        let total = v.bid.quantity + v.ask.quantity;
        if total.is_zero() {
            return None;
        }
        let imbalance = (v.bid.quantity - v.ask.quantity) / total;
        let side = if imbalance >= self.config.imbalance_threshold && position.is_zero() {
            Side::Buy
        } else if imbalance <= -self.config.imbalance_threshold && position > Decimal::ZERO {
            Side::Sell
        } else {
            return None;
        };
        let quantity = if side == Side::Sell {
            position.min(self.config.quantity)
        } else {
            self.config.quantity
        };
        let limit_price = if side == Side::Buy {
            v.ask.price
        } else {
            v.bid.price
        };
        self.last_signal.insert(v.symbol.clone(), v.received_ms);
        Some(OrderIntent {
            symbol: v.symbol.clone(),
            side,
            quantity,
            limit_price,
        })
    }
}
