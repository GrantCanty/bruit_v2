use crate::{
    config::{RiskConfig, SimulationConfig},
    error::{Error, Result},
    market::MarketView,
    strategy::{OrderIntent, Side},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Position {
    pub quantity: Decimal,
    pub average_cost: Decimal,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Fill {
    pub symbol: String,
    pub side: Side,
    pub quantity: Decimal,
    pub price: Decimal,
    pub fee: Decimal,
    pub time_ms: u64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Portfolio {
    pub cash: Decimal,
    pub positions: BTreeMap<String, Position>,
    pub realized_pnl: Decimal,
    pub fees: Decimal,
    pub fills: u64,
    pub initial_equity: Decimal,
    pub peak_equity: Decimal,
    pub max_drawdown: Decimal,
    marks: BTreeMap<String, Decimal>,
    day: u64,
    day_start_equity: Decimal,
}
impl Portfolio {
    pub fn new(cash: Decimal) -> Self {
        Self {
            cash,
            positions: BTreeMap::new(),
            realized_pnl: Decimal::ZERO,
            fees: Decimal::ZERO,
            fills: 0,
            initial_equity: cash,
            peak_equity: cash,
            max_drawdown: Decimal::ZERO,
            marks: BTreeMap::new(),
            day: 0,
            day_start_equity: cash,
        }
    }
    pub fn rebase(&mut self) {
        let equity = self.equity();
        self.initial_equity = equity;
        self.peak_equity = equity;
        self.day_start_equity = equity;
        self.max_drawdown = Decimal::ZERO;
    }
    pub fn position(&self, symbol: &str) -> Decimal {
        self.positions
            .get(symbol)
            .map_or(Decimal::ZERO, |p| p.quantity)
    }
    pub fn equity(&self) -> Decimal {
        self.cash
            + self
                .positions
                .iter()
                .map(|(s, p)| p.quantity * self.marks.get(s).copied().unwrap_or(p.average_cost))
                .sum::<Decimal>()
    }
    pub fn pnl(&self) -> Decimal {
        self.equity() - self.initial_equity
    }
    pub fn daily_pnl(&self) -> Decimal {
        self.equity() - self.day_start_equity
    }
    pub fn mark(&mut self, view: &MarketView) {
        // Liquidation-side bid valuation avoids valuing a long position at an untradeable mid.
        self.marks.insert(view.symbol.clone(), view.bid.price);
        let day = view.received_ms / 86_400_000;
        if self.day != day {
            self.day = day;
            self.day_start_equity = self.equity();
        }
        let equity = self.equity();
        self.peak_equity = self.peak_equity.max(equity);
        self.max_drawdown = self.max_drawdown.max(self.peak_equity - equity);
    }
    pub fn apply_fill(&mut self, fill: &Fill) -> Result<()> {
        let current = self.position(&fill.symbol);
        let notional = fill.quantity * fill.price;
        if fill.quantity <= Decimal::ZERO || fill.price <= Decimal::ZERO || fill.fee < Decimal::ZERO
        {
            return Err(Error::Risk("invalid fill".into()));
        }
        if fill.side == Side::Buy && self.cash < notional + fill.fee {
            return Err(Error::Risk("insufficient cash".into()));
        }
        if fill.side == Side::Sell && current < fill.quantity {
            return Err(Error::Risk("shorting is disabled".into()));
        }
        let position = self.positions.entry(fill.symbol.clone()).or_default();
        match fill.side {
            Side::Buy => {
                position.average_cost =
                    (position.average_cost * current + notional) / (current + fill.quantity);
                position.quantity += fill.quantity;
                self.cash -= notional + fill.fee;
                self.realized_pnl -= fill.fee;
            }
            Side::Sell => {
                self.realized_pnl +=
                    (fill.price - position.average_cost) * fill.quantity - fill.fee;
                position.quantity -= fill.quantity;
                self.cash += notional - fill.fee;
                if position.quantity.is_zero() {
                    position.average_cost = Decimal::ZERO;
                }
            }
        }
        self.fees += fill.fee;
        self.fills += 1;
        Ok(())
    }
}
/// Shared pre-trade checks for paper and live execution. Spot, long-only.
pub fn check_risk(
    order: &OrderIntent,
    view: &MarketView,
    portfolio: &Portfolio,
    risk: &RiskConfig,
    fee_bps: Decimal,
) -> Result<()> {
    let reject = |s: &str| Error::Risk(s.into());
    if order.symbol != view.symbol
        || order.quantity <= Decimal::ZERO
        || order.limit_price <= Decimal::ZERO
    {
        return Err(reject("invalid order"));
    }
    if order.quantity * order.limit_price > risk.max_order_notional {
        return Err(reject("order notional limit"));
    }
    let spread = (view.ask.price - view.bid.price) / view.mid() * Decimal::from(10_000);
    if spread < Decimal::ZERO || spread > risk.max_spread_bps {
        return Err(reject("spread limit"));
    }
    if order.side == Side::Buy && portfolio.daily_pnl() <= -risk.max_daily_loss {
        return Err(reject("daily loss limit"));
    }
    let position = portfolio.position(&order.symbol);
    match order.side {
        Side::Buy => {
            if position + order.quantity > risk.max_position {
                return Err(reject("position limit"));
            }
            if portfolio.cash
                < order.quantity
                    * order.limit_price
                    * (Decimal::ONE + fee_bps / Decimal::from(10_000))
            {
                return Err(reject("insufficient cash"));
            }
        }
        Side::Sell if order.quantity > position => return Err(reject("shorting is disabled")),
        Side::Sell => {}
    }
    Ok(())
}
#[derive(Clone, Serialize, Deserialize)]
struct Pending {
    order: OrderIntent,
    eligible_ms: u64,
    generation: u64,
    sequence: u64,
}
#[derive(Clone, Serialize, Deserialize)]
pub struct PaperBroker {
    pub portfolio: Portfolio,
    pub rejected: u64,
    pub canceled: u64,
    pending: BTreeMap<String, Pending>,
    risk: RiskConfig,
    simulation: SimulationConfig,
}
impl PaperBroker {
    pub(crate) fn validate_checkpoint(&self, config: &crate::config::Config) -> Result<()> {
        let mut simulation = self.simulation.clone();
        simulation.state_path = config.simulation.state_path.clone();
        if self.risk != config.risk
            || simulation != config.simulation
            || self.portfolio.cash < Decimal::ZERO
            || self.portfolio.fees < Decimal::ZERO
            || self.portfolio.initial_equity != config.simulation.initial_cash
            || self.portfolio.max_drawdown < Decimal::ZERO
            || self.portfolio.positions.iter().any(|(symbol, position)| {
                !config.symbols.contains(symbol)
                    || position.quantity < Decimal::ZERO
                    || position.average_cost < Decimal::ZERO
                    || (position.quantity > Decimal::ZERO && position.average_cost <= Decimal::ZERO)
            })
            || self
                .portfolio
                .marks
                .iter()
                .any(|(symbol, price)| !config.symbols.contains(symbol) || *price <= Decimal::ZERO)
            || self.pending.iter().any(|(symbol, pending)| {
                symbol != &pending.order.symbol
                    || !config.symbols.contains(symbol)
                    || pending.order.quantity <= Decimal::ZERO
                    || pending.order.limit_price <= Decimal::ZERO
            })
        {
            return Err(Error::Config(
                "paper checkpoint account/configuration is invalid".into(),
            ));
        }
        Ok(())
    }

    pub fn new(risk: RiskConfig, simulation: SimulationConfig) -> Self {
        Self {
            portfolio: Portfolio::new(simulation.initial_cash),
            rejected: 0,
            canceled: 0,
            pending: BTreeMap::new(),
            risk,
            simulation,
        }
    }
    pub fn has_pending(&self, symbol: &str) -> bool {
        self.pending.contains_key(symbol)
    }
    pub fn cancel_pending(&mut self) {
        self.canceled += self.pending.len() as u64;
        self.pending.clear();
    }
    pub fn submit(&mut self, order: OrderIntent, view: &MarketView) -> Result<()> {
        let result = check_risk(
            &order,
            view,
            &self.portfolio,
            &self.risk,
            self.simulation.fee_bps,
        );
        if let Err(e) = result {
            self.rejected += 1;
            return Err(e);
        }
        if self.has_pending(&order.symbol) {
            self.rejected += 1;
            return Err(Error::Risk("pending order for symbol".into()));
        }
        // Reserve buys across symbols so concurrent intentions cannot overspend cash.
        let reserved: Decimal = self
            .pending
            .values()
            .filter(|p| p.order.side == Side::Buy)
            .map(|p| {
                p.order.quantity
                    * p.order.limit_price
                    * (Decimal::ONE + self.simulation.fee_bps / Decimal::from(10_000))
            })
            .sum();
        if order.side == Side::Buy
            && order.quantity
                * order.limit_price
                * (Decimal::ONE + self.simulation.fee_bps / Decimal::from(10_000))
                > self.portfolio.cash - reserved
        {
            self.rejected += 1;
            return Err(Error::Risk("cash reserved by pending orders".into()));
        }
        self.pending.insert(
            order.symbol.clone(),
            Pending {
                order,
                eligible_ms: view.received_ms.saturating_add(self.simulation.latency_ms),
                generation: view.generation,
                sequence: view.sequence,
            },
        );
        Ok(())
    }
    /// Fill only on a later market event, using its displayed top-level liquidity.
    /// Remaining IOC quantity is canceled, with configured adverse slippage and fees.
    pub fn on_market(&mut self, view: &MarketView) -> Result<Option<Fill>> {
        self.portfolio.mark(view);
        let Some(p) = self.pending.get(&view.symbol) else {
            return Ok(None);
        };
        if p.generation != view.generation {
            self.pending.remove(&view.symbol);
            self.canceled += 1;
            return Ok(None);
        }
        if view.received_ms
            > p.eligible_ms
                .saturating_add(self.simulation.max_fill_delay_ms)
        {
            self.pending.remove(&view.symbol);
            self.canceled += 1;
            return Ok(None);
        }
        if view.sequence <= p.sequence || view.received_ms < p.eligible_ms {
            return Ok(None);
        }
        let p = self.pending.remove(&view.symbol).expect("pending exists");
        let quote = if p.order.side == Side::Buy {
            view.ask
        } else {
            view.bid
        };
        let slip = self.simulation.slippage_bps / Decimal::from(10_000);
        let price = quote.price
            * if p.order.side == Side::Buy {
                Decimal::ONE + slip
            } else {
                Decimal::ONE - slip
            };
        if (p.order.side == Side::Buy && price > p.order.limit_price)
            || (p.order.side == Side::Sell && price < p.order.limit_price)
        {
            self.canceled += 1;
            return Ok(None);
        }
        if check_risk(
            &p.order,
            view,
            &self.portfolio,
            &self.risk,
            self.simulation.fee_bps,
        )
        .is_err()
        {
            self.rejected += 1;
            return Ok(None);
        }
        let quantity = p.order.quantity.min(quote.quantity);
        if quantity < p.order.quantity {
            self.canceled += 1;
        }
        let fill = Fill {
            symbol: view.symbol.clone(),
            side: p.order.side,
            quantity,
            price,
            fee: quantity * price * self.simulation.fee_bps / Decimal::from(10_000),
            time_ms: view.received_ms,
        };
        self.portfolio.apply_fill(&fill)?;
        self.portfolio.mark(view);
        Ok(Some(fill))
    }
}
