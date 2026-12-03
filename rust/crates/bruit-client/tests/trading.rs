use bruit_client::{
    config::Config,
    execution::{PaperBroker, check_risk},
    market::MarketView,
    strategy::{Imbalance, OrderIntent, Side, Strategy},
};
use rust_decimal::Decimal;
use std::{str::FromStr, time::Instant};
fn d(s: &str) -> Decimal {
    Decimal::from_str(s).unwrap()
}
fn view(time: u64, sequence: u64) -> MarketView {
    MarketView {
        symbol: "TEST/USD".into(),
        bid: bruit_client::book::Quote {
            price: d("99"),
            quantity: d("1"),
        },
        ask: bruit_client::book::Quote {
            price: d("100"),
            quantity: d("0.5"),
        },
        received_ms: time,
        exchange_ms: None,
        generation: 1,
        sequence,
        received_at: Instant::now(),
        stages: None,
    }
}
fn config() -> Config {
    let mut c = Config {
        symbols: vec!["TEST/USD".into()],
        ..Config::default()
    };
    c.risk.max_order_notional = d("1000");
    c.risk.max_position = d("10");
    c.risk.max_spread_bps = d("500");
    c.simulation.initial_cash = d("1000");
    c.simulation.fee_bps = d("10");
    c.simulation.slippage_bps = d("10");
    c.simulation.latency_ms = 10;
    c
}
fn buy() -> OrderIntent {
    OrderIntent {
        symbol: "TEST/USD".into(),
        side: Side::Buy,
        quantity: d("1"),
        limit_price: d("101"),
    }
}
#[test]
fn causal_partial_fills_include_fees_and_slippage() {
    let c = config();
    let mut b = PaperBroker::new(c.risk, c.simulation);
    b.submit(buy(), &view(100, 1)).unwrap();
    assert!(b.on_market(&view(100, 1)).unwrap().is_none());
    assert!(b.on_market(&view(109, 2)).unwrap().is_none());
    let fill = b.on_market(&view(110, 3)).unwrap().unwrap();
    assert_eq!(fill.quantity, d("0.5"));
    assert_eq!(fill.price, d("100.1"));
    assert_eq!(fill.fee, d("0.05005"));
    assert_eq!(b.portfolio.cash, d("949.89995"));
    assert_eq!(b.portfolio.position("TEST/USD"), d("0.5"));
    assert_eq!(b.canceled, 1);
    assert_eq!(b.portfolio.pnl(), d("-0.60005"));
}
#[test]
fn sell_round_trip_accounts_for_both_fees() {
    let c = config();
    let mut b = PaperBroker::new(c.risk, c.simulation);
    b.submit(buy(), &view(100, 1)).unwrap();
    b.on_market(&view(110, 2)).unwrap();
    let order = OrderIntent {
        symbol: "TEST/USD".into(),
        side: Side::Sell,
        quantity: d("0.5"),
        limit_price: d("98"),
    };
    b.submit(order, &view(120, 3)).unwrap();
    b.on_market(&view(130, 4)).unwrap();
    assert_eq!(b.portfolio.position("TEST/USD"), Decimal::ZERO);
    assert_eq!(b.portfolio.realized_pnl, b.portfolio.pnl());
    assert_eq!(b.portfolio.fills, 2);
}
#[test]
fn limits_and_reconnect_cancel_pending_orders() {
    let c = config();
    let mut b = PaperBroker::new(c.risk, c.simulation);
    let mut order = buy();
    order.limit_price = d("99");
    b.submit(order, &view(100, 1)).unwrap();
    assert!(b.on_market(&view(110, 2)).unwrap().is_none());
    assert_eq!(b.canceled, 1);
    b.submit(buy(), &view(120, 3)).unwrap();
    let mut next = view(130, 4);
    next.generation = 2;
    assert!(b.on_market(&next).unwrap().is_none());
    assert!(!b.has_pending("TEST/USD"));
}
#[test]
fn risk_limits_reject_notional_position_loss_shorting_and_cash() {
    let c = config();
    let p = bruit_client::execution::Portfolio::new(d("1000"));
    let mut order = buy();
    order.quantity = d("11");
    assert!(check_risk(&order, &view(1, 1), &p, &c.risk, Decimal::ZERO).is_err());
    order = buy();
    order.side = Side::Sell;
    assert!(check_risk(&order, &view(1, 1), &p, &c.risk, Decimal::ZERO).is_err());
    order = buy();
    let p = bruit_client::execution::Portfolio::new(d("1"));
    assert!(check_risk(&order, &view(1, 1), &p, &c.risk, Decimal::ZERO).is_err());
    let mut p = bruit_client::execution::Portfolio::new(d("1000"));
    p.cash = d("900");
    assert!(check_risk(&order, &view(1, 1), &p, &c.risk, Decimal::ZERO).is_err());
}
#[test]
fn pending_orders_reserve_cash_across_symbols() {
    let mut c = config();
    c.simulation.initial_cash = d("150");
    let mut b = PaperBroker::new(c.risk, c.simulation);
    b.submit(buy(), &view(100, 1)).unwrap();
    let mut order = buy();
    order.symbol = "OTHER/USD".into();
    let mut v = view(100, 1);
    v.symbol = order.symbol.clone();
    assert!(b.submit(order, &v).is_err());
}
#[test]
fn strategy_is_deterministic_and_obeys_cooldown_and_inventory() {
    let mut c = config();
    c.strategy.enabled = true;
    c.strategy.imbalance_threshold = d("0.2");
    c.strategy.cooldown_ms = 100;
    let mut s = Imbalance::new(c.strategy);
    assert_eq!(
        s.on_market(&view(100, 1), Decimal::ZERO).unwrap().side,
        Side::Buy
    );
    assert!(s.on_market(&view(150, 2), Decimal::ZERO).is_none());
    assert!(s.on_market(&view(200, 3), d("1")).is_none());
    let mut v = view(300, 4);
    v.bid.quantity = d("0.1");
    assert_eq!(s.on_market(&v, d("1")).unwrap().side, Side::Sell);
}
#[test]
fn configuration_rejects_typo_duplicates_insecure_urls_and_mixed_currencies() {
    let mut c = config();
    c.validate().unwrap();
    c.symbols.push("TEST/USD".into());
    assert!(c.validate().is_err());
    let mut c = config();
    c.websocket_url = "ws://example.com".into();
    assert!(c.validate().is_err());
    let mut c = config();
    c.symbols.push("BTC/EUR".into());
    assert!(c.validate().is_err());
    assert!(toml::from_str::<Config>("deppth=10").is_err());
}

#[test]
fn delayed_ioc_cannot_fill_across_an_unobserved_market_gap() {
    let mut c = config();
    c.simulation.max_fill_delay_ms = 50;
    let mut b = PaperBroker::new(c.risk, c.simulation);
    b.submit(buy(), &view(100, 1)).unwrap();
    assert!(b.on_market(&view(1000, 2)).unwrap().is_none());
    assert_eq!(b.portfolio.fills, 0);
    assert_eq!(b.canceled, 1);
    assert!(!b.has_pending("TEST/USD"));
}
#[test]
fn financial_identity_holds_for_multiple_assets_and_reducing_orders_survive_loss_limit() {
    use bruit_client::execution::{Fill, Portfolio};
    let c = config();
    let mut p = Portfolio::new(d("1000"));
    for (symbol, price) in [("TEST/USD", "100"), ("OTHER/USD", "50")] {
        p.apply_fill(&Fill {
            symbol: symbol.into(),
            side: Side::Buy,
            quantity: d("1"),
            price: d(price),
            fee: d("1"),
            time_ms: 1,
        })
        .unwrap();
        let mut v = view(1, 1);
        v.symbol = symbol.into();
        v.bid.price = d(price) - d("2");
        v.ask.price = d(price);
        p.mark(&v);
    }
    let unrealized = p
        .positions
        .values()
        .map(|pos| pos.quantity * d("-2"))
        .sum::<Decimal>();
    assert_eq!(p.pnl(), p.realized_pnl + unrealized);
    p.cash -= d("100");
    let order = OrderIntent {
        symbol: "TEST/USD".into(),
        side: Side::Sell,
        quantity: d("1"),
        limit_price: d("99"),
    };
    assert!(check_risk(&order, &view(2, 2), &p, &c.risk, Decimal::ZERO).is_ok());
    assert!(check_risk(&buy(), &view(2, 2), &p, &c.risk, Decimal::ZERO).is_err());
}

#[test]
fn cancel_releases_reserved_cash_and_partial_ioc_never_fills_twice() {
    let mut c = config();
    c.simulation.initial_cash = d("150");
    let mut broker = PaperBroker::new(c.risk, c.simulation);
    broker.submit(buy(), &view(100, 1)).unwrap();
    broker.cancel_pending();
    let mut other = view(110, 1);
    other.symbol = "OTHER/USD".into();
    let mut order = buy();
    order.symbol = other.symbol.clone();
    broker.submit(order, &other).unwrap();
    other.received_ms = 120;
    other.sequence = 2;
    let fill = broker.on_market(&other).unwrap().unwrap();
    assert_eq!(fill.quantity, d("0.5"));
    assert!(!broker.has_pending(&other.symbol));
    other.sequence += 1;
    assert!(broker.on_market(&other).unwrap().is_none());
    assert_eq!(broker.portfolio.fills, 1);
    assert_eq!(broker.canceled, 2); // Original order plus unfilled IOC remainder.
    assert_eq!(broker.portfolio.cash, d("99.89995"));
}

#[test]
fn daily_loss_gate_resets_at_day_boundary_without_erasing_total_pnl() {
    use bruit_client::execution::{Fill, Portfolio};
    let mut c = config();
    c.risk.max_daily_loss = d("1");
    let mut portfolio = Portfolio::new(d("1000"));
    portfolio.mark(&view(86_400_000, 1));
    portfolio
        .apply_fill(&Fill {
            symbol: "TEST/USD".into(),
            side: Side::Buy,
            quantity: d("1"),
            price: d("100"),
            fee: d("1"),
            time_ms: 86_400_001,
        })
        .unwrap();
    portfolio.mark(&view(86_400_002, 2));
    assert_eq!(portfolio.daily_pnl(), d("-2"));
    assert!(check_risk(&buy(), &view(86_400_002, 2), &portfolio, &c.risk, d("10")).is_err());
    let next_day = view(172_800_000, 3);
    portfolio.mark(&next_day);
    assert_eq!(portfolio.daily_pnl(), Decimal::ZERO);
    assert_eq!(portfolio.pnl(), d("-2"));
    assert!(check_risk(&buy(), &next_day, &portfolio, &c.risk, d("10")).is_ok());
}
