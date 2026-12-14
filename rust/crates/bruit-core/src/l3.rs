//! Kraken visible order-level book. A deletion has no execution/cancel reason.
use crate::book::{self, Error, Kind, Quote};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Event {
    Add,
    Modify,
    Delete,
}

#[derive(Debug, Deserialize)]
pub struct WireOrder {
    pub event: Option<Event>,
    pub order_id: String,
    #[serde(deserialize_with = "book::decimal")]
    pub limit_price: Decimal,
    #[serde(deserialize_with = "book::decimal")]
    pub order_qty: Decimal,
    pub timestamp: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
pub struct BookEvent {
    pub symbol: String,
    pub timestamp: DateTime<Utc>,
    pub checksum: u32,
    #[serde(default)]
    pub bids: Vec<WireOrder>,
    #[serde(default)]
    pub asks: Vec<WireOrder>,
}
#[derive(Debug, Deserialize)]
pub struct Message {
    channel: String,
    #[serde(rename = "type")]
    pub kind: Kind,
    pub data: Vec<BookEvent>,
}
pub fn decode(bytes: &[u8]) -> Result<Message, Error> {
    let message: Message =
        serde_json::from_slice(bytes).map_err(|e| Error::Decode(e.to_string()))?;
    if message.channel != "level3" || message.data.len() != 1 {
        return Err(Error::InvalidMessage);
    }
    Ok(message)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Bid,
    Ask,
}
#[derive(Debug, Clone)]
pub struct Order {
    pub id: String,
    pub price: Decimal,
    pub quantity: Decimal,
    /// Queue priority, retained on quantity reductions, renewed on increases
    /// and same-quantity modifies carrying a later order timestamp.
    /// Ties retain wire order.
    pub priority_at: DateTime<Utc>,
}
type Levels = BTreeMap<Decimal, Vec<Order>>;
pub struct OrderBook {
    symbol: String,
    depth: usize,
    valid: bool,
    bids: Levels,
    asks: Levels,
    index: HashMap<String, (Side, Decimal)>,
    last_event_at: Option<DateTime<Utc>>,
}
impl OrderBook {
    pub fn new(symbol: impl Into<String>, depth: usize) -> Result<Self, Error> {
        if ![10, 100, 1000].contains(&depth) {
            return Err(Error::InvalidDepth);
        }
        Ok(Self {
            symbol: symbol.into(),
            depth,
            valid: false,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            index: HashMap::new(),
            last_event_at: None,
        })
    }
    pub fn is_valid(&self) -> bool {
        self.valid
    }
    pub fn invalidate(&mut self) {
        self.valid = false;
        self.bids.clear();
        self.asks.clear();
        self.index.clear();
        self.last_event_at = None;
    }
    pub fn order_count(&self) -> usize {
        if self.valid { self.index.len() } else { 0 }
    }
    /// Full subscribed visible queues, bids best-first then asks best-first.
    /// This read-only view is available only after native CRC acceptance.
    pub fn visible_orders(&self) -> Result<Vec<(Side, usize, &Order)>, Error> {
        if !self.valid {
            return Err(Error::NeedsSnapshot);
        }
        Ok(self
            .bids
            .values()
            .rev()
            .map(|q| (Side::Bid, q))
            .chain(self.asks.values().map(|q| (Side::Ask, q)))
            .flat_map(|(side, queue)| {
                queue
                    .iter()
                    .enumerate()
                    .map(move |(rank, order)| (side, rank, order))
            })
            .collect())
    }
    /// A derived snapshot of the last CRC-accepted state, never an original
    /// exchange snapshot. Numeric scales, full depth and queue order survive.
    /// Restore/re-serialize verifies all levels, beyond the top-10 CRC coverage.
    /// Callers must retain source identity/byte position and image hash separately.
    pub fn checkpoint_json(&self) -> Result<String, Error> {
        let image = self.checkpoint_wire()?;
        let mut restored = Self::new(&self.symbol, self.depth)?;
        restored.process(image.as_bytes())?;
        if restored.checkpoint_wire()? != image {
            return Err(Error::Decode(
                "derived checkpoint changed full book state during restore".into(),
            ));
        }
        Ok(image)
    }
    fn checkpoint_wire(&self) -> Result<String, Error> {
        if !self.valid {
            return Err(Error::NeedsSnapshot);
        }
        #[derive(Serialize)]
        struct ImageOrder<'a> {
            order_id: &'a str,
            limit_price: Box<serde_json::value::RawValue>,
            order_qty: Box<serde_json::value::RawValue>,
            timestamp: DateTime<Utc>,
        }
        #[derive(Serialize)]
        struct ImageEvent<'a> {
            symbol: &'a str,
            timestamp: DateTime<Utc>,
            checksum: u32,
            bids: Vec<ImageOrder<'a>>,
            asks: Vec<ImageOrder<'a>>,
        }
        #[derive(Serialize)]
        struct Image<'a> {
            channel: &'static str,
            #[serde(rename = "type")]
            kind: &'static str,
            bruit_derived_checkpoint: bool,
            depth: usize,
            data: [ImageEvent<'a>; 1],
        }
        fn orders(levels: &Levels, descending: bool) -> Result<Vec<ImageOrder<'_>>, Error> {
            let mut prices: Vec<_> = levels.iter().collect();
            if descending {
                prices.reverse();
            }
            prices
                .into_iter()
                .flat_map(|(_, orders)| orders)
                .map(|order| {
                    Ok(ImageOrder {
                        order_id: &order.id,
                        limit_price: serde_json::value::RawValue::from_string(
                            order.price.to_string(),
                        )
                        .map_err(|error| Error::Decode(error.to_string()))?,
                        order_qty: serde_json::value::RawValue::from_string(
                            order.quantity.to_string(),
                        )
                        .map_err(|error| Error::Decode(error.to_string()))?,
                        timestamp: order.priority_at,
                    })
                })
                .collect()
        }
        let image = Image {
            channel: "level3",
            kind: "snapshot",
            bruit_derived_checkpoint: true,
            depth: self.depth,
            data: [ImageEvent {
                symbol: &self.symbol,
                timestamp: self.last_event_at.ok_or(Error::NeedsSnapshot)?,
                checksum: self.checksum(),
                bids: orders(&self.bids, true)?,
                asks: orders(&self.asks, false)?,
            }],
        };
        serde_json::to_string(&image).map_err(|error| Error::Decode(error.to_string()))
    }
    pub fn orders(&self, side: Side, price: Decimal) -> Option<&[Order]> {
        if !self.valid {
            return None;
        }
        self.levels(side).get(&price).map(Vec::as_slice)
    }
    /// Visible orders and quantity ahead; not a fill guarantee or hidden liquidity estimate.
    pub fn queue_ahead(&self, id: &str) -> Option<(usize, Decimal)> {
        if !self.valid {
            return None;
        }
        let (side, price) = self.index.get(id)?;
        let orders = self.orders(*side, *price)?;
        let mut quantity = Decimal::ZERO;
        for (i, order) in orders.iter().enumerate() {
            if order.id == id {
                return Some((i, quantity));
            }
            quantity = quantity.checked_add(order.quantity)?;
        }
        None
    }
    pub fn best_bid(&self) -> Option<Quote> {
        self.best(Side::Bid)
    }
    pub fn best_ask(&self) -> Option<Quote> {
        self.best(Side::Ask)
    }
    pub fn top_depth_totals(&self, levels: usize) -> Option<(Quote, Quote, Decimal, Decimal)> {
        let stats = self.top_book_stats(levels)?;
        Some((stats.0, stats.1, stats.2, stats.3))
    }
    #[allow(clippy::type_complexity)]
    pub fn top_book_stats(
        &self,
        levels: usize,
    ) -> Option<(Quote, Quote, Decimal, Decimal, usize, usize)> {
        if !self.valid || levels == 0 {
            return None;
        }
        let bid = self.best_bid()?;
        let ask = self.best_ask()?;
        if bid.price >= ask.price {
            return None;
        }
        let mut total_bid = Decimal::ZERO;
        let mut bid_orders = 0usize;
        for (_, orders) in self.bids.iter().rev().take(levels) {
            bid_orders += orders.len();
            for order in orders {
                total_bid = total_bid.checked_add(order.quantity)?;
            }
        }
        let mut total_ask = Decimal::ZERO;
        let mut ask_orders = 0usize;
        for (_, orders) in self.asks.iter().take(levels) {
            ask_orders += orders.len();
            for order in orders {
                total_ask = total_ask.checked_add(order.quantity)?;
            }
        }
        if total_bid <= Decimal::ZERO || total_ask <= Decimal::ZERO {
            return None;
        }
        Some((bid, ask, total_bid, total_ask, bid_orders, ask_orders))
    }
    fn best(&self, side: Side) -> Option<Quote> {
        if !self.valid {
            return None;
        }
        let (_, orders) = match side {
            Side::Bid => self.bids.last_key_value(),
            Side::Ask => self.asks.first_key_value(),
        }?;
        let quantity = orders
            .iter()
            .try_fold(Decimal::ZERO, |q, o| q.checked_add(o.quantity))?;
        Some(Quote {
            price: orders.first()?.price,
            quantity,
        })
    }
    fn levels(&self, side: Side) -> &Levels {
        match side {
            Side::Bid => &self.bids,
            Side::Ask => &self.asks,
        }
    }
    fn levels_mut(&mut self, side: Side) -> &mut Levels {
        match side {
            Side::Bid => &mut self.bids,
            Side::Ask => &mut self.asks,
        }
    }
    pub fn process(&mut self, bytes: &[u8]) -> Result<(), Error> {
        let result = decode(bytes).and_then(|message| self.apply(message));
        if result.is_err() {
            self.invalidate()
        }
        result
    }
    pub fn apply(&mut self, message: Message) -> Result<(), Error> {
        let result = self.apply_inner(message);
        if result.is_err() {
            self.invalidate()
        }
        result
    }
    fn apply_inner(&mut self, message: Message) -> Result<(), Error> {
        let snapshot = message.kind == Kind::Snapshot;
        if !snapshot && !self.valid {
            return Err(Error::NeedsSnapshot);
        }
        let event = message
            .data
            .into_iter()
            .next()
            .ok_or(Error::InvalidMessage)?;
        if event.symbol != self.symbol {
            return Err(Error::WrongSymbol);
        }
        if snapshot {
            self.invalidate()
        }
        for (side, orders) in [(Side::Bid, event.bids), (Side::Ask, event.asks)] {
            for order in orders {
                self.update(side, order, snapshot)?;
            }
        }
        // Truncate only after the entire message. Removing a boundary level is
        // local scope maintenance, never an inferred cancellation or execution.
        for side in [Side::Bid, Side::Ask] {
            while self.levels(side).len() > self.depth {
                let removed = match side {
                    Side::Bid => self.bids.pop_first(),
                    Side::Ask => self.asks.pop_last(),
                };
                for order in removed.ok_or(Error::InvalidMessage)?.1 {
                    self.index.remove(&order.id);
                }
            }
        }
        if self.bids.is_empty() || self.asks.is_empty() {
            return Err(Error::InvalidLevel);
        }
        if self.bids.last_key_value().unwrap().0 >= self.asks.first_key_value().unwrap().0 {
            return Err(Error::InvalidLevel);
        }
        let actual = self.checksum();
        if actual != event.checksum {
            return Err(Error::Checksum {
                expected: event.checksum,
                actual,
            });
        }
        self.valid = true;
        self.last_event_at = Some(event.timestamp);
        Ok(())
    }
    fn update(&mut self, side: Side, wire: WireOrder, snapshot: bool) -> Result<(), Error> {
        if wire.order_id.is_empty()
            || wire.limit_price <= Decimal::ZERO
            || wire.order_qty < Decimal::ZERO
        {
            return Err(Error::InvalidLevel);
        }
        let event = if snapshot {
            if wire.event.is_some() {
                return Err(Error::InvalidMessage);
            }
            Event::Add
        } else {
            wire.event.ok_or(Error::InvalidMessage)?
        };
        match event {
            Event::Add => {
                if wire.order_qty.is_zero() || self.index.contains_key(&wire.order_id) {
                    return Err(Error::InvalidLevel);
                }
                let order = Order {
                    id: wire.order_id,
                    price: wire.limit_price,
                    quantity: wire.order_qty,
                    priority_at: wire.timestamp,
                };
                self.index.insert(order.id.clone(), (side, order.price));
                let orders = self.levels_mut(side).entry(order.price).or_default();
                let i = orders.partition_point(|old| old.priority_at <= order.priority_at);
                orders.insert(i, order);
            }
            Event::Modify | Event::Delete => {
                if self.index.get(&wire.order_id) != Some(&(side, wire.limit_price)) {
                    return Err(Error::InvalidLevel);
                }
                let orders = self
                    .levels_mut(side)
                    .get_mut(&wire.limit_price)
                    .ok_or(Error::InvalidLevel)?;
                let i = orders
                    .iter()
                    .position(|o| o.id == wire.order_id)
                    .ok_or(Error::InvalidLevel)?;
                if event == Event::Delete {
                    orders.remove(i);
                } else {
                    if wire.order_qty.is_zero() {
                        return Err(Error::InvalidLevel);
                    }
                    // Quantity increases lose priority. A same-quantity modify
                    // with a later order timestamp can also renew priority, as
                    // demonstrated by the captured CRC regression (consistent
                    // with an iceberg reload). Visible size alone cannot reveal
                    // hidden order state. Reductions retain priority; a repeated
                    // same-size/same-time modify must not move the order.
                    let renew_priority = wire.order_qty > orders[i].quantity
                        || (wire.order_qty == orders[i].quantity
                            && wire.timestamp > orders[i].priority_at);
                    if renew_priority {
                        let mut order = orders.remove(i);
                        order.price = wire.limit_price;
                        order.quantity = wire.order_qty;
                        order.priority_at = wire.timestamp;
                        orders.push(order);
                    } else {
                        orders[i].price = wire.limit_price; // Preserve wire decimal scale.
                        orders[i].quantity = wire.order_qty;
                    }
                }
                let empty = orders.is_empty();
                if empty {
                    self.levels_mut(side).remove(&wire.limit_price);
                }
                if event == Event::Delete {
                    self.index.remove(&wire.order_id);
                }
            }
        }
        Ok(())
    }
    fn checksum(&self) -> u32 {
        let mut hash = crc32fast::Hasher::new();
        for orders in self
            .asks
            .values()
            .take(10)
            .chain(self.bids.values().rev().take(10))
        {
            for order in orders {
                book::checksum_decimal(&mut hash, order.price);
                book::checksum_decimal(&mut hash, order.quantity);
            }
        }
        hash.finalize()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn checkpoint_roundtrips_deep_levels_and_wire_scales() {
        let mut book = OrderBook::new("BTC/USD", 100).unwrap();
        book.process(include_bytes!("../../../fixtures/l3_snapshot.json"))
            .unwrap();
        let update = format!(
            r#"{{"channel":"level3","type":"update","data":[{{"symbol":"BTC/USD","timestamp":"2026-12-11T00:00:00.123456789Z","checksum":{},"asks":[{{"event":"add","order_id":"deep-checkpoint-order","limit_price":1000000.0000,"order_qty":0.12340000,"timestamp":"2026-12-11T00:00:00.123456789Z"}}]}}]}}"#,
            book.checksum()
        );
        book.process(update.as_bytes()).unwrap();
        assert!(book.asks.len() > 10);
        let image = book.checkpoint_json().unwrap();
        assert!(image.contains("\"bruit_derived_checkpoint\":true"));
        assert!(image.contains("\"limit_price\":1000000.0000,\"order_qty\":0.12340000"));
        let mut restored = OrderBook::new("BTC/USD", 100).unwrap();
        restored.process(image.as_bytes()).unwrap();
        assert_eq!(restored.checkpoint_json().unwrap(), image);
        assert_eq!(restored.order_count(), book.order_count());
        assert_eq!(restored.last_event_at, book.last_event_at);
        assert_eq!(
            restored.queue_ahead("deep-checkpoint-order"),
            Some((0, Decimal::ZERO))
        );
    }
    #[test]
    fn checkpoint_preserves_captured_priority_changes_and_future_replay() {
        for fixture in [
            include_str!("../../../fixtures/l3_quantity_increase.jsonl"),
            include_str!("../../../fixtures/l3_same_quantity_repriority.jsonl"),
        ] {
            let mut original = OrderBook::new("BTC/USD", 100).unwrap();
            let mut resumed = OrderBook::new("BTC/USD", 100).unwrap();
            for line in fixture.lines() {
                original.process(line.as_bytes()).unwrap();
                if resumed.is_valid() {
                    resumed.process(line.as_bytes()).unwrap();
                } else {
                    resumed
                        .process(original.checkpoint_json().unwrap().as_bytes())
                        .unwrap();
                }
                assert_eq!(
                    original.checkpoint_json().unwrap(),
                    resumed.checkpoint_json().unwrap()
                );
            }
        }
    }
    #[test]
    fn invalid_book_cannot_export_checkpoint() {
        let mut book = OrderBook::new("BTC/USD", 100).unwrap();
        assert!(matches!(book.checkpoint_json(), Err(Error::NeedsSnapshot)));
        book.process(include_bytes!("../../../fixtures/l3_snapshot.json"))
            .unwrap();
        let saved = book.checkpoint_json().unwrap();
        assert!(book.process(b"{}").is_err());
        assert!(matches!(book.checkpoint_json(), Err(Error::NeedsSnapshot)));
        let mut restored = OrderBook::new("BTC/USD", 100).unwrap();
        restored.process(saved.as_bytes()).unwrap();
        assert!(restored.is_valid());
    }
    fn decimal(s: &str) -> Decimal {
        Decimal::from_str_exact(s).unwrap()
    }
    fn order(event: &str, id: &str, price: &str, qty: &str, time: u32) -> String {
        format!(
            r#"{{{event}"order_id":"{id}","limit_price":{price},"order_qty":{qty},"timestamp":"2026-01-01T00:00:00.{time:09}Z"}}"#
        )
    }
    fn message(kind: &str, bids: &[String], asks: &[String], digits: &str) -> String {
        format!(
            r#"{{"channel":"level3","type":"{kind}","data":[{{"symbol":"TEST/USD","timestamp":"2026-01-01T00:00:01Z","checksum":{},"bids":[{}],"asks":[{}]}}]}}"#,
            crc32fast::hash(digits.as_bytes()),
            bids.join(","),
            asks.join(",")
        )
    }
    fn seed() -> OrderBook {
        let mut book = OrderBook::new("TEST/USD", 10).unwrap();
        book.process(
            message(
                "snapshot",
                &[order("", "b", "100.0", "1.00", 20)],
                &[order("", "a", "101.0", "1.00", 10)],
                "10101001000100",
            )
            .as_bytes(),
        )
        .unwrap();
        book
    }
    #[test]
    fn published_snapshot_verifies_trailing_zero_precision_and_queue() {
        let mut book = OrderBook::new("BTC/USD", 100).unwrap();
        book.process(include_bytes!("../../../fixtures/l3_snapshot.json"))
            .unwrap();
        assert_eq!(book.order_count(), 35);
        assert_eq!(
            book.queue_ahead("OFGP5R-B3E7G-54EZD6"),
            Some((1, decimal("0.88968699")))
        );
        assert_eq!(book.best_bid().unwrap().price, decimal("44939.4"));
    }
    #[test]
    fn captured_quantity_increase_renews_priority_and_matches_exchange_crc() {
        // Derived pre-update snapshot + unchanged failing update from the
        // 2026-12-06 Kaggle capture. The old implementation computed 1195144162
        // rather than the exchange's 47449654 on the second message.
        let mut book = OrderBook::new("BTC/USD", 100).unwrap();
        for line in include_str!("../../../fixtures/l3_quantity_increase.jsonl").lines() {
            book.process(line.as_bytes()).unwrap();
        }
        assert_eq!(
            book.queue_ahead("OH3MEH-EQETN-UZKYFB"),
            Some((1, decimal("0.96372910")))
        );
        let orders = book.orders(Side::Bid, decimal("44355.9")).unwrap();
        assert_eq!(orders[0].id, "OU3I26-AOPH2-FSRLV3");
        assert_eq!(orders[1].quantity, decimal("0.00290555"));
        assert_eq!(
            orders[1]
                .priority_at
                .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
            "2026-12-06T03:37:33.332740262Z"
        );
    }
    #[test]
    fn captured_same_quantity_modify_renews_priority_and_matches_exchange_crc() {
        // Derived top-10 pre-update snapshot + original message at record 7258
        // of the 2026-12-07 generation-1 capture; see fixture provenance.
        let mut book = OrderBook::new("BTC/USD", 100).unwrap();
        for line in include_str!("../../../fixtures/l3_same_quantity_repriority.jsonl").lines() {
            book.process(line.as_bytes()).unwrap();
        }
        let orders = book.orders(Side::Ask, decimal("46187.6")).unwrap();
        assert_eq!(orders[0].id, "OXJVEE-PBIQS-NT5CPI");
        assert_eq!(orders[1].id, "OXBBXD-ZSKPL-7A6YQM");
        assert_eq!(orders[1].quantity, decimal("0.00075000"));
        assert_eq!(
            book.queue_ahead("OXBBXD-ZSKPL-7A6YQM"),
            Some((1, decimal("0.10811047")))
        );
        assert_eq!(
            orders[1]
                .priority_at
                .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
            "2026-12-07T01:20:45.640847224Z"
        );
    }
    #[test]
    fn same_quantity_same_timestamp_modify_keeps_queue_position() {
        let mut book = seed();
        book.process(
            message(
                "update",
                &[order("\"event\":\"add\",", "other", "100.0", "2.00", 30)],
                &[],
                "101010010001001000200",
            )
            .as_bytes(),
        )
        .unwrap();
        book.process(
            message(
                "update",
                &[order("\"event\":\"modify\",", "b", "100.0", "1.00", 20)],
                &[],
                "101010010001001000200",
            )
            .as_bytes(),
        )
        .unwrap();
        assert_eq!(book.queue_ahead("b"), Some((0, Decimal::ZERO)));
        assert_eq!(book.queue_ahead("other"), Some((1, decimal("1.00"))));
    }
    #[test]
    fn quantity_increase_moves_back_but_subsequent_reduction_does_not_restore_priority() {
        let mut book = seed();
        book.process(
            message(
                "update",
                &[order("\"event\":\"add\",", "other", "100.0", "1.00", 30)],
                &[],
                concat!("1010100", "1000100", "1000100"),
            )
            .as_bytes(),
        )
        .unwrap();
        book.process(
            message(
                "update",
                &[order("\"event\":\"modify\",", "b", "100.0", "2.00", 40)],
                &[],
                concat!("1010100", "1000100", "1000200"),
            )
            .as_bytes(),
        )
        .unwrap();
        assert_eq!(book.queue_ahead("b"), Some((1, decimal("1.00"))));
        book.process(
            message(
                "update",
                &[order("\"event\":\"modify\",", "b", "100.0", "0.50", 50)],
                &[],
                concat!("1010100", "1000100", "100050"),
            )
            .as_bytes(),
        )
        .unwrap();
        assert_eq!(book.queue_ahead("b"), Some((1, decimal("1.00"))));
        assert_eq!(
            book.orders(Side::Bid, decimal("100.0")).unwrap()[1]
                .priority_at
                .timestamp_subsec_nanos(),
            40
        );
    }
    #[test]
    fn additions_use_original_priority_modifications_keep_queue_and_delete_is_unclassified() {
        let mut book = seed();
        book.process(
            message(
                "update",
                &[order("\"event\":\"add\",", "older", "100.0", "2.00", 5)],
                &[],
                "101010010002001000100",
            )
            .as_bytes(),
        )
        .unwrap();
        assert_eq!(book.queue_ahead("b"), Some((1, decimal("2.00"))));
        book.process(
            message(
                "update",
                &[order("\"event\":\"modify\",", "older", "100.0", "1.00", 99)],
                &[],
                "101010010001001000100",
            )
            .as_bytes(),
        )
        .unwrap();
        assert_eq!(book.queue_ahead("b"), Some((1, decimal("1.00"))));
        book.process(
            message(
                "update",
                &[order(
                    "\"event\":\"delete\",",
                    "older",
                    "100.0",
                    "0.00",
                    100,
                )],
                &[],
                "10101001000100",
            )
            .as_bytes(),
        )
        .unwrap();
        assert_eq!(book.queue_ahead("b"), Some((0, Decimal::ZERO)));
    }
    #[test]
    fn bad_checksum_or_unknown_order_invalidates_until_snapshot() {
        for update in [
            message("update", &[], &[], "bad"),
            message(
                "update",
                &[order(
                    "\"event\":\"modify\",",
                    "missing",
                    "100.0",
                    "1.00",
                    20,
                )],
                &[],
                "10101001000100",
            ),
        ] {
            let mut book = seed();
            assert!(book.process(update.as_bytes()).is_err());
            assert!(!book.is_valid());
            assert!(book.best_bid().is_none());
            assert!(book.queue_ahead("b").is_none());
            assert_eq!(
                book.process(message("update", &[], &[], "10101001000100").as_bytes()),
                Err(Error::NeedsSnapshot)
            );
        }
    }
    #[test]
    fn price_amend_is_delete_then_add_even_in_separate_messages() {
        let mut book = seed();
        book.process(
            message(
                "update",
                &[order("\"event\":\"add\",", "other", "99.0", "1.00", 30)],
                &[],
                "10101001000100990100",
            )
            .as_bytes(),
        )
        .unwrap();
        book.process(
            message(
                "update",
                &[order("\"event\":\"delete\",", "b", "100.0", "0.00", 40)],
                &[],
                "1010100990100",
            )
            .as_bytes(),
        )
        .unwrap();
        book.process(
            message(
                "update",
                &[order("\"event\":\"add\",", "b", "99.0", "1.00", 50)],
                &[],
                "1010100990100990100",
            )
            .as_bytes(),
        )
        .unwrap();
        assert_eq!(book.queue_ahead("b"), Some((1, decimal("1.00"))));
    }
    #[test]
    fn depth_is_price_levels_and_reentry_preserves_original_time() {
        let mut book = seed();
        let orders: Vec<_> = (90..100)
            .map(|p| {
                order(
                    "\"event\":\"add\",",
                    &format!("b{p}"),
                    &p.to_string(),
                    "1",
                    1,
                )
            })
            .collect();
        let digits = format!(
            "10101001000100{}",
            (91..100).rev().map(|p| format!("{p}1")).collect::<String>()
        );
        book.process(message("update", &orders, &[], &digits).as_bytes())
            .unwrap();
        assert!(book.orders(Side::Bid, decimal("90")).is_none());
        assert_eq!(book.order_count(), 11);
        // A newly visible boundary price is an add, but not a new order arrival.
        let bids = [
            order("\"event\":\"delete\",", "b", "100.0", "0.00", 40),
            order("\"event\":\"add\",", "b90", "90", "1", 1),
        ];
        let digits = format!(
            "1010100{}",
            (90..100).rev().map(|p| format!("{p}1")).collect::<String>()
        );
        book.process(message("update", &bids, &[], &digits).as_bytes())
            .unwrap();
        assert_eq!(book.queue_ahead("b90"), Some((0, Decimal::ZERO)));
    }
}
