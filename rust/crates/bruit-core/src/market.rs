use crate::{
    book::{self, OrderBook, Quote},
    error::{Error, Result},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketView {
    pub symbol: String,
    pub bid: Quote,
    pub ask: Quote,
    pub received_ms: u64,
    pub exchange_ms: Option<u64>,
    pub generation: u64,
    pub sequence: u64,
    #[serde(skip, default = "Instant::now")]
    pub received_at: Instant,
    #[serde(skip)]
    pub stages: Option<crate::timing::StageTiming>,
}
impl MarketView {
    pub fn mid(&self) -> rust_decimal::Decimal {
        (self.bid.price + self.ask.price) / rust_decimal::Decimal::from(2)
    }
    pub fn fresh(&self, max_age_ms: u64) -> bool {
        self.freshness_failure_at(Instant::now(), now_ms(), max_age_ms)
            .is_none()
    }
    /// Local monotonic delay takes precedence over clock-sensitive exchange age.
    pub fn freshness_failure_at(
        &self,
        now: Instant,
        wall_ms: u64,
        max_age_ms: u64,
    ) -> Option<FreshnessFailure> {
        if now.saturating_duration_since(self.received_at).as_millis() > max_age_ms as u128 {
            Some(FreshnessFailure::LocalDelay)
        } else if self
            .exchange_ms
            .is_some_and(|t| wall_ms.abs_diff(t) > max_age_ms)
        {
            Some(FreshnessFailure::ExchangeAge)
        } else {
            None
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FreshnessFailure {
    LocalDelay,
    ExchangeAge,
}
/// All books in this collection are mutated by one session task.
pub struct Books {
    books: HashMap<String, OrderBook>,
    sequence: u64,
}
impl Books {
    pub fn new(symbols: &[String], depth: usize) -> Result<Self> {
        let books = symbols
            .iter()
            .map(|s| Ok((s.clone(), OrderBook::new(s, depth)?)))
            .collect::<Result<_>>()?;
        Ok(Self { books, sequence: 0 })
    }
    pub fn invalidate(&mut self) {
        for book in self.books.values_mut() {
            book.invalidate();
        }
    }
    pub fn ready(&self) -> bool {
        self.books.values().all(OrderBook::is_valid)
    }
    pub fn apply(
        &mut self,
        message: book::Message,
        received_ms: u64,
        generation: u64,
    ) -> Result<MarketView> {
        let event = message
            .data
            .first()
            .ok_or_else(|| Error::Protocol("empty book data".into()))?;
        let symbol = event.symbol.clone();
        let exchange_ms = event
            .timestamp
            .as_deref()
            .map(|t| {
                chrono::DateTime::parse_from_rfc3339(t)
                    .map(|d| d.timestamp_millis())
                    .map_err(|_| Error::Protocol("invalid exchange timestamp".into()))
            })
            .transpose()?
            .map(|t| t.max(0) as u64);
        let book = self
            .books
            .get_mut(&symbol)
            .ok_or_else(|| Error::Protocol(format!("unrequested symbol {symbol}")))?;
        book.apply(message)?;
        let bid = book
            .best_bid()
            .ok_or_else(|| Error::Protocol("empty bid side".into()))?;
        let ask = book
            .best_ask()
            .ok_or_else(|| Error::Protocol("empty ask side".into()))?;
        if bid.price >= ask.price {
            book.invalidate();
            return Err(Error::Protocol("crossed book".into()));
        }
        self.sequence += 1;
        Ok(MarketView {
            symbol,
            bid,
            ask,
            received_ms,
            exchange_ms,
            generation,
            sequence: self.sequence,
            received_at: Instant::now(),
            stages: None,
        })
    }
}
#[derive(Deserialize)]
struct Header {
    channel: Option<String>,
    success: Option<bool>,
    error: Option<String>,
    method: Option<String>,
}
#[derive(Debug, Deserialize)]
pub struct Trade {
    pub symbol: String,
    #[serde(deserialize_with = "book::decimal")]
    pub price: rust_decimal::Decimal,
    #[serde(rename = "qty", deserialize_with = "book::decimal")]
    pub quantity: rust_decimal::Decimal,
    pub side: String,
    pub timestamp: String,
    pub trade_id: u64,
}
#[derive(Debug, Deserialize)]
pub struct Candle {
    pub symbol: String,
    #[serde(deserialize_with = "book::decimal")]
    pub open: rust_decimal::Decimal,
    #[serde(deserialize_with = "book::decimal")]
    pub high: rust_decimal::Decimal,
    #[serde(deserialize_with = "book::decimal")]
    pub low: rust_decimal::Decimal,
    #[serde(deserialize_with = "book::decimal")]
    pub close: rust_decimal::Decimal,
    #[serde(deserialize_with = "book::decimal")]
    pub volume: rust_decimal::Decimal,
    pub interval: u32,
    pub interval_begin: String,
}
#[derive(Deserialize)]
struct Data<T> {
    data: Vec<T>,
}
pub enum Incoming {
    Book(book::Message),
    Trades(Vec<Trade>),
    Candles(Vec<Candle>),
    Control,
}
pub fn decode(bytes: &[u8]) -> Result<Incoming> {
    let header: Header = serde_json::from_slice(bytes)?;
    if header.success == Some(false) {
        return Err(Error::Exchange(
            header.error.unwrap_or_else(|| "subscription failed".into()),
        ));
    }
    match header.channel.as_deref() {
        Some("book") => Ok(Incoming::Book(book::decode(bytes)?)),
        Some("trade") => Ok(Incoming::Trades(
            serde_json::from_slice::<Data<Trade>>(bytes)?.data,
        )),
        Some("ohlc") => Ok(Incoming::Candles(
            serde_json::from_slice::<Data<Candle>>(bytes)?.data,
        )),
        Some("heartbeat" | "status") => {
            if header.channel.as_deref() == Some("status") {
                let value: serde_json::Value = serde_json::from_slice(bytes)?;
                if value["data"][0]["system"]
                    .as_str()
                    .is_some_and(|s| s != "online")
                {
                    return Err(Error::Disconnected);
                }
            }
            Ok(Incoming::Control)
        }
        None if header.method.is_some() => Ok(Incoming::Control),
        _ => Err(Error::Protocol("unexpected channel".into())),
    }
}
