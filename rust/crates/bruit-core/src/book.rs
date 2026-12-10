use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer, Serialize, de::Error as _};
use serde_json::value::RawValue;
use std::{collections::BTreeMap, fmt};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Decode(String),
    InvalidDepth,
    InvalidMessage,
    WrongSymbol,
    NeedsSnapshot,
    InvalidLevel,
    Checksum { expected: u32, actual: u32 },
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Error {}

// Raw JSON numbers avoid passing exchange decimals through binary floating point.
pub fn decimal<'de, D: Deserializer<'de>>(d: D) -> Result<Decimal, D::Error> {
    let raw = Box::<RawValue>::deserialize(d)?;
    let text = raw.get();
    let text = text
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(text);
    if text.contains(['e', 'E']) {
        Decimal::from_scientific(text).map_err(D::Error::custom)
    } else {
        Decimal::from_str_exact(text).map_err(D::Error::custom)
    }
}

#[derive(Debug, Deserialize)]
pub struct Level {
    #[serde(deserialize_with = "decimal")]
    pub price: Decimal,
    #[serde(rename = "qty", deserialize_with = "decimal")]
    pub quantity: Decimal,
}
#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Snapshot,
    Update,
}
#[derive(Debug, Deserialize)]
pub struct BookEvent {
    pub symbol: String,
    #[serde(default)]
    pub bids: Vec<Level>,
    #[serde(default)]
    pub asks: Vec<Level>,
    pub checksum: u32,
    #[serde(default)]
    pub timestamp: Option<String>,
}
#[derive(Debug, Deserialize)]
pub struct Message {
    channel: String,
    #[serde(rename = "type")]
    pub kind: Kind,
    pub data: Vec<BookEvent>,
}
/// Decode a book-channel message. Session control messages are routed separately.
pub fn decode(bytes: &[u8]) -> Result<Message, Error> {
    let message: Message =
        serde_json::from_slice(bytes).map_err(|e| Error::Decode(e.to_string()))?;
    if message.channel != "book" || message.data.len() != 1 {
        return Err(Error::InvalidMessage);
    }
    Ok(message)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Quote {
    pub price: Decimal,
    pub quantity: Decimal,
}

/// One owner mutates the book; consumers can borrow levels or copy a small quote.
/// After any failed application, levels remain inaccessible until a valid snapshot.
pub struct OrderBook {
    symbol: String,
    depth: usize,
    valid: bool,
    bids: BTreeMap<Decimal, Quote>,
    asks: BTreeMap<Decimal, Quote>,
}
impl OrderBook {
    pub fn new(symbol: impl Into<String>, depth: usize) -> Result<Self, Error> {
        if ![10, 25, 100, 500, 1000].contains(&depth) {
            return Err(Error::InvalidDepth);
        }
        Ok(Self {
            symbol: symbol.into(),
            depth,
            valid: false,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
        })
    }
    pub fn is_valid(&self) -> bool {
        self.valid
    }
    pub fn invalidate(&mut self) {
        self.valid = false;
        self.bids.clear();
        self.asks.clear();
    }
    pub fn best_bid(&self) -> Option<Quote> {
        self.bids().next()
    }
    pub fn best_ask(&self) -> Option<Quote> {
        self.asks().next()
    }
    pub fn bids(&self) -> impl Iterator<Item = Quote> + '_ {
        self.bids.values().rev().copied().filter(|_| self.valid)
    }
    pub fn asks(&self) -> impl Iterator<Item = Quote> + '_ {
        self.asks.values().copied().filter(|_| self.valid)
    }
    pub fn apply(&mut self, message: Message) -> Result<(), Error> {
        let result = self.apply_inner(message);
        if result.is_err() {
            self.invalidate();
        }
        result
    }
    fn apply_inner(&mut self, message: Message) -> Result<(), Error> {
        if message.channel != "book" || message.data.len() != 1 {
            return Err(Error::InvalidMessage);
        }
        let event = message
            .data
            .into_iter()
            .next()
            .ok_or(Error::InvalidMessage)?;
        if event.symbol != self.symbol {
            return Err(Error::WrongSymbol);
        }
        if message.kind == Kind::Snapshot {
            self.invalidate();
        } else if !self.valid {
            return Err(Error::NeedsSnapshot);
        }
        update_side(&mut self.bids, event.bids)?;
        update_side(&mut self.asks, event.asks)?;
        while self.bids.len() > self.depth {
            self.bids.pop_first();
        }
        while self.asks.len() > self.depth {
            self.asks.pop_last();
        }
        let actual = self.checksum();
        if actual != event.checksum {
            return Err(Error::Checksum {
                expected: event.checksum,
                actual,
            });
        }
        self.valid = true;
        Ok(())
    }
    /// A decoding failure also invalidates this stream's book: an update may be lost.
    pub fn process(&mut self, bytes: &[u8]) -> Result<(), Error> {
        match decode(bytes) {
            Ok(message) => self.apply(message),
            Err(error) => {
                self.invalidate();
                Err(error)
            }
        }
    }
    fn checksum(&self) -> u32 {
        let mut hash = crc32fast::Hasher::new();
        for quote in self
            .asks
            .values()
            .take(10)
            .chain(self.bids.values().rev().take(10))
        {
            checksum_decimal(&mut hash, quote.price);
            checksum_decimal(&mut hash, quote.quantity);
        }
        hash.finalize()
    }
}
fn update_side(side: &mut BTreeMap<Decimal, Quote>, levels: Vec<Level>) -> Result<(), Error> {
    for level in levels {
        if level.price <= Decimal::ZERO || level.quantity < Decimal::ZERO {
            return Err(Error::InvalidLevel);
        }
        if level.quantity.is_zero() {
            side.remove(&level.price);
        } else {
            // Replace the value as well as quantity: its decimal scale belongs to the
            // latest wire price, whereas BTreeMap can retain an equivalent old key.
            side.insert(
                level.price,
                Quote {
                    price: level.price,
                    quantity: level.quantity,
                },
            );
        }
    }
    Ok(())
}
pub(crate) fn checksum_decimal(hash: &mut crc32fast::Hasher, value: Decimal) {
    // The mantissa is the decimal with its point and leading zeros removed.
    // Keep scale (including trailing zeros) and feed CRC once per field.
    let mut value = value.mantissa().unsigned_abs();
    let mut buffer = [0u8; 39];
    let mut offset = buffer.len();
    while value != 0 {
        offset -= 1;
        buffer[offset] = b'0' + (value % 10) as u8;
        value /= 10;
    }
    hash.update(&buffer[offset..]);
}
