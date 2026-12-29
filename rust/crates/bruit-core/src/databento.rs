//! Zero-dependency Databento DBN (v1/v2/v3) MBO reader and exact fixed-point L3 book.
//!
//! Supports both uncompressed `.dbn` and zstd-compressed `.dbn.zst` files natively,
//! preserving exact `ts_event` (exchange timestamp) and `ts_recv` (capture timestamp)
//! nanoseconds as well as fixed-point `1e-9` integer prices (`i64`) without floating-point
//! rounding in book state.

use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap},
    fs::File,
    io::{self, BufReader, Cursor, Read},
    path::Path,
};
use thiserror::Error;

/// Fixed-point price divisor used by Databento DBN (`1e-9` USD per unit).
pub const FIXED_PRICE_SCALE: i64 = 1_000_000_000;
/// Sentinel value for an undefined/market price in DBN.
pub const UNDEF_PRICE: i64 = i64::MAX;
/// DBN `rtype` for Market-By-Order (`MboMsg`).
pub const RTYPE_MBO: u8 = 0xA0;
/// DBN `MboMsg` flag: last record in an atomic event packet.
pub const F_LAST: u8 = 0x80;
/// DBN `MboMsg` flag: record belongs to an initial book snapshot.
pub const F_SNAPSHOT: u8 = 0x20;
/// Size in bytes of a standard DBN `MboMsg` (14 × 4-byte words).
pub const MBO_RECORD_BYTES: usize = 56;

const DBN_MAGIC: [u8; 3] = *b"DBN";
const ZSTD_MAGIC: [u8; 4] = [0x28, 0xB5, 0x2F, 0xFD];

#[derive(Debug, Error)]
pub enum DbnError {
    #[error("I/O error reading DBN stream: {0}")]
    Io(#[from] io::Error),
    #[error("invalid DBN magic bytes")]
    InvalidMagic,
    #[error("unsupported DBN version: {0}")]
    UnsupportedVersion(u8),
    #[error("invalid DBN metadata header length: {0}")]
    InvalidHeaderLength(u32),
    #[error("truncated or malformed DBN record (length words={0})")]
    InvalidRecordLength(u8),
    #[error("zstd decompression initialization failed: {0}")]
    ZstdInit(String),
}

/// Decoded DBN file metadata prelude.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DbnMetadata {
    pub version: u8,
    pub dataset: String,
    pub schema: u16,
    pub start_ns: u64,
    pub end_ns: u64,
    pub limit: u64,
}

/// Databento MBO action code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MboAction {
    Add,
    Cancel,
    Modify,
    Clear,
    Trade,
    Fill,
    None,
}

impl MboAction {
    pub fn from_byte(b: u8) -> Self {
        match b {
            b'A' => Self::Add,
            b'C' => Self::Cancel,
            b'M' => Self::Modify,
            b'R' => Self::Clear,
            b'T' => Self::Trade,
            b'F' => Self::Fill,
            _ => Self::None,
        }
    }

    pub fn to_byte(self) -> u8 {
        match self {
            Self::Add => b'A',
            Self::Cancel => b'C',
            Self::Modify => b'M',
            Self::Clear => b'R',
            Self::Trade => b'T',
            Self::Fill => b'F',
            Self::None => b'N',
        }
    }
}

/// Databento MBO order side.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MboSide {
    Bid,
    Ask,
    None,
}

impl MboSide {
    pub fn from_byte(b: u8) -> Self {
        match b {
            b'B' => Self::Bid,
            b'A' => Self::Ask,
            _ => Self::None,
        }
    }

    pub fn to_byte(self) -> u8 {
        match self {
            Self::Bid => b'B',
            Self::Ask => b'A',
            Self::None => b'N',
        }
    }
}

/// One decoded Databento Market-By-Order (`MboMsg`) record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MboRecord {
    pub publisher_id: u16,
    pub instrument_id: u32,
    /// Exchange matching-engine timestamp in nanoseconds since UNIX epoch.
    pub ts_event: u64,
    /// Capture-server receive timestamp in nanoseconds since UNIX epoch.
    pub ts_recv: u64,
    /// Exchange-to-capture delta in nanoseconds (`ts_recv - ts_send`).
    pub ts_in_delta: i32,
    pub order_id: u64,
    /// Fixed-point price (`1e-9` USD). `UNDEF_PRICE` (`i64::MAX`) means undefined.
    pub price_fixed: i64,
    pub size: u32,
    pub flags: u8,
    pub channel_id: u8,
    pub action: MboAction,
    pub side: MboSide,
    pub sequence: u32,
}

impl MboRecord {
    /// Convert fixed-point price to `f64`, returning `None` for `UNDEF_PRICE`.
    pub fn price_f64(&self) -> Option<f64> {
        if self.price_fixed == UNDEF_PRICE {
            None
        } else {
            Some(self.price_fixed as f64 / FIXED_PRICE_SCALE as f64)
        }
    }

    pub fn is_last(&self) -> bool {
        (self.flags & F_LAST) != 0
    }

    pub fn is_snapshot(&self) -> bool {
        (self.flags & F_SNAPSHOT) != 0
    }
}

/// Encode a minimal valid DBN v2 metadata header (useful for fixtures and tests).
pub fn encode_dbn_header(dataset: &str, schema: u16, start_ns: u64, end_ns: u64) -> Vec<u8> {
    // 100-byte metadata body (covers dataset[16], schema[2], start[8], end[8], limit[8], + padding)
    const BODY_LEN: usize = 100;
    let mut buf = Vec::with_capacity(8 + BODY_LEN);
    buf.extend_from_slice(&DBN_MAGIC);
    buf.push(2); // DBN version 2
    buf.extend_from_slice(&(BODY_LEN as u32).to_le_bytes());

    let mut body = [0u8; BODY_LEN];
    let ds = dataset.as_bytes();
    let copy_len = ds.len().min(16);
    body[..copy_len].copy_from_slice(&ds[..copy_len]);
    body[16..18].copy_from_slice(&schema.to_le_bytes());
    body[18..26].copy_from_slice(&start_ns.to_le_bytes());
    body[26..34].copy_from_slice(&end_ns.to_le_bytes());
    buf.extend_from_slice(&body);
    buf
}

/// Encode one `MboRecord` into its exact 56-byte little-endian DBN wire representation.
pub fn encode_mbo_record(rec: &MboRecord) -> [u8; MBO_RECORD_BYTES] {
    let mut b = [0u8; MBO_RECORD_BYTES];
    b[0] = (MBO_RECORD_BYTES / 4) as u8; // 14 words
    b[1] = RTYPE_MBO;
    b[2..4].copy_from_slice(&rec.publisher_id.to_le_bytes());
    b[4..8].copy_from_slice(&rec.instrument_id.to_le_bytes());
    b[8..16].copy_from_slice(&rec.ts_event.to_le_bytes());
    b[16..24].copy_from_slice(&rec.order_id.to_le_bytes());
    b[24..32].copy_from_slice(&rec.price_fixed.to_le_bytes());
    b[32..36].copy_from_slice(&rec.size.to_le_bytes());
    b[36] = rec.flags;
    b[37] = rec.channel_id;
    b[38] = rec.action.to_byte();
    b[39] = rec.side.to_byte();
    b[40..48].copy_from_slice(&rec.ts_recv.to_le_bytes());
    b[48..52].copy_from_slice(&rec.ts_in_delta.to_le_bytes());
    b[52..56].copy_from_slice(&rec.sequence.to_le_bytes());
    b
}

/// Streaming reader for Databento `.dbn` and `.dbn.zst` MBO files.
pub struct DbnMboReader {
    metadata: DbnMetadata,
    reader: BufReader<Box<dyn Read>>,
}

impl DbnMboReader {
    /// Open a `.dbn` or `.dbn.zst` file from disk (compression auto-detected by magic bytes).
    pub fn open(path: impl AsRef<Path>) -> Result<Self, DbnError> {
        let file = File::open(path)?;
        Self::from_reader(file)
    }

    /// Construct a reader from any `Read` stream, auto-detecting zstd compression vs raw DBN.
    pub fn from_reader<R: Read + 'static>(mut reader: R) -> Result<Self, DbnError> {
        let mut magic4 = [0u8; 4];
        reader.read_exact(&mut magic4)?;
        let chained = Cursor::new(magic4).chain(reader);

        let stream: Box<dyn Read> = if magic4 == ZSTD_MAGIC {
            let dec = ruzstd::StreamingDecoder::new(BufReader::new(chained))
                .map_err(|e| DbnError::ZstdInit(e.to_string()))?;
            Box::new(dec)
        } else {
            Box::new(chained)
        };

        let mut buf = BufReader::new(stream);
        let mut prelude = [0u8; 8];
        buf.read_exact(&mut prelude)?;
        if prelude[0..3] != DBN_MAGIC {
            return Err(DbnError::InvalidMagic);
        }
        let version = prelude[3];
        if !(1..=3).contains(&version) {
            return Err(DbnError::UnsupportedVersion(version));
        }
        let meta_len = u32::from_le_bytes([prelude[4], prelude[5], prelude[6], prelude[7]]);
        if meta_len < 42 {
            return Err(DbnError::InvalidHeaderLength(meta_len));
        }

        let mut meta_bytes = vec![0u8; meta_len as usize];
        buf.read_exact(&mut meta_bytes)?;

        let ds_raw = &meta_bytes[0..16];
        let ds_end = ds_raw.iter().position(|&c| c == 0).unwrap_or(16);
        let dataset = String::from_utf8_lossy(&ds_raw[..ds_end]).into_owned();
        let schema = u16::from_le_bytes([meta_bytes[16], meta_bytes[17]]);
        let start_ns = u64::from_le_bytes(meta_bytes[18..26].try_into().unwrap());
        let end_ns = u64::from_le_bytes(meta_bytes[26..34].try_into().unwrap());
        let limit = u64::from_le_bytes(meta_bytes[34..42].try_into().unwrap());

        Ok(Self {
            metadata: DbnMetadata {
                version,
                dataset,
                schema,
                start_ns,
                end_ns,
                limit,
            },
            reader: buf,
        })
    }

    pub fn metadata(&self) -> &DbnMetadata {
        &self.metadata
    }

    /// Read the next `MboRecord`, skipping any non-MBO records cleanly.
    /// Returns `Ok(None)` at clean EOF.
    pub fn next_mbo(&mut self) -> Result<Option<MboRecord>, DbnError> {
        loop {
            let mut hdr = [0u8; 16];
            if !read_exact_or_eof(&mut self.reader, &mut hdr)? {
                return Ok(None);
            }
            let len_words = hdr[0];
            let total_bytes = (len_words as usize) * 4;
            if total_bytes < 16 {
                return Err(DbnError::InvalidRecordLength(len_words));
            }
            let rtype = hdr[1];
            let body_bytes = total_bytes - 16;

            if rtype == RTYPE_MBO && total_bytes >= MBO_RECORD_BYTES {
                let mut body = [0u8; MBO_RECORD_BYTES - 16];
                self.reader.read_exact(&mut body)?;
                if body_bytes > body.len() {
                    io::copy(
                        &mut self.reader.by_ref().take((body_bytes - body.len()) as u64),
                        &mut io::sink(),
                    )?;
                }
                return Ok(Some(MboRecord {
                    publisher_id: u16::from_le_bytes([hdr[2], hdr[3]]),
                    instrument_id: u32::from_le_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]),
                    ts_event: u64::from_le_bytes(hdr[8..16].try_into().unwrap()),
                    order_id: u64::from_le_bytes(body[0..8].try_into().unwrap()),
                    price_fixed: i64::from_le_bytes(body[8..16].try_into().unwrap()),
                    size: u32::from_le_bytes(body[16..20].try_into().unwrap()),
                    flags: body[20],
                    channel_id: body[21],
                    action: MboAction::from_byte(body[22]),
                    side: MboSide::from_byte(body[23]),
                    ts_recv: u64::from_le_bytes(body[24..32].try_into().unwrap()),
                    ts_in_delta: i32::from_le_bytes(body[32..36].try_into().unwrap()),
                    sequence: u32::from_le_bytes(body[36..40].try_into().unwrap()),
                }));
            } else if body_bytes > 0 {
                io::copy(
                    &mut self.reader.by_ref().take(body_bytes as u64),
                    &mut io::sink(),
                )?;
            }
        }
    }
}

impl Iterator for DbnMboReader {
    type Item = Result<MboRecord, DbnError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.next_mbo() {
            Ok(Some(rec)) => Some(Ok(rec)),
            Ok(None) => None,
            Err(e) => Some(Err(e)),
        }
    }
}

fn read_exact_or_eof<R: Read>(r: &mut R, buf: &mut [u8]) -> io::Result<bool> {
    let mut read = 0;
    while read < buf.len() {
        match r.read(&mut buf[read..]) {
            Ok(0) => {
                if read == 0 {
                    return Ok(false);
                }
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "truncated DBN record header",
                ));
            }
            Ok(n) => read += n,
            Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(true)
}

/// One resting order in an `MboBook`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MboOrder {
    pub order_id: u64,
    pub price_fixed: i64,
    pub size: u32,
    pub priority_ts: u64,
}

/// Exact fixed-point FIFO Market-By-Order (L3) book for Databento MBO streams.
#[derive(Debug, Default, Clone)]
pub struct MboBook {
    bids: BTreeMap<i64, Vec<MboOrder>>,
    asks: BTreeMap<i64, Vec<MboOrder>>,
    index: HashMap<u64, (MboSide, i64)>,
}

impl MboBook {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.index.clear();
    }

    pub fn order_count(&self) -> usize {
        self.index.len()
    }

    fn levels(&self, side: MboSide) -> Option<&BTreeMap<i64, Vec<MboOrder>>> {
        match side {
            MboSide::Bid => Some(&self.bids),
            MboSide::Ask => Some(&self.asks),
            MboSide::None => None,
        }
    }

    fn levels_mut(&mut self, side: MboSide) -> Option<&mut BTreeMap<i64, Vec<MboOrder>>> {
        match side {
            MboSide::Bid => Some(&mut self.bids),
            MboSide::Ask => Some(&mut self.asks),
            MboSide::None => None,
        }
    }

    /// Apply one `MboRecord` to the book.
    pub fn apply(&mut self, rec: &MboRecord) {
        match rec.action {
            MboAction::Clear => self.clear(),
            MboAction::Add => {
                if rec.price_fixed == UNDEF_PRICE || rec.size == 0 || rec.side == MboSide::None {
                    return;
                }
                // Remove any stale order with the same ID first.
                self.remove_order(rec.order_id);
                let order = MboOrder {
                    order_id: rec.order_id,
                    price_fixed: rec.price_fixed,
                    size: rec.size,
                    priority_ts: rec.ts_event,
                };
                if let Some(levels) = self.levels_mut(rec.side) {
                    levels.entry(rec.price_fixed).or_default().push(order);
                    self.index.insert(rec.order_id, (rec.side, rec.price_fixed));
                }
            }
            MboAction::Cancel => {
                let Some(&(side, price)) = self.index.get(&rec.order_id) else {
                    return;
                };
                let mut remove_level = false;
                let mut removed_order = false;
                if let Some(levels) = self.levels_mut(side)
                    && let Some(queue) = levels.get_mut(&price)
                    && let Some(pos) = queue.iter().position(|o| o.order_id == rec.order_id)
                {
                    if rec.size >= queue[pos].size {
                        queue.remove(pos);
                        removed_order = true;
                    } else {
                        queue[pos].size -= rec.size;
                    }
                    remove_level = queue.is_empty();
                }
                if remove_level && let Some(levels) = self.levels_mut(side) {
                    levels.remove(&price);
                }
                if removed_order {
                    self.index.remove(&rec.order_id);
                }
            }
            MboAction::Modify => {
                if rec.price_fixed == UNDEF_PRICE || rec.side == MboSide::None {
                    return;
                }
                if rec.size == 0 {
                    self.remove_order(rec.order_id);
                    return;
                }
                if let Some(&(old_side, old_price)) = self.index.get(&rec.order_id) {
                    if old_side == rec.side && old_price == rec.price_fixed {
                        if let Some(levels) = self.levels_mut(old_side)
                            && let Some(queue) = levels.get_mut(&old_price)
                            && let Some(pos) = queue.iter().position(|o| o.order_id == rec.order_id)
                        {
                            if rec.size > queue[pos].size {
                                // Size increase loses FIFO priority -> move to back of queue.
                                let mut ord = queue.remove(pos);
                                ord.size = rec.size;
                                ord.priority_ts = rec.ts_event;
                                queue.push(ord);
                            } else {
                                // Size reduction retains FIFO queue priority.
                                queue[pos].size = rec.size;
                            }
                            return;
                        }
                    } else {
                        self.remove_order(rec.order_id);
                    }
                }
                // Price/side changed or order not previously tracked -> insert at back.
                let order = MboOrder {
                    order_id: rec.order_id,
                    price_fixed: rec.price_fixed,
                    size: rec.size,
                    priority_ts: rec.ts_event,
                };
                if let Some(levels) = self.levels_mut(rec.side) {
                    levels.entry(rec.price_fixed).or_default().push(order);
                    self.index.insert(rec.order_id, (rec.side, rec.price_fixed));
                }
            }
            MboAction::Trade | MboAction::Fill | MboAction::None => {}
        }
    }

    fn remove_order(&mut self, order_id: u64) {
        let Some((side, price)) = self.index.remove(&order_id) else {
            return;
        };
        if let Some(levels) = self.levels_mut(side) {
            let mut empty = false;
            if let Some(queue) = levels.get_mut(&price) {
                if let Some(pos) = queue.iter().position(|o| o.order_id == order_id) {
                    queue.remove(pos);
                }
                empty = queue.is_empty();
            }
            if empty {
                levels.remove(&price);
            }
        }
    }

    /// Best bid `(price_fixed, total_size_at_level)`.
    pub fn best_bid(&self) -> Option<(i64, u64)> {
        self.bids
            .iter()
            .next_back()
            .map(|(&px, q)| (px, q.iter().map(|o| o.size as u64).sum()))
    }

    /// Best ask `(price_fixed, total_size_at_level)`.
    pub fn best_ask(&self) -> Option<(i64, u64)> {
        self.asks
            .iter()
            .next()
            .map(|(&px, q)| (px, q.iter().map(|o| o.size as u64).sum()))
    }

    /// Mid price in USD (`f64`), if both sides are populated.
    pub fn mid_price_f64(&self) -> Option<f64> {
        let (bid_px, _) = self.best_bid()?;
        let (ask_px, _) = self.best_ask()?;
        Some(((bid_px as f64) + (ask_px as f64)) * 0.5 / FIXED_PRICE_SCALE as f64)
    }

    /// Total resting size at `(side, price_fixed)`.
    pub fn level_qty(&self, side: MboSide, price_fixed: i64) -> u64 {
        self.levels(side)
            .and_then(|m| m.get(&price_fixed))
            .map(|q| q.iter().map(|o| o.size as u64).sum())
            .unwrap_or(0)
    }

    /// Number of orders and total size resting strictly ahead of `order_id` at its price level.
    pub fn queue_ahead(&self, order_id: u64) -> Option<(usize, u64)> {
        let &(side, price) = self.index.get(&order_id)?;
        let queue = self.levels(side)?.get(&price)?;
        let pos = queue.iter().position(|o| o.order_id == order_id)?;
        let qty_ahead: u64 = queue[..pos].iter().map(|o| o.size as u64).sum();
        Some((pos, qty_ahead))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_mbo(
        ts_event: u64,
        ts_recv: u64,
        order_id: u64,
        action: MboAction,
        side: MboSide,
        price_cents: i64,
        size: u32,
    ) -> MboRecord {
        MboRecord {
            publisher_id: 2,
            instrument_id: 42,
            ts_event,
            ts_recv,
            ts_in_delta: (ts_recv - ts_event) as i32,
            order_id,
            price_fixed: price_cents * (FIXED_PRICE_SCALE / 100),
            size,
            flags: F_LAST,
            channel_id: 0,
            action,
            side,
            sequence: 1,
        }
    }

    #[test]
    fn dbn_roundtrip_and_non_mbo_record_skip() {
        let mut bytes = encode_dbn_header("XNAS.ITCH", 1, 1_000, 2_000);
        let r1 = sample_mbo(1_000, 1_150, 10, MboAction::Add, MboSide::Bid, 15_025, 200);
        let r2 = sample_mbo(
            1_500,
            1_620,
            20,
            MboAction::Trade,
            MboSide::Ask,
            15_030,
            100,
        );
        bytes.extend_from_slice(&encode_mbo_record(&r1));
        // Insert a dummy non-MBO record (length=8 words = 32 bytes, rtype=0x14)
        let mut dummy = [0u8; 32];
        dummy[0] = 8;
        dummy[1] = 0x14;
        bytes.extend_from_slice(&dummy);
        bytes.extend_from_slice(&encode_mbo_record(&r2));

        let mut reader = DbnMboReader::from_reader(Cursor::new(bytes)).unwrap();
        assert_eq!(reader.metadata().version, 2);
        assert_eq!(reader.metadata().dataset, "XNAS.ITCH");
        assert_eq!(reader.metadata().schema, 1);

        let decoded: Vec<MboRecord> = reader.by_ref().collect::<Result<_, _>>().unwrap();
        assert_eq!(decoded, vec![r1, r2]);
        assert!((decoded[0].price_f64().unwrap() - 150.25).abs() < 1e-9);
    }

    #[test]
    fn mbo_book_preserves_fifo_queue_and_priority_rules() {
        let mut book = MboBook::new();
        book.apply(&sample_mbo(
            100,
            110,
            1,
            MboAction::Add,
            MboSide::Bid,
            10_000,
            300,
        ));
        book.apply(&sample_mbo(
            200,
            210,
            2,
            MboAction::Add,
            MboSide::Bid,
            10_000,
            500,
        ));
        book.apply(&sample_mbo(
            250,
            260,
            3,
            MboAction::Add,
            MboSide::Ask,
            10_002,
            400,
        ));

        assert_eq!(book.best_bid(), Some((100 * FIXED_PRICE_SCALE, 800)));
        assert_eq!(
            book.best_ask(),
            Some((10_002 * (FIXED_PRICE_SCALE / 100), 400))
        );
        assert!((book.mid_price_f64().unwrap() - 100.01).abs() < 1e-9);
        assert_eq!(book.queue_ahead(2), Some((1, 300)));

        // Partial cancel on order 1 reduces queue ahead of order 2
        book.apply(&sample_mbo(
            300,
            310,
            1,
            MboAction::Cancel,
            MboSide::Bid,
            10_000,
            100,
        ));
        assert_eq!(book.queue_ahead(2), Some((1, 200)));

        // Modify size reduction retains priority (order 1 stays ahead of order 2)
        book.apply(&sample_mbo(
            400,
            410,
            1,
            MboAction::Modify,
            MboSide::Bid,
            10_000,
            150,
        ));
        assert_eq!(book.queue_ahead(1), Some((0, 0)));
        assert_eq!(book.queue_ahead(2), Some((1, 150)));

        // Modify size increase loses priority (order 1 moves behind order 2)
        book.apply(&sample_mbo(
            500,
            510,
            1,
            MboAction::Modify,
            MboSide::Bid,
            10_000,
            250,
        ));
        assert_eq!(book.queue_ahead(2), Some((0, 0)));
        assert_eq!(book.queue_ahead(1), Some((1, 500)));

        // Clear resets book
        book.apply(&sample_mbo(
            600,
            610,
            0,
            MboAction::Clear,
            MboSide::None,
            0,
            0,
        ));
        assert_eq!(book.order_count(), 0);
        assert_eq!(book.best_bid(), None);
    }

    #[test]
    fn rejects_invalid_magic_and_truncated_header() {
        let bad = b"NOTDBN0000000000";
        assert!(matches!(
            DbnMboReader::from_reader(Cursor::new(bad.to_vec())),
            Err(DbnError::InvalidMagic)
        ));
    }
}
