//! Export derived native-book checkpoints with exact source resume positions.
//! stdin is a complete L3 capture; stdout is a separate checkpoint JSONL artifact.
use bruit_core::{book::Kind, capture::Record, l3};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io::{self, BufRead, Read, Write},
};

#[derive(Serialize)]
struct Checkpoint {
    kind: &'static str,
    schema_version: u32,
    #[serde(flatten)]
    position: Position,
    snapshot: Box<serde_json::value::RawValue>,
}
#[derive(Clone, Copy, Serialize)]
struct Position {
    generation: u64,
    source_record: u64,
    source_end_byte: u64,
    received_ms: u64,
    received_offset_ns: Option<u64>,
    exchange_high_water_ns: i64,
}

struct Artifact<W: Write> {
    target: W,
    written: u64,
    limit: u64,
}
impl<W: Write> Artifact<W> {
    fn json(&mut self, value: &impl Serialize) -> Result<(), Box<dyn std::error::Error>> {
        let line = serde_json::to_vec(value)?;
        if line.len() > 16 * 1024 * 1024 || self.written + line.len() as u64 + 1 > self.limit {
            return Err("checkpoint record/output budget reached".into());
        }
        self.target.write_all(&line)?;
        self.target.write_all(b"\n")?;
        self.written += line.len() as u64 + 1;
        Ok(())
    }
}

fn emit(
    output: &mut Artifact<impl Write>,
    books: &BTreeMap<String, l3::OrderBook>,
    position: Position,
) -> Result<(), Box<dyn std::error::Error>> {
    for book in books.values() {
        let image = book.checkpoint_json()?;
        if image.len() > 16 * 1024 * 1024 {
            return Err("checkpoint image exceeds record budget".into());
        }
        let checkpoint = Checkpoint {
            kind: "derived_checkpoint",
            schema_version: 1,
            position,
            snapshot: serde_json::value::RawValue::from_string(image)?,
        };
        output.json(&checkpoint)?;
    }
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let depth: usize = args.first().ok_or("depth required")?.parse()?;
    let interval: u64 = args
        .get(1)
        .map(|s| s.parse())
        .transpose()?
        .unwrap_or(100_000);
    let max_orders: usize = args
        .get(2)
        .map(|s| s.parse())
        .transpose()?
        .unwrap_or(1_000_000);
    let max_output: u64 = args
        .get(3)
        .map(|s| s.parse())
        .transpose()?
        .unwrap_or(256 * 1024 * 1024);
    if interval == 0 || max_orders == 0 || max_output == 0 {
        return Err("positive checkpoint interval/order budget required".into());
    }
    let mut source = io::stdin().lock();
    let mut output = Artifact {
        target: io::BufWriter::new(io::stdout().lock()),
        written: 0,
        limit: max_output,
    };
    let mut buffer = Vec::new();
    let mut books = BTreeMap::new();
    let mut active = None;
    let mut previous_generation = None;
    let mut record = 0;
    let mut position = 0u64;
    let mut last_ms = 0;
    let mut last_offset = None;
    let mut emitted = None;
    let mut emitted_record = 0;
    let mut high_water = None;
    let mut had_book = false;
    #[derive(Deserialize)]
    struct Header {
        channel: Option<String>,
        success: Option<bool>,
    }
    loop {
        buffer.clear();
        let count = Read::by_ref(&mut source)
            .take(16 * 1024 * 1024 + 1)
            .read_until(b'\n', &mut buffer)?;
        if count == 0 {
            break;
        }
        if count > 16 * 1024 * 1024 || buffer.last() != Some(&b'\n') {
            return Err("oversized or unterminated source record".into());
        }
        let begin = position;
        position = position
            .checked_add(count as u64)
            .ok_or("source byte overflow")?;
        let row: Record = serde_json::from_slice(&buffer)?;
        let received_ms = row.time_ms();
        if received_ms < last_ms {
            return Err("receipt clock regression".into());
        }
        match row {
            Record::Connected { generation, .. } => {
                if generation == 0
                    || active.is_some()
                    || previous_generation.is_some_and(|p| generation <= p)
                {
                    return Err("invalid generation lifecycle".into());
                }
                active = Some(generation);
                previous_generation = Some(generation);
                books.clear();
                last_offset = None;
                emitted = None;
                emitted_record = record + 1;
                high_water = None;
            }
            Record::Disconnected { generation, .. } => {
                if active != Some(generation) {
                    return Err("invalid disconnect".into());
                }
                if !books.is_empty() && emitted != Some(begin) {
                    emit(
                        &mut output,
                        &books,
                        Position {
                            generation,
                            source_record: record,
                            source_end_byte: begin,
                            received_ms: last_ms,
                            received_offset_ns: last_offset,
                            exchange_high_water_ns: high_water
                                .ok_or("missing checkpoint event clock")?,
                        },
                    )?;
                }
                active = None;
                books.clear();
            }
            Record::Message {
                generation,
                message,
                received_offset_ns,
                ..
            } => {
                if active != Some(generation) {
                    return Err("message outside generation".into());
                }
                if let Some(offset) = received_offset_ns {
                    if last_offset.is_some_and(|p| offset < p) {
                        return Err("monotonic clock regression".into());
                    }
                    last_offset = Some(offset);
                }
                let header: Header = serde_json::from_str(message.get())?;
                if header.success == Some(false) {
                    return Err("recorded subscription rejection".into());
                }
                if header.channel.as_deref() == Some("level3") {
                    let decoded = l3::decode(message.get().as_bytes())?;
                    let snapshot = decoded.kind == Kind::Snapshot;
                    let symbol = decoded.data[0].symbol.clone();
                    let exchange_ns = decoded.data[0]
                        .timestamp
                        .timestamp_nanos_opt()
                        .ok_or("exchange timestamp out of range")?;
                    if !books.contains_key(&symbol) {
                        books.insert(symbol.clone(), l3::OrderBook::new(&symbol, depth)?);
                    }
                    books.get_mut(&symbol).unwrap().apply(decoded)?;
                    high_water = Some(
                        high_water.map_or(exchange_ns, |previous: i64| previous.max(exchange_ns)),
                    );
                    had_book = true;
                    if books.values().map(|b| b.order_count()).sum::<usize>() > max_orders {
                        return Err("visible order budget reached".into());
                    }
                    if snapshot || record + 1 - emitted_record >= interval {
                        emit(
                            &mut output,
                            &books,
                            Position {
                                generation,
                                source_record: record + 1,
                                source_end_byte: position,
                                received_ms,
                                received_offset_ns: last_offset,
                                exchange_high_water_ns: high_water.unwrap(),
                            },
                        )?;
                        emitted = Some(position);
                        emitted_record = record + 1;
                    }
                }
            }
        }
        record += 1;
        last_ms = received_ms;
    }
    if record == 0 || active.is_some() || !had_book {
        return Err("empty or unclosed source capture".into());
    }
    output.target.flush()?;
    Ok(())
}
