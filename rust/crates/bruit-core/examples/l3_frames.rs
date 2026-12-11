//! Bounded CRC-validated full-depth queue changes for offline replay adapters.
//! One response per input record; a final summary distinguishes validated EOF.
use bruit_core::{
    book::Kind,
    capture::Record,
    l3::{self, Side},
};
use serde::Serialize;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, BufRead, Read, Write},
};

type Image = (String, String, String, String, i64, usize);
fn image(book: &l3::OrderBook) -> Result<Vec<Image>, Box<dyn std::error::Error>> {
    book.visible_orders()?
        .into_iter()
        .map(|(side, rank, order)| {
            Ok((
                if side == Side::Bid { "buy" } else { "sell" }.into(),
                order.id.clone(),
                order.price.to_string(),
                order.quantity.to_string(),
                order
                    .priority_at
                    .timestamp_nanos_opt()
                    .ok_or("priority out of range")?,
                rank,
            ))
        })
        .collect()
}
fn emit(
    output: &mut impl Write,
    value: &impl Serialize,
    total: &mut usize,
    limit: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let line = serde_json::to_vec(value)?;
    if line.len() > 16 * 1024 * 1024 || *total + line.len() + 1 > limit {
        return Err("frame output budget reached".into());
    }
    output.write_all(&line)?;
    output.write_all(b"\n")?;
    output.flush()?;
    *total += line.len() + 1;
    Ok(())
}
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let depth: usize = args.first().ok_or("depth required")?.parse()?;
    let max_orders: usize = args.get(1).ok_or("order limit required")?.parse()?;
    let max_records: usize = args.get(2).ok_or("record limit required")?.parse()?;
    let max_bytes: usize = args.get(3).ok_or("output limit required")?.parse()?;
    if max_orders == 0 || max_records == 0 || max_bytes == 0 {
        return Err("positive limits required".into());
    }
    let mut input = io::stdin().lock();
    let mut output = io::BufWriter::new(io::stdout().lock());
    let mut books = BTreeMap::<String, l3::OrderBook>::new();
    let mut active = None;
    let mut previous = None;
    let mut last_ms = 0;
    let mut last_offset = None;
    let mut records = 0;
    let mut written = 0;
    loop {
        let mut line = Vec::new();
        input
            .by_ref()
            .take(16 * 1024 * 1024 + 1)
            .read_until(b'\n', &mut line)?;
        if line.is_empty() {
            break;
        }
        records += 1;
        if records > max_records || line.len() > 16 * 1024 * 1024 || line.last() != Some(&b'\n') {
            return Err("input record budget/termination failure".into());
        }
        let record: Record = serde_json::from_slice(&line)?;
        if record.time_ms() < last_ms {
            return Err("receipt clock regression".into());
        }
        last_ms = record.time_ms();
        let value = match record {
            Record::Connected { generation, .. } => {
                if active.is_some() || previous.is_some_and(|p| generation <= p) {
                    return Err("invalid generation".into());
                }
                active = Some(generation);
                previous = Some(generation);
                last_offset = None;
                books.clear();
                json!({"kind":"connected","generation":generation})
            }
            Record::Disconnected { generation, .. } => {
                if active != Some(generation) {
                    return Err("invalid disconnect".into());
                }
                active = None;
                books.clear();
                json!({"kind":"disconnected","generation":generation})
            }
            Record::Message {
                generation,
                received_ms,
                received_offset_ns,
                message,
            } => {
                if active != Some(generation) {
                    return Err("message outside generation".into());
                }
                if let Some(offset) = received_offset_ns {
                    if last_offset.is_some_and(|p| offset < p) {
                        return Err("monotonic offset regression".into());
                    }
                    last_offset = Some(offset);
                }
                #[derive(serde::Deserialize)]
                struct Header {
                    channel: Option<String>,
                    success: Option<bool>,
                }
                let header: Header = serde_json::from_str(message.get())?;
                if header.success == Some(false) {
                    return Err("recorded rejection".into());
                }
                if header.channel.as_deref() != Some("level3") {
                    json!({"kind":"control","generation":generation})
                } else {
                    let decoded = l3::decode(message.get().as_bytes())?;
                    let snapshot = decoded.kind == Kind::Snapshot;
                    let event = &decoded.data[0];
                    let symbol = event.symbol.clone();
                    let stamp = event
                        .timestamp
                        .timestamp_nanos_opt()
                        .ok_or("exchange time out of range")?;
                    let book = books
                        .entry(symbol.clone())
                        .or_insert(l3::OrderBook::new(&symbol, depth)?);
                    let before = if book.is_valid() {
                        image(book)?
                    } else {
                        Vec::new()
                    };
                    let mut explicit_deleted = BTreeSet::new();
                    let mut edits = Vec::new();
                    for (side, orders) in [("buy", &event.bids), ("sell", &event.asks)] {
                        for wire in orders {
                            if wire.event == Some(l3::Event::Delete) {
                                explicit_deleted.insert(wire.order_id.clone());
                            }
                            edits.push(json!({"side":side,"id":wire.order_id,"price":wire.limit_price.to_string(),
                                "quantity":wire.order_qty.to_string(),"priority_ns":wire.timestamp.timestamp_nanos_opt().ok_or("priority out of range")?,
                                "event":match wire.event {Some(l3::Event::Add)=>"add",Some(l3::Event::Modify)=>"modify",Some(l3::Event::Delete)=>"delete",None=>"snapshot"}}));
                        }
                    }
                    book.apply(decoded)?;
                    if books
                        .values()
                        .map(l3::OrderBook::order_count)
                        .sum::<usize>()
                        > max_orders
                    {
                        return Err("visible order budget reached".into());
                    }
                    let after = image(&books[&symbol])?;
                    let old: BTreeMap<_, _> = before.iter().map(|o| (&o.1, o)).collect();
                    let new: BTreeSet<_> = after.iter().map(|o| &o.1).collect();
                    let upserts: Vec<_> = after
                        .iter()
                        .filter(|o| snapshot || old.get(&o.1).is_none_or(|p| *p != *o))
                        .collect();
                    let removed:Vec<_>=before.iter().filter(|o|!snapshot && !new.contains(&o.1)).map(|o|json!({"id":o.1,
                        "reason":if explicit_deleted.contains(&o.1) {"reduction_unknown"} else {"depth_exit"}})).collect();
                    let state_crc = crc32fast::hash(&serde_json::to_vec(&after)?);
                    json!({"kind":if snapshot {"snapshot"} else {"update"},"symbol":symbol,"generation":generation,
                        "exchange_ns":stamp,"received_ms":received_ms,"received_offset_ns":received_offset_ns,
                        "upserts":upserts,"removed":removed,"edits":edits,"visible_orders":after.len(),"state_crc32":state_crc})
                }
            }
        };
        let mut value = value;
        value["schema_version"] = json!(1);
        value["record"] = json!(records);
        emit(&mut output, &value, &mut written, max_bytes)?;
    }
    if records == 0 {
        return Err("empty input".into());
    }
    emit(
        &mut output,
        &json!({"kind":"validated_end","schema_version":1,"records":records,
        "open_generation":active,"scope":"validated_prefix_not_disconnect_or_gap_repair"}),
        &mut written,
        max_bytes,
    )?;
    Ok(())
}
