//! Export visible quantity reductions only after the native book accepts CRC.
//! These are candidate executions OR cancellations, never execution labels.
use bruit_core::{
    book::Kind,
    capture::Record,
    l3::{self, Event, OrderBook, Side},
};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::HashMap,
    io::{self, BufRead, Write},
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let depth: usize = std::env::args().nth(1).ok_or("depth required")?.parse()?;
    let stdin = io::stdin();
    let mut output = io::BufWriter::new(io::stdout().lock());
    let mut books: HashMap<String, OrderBook> = HashMap::new();
    let mut active = None;
    let mut previous_generation = None;
    let mut last_ms = 0;
    let mut last_offset = None;
    let mut records = 0;
    #[derive(Deserialize)]
    struct Header {
        channel: Option<String>,
        success: Option<bool>,
    }
    for (number, line) in stdin.lock().lines().enumerate() {
        let record: Record = serde_json::from_str(&line?)?;
        records += 1;
        if record.time_ms() < last_ms {
            return Err("receipt clock regression".into());
        }
        last_ms = record.time_ms();
        match record {
            Record::Connected { generation, .. } => {
                if active.is_some() || previous_generation.is_some_and(|p| generation <= p) {
                    return Err("invalid generation".into());
                }
                active = Some(generation);
                previous_generation = Some(generation);
                last_offset = None;
                books.clear();
                writeln!(
                    output,
                    "{}",
                    json!({"kind":"reset", "generation":generation, "record":number+1})
                )?;
            }
            Record::Disconnected { generation, .. } => {
                if active != Some(generation) {
                    return Err("invalid disconnect".into());
                }
                active = None;
                books.clear();
                writeln!(
                    output,
                    "{}",
                    json!({"kind":"disconnect", "generation":generation, "record":number+1})
                )?;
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
                let header: Header = serde_json::from_str(message.get())?;
                if header.success == Some(false) {
                    return Err("recorded rejection".into());
                }
                if header.channel.as_deref() != Some("level3") {
                    continue;
                }
                let decoded = l3::decode(message.get().as_bytes())?;
                let snapshot = decoded.kind == Kind::Snapshot;
                let event = &decoded.data[0];
                let symbol = event.symbol.clone();
                if !books.contains_key(&symbol) {
                    books.insert(symbol.clone(), OrderBook::new(&symbol, depth)?);
                }
                let book = books.get_mut(&symbol).unwrap();
                let timestamp = event
                    .timestamp
                    .timestamp_nanos_opt()
                    .ok_or("time out of range")?;
                let mut reductions = Vec::new();
                // Track repeated edits within a single message separately from
                // the accepted prior state. Apply/CRC decides whether to emit.
                let mut quantities: HashMap<String, Decimal> = HashMap::new();
                for (side, orders, side_name) in [
                    (Side::Bid, &event.bids, "bid"),
                    (Side::Ask, &event.asks, "ask"),
                ] {
                    for order in orders {
                        let previous = quantities.get(&order.order_id).copied().or_else(|| {
                            book.orders(side, order.limit_price).and_then(|orders| {
                                orders
                                    .iter()
                                    .find(|o| o.id == order.order_id)
                                    .map(|o| o.quantity)
                            })
                        });
                        if !snapshot && let Some(previous) = previous {
                            let remaining = if order.event == Some(Event::Delete) {
                                Decimal::ZERO
                            } else {
                                order.order_qty
                            };
                            if remaining < previous {
                                reductions.push(json!({"kind":"reduction", "symbol":symbol,
                                        "side":side_name, "order_id":order.order_id,
                                        "price":order.limit_price.to_string(),
                                        "qty":(previous-remaining).to_string(),
                                        "event":if order.event == Some(Event::Delete) {"delete"} else {"modify"},
                                        "exchange_ns":timestamp, "received_ms":received_ms,
                                        "generation":generation, "record":number+1}));
                            }
                        }
                        quantities.insert(
                            order.order_id.clone(),
                            if order.event == Some(Event::Delete) {
                                Decimal::ZERO
                            } else {
                                order.order_qty
                            },
                        );
                    }
                }
                book.apply(decoded)?;
                writeln!(
                    output,
                    "{}",
                    json!({"kind":if snapshot {"snapshot"} else {"book"},
                    "symbol":symbol, "exchange_ns":timestamp, "generation":generation,
                    "record":number+1, "visible_orders":book.order_count()})
                )?;
                for reduction in reductions {
                    writeln!(output, "{reduction}")?;
                }
            }
        }
    }
    if active.is_some() || records == 0 {
        return Err("empty or unclosed capture".into());
    }
    output.flush()?;
    Ok(())
}
