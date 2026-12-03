use bruit_core::book::{Error, OrderBook, decode};
const SNAPSHOT: &[u8] = include_bytes!("../../../fixtures/snapshot.json");
const A: &[u8] = include_bytes!("../../../fixtures/update_a.json");
const B: &[u8] = include_bytes!("../../../fixtures/update_b.json");
fn book() -> OrderBook {
    OrderBook::new("TEST/USD", 10).unwrap()
}
#[test]
fn snapshot_and_updates() {
    let mut b = book();
    b.process(SNAPSHOT).unwrap();
    assert_eq!(b.best_bid().unwrap().price.to_string(), "100.0");
    assert_eq!(b.best_ask().unwrap().price.to_string(), "101.0");
    for _ in 0..100 {
        b.process(A).unwrap();
        b.process(B).unwrap();
    }
    assert_eq!(b.best_bid().unwrap().quantity.to_string(), "1.00000000");
    assert_eq!(b.bids().count(), 10);
}
#[test]
fn checksum_failure_requires_fresh_snapshot() {
    let mut b = book();
    b.process(SNAPSHOT).unwrap();
    let mut message = decode(A).unwrap();
    message.data[0].checksum = 0;
    assert!(matches!(b.apply(message), Err(Error::Checksum { .. })));
    assert!(!b.is_valid());
    assert!(b.best_bid().is_none());
    assert_eq!(b.process(B), Err(Error::NeedsSnapshot));
    b.process(SNAPSHOT).unwrap();
    assert!(b.is_valid());
}
#[test]
fn malformed_messages_invalidate() {
    let mut b = book();
    b.process(SNAPSHOT).unwrap();
    assert!(
        b.process(br#"{"channel":"book","type":"update","data":[]}"#)
            .is_err()
    );
    assert!(b.best_ask().is_none());
    assert!(b.process(b"garbage").is_err());
}
#[test]
fn updates_need_snapshot_and_disconnect_invalidates() {
    let mut b = book();
    assert_eq!(b.process(A), Err(Error::NeedsSnapshot));
    b.process(SNAPSHOT).unwrap();
    b.invalidate();
    assert_eq!(b.process(A), Err(Error::NeedsSnapshot));
}
#[test]
fn checksum_only_uses_top_ten_and_truncates() {
    let mut b = OrderBook::new("TEST/USD", 25).unwrap();
    let mut message = decode(SNAPSHOT).unwrap();
    let extra: bruit_core::book::Level = serde_json::from_str(r#"{"price":80,"qty":1}"#).unwrap();
    message.data[0].bids.push(extra);
    b.apply(message).unwrap();
    assert_eq!(b.bids().count(), 11);
    let mut b = book();
    let mut message = decode(SNAPSHOT).unwrap();
    message.data[0]
        .bids
        .push(serde_json::from_str(r#"{"price":80,"qty":1}"#).unwrap());
    b.apply(message).unwrap();
    assert_eq!(b.bids().count(), 10);
}
#[test]
fn equivalent_numeric_prices_and_absent_deletion() {
    let mut b = book();
    b.process(SNAPSHOT).unwrap();
    let mut message = decode(A).unwrap();
    message.data[0]
        .bids
        .push(serde_json::from_str(r#"{"price":80,"qty":0}"#).unwrap());
    b.apply(message).unwrap();
    // JSON number tokens retain the scale used to compute the checksum.
    let numeric = String::from_utf8(B.to_vec())
        .unwrap()
        .replace("\"100.0\"", "100.0")
        .replace("\"1.00000000\"", "1.00000000");
    b.process(numeric.as_bytes()).unwrap();
    assert_eq!(b.bids().count(), 10);
}
#[test]
fn rejects_bad_depth_symbol_and_levels() {
    assert!(matches!(OrderBook::new("X", 0), Err(Error::InvalidDepth)));
    let mut b = book();
    let mut message = decode(SNAPSHOT).unwrap();
    message.data[0].symbol = "OTHER".into();
    assert_eq!(b.apply(message), Err(Error::WrongSymbol));
    let mut message = decode(SNAPSHOT).unwrap();
    message.data[0].bids[0].quantity = (-1).into();
    assert_eq!(b.apply(message), Err(Error::InvalidLevel));
}
#[test]
fn exact_decimals_reject_excess_precision_and_handle_exponents() {
    assert!(
        serde_json::from_str::<bruit_core::book::Level>(
            r#"{"price":1.00000000000000000000000000001,"qty":1}"#
        )
        .is_err()
    );
    let level: bruit_core::book::Level = serde_json::from_str(r#"{"price":1e-8,"qty":2}"#).unwrap();
    assert_eq!(level.price.to_string(), "0.00000001");
}

#[test]
fn replacement_price_scale_and_repeated_updates_preserve_crc_input() {
    let mut b = book();
    b.process(SNAPSHOT).unwrap();
    let mut update = decode(A).unwrap();
    // Same numeric key arrives twice; last wire representation/quantity wins.
    let first = serde_json::from_str(r#"{"price":"100.00","qty":"3.0"}"#).unwrap();
    update.data[0].bids.insert(0, first);
    b.apply(update).unwrap();
    assert_eq!(b.best_bid().unwrap().price.to_string(), "100.0");
    assert_eq!(b.best_bid().unwrap().quantity.to_string(), "2.00000000");
}
