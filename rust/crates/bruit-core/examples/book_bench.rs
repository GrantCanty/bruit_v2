use bruit_core::book::OrderBook;
use hdrhistogram::Histogram;
use std::{hint::black_box, time::Instant};
const SNAPSHOT: &[u8] = include_bytes!("../../../fixtures/snapshot.json");
const UPDATES: [&[u8]; 2] = [
    include_bytes!("../../../fixtures/update_a.json"),
    include_bytes!("../../../fixtures/update_b.json"),
];
fn main() {
    let count: usize = std::env::args()
        .nth(1)
        .map(|s| s.parse().expect("integer update count"))
        .unwrap_or(1_000_000);
    assert!(count > 0);
    let mut book = OrderBook::new("TEST/USD", 10).unwrap();
    book.process(SNAPSHOT).unwrap();
    for i in 0..10_000 {
        book.process(UPDATES[i % 2]).unwrap();
    }
    let start = Instant::now();
    for i in 0..count {
        book.process(black_box(UPDATES[i % 2])).unwrap();
        black_box((book.best_bid(), book.best_ask()));
    }
    let elapsed = start.elapsed();
    // Separate pass so per-event clocks/histogram updates do not distort batch mean.
    let mut histogram = Histogram::<u64>::new(3).unwrap();
    for i in 0..count {
        let t = Instant::now();
        book.process(black_box(UPDATES[i % 2])).unwrap();
        black_box((book.best_bid(), book.best_ask()));
        histogram
            .record(t.elapsed().as_nanos().max(1) as u64)
            .unwrap();
    }
    println!(
        "{}",
        serde_json::json!({"updates":count,"seconds":elapsed.as_secs_f64(),"updates_per_second":count as f64/elapsed.as_secs_f64(),"batch_mean_ns":elapsed.as_nanos() as f64/count as f64,"timed_pass_p50_ns":histogram.value_at_quantile(0.5),"timed_pass_p95_ns":histogram.value_at_quantile(0.95),"timed_pass_p99_ns":histogram.value_at_quantile(0.99),"timed_pass_max_ns":histogram.max()})
    );
}
