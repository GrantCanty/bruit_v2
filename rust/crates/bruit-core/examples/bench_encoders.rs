//! Streaming CPU latency microbenchmark and PyTorch-to-Rust parity verifier
//! for `StreamingGru16` and `StreamingTcn16`.
//!
//! Usage:
//!   # Run 1,000,000-tick streaming CPU benchmark:
//!   RUSTFLAGS="-C target-cpu=native" cargo run --locked --release \
//!     --manifest-path rust/Cargo.toml -p bruit-core --example bench_encoders
//!
//!   # Verify exact parity (< 1e-5) against exported PyTorch weights & outputs:
//!   cargo run --locked --release --manifest-path rust/Cargo.toml \
//!     -p bruit-core --example bench_encoders -- --verify-parity /path/to/parity.json

use std::fs;
use std::hint::black_box;
use std::mem::size_of;
use std::time::Instant;

use bruit_core::encoders::{
    Gru16Weights, IN_DIM, OUT_DIM, StreamingGru16, StreamingTcn16, TCN_RECEPTIVE_FIELD,
    Tcn16Weights, synthetic_gru16_weights, synthetic_tcn16_weights,
};
use hdrhistogram::Histogram;
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
struct ParityBundle {
    gru_weights: Option<Gru16Weights>,
    tcn_weights: Option<Tcn16Weights>,
    inputs: Vec<[f32; IN_DIM]>,
    expected_gru: Option<Vec<[f32; OUT_DIM]>>,
    expected_tcn: Option<Vec<[f32; OUT_DIM]>>,
    #[serde(default = "default_tol")]
    tolerance: f32,
}

fn default_tol() -> f32 {
    1e-5
}

#[derive(Serialize)]
struct BenchStats {
    model: &'static str,
    struct_bytes: usize,
    ticks: usize,
    total_ms: f64,
    mean_ns_per_tick: f64,
    ticks_per_sec: f64,
    per_tick_p50_ns: u64,
    per_tick_p95_ns: u64,
    per_tick_p99_ns: u64,
    per_tick_p999_ns: u64,
    burst64_p50_ns_per_tick: f64,
    burst64_p95_ns_per_tick: f64,
    burst64_p99_ns_per_tick: f64,
    burst64_p999_ns_per_tick: f64,
    checksum: f64,
}

fn make_ring_inputs(n: usize) -> Vec<[f32; IN_DIM]> {
    let mut state: u64 = 0x1234_5678_9abc_def0;
    (0..n)
        .map(|_| {
            let mut x = [0.0f32; IN_DIM];
            for v in &mut x {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                let u = ((state >> 40) as f32) / ((1u32 << 24) as f32);
                *v = (2.0 * u - 1.0) * 1.5;
            }
            x
        })
        .collect()
}

fn bench_model<F>(
    name: &'static str,
    struct_bytes: usize,
    ticks: usize,
    inputs: &[[f32; IN_DIM]],
    mut step_fn: F,
) -> BenchStats
where
    F: FnMut(&[f32; IN_DIM]) -> [f32; OUT_DIM],
{
    let mask = inputs.len() - 1;
    debug_assert!(inputs.len().is_power_of_two());

    // Warmup
    let mut sink = 0.0f64;
    for i in 0..50_000usize {
        let y = step_fn(black_box(&inputs[i & mask]));
        sink += y[0] as f64;
    }

    // 1. Uninstrumented tight loop for exact throughput / mean ns per tick
    let t0 = Instant::now();
    for i in 0..ticks {
        let y = step_fn(black_box(&inputs[i & mask]));
        sink += black_box(y[0]) as f64;
    }
    let elapsed = t0.elapsed();
    let total_ns = elapsed.as_nanos() as f64;
    let mean_ns = total_ns / (ticks as f64);

    // 2. Per-tick HdrHistogram (100k samples; includes Instant::now() timer overhead)
    let mut hist_tick = Histogram::<u64>::new_with_bounds(1, 10_000_000, 3).unwrap();
    let sample_ticks = ticks.min(100_000);
    for i in 0..sample_ticks {
        let s = Instant::now();
        let y = step_fn(black_box(&inputs[i & mask]));
        let dt = s.elapsed().as_nanos().max(1) as u64;
        sink += black_box(y[0]) as f64;
        let _ = hist_tick.record(dt);
    }

    // 3. 64-tick burst HdrHistogram (amortizes Instant::now() quantization)
    let mut hist_b64 = Histogram::<u64>::new_with_bounds(1, 100_000_000, 3).unwrap();
    let bursts = (ticks / 64).max(1);
    for b in 0..bursts {
        let base = b * 64;
        let s = Instant::now();
        for k in 0..64 {
            let y = step_fn(black_box(&inputs[(base + k) & mask]));
            sink += black_box(y[0]) as f64;
        }
        let dt = s.elapsed().as_nanos().max(1) as u64;
        let _ = hist_b64.record(dt);
    }

    BenchStats {
        model: name,
        struct_bytes,
        ticks,
        total_ms: total_ns / 1e6,
        mean_ns_per_tick: mean_ns,
        ticks_per_sec: 1e9 / mean_ns,
        per_tick_p50_ns: hist_tick.value_at_quantile(0.50),
        per_tick_p95_ns: hist_tick.value_at_quantile(0.95),
        per_tick_p99_ns: hist_tick.value_at_quantile(0.99),
        per_tick_p999_ns: hist_tick.value_at_quantile(0.999),
        burst64_p50_ns_per_tick: hist_b64.value_at_quantile(0.50) as f64 / 64.0,
        burst64_p95_ns_per_tick: hist_b64.value_at_quantile(0.95) as f64 / 64.0,
        burst64_p99_ns_per_tick: hist_b64.value_at_quantile(0.99) as f64 / 64.0,
        burst64_p999_ns_per_tick: hist_b64.value_at_quantile(0.999) as f64 / 64.0,
        checksum: black_box(sink),
    }
}

fn verify_parity(path: &str) {
    let raw = fs::read_to_string(path).expect("failed to read parity JSON");
    let bundle: ParityBundle = serde_json::from_str(&raw).expect("failed to parse parity JSON");
    let mut passed = true;
    let mut report = serde_json::Map::new();
    report.insert(
        "num_ticks".to_string(),
        serde_json::json!(bundle.inputs.len()),
    );
    report.insert("tolerance".to_string(), serde_json::json!(bundle.tolerance));

    if let (Some(w), Some(exp)) = (&bundle.gru_weights, &bundle.expected_gru) {
        assert_eq!(
            bundle.inputs.len(),
            exp.len(),
            "GRU expected length mismatch"
        );
        let mut gru = StreamingGru16::from_weights(w).expect("invalid GRU weights");
        let mut max_diff = 0.0f32;
        let mut max_warm_diff = 0.0f32;
        for (t, (x, e)) in bundle.inputs.iter().zip(exp.iter()).enumerate() {
            let y = gru.step(x);
            for o in 0..OUT_DIM {
                let d = (y[o] - e[o]).abs();
                if d > max_diff {
                    max_diff = d;
                }
                if t + 1 >= TCN_RECEPTIVE_FIELD && d > max_warm_diff {
                    max_warm_diff = d;
                }
            }
        }
        let ok = max_diff < bundle.tolerance;
        passed &= ok;
        report.insert(
            "gru16".to_string(),
            serde_json::json!({
                "max_abs_diff_all": max_diff,
                "max_abs_diff_warm": max_warm_diff,
                "passed": ok
            }),
        );
    }

    if let (Some(w), Some(exp)) = (&bundle.tcn_weights, &bundle.expected_tcn) {
        assert_eq!(
            bundle.inputs.len(),
            exp.len(),
            "TCN expected length mismatch"
        );
        let mut tcn = StreamingTcn16::from_weights(w).expect("invalid TCN weights");
        let mut max_diff = 0.0f32;
        let mut max_warm_diff = 0.0f32;
        for (t, (x, e)) in bundle.inputs.iter().zip(exp.iter()).enumerate() {
            let y = tcn.step(x);
            for o in 0..OUT_DIM {
                let d = (y[o] - e[o]).abs();
                if d > max_diff {
                    max_diff = d;
                }
                if t + 1 >= TCN_RECEPTIVE_FIELD && d > max_warm_diff {
                    max_warm_diff = d;
                }
            }
        }
        let ok = max_warm_diff < bundle.tolerance;
        passed &= ok;
        report.insert(
            "tcn16".to_string(),
            serde_json::json!({
                "max_abs_diff_all": max_diff,
                "max_abs_diff_warm": max_warm_diff,
                "passed": ok
            }),
        );
    }

    report.insert("all_passed".to_string(), serde_json::json!(passed));
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::Value::Object(report)).unwrap()
    );
    if !passed {
        std::process::exit(1);
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut ticks = 1_000_000usize;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--verify-parity" => {
                let path = args.get(i + 1).expect("missing path after --verify-parity");
                verify_parity(path);
                return;
            }
            "--ticks" => {
                ticks = args
                    .get(i + 1)
                    .expect("missing count after --ticks")
                    .parse()
                    .expect("invalid --ticks integer");
                i += 2;
            }
            other => panic!("unknown argument: {other}"),
        }
    }

    let inputs = make_ring_inputs(4096);
    let mut gru = StreamingGru16::from_weights(&synthetic_gru16_weights(42)).unwrap();
    let mut tcn = StreamingTcn16::from_weights(&synthetic_tcn16_weights(42)).unwrap();

    let gru_stats = bench_model(
        "StreamingGru16",
        size_of::<StreamingGru16>(),
        ticks,
        &inputs,
        |x| gru.step(x),
    );
    let tcn_stats = bench_model(
        "StreamingTcn16",
        size_of::<StreamingTcn16>(),
        ticks,
        &inputs,
        |x| tcn.step(x),
    );

    let out = serde_json::json!({
        "arch": std::env::consts::ARCH,
        "os": std::env::consts::OS,
        "ticks": ticks,
        "results": [gru_stats, tcn_stats],
    });
    println!("{}", serde_json::to_string_pretty(&out).unwrap());
}
