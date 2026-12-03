//! Reproducible public soaks and offline maximum-speed capture replay.
use bruit_client::{
    config::Config,
    error::{Error, Result},
    market::{self, Books, Incoming},
    metrics::Metrics,
    recording::{self, Record, Recorder},
    runtime::{self, Mode},
};
use clap::{Parser, Subcommand};
use hdrhistogram::Histogram;
use serde::Serialize;
use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;
#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    Soak {
        #[arg(long)]
        output: PathBuf,
        #[arg(long, default_value_t = 120)]
        collect_seconds: u64,
        #[arg(long, default_value_t = 60)]
        paper_seconds: u64,
    },
    Bench {
        #[arg(long)]
        capture: PathBuf,
        #[arg(long)]
        depth: usize,
        #[arg(long, value_delimiter = ',', default_value = "BTC/USD,ETH/USD")]
        symbols: Vec<String>,
        #[arg(long, default_value_t = 100_000)]
        updates: usize,
        #[arg(long)]
        record: Option<PathBuf>,
        /// Separate decode and book/view timing; adds three clock reads per event.
        #[arg(long)]
        stage_timing: bool,
    },
}
#[derive(Serialize)]
struct SoakCase {
    depth: usize,
    seconds: u64,
    capture: PathBuf,
    runtime: runtime::Report,
    replay: runtime::Report,
    financials_repeatable: bool,
}
#[derive(Serialize)]
struct BenchReport {
    depth: usize,
    symbols: Vec<String>,
    requested_updates: usize,
    processed_updates: usize,
    elapsed_seconds: f64,
    updates_per_second: f64,
    mean_ns: f64,
    p50_ns: u64,
    p95_ns: u64,
    p99_ns: u64,
    max_ns: u64,
    recording: bool,
    stage_timing: bool,
    decode_p99_ns: Option<u64>,
    book_view_p99_ns: Option<u64>,
    recorder_overloaded: bool,
}
#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter("info")
        .init();
    match Cli::parse().command {
        Command::Soak {
            output,
            collect_seconds,
            paper_seconds,
        } => {
            if collect_seconds == 0 || paper_seconds == 0 {
                return Err(Error::Config("soak durations must be positive".into()));
            }
            // Refuse to overwrite prior evidence.
            tokio::fs::create_dir(&output).await?;
            let mut cases = Vec::new();
            for depth in [10, 100] {
                for (mode, seconds, name) in [
                    (Mode::Collect, collect_seconds, "collect"),
                    (Mode::Paper, paper_seconds, "paper"),
                ] {
                    let capture = output.join(format!("{name}-{depth}.jsonl"));
                    let config = Config {
                        symbols: vec!["BTC/USD".into(), "ETH/USD".into()],
                        depth,
                        record_path: Some(capture.clone()),
                        ..Config::default()
                    };
                    let stop = CancellationToken::new();
                    let timer_stop = stop.clone();
                    let timer = tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_secs(seconds)).await;
                        timer_stop.cancel();
                    });
                    let result = runtime::run(config.clone(), mode, stop).await;
                    timer.abort();
                    let report = result?;
                    for symbol in &config.symbols {
                        if report.events_by_symbol.get(symbol).copied().unwrap_or(0) == 0 {
                            return Err(Error::Protocol(format!("no events for {symbol}")));
                        }
                    }
                    let replay = runtime::replay(&config, &capture).await?;
                    let repeat = runtime::replay(&config, &capture).await?;
                    let financials_repeatable = serde_json::to_value(&replay.portfolio)?
                        == serde_json::to_value(&repeat.portfolio)?
                        && replay.events_by_symbol == repeat.events_by_symbol;
                    if !financials_repeatable {
                        return Err(Error::Protocol("nondeterministic replay".into()));
                    }
                    cases.push(SoakCase {
                        depth,
                        seconds,
                        capture,
                        runtime: report,
                        replay,
                        financials_repeatable,
                    });
                    tokio::fs::write(
                        output.join("soak-results.json"),
                        serde_json::to_vec_pretty(&cases)?,
                    )
                    .await?;
                    println!(
                        "completed {name} depth={depth}; results={}",
                        output.join("soak-results.json").display()
                    );
                }
            }
        }
        Command::Bench {
            capture,
            depth,
            symbols,
            updates,
            record,
            stage_timing,
        } => {
            if updates == 0 {
                return Err(Error::Config("updates must be positive".into()));
            }
            let config = Config {
                symbols: symbols.clone(),
                depth,
                ..Config::default()
            };
            config.validate()?;
            let mut lines = recording::open(&capture).await?;
            let mut frames = Vec::new();
            let mut ready = std::collections::BTreeSet::new();
            // Preload outside timed region; retain exact numeric tokens.
            while let Some(line) = lines.next_line().await? {
                if let Record::Message { message, .. } = recording::parse(&line, 1)?
                    && let Incoming::Book(decoded) = market::decode(message.get().as_bytes())?
                {
                    let symbol = &decoded.data[0].symbol;
                    if symbols.contains(symbol) {
                        if decoded.kind == bruit_client::book::Kind::Snapshot {
                            ready.insert(symbol.clone());
                        }
                        if ready.contains(symbol) {
                            frames.push(message);
                        }
                    }
                }
            }
            if frames.is_empty() || ready.len() != symbols.len() {
                return Err(Error::Protocol("capture lacks requested snapshots".into()));
            }
            let metrics = Arc::new(Metrics::default());
            let (recorder, writer) = if let Some(path) = record {
                let (r, t) = Recorder::start(&path, 1024, metrics).await?;
                (Some(r), Some(t))
            } else {
                (None, None)
            };
            if let Some(r) = &recorder {
                r.push(Record::Connected {
                    generation: 1,
                    received_ms: 1,
                })?;
            }
            let recording = recorder.is_some();
            let mut books = Books::new(&symbols, depth)?;
            let mut histogram = Histogram::<u64>::new(3).expect("valid precision");
            let mut decode_histogram = Histogram::<u64>::new(3).expect("valid precision");
            let mut book_histogram = Histogram::<u64>::new(3).expect("valid precision");
            let mut processed = 0;
            let mut overloaded = false;
            let started = Instant::now();
            for i in 0..updates {
                if i % frames.len() == 0 {
                    books.invalidate();
                }
                let bytes = frames[i % frames.len()].get();
                let start = Instant::now();
                if let Some(r) = &recorder
                    && r.push(Record::Message {
                        generation: 1,
                        received_ms: i as u64 + 2,
                        message: serde_json::value::RawValue::from_string(bytes.into())?,
                        received_offset_ns: None,
                    })
                    .is_err()
                {
                    overloaded = true;
                    break;
                }
                let decode_start = stage_timing.then(Instant::now);
                let Incoming::Book(message) = market::decode(bytes.as_bytes())? else {
                    unreachable!()
                };
                let decoded = stage_timing.then(Instant::now);
                std::hint::black_box(books.apply(message, i as u64, 1)?);
                let applied = stage_timing.then(Instant::now);
                histogram
                    .record(start.elapsed().as_nanos().max(1) as u64)
                    .expect("auto-resizing histogram");
                if let (Some(decoded), Some(applied)) = (decoded, applied) {
                    decode_histogram
                        .record(
                            decoded
                                .duration_since(decode_start.expect("stage timing enabled"))
                                .as_nanos()
                                .max(1) as u64,
                        )
                        .expect("auto-resizing histogram");
                    book_histogram
                        .record(applied.duration_since(decoded).as_nanos().max(1) as u64)
                        .expect("auto-resizing histogram");
                }
                processed += 1;
            }
            // Include writer drain/sync in aggregate throughput when recording.
            drop(recorder);
            if let Some(writer) = writer {
                writer.await.map_err(|e| Error::Task(e.to_string()))??;
            }
            let seconds = started.elapsed().as_secs_f64();
            let result = BenchReport {
                depth,
                symbols,
                requested_updates: updates,
                processed_updates: processed,
                elapsed_seconds: seconds,
                updates_per_second: processed as f64 / seconds,
                mean_ns: seconds * 1e9 / processed.max(1) as f64,
                p50_ns: histogram.value_at_quantile(0.5),
                p95_ns: histogram.value_at_quantile(0.95),
                p99_ns: histogram.value_at_quantile(0.99),
                max_ns: histogram.max(),
                recording,
                stage_timing,
                decode_p99_ns: stage_timing.then(|| decode_histogram.value_at_quantile(0.99)),
                book_view_p99_ns: stage_timing.then(|| book_histogram.value_at_quantile(0.99)),
                recorder_overloaded: overloaded,
            };
            println!("{}", serde_json::to_string_pretty(&result)?);
        }
    }
    Ok(())
}
