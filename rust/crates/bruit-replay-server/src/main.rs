use bruit_replay_server::error::{Error, Result};
use bruit_replay_server::{self as feed_replay, Capture, Pace, ServeOptions};
use clap::{Parser, Subcommand};
use std::{
    io::Write,
    net::{SocketAddr, TcpListener},
    path::{Path, PathBuf},
};
#[derive(Parser)]
#[command(about = "Local public-book feed replay; no account or order endpoints")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}
#[derive(Clone, Copy, clap::ValueEnum)]
enum ReceiverTransport {
    Blocking,
    Tokio,
}
#[derive(Subcommand)]
enum Command {
    /// Read exactly N text frames into a preallocated timestamp vector.
    Receive {
        #[arg(long, value_enum, default_value = "blocking")]
        transport: ReceiverTransport,
        #[arg(long, default_value = "127.0.0.1:8765")]
        address: SocketAddr,
        #[arg(long, value_delimiter = ',', required = true)]
        symbols: Vec<String>,
        #[arg(long, default_value_t = 10)]
        depth: usize,
        #[arg(long)]
        messages: usize,
        #[arg(long, default_value_t = 15)]
        timeout_secs: u64,
        #[arg(long)]
        report: Option<PathBuf>,
    },
    Inspect {
        capture: PathBuf,
    },
    Compare {
        reference: PathBuf,
        observed: PathBuf,
        #[arg(long)]
        report: Option<PathBuf>,
        /// Optional p99 arrival-phase error budget; content validity alone is insufficient.
        #[arg(long)]
        max_arrival_error_us: Option<u64>,
    },
    Serve {
        #[arg(long)]
        capture: PathBuf,
        #[arg(long, default_value = "127.0.0.1:8765")]
        listen: SocketAddr,
        #[arg(long, value_enum, default_value = "saved")]
        mode: Pace,
        #[arg(long, default_value_t = 1000)]
        interval_us: u64,
        #[arg(long, default_value_t = 50)]
        burst_size: usize,
        #[arg(long, default_value_t = 100)]
        burst_gap_ms: u64,
        #[arg(long, default_value_t = 0)]
        spin_us: u64,
        /// Avoid timer wake-ups by keeping the replay thread busy between frames.
        #[arg(long)]
        busy_poll: bool,
        #[arg(long, default_value_t = 30)]
        client_timeout_secs: u64,
        /// Include per-message send offsets in the report for receiver diagnostics.
        #[arg(long)]
        timing_trace: bool,
        #[arg(long)]
        ready_file: Option<PathBuf>,
        #[arg(long)]
        report: Option<PathBuf>,
    },
}
fn save(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(path)?;
    file.write_all(bytes)?;
    Ok(())
}
fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Receive {
            transport,
            address,
            symbols,
            depth,
            messages,
            timeout_secs,
            report,
        } => {
            let result = match transport {
                ReceiverTransport::Blocking => {
                    feed_replay::receive_minimal(address, &symbols, depth, messages, timeout_secs)?
                }
                ReceiverTransport::Tokio => tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .build()?
                    .block_on(async move {
                        tokio::spawn(async move {
                            feed_replay::receive_minimal_tokio(
                                address,
                                &symbols,
                                depth,
                                messages,
                                timeout_secs,
                            )
                            .await
                        })
                        .await
                        .map_err(|e| Error::Task(e.to_string()))?
                    })?,
            };
            let text = serde_json::to_string_pretty(&result)?;
            if let Some(path) = report {
                save(&path, text.as_bytes())?;
            }
            println!("{text}");
        }
        Command::Inspect { capture } => println!(
            "{}",
            serde_json::to_string_pretty(&Capture::load(&capture)?.summary)?
        ),
        Command::Compare {
            reference,
            observed,
            report,
            max_arrival_error_us,
        } => {
            let result =
                feed_replay::compare(&Capture::load(&reference)?, &Capture::load(&observed)?);
            let timing_budget_met = max_arrival_error_us.map(|us| {
                result
                    .arrival_phase_error_abs
                    .as_ref()
                    .is_some_and(|d| d.p99_ns <= us.saturating_mul(1000))
            });
            let mut output = serde_json::to_value(&result)?;
            output["timing_budget_us"] = serde_json::json!(max_arrival_error_us);
            output["timing_budget_met"] = serde_json::json!(timing_budget_met);
            let text = serde_json::to_string_pretty(&output)?;
            if let Some(path) = report {
                save(&path, text.as_bytes())?;
            }
            println!("{text}");
            if !result.payloads_and_order_match
                || !result.book_counts_match
                || !result.final_quotes_match
            {
                return Err(Error::Protocol("capture content fidelity failed".into()));
            }
            if timing_budget_met == Some(false) {
                return Err(Error::Protocol(
                    "arrival timing fidelity budget exceeded".into(),
                ));
            }
        }
        Command::Serve {
            capture,
            listen,
            mode,
            interval_us,
            burst_size,
            burst_gap_ms,
            spin_us,
            busy_poll,
            client_timeout_secs,
            timing_trace,
            ready_file,
            report,
        } => {
            if !listen.ip().is_loopback() {
                return Err(Error::Config(
                    "feed replayer is restricted to loopback addresses".into(),
                ));
            }
            let capture = Capture::load(&capture)?;
            let options = ServeOptions {
                pace: mode,
                interval_us,
                burst_size,
                burst_gap_ms,
                spin_us,
                busy_poll,
                timeout_secs: client_timeout_secs,
                timing_trace,
            };
            let schedule = options.schedule(&capture)?;
            let listener = TcpListener::bind(listen)?;
            let ready = serde_json::json!({"url":format!("ws://{}",listener.local_addr()?),"planned_span_ns":schedule.last(),"source":capture.summary,"mode":mode});
            if let Some(path) = ready_file {
                save(&path, serde_json::to_string_pretty(&ready)?.as_bytes())?;
            }
            println!("{ready}");
            std::io::stdout().flush()?;
            let result = feed_replay::serve_once(listener, &capture, &options)?;
            let text = serde_json::to_string_pretty(&result)?;
            if let Some(path) = report {
                save(&path, text.as_bytes())?;
            }
            println!("{text}");
        }
    };
    Ok(())
}
