use bruit_core::{
    error::{Error, Result},
    feed_replay::{self, Capture, Pace, ServeOptions},
};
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
#[derive(Subcommand)]
enum Command {
    Inspect {
        capture: PathBuf,
    },
    Compare {
        reference: PathBuf,
        observed: PathBuf,
        #[arg(long)]
        report: Option<PathBuf>,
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
        #[arg(long, default_value_t = 30)]
        client_timeout_secs: u64,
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
        Command::Inspect { capture } => println!(
            "{}",
            serde_json::to_string_pretty(&Capture::load(&capture)?.summary)?
        ),
        Command::Compare {
            reference,
            observed,
            report,
        } => {
            let result =
                feed_replay::compare(&Capture::load(&reference)?, &Capture::load(&observed)?);
            let text = serde_json::to_string_pretty(&result)?;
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
        }
        Command::Serve {
            capture,
            listen,
            mode,
            interval_us,
            burst_size,
            burst_gap_ms,
            spin_us,
            client_timeout_secs,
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
                timeout_secs: client_timeout_secs,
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
