use bruit_client::{
    config::Config,
    error::{Error, Result},
    rest::{Credentials, RestClient},
    runtime::{self, Mode},
};
use clap::{Parser, Subcommand};
use std::path::PathBuf;
use tokio_util::sync::CancellationToken;
#[derive(Parser)]
#[command(
    name = "bruit",
    version,
    about = "Rust market-data, replay, and spot trading runtime"
)]
struct Cli {
    #[arg(long, global = true)]
    config: Option<PathBuf>,
    #[arg(long, global = true)]
    json_logs: bool,
    /// Stop streaming after this many seconds (otherwise wait for SIGINT/SIGTERM).
    #[arg(long, global = true)]
    duration_secs: Option<u64>,
    /// Record the public stream to a new JSONL file.
    #[arg(long, global = true)]
    record: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    /// Validate configuration without network access.
    Check,
    /// Collect validated books; optionally record the raw stream.
    Collect,
    /// Collect authenticated L3 and public trades without submitting orders.
    /// --record names a new directory containing separate per-feed captures.
    CollectL3,
    /// Validate an L3 or trade capture offline, including lifecycle and checksums.
    ReplayL3 {
        input: PathBuf,
        #[arg(long)]
        trades: bool,
    },
    /// Trade a simulated account against live market data.
    Paper,
    /// Trade the configured strategy with actual credentials and durable recovery.
    Live {
        #[arg(long)]
        execute: bool,
    },
    /// Replay JSONL recordings (or raw book messages) in deterministic event time.
    Replay {
        input: PathBuf,
        #[arg(long)]
        report: Option<PathBuf>,
    },
    /// Read public Kraken REST data; parameters are key=value.
    Public { method: String, params: Vec<String> },
    /// Read account balances/open orders without placing orders.
    Account,
    /// Check account reads and private feed readiness; never submit or cancel orders.
    PrivateCheck {
        #[arg(long, default_value_t = 15)]
        timeout_secs: u64,
    },
    /// Cancel a specific exchange order. Requires live.enabled and --execute.
    Cancel {
        txid: String,
        #[arg(long)]
        execute: bool,
    },
    /// Reconcile unresolved journal orders; never resubmit them.
    Reconcile,
}
fn main() -> std::process::ExitCode {
    let cli = Cli::parse();
    let filter =
        tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into());
    if cli.json_logs {
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_writer(std::io::stderr)
            .json()
            .init();
    } else {
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_writer(std::io::stderr)
            .init();
    }
    let collecting = matches!(&cli.command, Command::Collect | Command::CollectL3);
    let mut builder = if collecting {
        tokio::runtime::Builder::new_current_thread()
    } else {
        tokio::runtime::Builder::new_multi_thread()
    };
    if collecting {
        builder.event_interval(8);
    }
    let result = match builder.enable_all().build() {
        Ok(runtime) => runtime.block_on(execute(cli)),
        Err(error) => Err(Error::Io(error)),
    };
    match result {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!(error=%e,"runtime failed");
            std::process::ExitCode::FAILURE
        }
    }
}
async fn execute(cli: Cli) -> Result<()> {
    let mut config = match cli.config {
        Some(p) => Config::load(&p)?,
        None => {
            let c = Config::default();
            c.validate()?;
            c
        }
    };
    if let Some(path) = cli.record {
        config.record_path = Some(path);
    }
    if cli.duration_secs == Some(0) {
        return Err(Error::Config("duration must be positive".into()));
    }
    match cli.command {
        Command::Check => {
            println!("configuration valid");
        }
        Command::ReplayL3 { input, trades } => {
            let report = bruit_client::l3::replay(&config, &input, !trades).await?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Command::CollectL3 => {
            let stop = CancellationToken::new();
            let signal_stop = stop.clone();
            let signal = tokio::spawn(async move {
                #[cfg(unix)]
                if let Ok(mut term) =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                {
                    tokio::select! { _=tokio::signal::ctrl_c()=>{}, _=term.recv()=>{} }
                    signal_stop.cancel();
                    return;
                }
                let _ = tokio::signal::ctrl_c().await;
                signal_stop.cancel();
            });
            let timer_stop = stop.clone();
            let timer = cli.duration_secs.map(|seconds| {
                tokio::spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_secs(seconds)).await;
                    timer_stop.cancel();
                })
            });
            let report = bruit_client::l3::run(config, stop).await;
            signal.abort();
            if let Some(timer) = timer {
                timer.abort();
            }
            println!("{}", serde_json::to_string_pretty(&report?)?);
        }
        Command::Replay { input, report } => {
            let result = runtime::replay(&config, &input).await?;
            let text = serde_json::to_string_pretty(&result)?;
            if let Some(path) = report {
                tokio::fs::write(path, &text).await?;
            }
            println!("{text}");
        }
        Command::Public { method, params } => {
            let params: Vec<(String, String)> = params
                .iter()
                .map(|p| {
                    p.split_once('=')
                        .map(|(k, v)| (k.into(), v.into()))
                        .ok_or_else(|| Error::Config("REST parameters must be key=value".into()))
                })
                .collect::<Result<_>>()?;
            let borrowed: Vec<(&str, String)> = params
                .iter()
                .map(|(k, v)| (k.as_str(), v.clone()))
                .collect();
            let rest = RestClient::new(&config.rest_url, None)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&rest.public(&method, &borrowed).await?)?
            );
        }
        Command::PrivateCheck { timeout_secs } => {
            let rest = std::sync::Arc::new(RestClient::new(
                &config.rest_url,
                Some(Credentials::from_env()?),
            )?);
            let report = bruit_client::validation::private_readiness(
                rest,
                &config.private_websocket_url,
                std::time::Duration::from_secs(timeout_secs),
            )
            .await?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Command::Account => {
            let rest = RestClient::new(&config.rest_url, Some(Credentials::from_env()?))?;
            println!(
                "{}",
                serde_json::to_string_pretty(
                    &serde_json::json!({"balances":rest.private("Balance",vec![]).await?,"orders":rest.private("OpenOrders",vec![]).await?})
                )?
            );
        }
        Command::Cancel { txid, execute } => {
            if !execute || !config.live.enabled {
                return Err(Error::Config(
                    "cancellation requires --execute and live.enabled=true".into(),
                ));
            }
            let rest = RestClient::new(&config.rest_url, Some(Credentials::from_env()?))?;
            println!(
                "{}",
                rest.private("CancelOrder", vec![("txid".into(), txid)])
                    .await?
            );
        }
        Command::Reconcile => {
            let rest = std::sync::Arc::new(RestClient::new(
                &config.rest_url,
                Some(Credentials::from_env()?),
            )?);
            let epoch = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
            bruit_client::live::LiveBroker::new(config, rest, epoch.clone(), epoch).await?;
            println!("journal reconciled");
        }
        command => {
            let mode = match command {
                Command::Collect => Mode::Collect,
                Command::Paper => Mode::Paper,
                Command::Live { execute: true } => Mode::Live,
                Command::Live { execute: false } => {
                    return Err(Error::Config(
                        "live order submission requires --execute".into(),
                    ));
                }
                _ => unreachable!(),
            };
            let stop = CancellationToken::new();
            let signal_stop = stop.clone();
            let signal = tokio::spawn(async move {
                #[cfg(unix)]
                {
                    if let Ok(mut term) =
                        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    {
                        tokio::select! {_=tokio::signal::ctrl_c()=>{},_=term.recv()=>{}}
                    } else {
                        let _ = tokio::signal::ctrl_c().await;
                    }
                }
                #[cfg(not(unix))]
                {
                    let _ = tokio::signal::ctrl_c().await;
                }
                signal_stop.cancel();
            });
            let timer_stop = stop.clone();
            let timer = cli.duration_secs.map(|seconds| {
                tokio::spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_secs(seconds)).await;
                    timer_stop.cancel();
                })
            });
            // Keep the consumer in the task queue alongside the producer.
            // A busy current-thread task queue polls the root future only at
            // driver intervals; it is not an immediate downstream consumer.
            let report = if mode == Mode::Collect {
                tokio::spawn(runtime::run(config, mode, stop))
                    .await
                    .map_err(|error| Error::Task(error.to_string()))
                    .and_then(|result| result)
            } else {
                runtime::run(config, mode, stop).await
            };
            if let Some(timer) = timer {
                timer.abort();
            }
            signal.abort();
            println!("{}", serde_json::to_string_pretty(&report?)?);
        }
    }
    Ok(())
}
