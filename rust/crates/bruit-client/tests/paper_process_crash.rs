//! Real process termination, not a seeded in-memory restart. Local feed only.
#![cfg(unix)]
use bruit_client::{config::Config, paper_store::PaperStore};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::{path::Path, process::Stdio, time::Duration};
use tokio::{net::TcpListener, process::Command};
use tokio_tungstenite::{accept_async, tungstenite::Message};

fn last_complete_record(path: &Path) -> Option<Value> {
    let contents = std::fs::read_to_string(path).ok()?;
    contents
        .split_inclusive('\n')
        .filter(|line| line.ends_with('\n'))
        .filter_map(|line| serde_json::from_str(line).ok())
        .next_back()
}
fn committed_sequence(path: &Path, sequence: u64) -> bool {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .any(|row| {
            row["fields"]["message"] == "paper state committed"
                && row["fields"]["sequence"].as_u64() == Some(sequence)
        })
}
async fn crash_and_resume(pending: bool) {
    let root = std::env::temp_dir().join(format!("bruit-process-crash-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root).unwrap();
    let state = root.join("account.jsonl");
    let config_path = root.join("config.toml");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = Config {
        symbols: vec!["TEST/USD".into()],
        websocket_url: format!("ws://{}", listener.local_addr().unwrap()),
        ..Config::default()
    };
    config.simulation.state_path = Some(state.clone());
    config.simulation.initial_cash = 1000.into();
    config.simulation.fee_bps = 10.into();
    config.simulation.slippage_bps = 0.into();
    config.simulation.latency_ms = 0;
    config.strategy.enabled = true;
    config.strategy.imbalance_threshold = rust_decimal::Decimal::new(2, 1);
    config.strategy.quantity = rust_decimal::Decimal::new(1, 1);
    config.strategy.cooldown_ms = 100_000;
    config.risk.max_position = 10.into();
    config.risk.max_order_notional = 1000.into();
    std::fs::write(&config_path, toml::to_string(&config).unwrap()).unwrap();
    let server = tokio::spawn(async move {
        for connection in 0..2 {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();
            socket.next().await.unwrap().unwrap();
            socket
                .send(Message::Text(
                    include_str!("../../../fixtures/snapshot.json").into(),
                ))
                .await
                .unwrap();
            // One update creates an intention; the second fills it. On restart
            // both arrive again, testing cancellation AND persisted cooldown.
            let updates = if connection == 0 && pending { 1 } else { 2 };
            for _ in 0..updates {
                socket
                    .send(Message::Text(
                        include_str!("../../../fixtures/update_a.json").into(),
                    ))
                    .await
                    .unwrap();
            }
            while let Some(Ok(frame)) = socket.next().await {
                if matches!(frame, Message::Close(_)) {
                    let _ = socket.flush().await;
                    break;
                }
            }
        }
    });
    let first_log = root.join("first.log");
    let mut child = Command::new(env!("CARGO_BIN_EXE_bruit"))
        .args(["--json-logs", "--config"])
        .arg(&config_path)
        .args(["paper", "--duration-secs", "30"])
        .env("RUST_LOG", "info,bruit_client::paper_store=debug")
        .env_remove("KRAKEN_API_KEY")
        .env_remove("KRAKEN_API_SECRET")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(&first_log).unwrap())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let saved = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            assert!(
                child.try_wait().unwrap().is_none(),
                "first child exited: {}",
                std::fs::read_to_string(&first_log).unwrap()
            );
            if let Some(record) = last_complete_record(&state) {
                let broker = &record["state"]["broker"];
                let desired = if pending {
                    !broker["pending"].as_object().unwrap().is_empty()
                } else {
                    broker["portfolio"]["fills"] == 1
                };
                if desired && committed_sequence(&first_log, record["sequence"].as_u64().unwrap()) {
                    break record;
                }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(PaperStore::open(&state, &config).is_err()); // Live child owns the lock.
    child.kill().await.unwrap();
    let status = child.wait().await.unwrap();
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(status.signal(), Some(9));
    let (store, Some((broker, _))) = PaperStore::open(&state, &config).unwrap() else {
        panic!("lost account after SIGKILL")
    };
    assert_eq!(broker.has_pending("TEST/USD"), pending);
    assert_eq!(
        serde_json::to_value(&broker.portfolio).unwrap(),
        saved["state"]["broker"]["portfolio"]
    );
    drop(store); // OS released the original lock; no lock-file deletion needed.
    let output = tokio::time::timeout(
        Duration::from_secs(8),
        Command::new(env!("CARGO_BIN_EXE_bruit"))
            .args(["--json-logs", "--config"])
            .arg(&config_path)
            .args(["paper", "--duration-secs", "2"])
            .env("RUST_LOG", "info,bruit_client::paper_store=debug")
            .env_remove("KRAKEN_API_KEY")
            .env_remove("KRAKEN_API_SECRET")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(std::fs::File::create(root.join("second.log")).unwrap())
            .kill_on_drop(true)
            .spawn()
            .unwrap()
            .wait_with_output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        output.status.success(),
        "{}",
        std::fs::read_to_string(root.join("second.log")).unwrap()
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    if pending {
        let logs = std::fs::read_to_string(root.join("second.log")).unwrap();
        let events: Vec<Value> = logs
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let cancellation = events
            .iter()
            .position(|row| row["fields"]["message"] == "paper state committed")
            .unwrap();
        let subscription = events
            .iter()
            .position(|row| row["fields"]["message"] == "subscribed to market data")
            .unwrap();
        assert!(
            cancellation < subscription,
            "saved IOC must be canceled durably before reconnecting"
        );
    }
    assert_eq!(report["paper_account_resumed"], true);
    assert_eq!(report["portfolio"], saved["state"]["broker"]["portfolio"]);
    assert_eq!(report["metrics"]["fills"], 0);
    assert_eq!(
        report["canceled_orders"].as_u64().unwrap(),
        saved["state"]["broker"]["canceled"].as_u64().unwrap() + u64::from(pending)
    );
    assert_eq!(report["events"], 3);
    assert_eq!(report["metrics"]["queue_overflows"], 0);
    server.await.unwrap();
    std::fs::remove_dir_all(root).unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sigkill_after_committed_fill_restores_balances_and_fees_without_refilling() {
    crash_and_resume(false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sigkill_with_pending_ioc_cancels_it_and_restores_strategy_cooldown() {
    crash_and_resume(true).await;
}
