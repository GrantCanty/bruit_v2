//! Exercise the actual CLI executor, not only a spawned library future.
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio_tungstenite::tungstenite::Message;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_drains_buffered_bursts_and_shuts_down_in_both_polling_profiles() {
    for (busy, cycle, seconds, freshness) in [
        (false, 0, "1", true),
        (true, 0, "1", true),
        (true, 1000, "3", true),
        (false, 0, "1", false),
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            socket.next().await.unwrap().unwrap();
            socket
                .send(Message::Text(r#"{"channel":"heartbeat"}"#.into()))
                .await
                .unwrap();
            socket
                .send(Message::Text(
                    include_str!("../../../fixtures/snapshot.json").into(),
                ))
                .await
                .unwrap();
            for i in 0..299 {
                let update = if i % 2 == 0 {
                    include_str!("../../../fixtures/update_a.json")
                } else {
                    include_str!("../../../fixtures/update_b.json")
                };
                socket.send(Message::Text(update.into())).await.unwrap();
            }
            while let Some(frame) = socket.next().await {
                if matches!(frame, Ok(Message::Close(_))) {
                    socket.flush().await.unwrap();
                    break;
                }
            }
        });
        let root = std::env::temp_dir().join(format!("bruit-cli-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        let config = root.join("config.toml");
        let capture = root.join("capture.jsonl");
        std::fs::write(&config, format!("symbols = [\"TEST/USD\"]\nwebsocket_url = {url:?}\nmax_event_age_ms = 18446744073709551615\narrival_trace_capacity = 1000\nstage_trace_capacity = 1000\nlatency_trace_capacity = 1000\nlatency_trace_freshness = {freshness}\nlatency_probe_interval_ms = 100\nlatency_polling_cycle_ms = {cycle}\nbusy_poll = {busy}\n")).unwrap();
        let output = tokio::task::spawn_blocking(move || {
            std::process::Command::new(env!("CARGO_BIN_EXE_bruit"))
                .arg("--config")
                .arg(config)
                .arg("collect")
                .args(["--duration-secs", seconds, "--record"])
                .arg(capture)
                .output()
                .unwrap()
        })
        .await
        .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["events"], 300);
        assert_eq!(report["metrics"]["market_sessions_started"], 1);
        assert_eq!(report["metrics"]["market_sessions_ready"], 1);
        assert!(
            report["metrics"]["market_failures"]
                .as_object()
                .unwrap()
                .is_empty()
        );
        assert_eq!(report["metrics"]["book_updates"], 300);
        assert_eq!(report["metrics"]["queue_overflows"], 0);
        assert_eq!(report["metrics"]["reconnects"], 0);
        assert_eq!(report["metrics"]["shutdown_events"], 0);
        let stages = report["stage_trace"].as_array().unwrap();
        assert_eq!(stages.len(), 300);
        assert_eq!(stages[0]["frame_id"], 2);
        let network = report["latency_trace"].as_array().unwrap();
        assert_eq!(
            network.iter().filter(|s| s["kind"] == "freshness").count(),
            if freshness { 300 } else { 0 }
        );
        assert_eq!(
            network
                .iter()
                .filter(|s| s["kind"] == "books_ready")
                .count(),
            1
        );
        assert!(network.iter().any(|s| s["kind"] == "ping_rtt"));
        for sample in network.iter().filter(|s| {
            matches!(
                s["kind"].as_str(),
                Some("ping_sent" | "ping_rtt" | "ping_timeout" | "ping_cancelled")
            )
        }) {
            assert!(sample["wall_ms"].as_u64().unwrap() > 0);
            assert!(sample["offset_ns"].as_u64().unwrap() > 0);
        }
        assert!(network.iter().any(|s| s["kind"] == "connected"));
        if cycle > 0 {
            assert!(
                network
                    .iter()
                    .any(|s| s["kind"] == "ping_rtt" && s["active_at_send"] == false)
            );
        }
        let observed = bruit_replay_server::Capture::load(&root.join("capture.jsonl")).unwrap();
        assert_eq!(observed.summary.book_events, 300);
        server.await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }
}
