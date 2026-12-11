use bruit_client::{
    config::Config,
    l3, market,
    rest::{Credentials, RestClient},
};
use futures_util::{SinkExt, StreamExt};
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use tokio_tungstenite::{accept_async, accept_hdr_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;

const TOKEN: &str = "test-token-never-record-this";
const CF_RAY: &str = "0123456789abcdef-SJC";
const GOLDEN: &str = include_str!("../../../fixtures/l3_snapshot.json");
#[derive(Clone, Copy)]
enum SocketFault {
    AbruptEof,
    PeerClose,
    HandshakeRejected,
    TcpReset,
    DelayedEof,
    UnansweredApplication,
}
fn snapshot(old: bool) -> String {
    let ms = market::now_ms().saturating_sub(if old { 10_000 } else { 0 });
    let timestamp = chrono::DateTime::from_timestamp_millis(ms as i64)
        .unwrap()
        .to_rfc3339();
    GOLDEN.replace("2024-01-08T12:26:45.066096694Z", &timestamp)
}
async fn mock_rest() -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = vec![0; 16384];
            let n = stream.read(&mut request).await.unwrap();
            let text = String::from_utf8_lossy(&request[..n]);
            assert!(
                text.starts_with("POST /0/private/GetWebSocketsToken "),
                "collector called a non-token API"
            );
            let body = format!(r#"{{"error":[],"result":{{"token":"{TOKEN}"}}}}"#);
            stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
        }
    });
    (url, task)
}

async fn case(old: bool, corrupt_first: bool) -> (l3::Report, std::path::PathBuf, Config) {
    case_with_fault(old, corrupt_first, None).await
}

async fn case_with_fault(
    old: bool,
    corrupt_first: bool,
    fault: Option<SocketFault>,
) -> (l3::Report, std::path::PathBuf, Config) {
    let root = std::env::temp_dir().join(format!("bruit-l3-{}", uuid::Uuid::new_v4()));
    let books = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let trades = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (rest_url, rest_task) = mock_rest().await;
    let config = Config {
        symbols: vec!["BTC/USD".into()],
        depth: 100,
        l3_websocket_url: format!("ws://{}", books.local_addr().unwrap()),
        websocket_url: format!("ws://{}", trades.local_addr().unwrap()),
        rest_url,
        record_path: Some(root.clone()),
        reconnect_min_ms: 5,
        reconnect_max_ms: 10,
        idle_timeout_ms: 2000,
        snapshot_timeout_ms: 2000,
        latency_probe_interval_ms: 100,
        latency_trace_capacity: 1000,
        l3_application_ping_interval_ms: if matches!(
            fault,
            Some(SocketFault::DelayedEof | SocketFault::UnansweredApplication)
        ) {
            1000
        } else {
            0
        },
        ..Config::default()
    };
    let book_task = tokio::spawn(async move {
        for i in 0..if corrupt_first || fault.is_some() {
            2
        } else {
            1
        } {
            let (mut stream, _) = books.accept().await.unwrap();
            if i == 0 && matches!(fault, Some(SocketFault::HandshakeRejected)) {
                // Server-controlled body and headers must not enter diagnostics.
                let mut request = vec![0; 16384];
                let _ = stream.read(&mut request).await.unwrap();
                stream.write_all(format!("HTTP/1.1 403 Forbidden\r\nCF-Ray: {CF_RAY}\r\nRetry-After: 17\r\nX-Private: {TOKEN}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{TOKEN}", TOKEN.len()).as_bytes()).await.unwrap();
                continue;
            }
            let mut socket = accept_hdr_async(stream, |_: &tokio_tungstenite::tungstenite::handshake::server::Request, mut response: tokio_tungstenite::tungstenite::handshake::server::Response| {
                response.headers_mut().insert("cf-ray", CF_RAY.parse().unwrap());
                response.headers_mut().insert("x-private", TOKEN.parse().unwrap());
                Ok(response)
            }).await.unwrap();
            let subscription = socket.next().await.unwrap().unwrap();
            let value: serde_json::Value =
                serde_json::from_str(subscription.to_text().unwrap()).unwrap();
            assert_eq!(value["params"]["channel"], "level3");
            assert_eq!(value["params"]["token"], TOKEN);
            assert_eq!(value["params"]["depth"], 100);
            socket.send(Message::Text(serde_json::json!({"channel":"status","type":"update","data":[{
                "connection_id":88888+i,"system":"online","version":"2.0.10","api_version":"v2","token":TOKEN,
                "upcoming_maintenance":[{"event_id":12,"title":TOKEN}]}]}).to_string().into())).await.unwrap();
            // Deliberately echo the token to verify authenticated control redaction.
            socket.send(Message::Text(serde_json::json!({"method":"subscribe","success":true,"result":{"channel":"level3","symbol":"BTC/USD","token":TOKEN}}).to_string().into())).await.unwrap();
            let raw = if corrupt_first && i == 0 {
                snapshot(old).replace("1063832831", "1")
            } else {
                snapshot(old)
            };
            socket.send(Message::Text(raw.into())).await.unwrap();
            if corrupt_first && i == 0 {
                continue;
            }
            if i == 0 {
                match fault {
                    Some(SocketFault::AbruptEof) => continue,
                    Some(SocketFault::TcpReset) => {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        socket.get_ref().set_zero_linger().unwrap();
                        continue;
                    }
                    Some(SocketFault::PeerClose) => {
                        socket.send(Message::Close(Some(tokio_tungstenite::tungstenite::protocol::CloseFrame {
                            code: tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Away,
                            reason: TOKEN.into(),
                        }))).await.unwrap();
                        continue;
                    }
                    _ => {}
                }
            }
            let deadline = tokio::time::Instant::now() + Duration::from_millis(2300);
            loop {
                let frame = tokio::select! {
                    _=tokio::time::sleep_until(deadline),if i==0 && matches!(fault,Some(SocketFault::DelayedEof|SocketFault::UnansweredApplication))=>break,
                    frame=socket.next()=>match frame {Some(Ok(frame))=>frame,_=>break},
                };
                match frame {
                    Message::Ping(p) => {
                        if socket.send(Message::Pong(p)).await.is_err() {
                            break;
                        }
                    }
                    Message::Close(_) => break,
                    Message::Text(text) => {
                        let value: serde_json::Value = serde_json::from_str(&text).unwrap();
                        assert_eq!(value["method"], "ping");
                        if !matches!(fault, Some(SocketFault::UnansweredApplication)) {
                            let reply = serde_json::json!({"method":"pong","success":true,"req_id":value["req_id"],
                                "time_in":"2026-12-10T12:00:00Z","time_out":"2026-12-10T12:00:00.001Z","token":TOKEN});
                            if socket
                                .send(Message::Text(reply.to_string().into()))
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    });
    let trade_task = tokio::spawn(async move {
        let (stream, _) = trades.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        let subscription = socket.next().await.unwrap().unwrap();
        let value: serde_json::Value =
            serde_json::from_str(subscription.to_text().unwrap()).unwrap();
        assert_eq!(value["params"]["channel"], "trade");
        assert_eq!(value["params"]["snapshot"], false);
        assert!(value["params"].get("token").is_none());
        socket.send(Message::Text(r#"{"method":"subscribe","success":true,"result":{"channel":"trade","symbol":"BTC/USD"}}"#.into())).await.unwrap();
        let timestamp =
            chrono::DateTime::from_timestamp_millis(market::now_ms().saturating_sub(if old {
                10000
            } else {
                0
            }) as i64)
            .unwrap()
            .to_rfc3339();
        socket.send(Message::Text(format!(r#"{{"channel":"trade","type":"update","data":[{{"symbol":"BTC/USD","price":44939.5,"qty":0.10000000,"side":"buy","trade_id":1,"timestamp":"{timestamp}"}}]}}"#).into())).await.unwrap();
        while let Some(Ok(frame)) = socket.next().await {
            match frame {
                Message::Ping(p) => {
                    if socket.send(Message::Pong(p)).await.is_err() {
                        break;
                    }
                }
                Message::Close(_) => break,
                Message::Text(text) => {
                    let value: serde_json::Value = serde_json::from_str(&text).unwrap();
                    assert_eq!(value["method"], "ping");
                    if socket.send(Message::Text(serde_json::json!({"method":"pong","success":true,"req_id":value["req_id"]}).to_string().into())).await.is_err(){break;}
                }
                _ => {}
            }
        }
    });
    let rest = Arc::new(
        RestClient::new(
            &config.rest_url,
            Some(Credentials::new("test-key".into(), "c2VjcmV0").unwrap()),
        )
        .unwrap(),
    );
    let stop = CancellationToken::new();
    let timer_stop = stop.clone();
    let timer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(
            if matches!(
                fault,
                Some(SocketFault::DelayedEof | SocketFault::UnansweredApplication)
            ) {
                3800
            } else {
                1200
            },
        ))
        .await;
        timer_stop.cancel();
    });
    let report = tokio::time::timeout(
        Duration::from_secs(5),
        l3::run_with_rest(config.clone(), stop, rest),
    )
    .await
    .unwrap()
    .unwrap();
    timer.await.unwrap();
    book_task.await.unwrap();
    trade_task.await.unwrap();
    rest_task.abort();
    for file in ["level3.jsonl", "trades.jsonl"] {
        assert!(
            !std::fs::read_to_string(root.join(file))
                .unwrap()
                .contains(TOKEN)
        );
    }
    (report, root, config)
}

#[tokio::test]
async fn authenticated_read_only_collection_records_trades_and_replays_checksums() {
    let (report, root, config) = case(false, false).await;
    assert_eq!(report.level3.events, 1);
    assert_eq!(report.trades.events, 1);
    assert_eq!(report.level3.metrics.stale_events, 0);
    assert_eq!(report.trades.metrics.stale_events, 0);
    assert_eq!(report.level3.metrics.market_sessions_ready, 1);
    assert_eq!(report.trades.metrics.market_sessions_ready, 1);
    assert_eq!(report.level3.peak_visible_orders, 35);
    for (book, file, expected) in [
        (true, "level3.jsonl", &report.level3),
        (false, "trades.jsonl", &report.trades),
    ] {
        let replay = l3::replay(&config, &root.join(file), book).await.unwrap();
        assert_eq!(replay.events, expected.events);
        assert_eq!(replay.metrics.recorded, expected.metrics.recorded);
        assert_eq!(replay.metrics.messages, expected.metrics.messages);
    }
    let captured = std::fs::read_to_string(root.join("level3.jsonl")).unwrap();
    let truncated = captured
        .lines()
        .take(captured.lines().count() - 1)
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    std::fs::write(root.join("truncated.jsonl"), truncated).unwrap();
    assert!(
        l3::replay(&config, &root.join("truncated.jsonl"), true)
            .await
            .is_err()
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn l3_configuration_rejects_l2_only_depth_and_insecure_remote_endpoint() {
    let mut config = Config {
        depth: 25,
        ..Config::default()
    };
    assert!(l3::validate(&config).is_err());
    config.depth = 100;
    config.l3_websocket_url = "ws://example.com/v2".into();
    assert!(l3::validate(&config).is_err());
    config.l3_websocket_url = "wss://user:secret@example.com/v2".into();
    assert!(l3::validate(&config).is_err());
}
#[tokio::test]
async fn stale_book_and_trade_are_counted_but_preserved_for_integrity_replay() {
    let (report, root, config) = case(true, false).await;
    assert_eq!(report.level3.events, 0);
    assert_eq!(report.trades.events, 0);
    assert_eq!(report.level3.metrics.stale_exchange_events, 1);
    assert_eq!(report.trades.metrics.stale_exchange_events, 1);
    assert_eq!(
        l3::replay(&config, &root.join("level3.jsonl"), true)
            .await
            .unwrap()
            .events,
        1
    );
    assert_eq!(
        l3::replay(&config, &root.join("trades.jsonl"), false)
            .await
            .unwrap()
            .events,
        1
    );
    std::fs::remove_dir_all(root).unwrap();
}
#[tokio::test]
async fn checksum_failure_invalidates_and_obtains_new_token_before_resnapshot() {
    let (report, root, config) = case(false, true).await;
    assert_eq!(
        report
            .level3
            .metrics
            .market_failures
            .get("checksum_failure"),
        Some(&1)
    );
    assert_eq!(report.level3.metrics.reconnects, 1);
    assert_eq!(report.level3.events, 1);
    assert_eq!(report.level3.failure_details[0].operation, "apply_data");
    // Strict replay retains the bad checksum; recovery never rewrites failed data.
    assert!(
        l3::replay(&config, &root.join("level3.jsonl"), true)
            .await
            .is_err()
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn abrupt_disconnect_diagnostics_preserve_phase_activity_and_recovery() {
    let (report, root, config) = case_with_fault(false, false, Some(SocketFault::AbruptEof)).await;
    assert_eq!(report.level3.metrics.reconnects, 1);
    assert_eq!(report.level3.failure_details.len(), 1);
    assert_eq!(report.level3.failure_details_omitted, 0);
    let failure = &report.level3.failure_details[0];
    assert_eq!(failure.generation, 1);
    assert_eq!(failure.failure_reason, "transport_error");
    assert_eq!(failure.operation, "read_frame");
    assert_eq!(failure.transport.kind, Some("protocol"));
    assert_eq!(
        failure.transport.detail,
        Some("reset_without_closing_handshake")
    );
    assert!(failure.websocket_established && failure.session_became_ready);
    assert!(failure.frames_received >= 2);
    assert_eq!(failure.data_frames_received, 1);
    assert!(failure.text_bytes_received > 0);
    assert!(failure.last_frame_age_ms.is_some() && failure.last_data_age_ms.is_some());
    assert!(failure.peer_addr.unwrap().ip().is_loopback());
    assert!(failure.local_port.is_some());
    assert_eq!(failure.close_code, None);
    assert_eq!(failure.cf_ray.as_deref(), Some(CF_RAY));
    assert_eq!(failure.server_status_history[0].connection_id, Some(88888));
    assert_eq!(
        failure.server_status_history[0].upcoming_maintenance_ids,
        vec![12]
    );
    assert_eq!(
        failure.local_addr.unwrap().port(),
        failure.local_port.unwrap()
    );
    assert_eq!(failure.recent_context.len(), 1);
    assert!(failure.recent_context[0].recording.is_some());
    assert!(failure.upgrade_received_ms.is_some());
    assert!(failure.tcp_at_connect.is_some() && failure.tcp_at_failure.is_some());
    #[cfg(target_os = "linux")]
    {
        assert_eq!(
            failure
                .tcp_at_connect
                .as_ref()
                .unwrap()
                .info
                .as_ref()
                .unwrap()
                .state,
            "established"
        );
        assert_eq!(
            failure
                .tcp_at_failure
                .as_ref()
                .unwrap()
                .info
                .as_ref()
                .unwrap()
                .state,
            "close_wait"
        );
    }
    assert!(!serde_json::to_string(&report).unwrap().contains(TOKEN));
    let replay = l3::replay(&config, &root.join("level3.jsonl"), true)
        .await
        .unwrap();
    assert_eq!(replay.events, 2);
    assert_eq!(replay.metrics.recorded, report.level3.metrics.recorded);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn rolling_context_and_application_pong_survive_transport_failure_without_token_echo() {
    let (report, root, config) = case_with_fault(false, false, Some(SocketFault::DelayedEof)).await;
    let failure = &report.level3.failure_details[0];
    assert_eq!(failure.failure_reason, "transport_error");
    assert!(failure.recent_context.len() >= 3);
    assert!(
        failure
            .recent_context
            .iter()
            .any(|entry| entry.diagnostic_tick_lateness_ms.is_some())
    );
    assert!(
        failure
            .recent_context
            .last()
            .unwrap()
            .diagnostic_tick_lateness_ms
            .is_none()
    );
    assert_eq!(failure.application_ping_sent, 2);
    assert_eq!(failure.application_ping_timeouts, 0);
    let pong = failure.last_application_pong.as_ref().unwrap();
    assert_eq!(pong.req_id, 1_000_000_002);
    assert_eq!(pong.server_time_in.as_deref(), Some("2026-12-10T12:00:00Z"));
    assert!(!serde_json::to_string(&report).unwrap().contains(TOKEN));
    assert_eq!(
        l3::replay(&config, &root.join("level3.jsonl"), true)
            .await
            .unwrap()
            .events,
        2
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn missing_application_pong_is_diagnostic_and_does_not_trigger_reconnect() {
    let (report, root, _) =
        case_with_fault(false, false, Some(SocketFault::UnansweredApplication)).await;
    let failure = &report.level3.failure_details[0];
    assert_eq!(failure.operation, "read_frame");
    assert_eq!(failure.failure_reason, "transport_error");
    assert_eq!(failure.application_ping_timeouts, 1);
    assert!(failure.pending_application_ping_age_ms.is_some());
    assert_eq!(failure.ping_timeouts, 0);
    assert!(failure.last_application_pong.is_none());
    assert_eq!(report.level3.metrics.reconnects, 1);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn peer_close_retains_numeric_code_without_reason_text() {
    let (report, root, _) = case_with_fault(false, false, Some(SocketFault::PeerClose)).await;
    let failure = &report.level3.failure_details[0];
    assert_eq!(failure.failure_reason, "peer_close");
    assert_eq!(failure.operation, "read_frame");
    assert_eq!(failure.last_frame_kind, Some("close"));
    assert_eq!(failure.close_code, Some(1001));
    assert_eq!(failure.close_reason_bytes, Some(TOKEN.len()));
    assert_eq!(failure.transport.kind, None);
    assert!(!serde_json::to_string(&report).unwrap().contains(TOKEN));
    assert_eq!(report.level3.metrics.market_sessions_ready, 2);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn failed_handshake_reports_setup_phase_and_http_status_without_private_data() {
    let (report, root, _) =
        case_with_fault(false, false, Some(SocketFault::HandshakeRejected)).await;
    let failure = &report.level3.failure_details[0];
    assert_eq!(failure.operation, "connect");
    assert_eq!(failure.transport.kind, Some("http"));
    assert_eq!(failure.transport.http_status, Some(403));
    assert!(!failure.websocket_established);
    assert!(!failure.session_became_ready);
    assert_eq!(failure.frames_received, 0);
    assert_eq!(failure.last_frame_age_ms, None);
    assert_eq!(failure.peer_addr, None);
    assert_eq!(failure.cf_ray.as_deref(), Some(CF_RAY));
    assert!(failure.handshake_response_received_ms.is_some());
    assert!(failure.upgrade_received_ms.is_none());
    assert_eq!(failure.http_retry_after_seconds, Some(17));
    assert!(failure.tcp_at_connect.is_none() && failure.tcp_at_failure.is_none());
    assert!(!serde_json::to_string(&report).unwrap().contains(TOKEN));
    assert_eq!(report.level3.metrics.reconnects, 1);
    assert_eq!(report.level3.metrics.market_sessions_ready, 1);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn tcp_reset_retains_kernel_evidence_before_socket_is_dropped() {
    let (report, root, config) = case_with_fault(false, false, Some(SocketFault::TcpReset)).await;
    let failure = &report.level3.failure_details[0];
    assert_eq!(failure.operation, "read_frame");
    assert_eq!(failure.transport.kind, Some("io"));
    assert_eq!(
        failure.transport.io_kind,
        Some(std::io::ErrorKind::ConnectionReset)
    );
    assert_eq!(failure.cf_ray.as_deref(), Some(CF_RAY));
    #[cfg(target_os = "linux")]
    {
        assert_eq!(failure.transport.os_error, Some(104));
        assert_eq!(
            failure
                .tcp_at_failure
                .as_ref()
                .unwrap()
                .info
                .as_ref()
                .unwrap()
                .state,
            "closed"
        );
    }
    assert!(!serde_json::to_string(&report).unwrap().contains(TOKEN));
    let replay = l3::replay(&config, &root.join("level3.jsonl"), true)
        .await
        .unwrap();
    assert_eq!(replay.metrics.recorded, report.level3.metrics.recorded);
    assert_eq!(report.level3.metrics.reconnects, 1);
    std::fs::remove_dir_all(root).unwrap();
}
