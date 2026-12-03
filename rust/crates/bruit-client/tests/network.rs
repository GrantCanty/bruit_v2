use bruit_client::{
    config::Config,
    error::Error,
    market,
    metrics::Metrics,
    rest::{Credentials, RestClient},
    session::Session,
};
use futures_util::{SinkExt, StreamExt};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::{mpsc, oneshot},
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;
const SNAPSHOT: &str = include_str!("../../../fixtures/snapshot.json");
const UPDATE: &str = include_str!("../../../fixtures/update_a.json");
fn config(url: String) -> Config {
    Config {
        symbols: vec!["TEST/USD".into()],
        websocket_url: url,
        reconnect_min_ms: 5,
        reconnect_max_ms: 10,
        idle_timeout_ms: 500,
        snapshot_timeout_ms: 500,
        ..Config::default()
    }
}
#[tokio::test]
async fn reconnect_resubscribes_and_never_accepts_updates_before_snapshot() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let (release, wait) = oneshot::channel();
    let server = tokio::spawn(async move {
        for connection in 0..3 {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();
            let request = socket.next().await.unwrap().unwrap();
            let value: serde_json::Value =
                serde_json::from_str(request.to_text().unwrap()).unwrap();
            assert_eq!(value["method"], "subscribe");
            assert_eq!(value["params"]["depth"], 10);
            if connection == 1 {
                socket.send(Message::Text(UPDATE.into())).await.unwrap();
            } else {
                socket.send(Message::Text(SNAPSHOT.into())).await.unwrap();
            }
            if connection == 0 {
                socket.close(None).await.unwrap();
            }
            if connection == 2 {
                let _ = wait.await;
                return;
            }
        }
    });
    let c = config(url);
    let metrics = Arc::new(Metrics::default());
    let epoch = Arc::new(AtomicU64::new(0));
    let (tx, mut rx) = mpsc::channel(10);
    let stop = CancellationToken::new();
    let task =
        tokio::spawn(Session::new(c, metrics.clone(), epoch.clone(), tx, None, stop.clone()).run());
    let first = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    let third = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(third.generation > first.generation);
    assert_eq!(third.generation, epoch.load(Ordering::SeqCst));
    assert!(metrics.reconnects.load(Ordering::Relaxed) >= 2);
    stop.cancel();
    let _ = release.send(());
    tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    server.await.unwrap();
}
#[tokio::test]
async fn overflow_invalidates_epoch_and_shutdown_interrupts_backoff() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        let _ = socket.next().await;
        socket.send(Message::Text(SNAPSHOT.into())).await.unwrap();
        socket.send(Message::Text(UPDATE.into())).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
    });
    let mut c = config(url);
    c.reconnect_min_ms = 60_000;
    c.reconnect_max_ms = 60_000;
    let metrics = Arc::new(Metrics::default());
    let epoch = Arc::new(AtomicU64::new(0));
    let (tx, mut rx) = mpsc::channel(1);
    let stop = CancellationToken::new();
    let task =
        tokio::spawn(Session::new(c, metrics.clone(), epoch.clone(), tx, None, stop.clone()).run());
    tokio::time::timeout(Duration::from_secs(3), async {
        while metrics.queue_overflows.load(Ordering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let stale = rx.recv().await.unwrap();
    assert_ne!(stale.generation, epoch.load(Ordering::SeqCst));
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    server.await.unwrap();
}
#[tokio::test]
async fn subscription_rejection_is_fatal_instead_of_retrying_forever() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut s = accept_async(stream).await.unwrap();
        let _ = s.next().await;
        s.send(Message::Text(
            r#"{"method":"subscribe","success":false,"error":"bad symbol"}"#.into(),
        ))
        .await
        .unwrap();
    });
    let (tx, _rx) = mpsc::channel(1);
    let metrics = Arc::new(Metrics::default());
    let task = Session::new(
        config(url),
        metrics.clone(),
        Arc::new(AtomicU64::new(0)),
        tx,
        None,
        CancellationToken::new(),
    )
    .run();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap(),
        Err(Error::Exchange(_))
    ));
    assert_eq!(
        metrics.snapshot().market_failures.get("exchange_rejection"),
        Some(&1)
    );
    assert_eq!(metrics.reconnects.load(Ordering::Relaxed), 0);
    server.await.unwrap();
}
async fn request(stream: &mut tokio::net::TcpStream) -> String {
    let mut bytes = Vec::new();
    let mut buffer = [0; 1024];
    loop {
        let n = stream.read(&mut buffer).await.unwrap();
        assert_ne!(n, 0);
        bytes.extend_from_slice(&buffer[..n]);
        if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
            let header = String::from_utf8_lossy(&bytes[..end]);
            let len = header
                .lines()
                .find_map(|l| {
                    l.to_lowercase()
                        .strip_prefix("content-length:")
                        .and_then(|s| s.trim().parse::<usize>().ok())
                })
                .unwrap_or(0);
            if bytes.len() >= end + 4 + len {
                return String::from_utf8(bytes).unwrap();
            }
        }
    }
}
#[tokio::test]
async fn rest_signs_serializes_nonces_and_checks_envelopes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let mut last_nonce = 0;
        for i in 0..3 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let text = request(&mut stream).await;
            if i < 2 {
                assert!(text.to_lowercase().contains("api-key: test"));
                let body = text.split("\r\n\r\n").nth(1).unwrap();
                let params: std::collections::HashMap<_, _> =
                    url::form_urlencoded::parse(body.as_bytes())
                        .into_owned()
                        .collect();
                let nonce = params["nonce"].parse::<u64>().unwrap();
                assert!(nonce > last_nonce);
                last_nonce = nonce;
                let sig = bruit_client::rest::signature(
                    "/0/private/Balance",
                    &params["nonce"],
                    body,
                    b"secret",
                );
                assert!(text.contains(&sig));
            }
            let body = if i < 2 {
                r#"{"error":[],"result":{"ZUSD":"100"}}"#
            } else {
                r#"{"error":["EGeneral:test"]}"#
            };
            stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
        }
    });
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    let rest = RestClient::new(
        &base,
        Some(Credentials::new("test".into(), &STANDARD.encode(b"secret")).unwrap()),
    )
    .unwrap();
    let (a, b) = tokio::join!(
        rest.private("Balance", vec![]),
        rest.private("Balance", vec![])
    );
    assert!(a.is_ok());
    assert!(b.is_ok());
    assert!(matches!(
        rest.public("Time", &[]).await,
        Err(Error::Exchange(_))
    ));
    server.await.unwrap();
}
#[tokio::test]
async fn recorder_flushes_records_and_refuses_overwrite() {
    use bruit_client::recording::{Record, Recorder};
    let path = std::env::temp_dir().join(format!("bruit-record-{}.jsonl", uuid::Uuid::new_v4()));
    let metrics = Arc::new(Metrics::default());
    let (r, t) = Recorder::start(&path, 10, metrics.clone()).await.unwrap();
    assert!(Recorder::start(&path, 10, metrics.clone()).await.is_err());
    r.push(Record::Connected {
        generation: 1,
        received_ms: market::now_ms(),
    })
    .unwrap();
    // Grow then shrink the writer's reusable buffer. Preserve exact decimal
    // tokens and ensure shorter records cannot retain the previous suffix.
    let payloads = [
        format!(r#"{{"price":1.2300,"padding":"{}"}}"#, "x".repeat(16_384)),
        r#"{"price":0.00001000}"#.to_owned(),
    ];
    for payload in &payloads {
        r.push(Record::Message {
            generation: 1,
            received_ms: market::now_ms(),
            message: serde_json::value::RawValue::from_string(payload.clone()).unwrap(),
            received_offset_ns: None,
        })
        .unwrap();
    }
    drop(r);
    t.await.unwrap().unwrap();
    assert_eq!(metrics.recorded.load(Ordering::Relaxed), 3);
    let content = tokio::fs::read_to_string(&path).await.unwrap();
    assert!(content.ends_with('\n'));
    let lines: Vec<_> = content.lines().collect();
    assert_eq!(lines.len(), 3);
    for (line, expected) in lines[1..].iter().zip(&payloads) {
        let Record::Message { message, .. } = bruit_client::recording::parse(line, 0).unwrap()
        else {
            panic!("expected a recorded message");
        };
        assert_eq!(message.get(), expected);
    }
    tokio::fs::remove_file(path).await.unwrap();
}

#[tokio::test]
async fn uncertain_add_order_is_reconciled_without_resubmission() {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use bruit_client::{
        live::{Journal, LiveBroker},
        strategy::{OrderIntent, Side},
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let submissions = Arc::new(AtomicU64::new(0));
    let count = submissions.clone();
    let server = tokio::spawn(async move {
        let mut client_id = String::new();
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let text = request(&mut stream).await;
            let path = text
                .lines()
                .next()
                .unwrap()
                .split_whitespace()
                .nth(1)
                .unwrap();
            let mut status = 200;
            let result = if path.ends_with("AssetPairs") {
                serde_json::json!({"TESTUSD":{"wsname":"TEST/USD","base":"TEST","quote":"ZUSD","lot_decimals":3,"pair_decimals":2,"ordermin":"0.001","costmin":"1"}})
            } else if path.ends_with("Balance") {
                if client_id.is_empty() {
                    serde_json::json!({"ZUSD":"1000","TEST":"0"})
                } else {
                    serde_json::json!({"ZUSD":"898.9","TEST":"1"})
                }
            } else if path.ends_with("OpenOrders") {
                serde_json::json!({"open":{}})
            } else if path.ends_with("AddOrder") {
                count.fetch_add(1, Ordering::Relaxed);
                let body = text.split("\r\n\r\n").nth(1).unwrap();
                let params: std::collections::HashMap<_, _> =
                    url::form_urlencoded::parse(body.as_bytes())
                        .into_owned()
                        .collect();
                assert_eq!(params["timeinforce"], "IOC");
                client_id = params["cl_ord_id"].clone();
                status = 500;
                serde_json::json!({})
            } else if path.ends_with("ClosedOrders") {
                serde_json::json!({"closed":{"OID":{"cl_ord_id":client_id,"status":"closed","vol_exec":"1","cost":"101","fee":"0.1"}}})
            } else {
                panic!("unexpected path {path}")
            };
            let body = serde_json::json!({"error":[],"result":result}).to_string();
            stream.write_all(format!("HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
        }
    });
    let path = std::env::temp_dir().join(format!("bruit-live-{}.jsonl", uuid::Uuid::new_v4()));
    let mut c = config("ws://127.0.0.1".into());
    c.rest_url = base;
    c.live.enabled = true;
    c.live.journal_path = path.clone();
    c.max_event_age_ms = 10_000;
    c.risk.max_position = 10.into();
    c.risk.max_order_notional = 1000.into();
    c.risk.max_spread_bps = 500.into();
    let rest = Arc::new(
        RestClient::new(
            &c.rest_url,
            Some(Credentials::new("test".into(), &STANDARD.encode(b"secret")).unwrap()),
        )
        .unwrap(),
    );
    let private = Arc::new(AtomicU64::new(1));
    let epoch = Arc::new(AtomicU64::new(1));
    let mut broker = LiveBroker::new(c, rest, private, epoch).await.unwrap();
    let mut books = market::Books::new(&["TEST/USD".into()], 10).unwrap();
    let v = books
        .apply(
            bruit_client::book::decode(SNAPSHOT.as_bytes()).unwrap(),
            market::now_ms(),
            1,
        )
        .unwrap();
    broker.observe(&v);
    broker
        .submit(
            OrderIntent {
                symbol: "TEST/USD".into(),
                side: Side::Buy,
                quantity: 1.into(),
                limit_price: 101.into(),
            },
            &v,
        )
        .await
        .unwrap();
    assert_eq!(submissions.load(Ordering::Relaxed), 1);
    assert_eq!(broker.portfolio.fills, 1);
    assert_eq!(broker.portfolio.pnl(), rust_decimal::Decimal::new(-11, 1));
    drop(broker);
    assert!(Journal::open(&path).unwrap().pending.is_empty());
    server.abort();
    tokio::fs::remove_file(path).await.unwrap();
}

#[tokio::test]
async fn private_sequence_gap_closes_the_execution_gate() {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let http = tokio::spawn(async move {
        let (mut s, _) = listener.accept().await.unwrap();
        let _ = request(&mut s).await;
        let body = r#"{"error":[],"result":{"token":"test-token"}}"#;
        s.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
    });
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", ws.local_addr().unwrap());
    let (release, wait) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (s, _) = ws.accept().await.unwrap();
        let mut socket = accept_async(s).await.unwrap();
        let _ = socket.next().await;
        socket
            .send(Message::Text(
                r#"{"channel":"executions","type":"snapshot","sequence":1,"data":[]}"#.into(),
            ))
            .await
            .unwrap();
        let _ = wait.await;
        socket
            .send(Message::Text(
                r#"{"channel":"executions","type":"update","sequence":3,"data":[]}"#.into(),
            ))
            .await
            .unwrap();
    });
    let rest = Arc::new(
        RestClient::new(
            &base,
            Some(Credentials::new("test".into(), &STANDARD.encode(b"secret")).unwrap()),
        )
        .unwrap(),
    );
    let ready = Arc::new(AtomicU64::new(0));
    let stop = CancellationToken::new();
    let task = tokio::spawn(bruit_client::session::private_feed(
        rest,
        url,
        ready.clone(),
        stop.clone(),
    ));
    tokio::time::timeout(Duration::from_secs(3), async {
        while ready.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let _ = release.send(());
    tokio::time::timeout(Duration::from_secs(3), async {
        while ready.load(Ordering::SeqCst) != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    stop.cancel();
    task.await.unwrap().unwrap();
    http.await.unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn runtime_shutdown_flushes_a_replayable_capture_and_reports_no_fake_account() {
    for recording in [true, false] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (processed, wait_processed) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();
            let _ = socket.next().await;
            socket.send(Message::Text(SNAPSHOT.into())).await.unwrap();
            socket.send(Message::Text(UPDATE.into())).await.unwrap();
            socket.send(Message::Ping(vec![1].into())).await.unwrap();
            while let Some(frame) = socket.next().await {
                if matches!(frame, Ok(Message::Pong(_))) {
                    break;
                }
            }
            let _ = processed.send(());
            while socket.next().await.is_some() {}
        });
        let path =
            std::env::temp_dir().join(format!("bruit-runtime-{}.jsonl", uuid::Uuid::new_v4()));
        let mut c = config(url);
        c.record_path = recording.then(|| path.clone());
        c.arrival_trace_capacity = 10;
        c.stage_trace_capacity = 10;
        let stop = CancellationToken::new();
        let runtime_stop = stop.clone();
        let task = tokio::spawn(bruit_client::runtime::run(
            c.clone(),
            bruit_client::runtime::Mode::Collect,
            runtime_stop,
        ));
        tokio::time::timeout(Duration::from_secs(3), wait_processed)
            .await
            .unwrap()
            .unwrap();
        stop.cancel();
        let report = tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(report.metrics.book_updates, 2);
        assert_eq!(
            report.events + report.metrics.stale_events + report.metrics.shutdown_events,
            report.metrics.book_updates
        );
        assert!(report.portfolio.is_none());
        assert!(report.equity.is_none());
        let trace = report.arrival_trace.as_ref().unwrap();
        assert_eq!(trace.len(), 2);
        let stages = report.stage_trace.as_ref().unwrap();
        assert_eq!(stages.len(), 2);
        for (i, sample) in stages.iter().enumerate() {
            assert_eq!(sample.frame_id, i as u64 + 1);
            assert_eq!(sample.sequence, i as u64 + 1);
            assert_eq!(
                sample.total_ns,
                sample.preparation_ns
                    + sample.decode_ns
                    + sample.book_view_ns
                    + sample.publish_preparation_ns
                    + sample.handoff_ns
            );
        }
        if recording {
            let records: Vec<bruit_client::recording::Record> = std::fs::read_to_string(&path)
                .unwrap()
                .lines()
                .map(|line| bruit_client::recording::parse(line, 0).unwrap())
                .collect();
            let offsets: Vec<_> = records
                .iter()
                .filter_map(|rec| {
                    if let bruit_client::recording::Record::Message {
                        received_offset_ns, ..
                    } = rec
                    {
                        *received_offset_ns
                    } else {
                        None
                    }
                })
                .collect();
            assert_eq!(
                offsets,
                trace
                    .iter()
                    .map(|a| a.received_offset_ns)
                    .collect::<Vec<_>>()
            );
            let replay = bruit_client::runtime::replay(&c, &path).await.unwrap();
            assert_eq!(replay.events, 2);
        } else {
            assert_eq!(report.metrics.recorded, 0);
            assert!(!path.exists());
        }
        server.await.unwrap();
        if recording {
            tokio::fs::remove_file(path).await.unwrap();
        }
    }
}

#[tokio::test]
async fn missing_snapshot_and_idle_connection_both_trigger_recovery() {
    for send_snapshot in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (release, mut wait) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();
            let _ = socket.next().await;
            if send_snapshot {
                socket.send(Message::Text(SNAPSHOT.into())).await.unwrap();
                let _ = wait.await;
            } else {
                loop {
                    tokio::select! {_=&mut wait=>break,_=tokio::time::sleep(Duration::from_millis(5))=>{if socket.send(Message::Text(r#"{"channel":"heartbeat"}"#.into())).await.is_err(){break;}}}
                }
            }
        });
        let mut c = config(url);
        c.idle_timeout_ms = 40;
        c.snapshot_timeout_ms = 60;
        let metrics = Arc::new(Metrics::default());
        let epoch = Arc::new(AtomicU64::new(0));
        let (tx, _rx) = mpsc::channel(10);
        let stop = CancellationToken::new();
        let task =
            tokio::spawn(Session::new(c, metrics.clone(), epoch, tx, None, stop.clone()).run());
        tokio::time::timeout(Duration::from_secs(3), async {
            while metrics.reconnects.load(Ordering::Relaxed) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let snapshot = metrics.snapshot();
        let reason = if send_snapshot {
            "idle_timeout"
        } else {
            "snapshot_timeout"
        };
        assert_eq!(snapshot.market_failures.get(reason), Some(&1));
        assert_eq!(snapshot.market_sessions_ready, u64::from(send_snapshot));
        assert!(!snapshot.market_ready);
        stop.cancel();
        let _ = release.send(());
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        server.await.unwrap();
    }
}

#[tokio::test]
async fn private_readiness_uses_only_read_endpoints_and_closes_its_stream() {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let http = tokio::spawn(async move {
        for method in ["Balance", "OpenOrders", "GetWebSocketsToken"] {
            let (mut stream, _) = listener.accept().await.unwrap();
            let text = request(&mut stream).await;
            assert!(text.starts_with(&format!("POST /0/private/{method} ")));
            let result = match method {
                "Balance" => serde_json::json!({"ZUSD":"1000","XXBT":"0"}),
                "OpenOrders" => serde_json::json!({"open":{}}),
                _ => serde_json::json!({"token":"fake-token"}),
            };
            let body = serde_json::json!({"error":[],"result":result}).to_string();
            stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
        }
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let ws = tokio::spawn(async move {
        let (s, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(s).await.unwrap();
        let _ = socket.next().await;
        socket
            .send(Message::Text(
                r#"{"channel":"executions","type":"snapshot","sequence":1,"data":[]}"#.into(),
            ))
            .await
            .unwrap();
        while let Some(frame) = socket.next().await {
            if matches!(frame, Ok(Message::Close(_))) {
                break;
            }
        }
    });
    let rest = Arc::new(
        RestClient::new(
            &base,
            Some(Credentials::new("test".into(), &STANDARD.encode(b"secret")).unwrap()),
        )
        .unwrap(),
    );
    let report = bruit_client::validation::private_readiness(rest, &url, Duration::from_secs(4))
        .await
        .unwrap();
    assert!(report.private_stream_synchronized);
    assert!(!report.order_submission_attempted);
    assert_eq!(report.balance_asset_count, 2);
    assert_eq!(report.open_order_count, 0);
    http.await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), ws)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn arrival_trace_is_bounded_and_never_silently_truncates() {
    let metrics = Metrics::default();
    metrics.enable_arrival_trace(1);
    metrics.trace_arrival(3, 100).unwrap();
    assert!(matches!(metrics.trace_arrival(3, 200), Err(Error::Task(_))));
    let trace = metrics.take_arrival_trace().unwrap();
    assert_eq!(trace.len(), 1);
    assert_eq!(trace[0].generation, 3);
    assert_eq!(trace[0].received_offset_ns, 100);
}

#[tokio::test]
async fn shutdown_interrupts_an_unfinished_websocket_handshake() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let (accepted, ready) = oneshot::channel();
    let stop = CancellationToken::new();
    let server_stop = stop.clone();
    let server = tokio::spawn(async move {
        let (_stream, _) = listener.accept().await.unwrap();
        accepted.send(()).unwrap();
        // Accept TCP but deliberately never complete the HTTP upgrade.
        server_stop.cancelled().await;
    });
    let (sender, _receiver) = mpsc::channel(10);
    let mut c = config(url);
    c.idle_timeout_ms = 60_000;
    let task = tokio::spawn(
        Session::new(
            c,
            Arc::new(Metrics::default()),
            Arc::new(AtomicU64::new(0)),
            sender,
            None,
            stop.clone(),
        )
        .run(),
    );
    tokio::time::timeout(Duration::from_secs(2), ready)
        .await
        .unwrap()
        .unwrap();
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn repeated_fault_recovery_records_replayable_generations() {
    use bruit_client::runtime::{self, Mode};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let (finished, ready) = oneshot::channel();
    let server = tokio::spawn(async move {
        let mut previous_generation = 0;
        for connection in 0..4 {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();
            let request = socket.next().await.unwrap().unwrap();
            let request: serde_json::Value =
                serde_json::from_str(request.to_text().unwrap()).unwrap();
            let generation = request["req_id"].as_u64().unwrap();
            assert!(generation > previous_generation);
            previous_generation = generation;
            if connection == 1 {
                // Recovery must not accept an update before a fresh snapshot.
                socket.send(Message::Text(UPDATE.into())).await.unwrap();
                continue;
            }
            socket.send(Message::Text(SNAPSHOT.into())).await.unwrap();
            socket.send(Message::Text(UPDATE.into())).await.unwrap();
            match connection {
                0 => {
                    let bad = UPDATE.replace("35651858", "0");
                    socket.send(Message::Text(bad.into())).await.unwrap();
                }
                2 => {
                    socket.close(None).await.unwrap();
                }
                3 => {
                    socket.send(Message::Ping(vec![7].into())).await.unwrap();
                    while let Some(Ok(frame)) = socket.next().await {
                        if matches!(frame, Message::Pong(_)) {
                            break;
                        }
                    }
                    finished.send(()).unwrap();
                    while socket.next().await.is_some() {}
                    break;
                }
                _ => unreachable!(),
            }
        }
    });
    let path = std::env::temp_dir().join(format!("bruit-recovery-{}.jsonl", uuid::Uuid::new_v4()));
    let mut c = config(url);
    c.record_path = Some(path.clone());
    let stop = CancellationToken::new();
    let task = tokio::spawn(runtime::run(c.clone(), Mode::Collect, stop.clone()));
    tokio::time::timeout(Duration::from_secs(5), ready)
        .await
        .unwrap()
        .unwrap();
    stop.cancel();
    let report = tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    server.await.unwrap();
    assert_eq!(report.metrics.reconnects, 3);
    assert_eq!(report.metrics.market_sessions_started, 4);
    assert_eq!(report.metrics.market_sessions_ready, 3);
    assert_eq!(
        report.metrics.market_failures.get("checksum_failure"),
        Some(&1)
    );
    assert_eq!(
        report.metrics.market_failures.get("snapshot_required"),
        Some(&1)
    );
    assert_eq!(report.metrics.market_failures.get("peer_close"), Some(&1));
    assert_eq!(report.metrics.book_updates, 6);
    assert_eq!(report.metrics.queue_overflows, 0);
    assert_eq!(
        report.events + report.metrics.stale_events + report.metrics.shutdown_events,
        6
    );
    let replay = runtime::replay(&c, &path).await.unwrap();
    assert_eq!(replay.events, 6);
    assert_eq!(replay.metrics.messages, report.metrics.messages);
    let contents = std::fs::read_to_string(&path).unwrap();
    assert_eq!(contents.lines().count() as u64, report.metrics.recorded);
    let mut connections = 0;
    let mut disconnections = 0;
    for line in contents.lines() {
        match bruit_client::recording::parse(line, 0).unwrap() {
            bruit_client::recording::Record::Connected { .. } => connections += 1,
            bruit_client::recording::Record::Disconnected { .. } => disconnections += 1,
            _ => {}
        }
    }
    assert_eq!((connections, disconnections), (4, 4));
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn slow_consumer_overload_recovers_only_after_a_new_snapshot() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let (release, wait) = oneshot::channel();
    let server = tokio::spawn(async move {
        for connection in 0..3 {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();
            socket.next().await.unwrap().unwrap();
            if connection == 0 {
                socket.send(Message::Text(SNAPSHOT.into())).await.unwrap();
                socket.send(Message::Text(UPDATE.into())).await.unwrap();
            } else if connection == 1 {
                socket.send(Message::Text(UPDATE.into())).await.unwrap();
            } else {
                socket.send(Message::Text(SNAPSHOT.into())).await.unwrap();
                let _ = wait.await;
                break;
            }
        }
    });
    let metrics = Arc::new(Metrics::default());
    let epoch = Arc::new(AtomicU64::new(0));
    let (sender, mut receiver) = mpsc::channel(1);
    let stop = CancellationToken::new();
    let task = tokio::spawn(
        Session::new(
            config(url),
            metrics.clone(),
            epoch.clone(),
            sender,
            None,
            stop.clone(),
        )
        .run(),
    );
    tokio::time::timeout(Duration::from_secs(3), async {
        while metrics.queue_overflows.load(Ordering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let old = receiver.recv().await.unwrap();
    assert_ne!(old.generation, epoch.load(Ordering::SeqCst));
    let rebuilt = tokio::time::timeout(Duration::from_secs(3), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rebuilt.sequence, 1);
    assert_eq!(rebuilt.generation, epoch.load(Ordering::SeqCst));
    assert_eq!(metrics.queue_overflows.load(Ordering::Relaxed), 1);
    assert_eq!(metrics.reconnects.load(Ordering::Relaxed), 2);
    stop.cancel();
    let _ = release.send(());
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn handshake_timeout_is_distinct_from_an_idle_established_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let (release, wait) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (_socket, _) = listener.accept().await.unwrap();
        let _ = wait.await;
    });
    let mut c = config(url);
    c.idle_timeout_ms = 40;
    c.reconnect_min_ms = 60_000;
    c.reconnect_max_ms = 60_000;
    let metrics = Arc::new(Metrics::default());
    let stop = CancellationToken::new();
    let (sender, _receiver) = mpsc::channel(10);
    let task = tokio::spawn(
        Session::new(
            c,
            metrics.clone(),
            Arc::new(AtomicU64::new(0)),
            sender,
            None,
            stop.clone(),
        )
        .run(),
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while metrics.reconnects.load(Ordering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.market_failures.get("connect_timeout"), Some(&1));
    assert!(!snapshot.market_failures.contains_key("idle_timeout"));
    assert_eq!(snapshot.market_sessions_ready, 0);
    stop.cancel();
    let _ = release.send(());
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    server.await.unwrap();
}
