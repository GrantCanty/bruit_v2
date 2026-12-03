use bruit_core::capture as recording;
use bruit_replay_server::{self as feed_replay, Capture, Pace, ServeOptions};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{
    net::TcpListener,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio_tungstenite::tungstenite::Message;
fn temp() -> PathBuf {
    std::env::temp_dir().join(format!("bruit-feed-{}.jsonl", uuid::Uuid::new_v4()))
}
fn payload(name: &str) -> Value {
    serde_json::from_str(
        &std::fs::read_to_string(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../..")
                .join(format!("fixtures/{name}.json")),
        )
        .unwrap(),
    )
    .unwrap()
}
fn capture(path: &Path, offsets: &[Option<u64>]) {
    let mut records = vec![json!({"kind":"connected","generation":1,"received_ms":1})];
    for (i, offset) in offsets.iter().enumerate() {
        let name = if i == 0 {
            "snapshot"
        } else if i % 2 == 1 {
            "update_a"
        } else {
            "update_b"
        };
        let mut rec = json!({"kind":"message","generation":1,"received_ms":10+i as u64,"message":payload(name)});
        if let Some(ns) = offset {
            rec["received_offset_ns"] = json!(ns);
        }
        records.push(rec);
    }
    records.push(json!({"kind":"disconnected","generation":1,"received_ms":100}));
    std::fs::write(
        path,
        records.iter().map(|r| format!("{r}\n")).collect::<String>(),
    )
    .unwrap();
}
fn options(pace: Pace) -> ServeOptions {
    ServeOptions {
        pace,
        interval_us: 10,
        burst_size: 2,
        burst_gap_ms: 5,
        spin_us: 0,
        busy_poll: true,
        timeout_secs: 2,
        timing_trace: true,
    }
}
#[test]
fn monotonic_capture_offsets_preserve_submillisecond_gaps_and_old_files_load() {
    let path = temp();
    capture(&path, &[Some(1000), Some(1123), Some(1900)]);
    let c = Capture::load(&path).unwrap();
    assert_eq!(c.summary.timing_source, "monotonic_ns");
    assert_eq!(c.frames[1].offset_ns, 123);
    assert_eq!(c.summary.span_ns, 900);
    capture(&path, &[None, None]);
    let c = Capture::load(&path).unwrap();
    assert_eq!(c.summary.timing_source, "legacy_wall_ms");
    assert_eq!(c.summary.span_ns, 1_000_000);
    let old = Capture::load(
        &Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join("fixtures/kraken-book-sample.jsonl"),
    )
    .unwrap();
    assert!(old.summary.book_events >= 10);
    std::fs::remove_file(path).unwrap();
}
#[test]
fn mixed_precision_backwards_clock_and_multiple_connections_are_rejected() {
    let path = temp();
    capture(&path, &[Some(1000), None]);
    assert!(Capture::load(&path).is_err());
    capture(&path, &[Some(1000), Some(999)]);
    assert!(Capture::load(&path).is_err());
    capture(&path, &[Some(1000)]);
    let mut text = std::fs::read_to_string(&path).unwrap();
    text.push_str("{\"kind\":\"connected\",\"generation\":3,\"received_ms\":101}\n");
    std::fs::write(&path, text).unwrap();
    assert!(Capture::load(&path).is_err());
    std::fs::remove_file(path).unwrap();
}
#[test]
fn content_fidelity_and_timing_fidelity_are_separate() {
    let a = temp();
    let b = temp();
    capture(&a, &[Some(100), Some(200), Some(300)]);
    capture(&b, &[Some(1000), Some(1150), Some(1350)]);
    let result = feed_replay::compare(&Capture::load(&a).unwrap(), &Capture::load(&b).unwrap());
    assert!(
        result.payloads_and_order_match && result.book_counts_match && result.final_quotes_match
    );
    assert_eq!(result.arrival_phase_error_abs.unwrap().max_ns, 150);
    assert_eq!(result.interarrival_error_abs.unwrap().max_ns, 100);
    capture(&b, &[Some(100)]);
    let result = feed_replay::compare(&Capture::load(&a).unwrap(), &Capture::load(&b).unwrap());
    assert!(!result.payloads_and_order_match);
    assert!(result.arrival_phase_error_abs.is_none());
    std::fs::remove_file(a).unwrap();
    std::fs::remove_file(b).unwrap();
}
#[test]
fn all_four_delivery_modes_have_explicit_schedules() {
    let path = temp();
    capture(&path, &[Some(100), Some(200), Some(300)]);
    let c = Capture::load(&path).unwrap();
    assert_eq!(
        options(Pace::Saved).schedule(&c).unwrap(),
        vec![0, 100, 200]
    );
    assert_eq!(options(Pace::Fast).schedule(&c).unwrap(), vec![0, 0, 0]);
    assert_eq!(
        options(Pace::Fixed).schedule(&c).unwrap(),
        vec![0, 10_000, 20_000]
    );
    assert_eq!(
        options(Pace::Burst).schedule(&c).unwrap(),
        vec![0, 0, 5_000_000]
    );
    std::fs::remove_file(path).unwrap();
}
#[tokio::test]
async fn websocket_replayer_preserves_every_payload_and_closes_cleanly() {
    let source = temp();
    let observed = temp();
    capture(&source, &[Some(100), Some(200), Some(300)]);
    let source_capture = Capture::load(&source).unwrap();
    let expected: Vec<_> = source_capture
        .frames
        .iter()
        .map(|f| f.text.clone())
        .collect();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::task::spawn_blocking(move || {
        let opts = options(Pace::Fast);
        feed_replay::serve_once(listener, &source_capture, &opts)
    });
    let (mut socket, _) = tokio_tungstenite::connect_async(url).await.unwrap();
    socket.send(Message::Text(json!({"method":"subscribe","params":{"channel":"book","symbol":["TEST/USD"],"depth":10}}).to_string().into())).await.unwrap();
    let epoch = std::time::Instant::now();
    let mut records = vec![json!({"kind":"connected","generation":1,"received_ms":1}).to_string()];
    for text in expected {
        let frame = tokio::time::timeout(Duration::from_secs(2), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(frame.to_text().unwrap(), text);
        let rec = recording::Record::Message {
            generation: 1,
            received_ms: 10,
            message: serde_json::value::RawValue::from_string(text).unwrap(),
            received_offset_ns: Some(epoch.elapsed().as_nanos() as u64),
        };
        records.push(serde_json::to_string(&rec).unwrap());
    }
    socket.close(None).await.unwrap();
    let report = tokio::time::timeout(Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(report.messages_sent, 3);
    assert_eq!(report.socket_writes, 1);
    assert_eq!(report.send_offsets_ns.len(), 3);
    assert!(report.send_offsets_ns.windows(2).all(|p| p[0] == p[1]));
    assert_eq!(report.send_start_lateness.samples, 3);
    std::fs::write(&observed, records.join("\n") + "\n").unwrap();
    assert!(
        feed_replay::compare(
            &Capture::load(&source).unwrap(),
            &Capture::load(&observed).unwrap()
        )
        .payloads_and_order_match
    );
    std::fs::remove_file(source).unwrap();
    std::fs::remove_file(observed).unwrap();
}

#[test]
fn minimal_receiver_reads_all_frames_and_closes_without_payload_processing() {
    let path = temp();
    capture(&path, &[Some(100), Some(200), Some(300)]);
    let source = Capture::load(&path).unwrap();
    let bytes = source
        .frames
        .iter()
        .map(|f| f.text.len() as u64)
        .sum::<u64>();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        feed_replay::serve_once(listener, &source, &options(Pace::Fast))
    });
    let report = feed_replay::receive_minimal(address, &["TEST/USD".into()], 10, 3, 2).unwrap();
    assert_eq!(report.messages_received, 3);
    assert_eq!(report.payload_bytes, bytes);
    assert!(report.received_offsets_ns.windows(2).all(|p| p[0] <= p[1]));
    assert_eq!(server.join().unwrap().unwrap().messages_sent, 3);
    std::fs::remove_file(path).unwrap();
}
#[test]
fn minimal_receiver_rejects_early_close_instead_of_reporting_success() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut ws = tokio_tungstenite::tungstenite::accept(stream).unwrap();
        ws.read().unwrap();
        ws.send(Message::Text("not book JSON".into())).unwrap();
        ws.close(None).unwrap();
    });
    let result = feed_replay::receive_minimal(address, &["TEST/USD".into()], 10, 2, 2);
    assert!(result.is_err());
    server.join().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tokio_receiver_reads_all_frames_without_parsing_json_and_handles_ping() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        ws.next().await.unwrap().unwrap();
        ws.send(Message::Text("not JSON".into())).await.unwrap();
        ws.send(Message::Ping(vec![7].into())).await.unwrap();
        assert_eq!(
            ws.next().await.unwrap().unwrap(),
            Message::Pong(vec![7].into())
        );
        ws.send(Message::Text("still not JSON".into()))
            .await
            .unwrap();
        assert!(matches!(
            ws.next().await.unwrap().unwrap(),
            Message::Close(_)
        ));
        let _ = ws.flush().await;
    });
    let report = tokio::spawn(async move {
        feed_replay::receive_minimal_tokio(address, &["TEST/USD".into()], 10, 2, 2).await
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(report.receiver, "tokio_tungstenite_timestamp_only");
    assert_eq!(report.messages_received, 2);
    assert_eq!(report.payload_bytes, 22);
    assert!(report.received_offsets_ns[1] >= report.received_offsets_ns[0]);
    server.await.unwrap();
}
#[tokio::test]
async fn tokio_receiver_rejects_an_incomplete_stream() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        ws.next().await.unwrap().unwrap();
        ws.send(Message::Text("not JSON".into())).await.unwrap();
        ws.close(None).await.unwrap();
    });
    assert!(
        feed_replay::receive_minimal_tokio(address, &["TEST/USD".into()], 10, 2, 2)
            .await
            .is_err()
    );
    server.await.unwrap();
}
