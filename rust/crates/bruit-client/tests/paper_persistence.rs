use bruit_client::{
    config::Config,
    execution::PaperBroker,
    market,
    paper_store::PaperStore,
    strategy::{Imbalance, OrderIntent, Side, Strategy},
};
use rust_decimal::Decimal;
use std::{path::PathBuf, str::FromStr};
fn d(s: &str) -> Decimal {
    Decimal::from_str(s).unwrap()
}
fn path() -> PathBuf {
    std::env::temp_dir().join(format!("bruit-paper-{}.json", uuid::Uuid::new_v4()))
}
fn config(path: &std::path::Path) -> Config {
    let mut c = Config {
        symbols: vec!["TEST/USD".into()],
        ..Config::default()
    };
    c.simulation.state_path = Some(path.to_owned());
    c.simulation.initial_cash = d("1000");
    c.simulation.fee_bps = d("10");
    c.simulation.slippage_bps = Decimal::ZERO;
    c.simulation.latency_ms = 0;
    c.strategy.enabled = true;
    c.strategy.imbalance_threshold = d("0.2");
    c.strategy.cooldown_ms = 100_000;
    c.strategy.quantity = d("0.1");
    c.risk.max_position = d("10");
    c.risk.max_order_notional = d("1000");
    c
}
fn view(time: u64, sequence: u64) -> market::MarketView {
    let mut books = market::Books::new(&["TEST/USD".into()], 10).unwrap();
    let mut v = books
        .apply(
            bruit_client::book::decode(include_bytes!("../../../fixtures/snapshot.json")).unwrap(),
            time,
            1,
        )
        .unwrap();
    v.sequence = sequence;
    v.bid.quantity = d("2");
    v.ask.quantity = d("0.5");
    v
}
fn clean(path: &std::path::Path) {
    let _ = std::fs::remove_file(path);
    let mut lock = path.as_os_str().to_os_string();
    lock.push(".lock");
    let _ = std::fs::remove_file(PathBuf::from(lock));
}
#[test]
fn checkpoint_restores_pending_cooldown_and_financials_without_duplicate_fills() {
    let path = path();
    let c = config(&path);
    let mut broker = PaperBroker::new(c.risk.clone(), c.simulation.clone());
    let mut strategy = Imbalance::new(c.strategy.clone());
    assert!(strategy.on_market(&view(100, 1), Decimal::ZERO).is_some());
    broker
        .submit(
            OrderIntent {
                symbol: "TEST/USD".into(),
                side: Side::Buy,
                quantity: d("1"),
                limit_price: d("101"),
            },
            &view(100, 1),
        )
        .unwrap();
    let (mut store, state) = PaperStore::open(&path, &c).unwrap();
    assert!(state.is_none());
    store.save(&broker, &strategy).unwrap();
    let saved = std::fs::read(&path).unwrap();
    store.save(&broker, &strategy).unwrap();
    assert_eq!(saved, std::fs::read(&path).unwrap());
    assert!(PaperStore::open(&path, &c).is_err());
    drop(store);
    // A pre-rename crash leaves an ignored incomplete temporary, never authoritative state.
    let orphan = path.with_file_name(format!(".paper-{}.tmp", uuid::Uuid::new_v4()));
    std::fs::write(&orphan, b"{incomplete").unwrap();
    let (mut store, Some((mut restored, mut restored_strategy))) =
        PaperStore::open(&path, &c).unwrap()
    else {
        panic!("missing checkpoint")
    };
    assert!(restored.has_pending("TEST/USD"));
    assert!(
        restored_strategy
            .on_market(&view(110, 2), Decimal::ZERO)
            .is_none()
    );
    let mut uninterrupted = broker.clone();
    let expected = uninterrupted.on_market(&view(110, 2)).unwrap().unwrap();
    let actual = restored.on_market(&view(110, 2)).unwrap().unwrap();
    assert_eq!(
        serde_json::to_value(expected).unwrap(),
        serde_json::to_value(actual).unwrap()
    );
    assert_eq!(
        serde_json::to_value(&restored).unwrap(),
        serde_json::to_value(&uninterrupted).unwrap()
    );
    store.save(&restored, &restored_strategy).unwrap();
    drop(store);
    let (_store, Some((mut resumed, _))) = PaperStore::open(&path, &c).unwrap() else {
        panic!("missing account")
    };
    assert!(resumed.on_market(&view(120, 3)).unwrap().is_none());
    assert_eq!(resumed.portfolio.fills, 1);
    assert_eq!(resumed.portfolio.fees, d("0.0505"));
    drop(_store);
    std::fs::remove_file(orphan).unwrap();
    clean(&path);
}
#[test]
fn checkpoint_rejects_configuration_changes_corruption_and_failed_writes() {
    let path = path();
    let c = config(&path);
    let mut broker = PaperBroker::new(c.risk.clone(), c.simulation.clone());
    let strategy = Imbalance::new(c.strategy.clone());
    let (mut store, _) = PaperStore::open(&path, &c).unwrap();
    store.save(&broker, &strategy).unwrap();
    drop(store);
    let original = std::fs::read(&path).unwrap();
    let mut changed = c.clone();
    changed.simulation.fee_bps = d("11");
    assert!(PaperStore::open(&path, &changed).is_err());
    let damaged = String::from_utf8(original.clone())
        .unwrap()
        .replace("\"cash\":\"1000\"", "\"cash\":\"9999\"");
    assert_ne!(damaged.as_bytes(), original);
    std::fs::write(&path, damaged).unwrap();
    assert!(PaperStore::open(&path, &c).is_err());
    std::fs::write(&path, &original).unwrap();
    let (mut store, _) = PaperStore::open(&path, &c).unwrap();
    let backup = path.with_extension("backup");
    std::fs::rename(&path, &backup).unwrap();
    std::fs::create_dir(&path).unwrap();
    broker.portfolio.cash -= d("1");
    assert!(store.save(&broker, &strategy).is_err());
    std::fs::remove_dir(&path).unwrap();
    std::fs::rename(&backup, &path).unwrap();
    assert!(store.save(&broker, &strategy).is_err());
    drop(store);
    let (_store, Some((restored, _))) = PaperStore::open(&path, &c).unwrap() else {
        panic!("missing account")
    };
    assert_eq!(restored.portfolio.cash, d("1000"));
    drop(_store);
    clean(&path);
}
#[tokio::test]
async fn paper_runtime_resumes_account_while_raw_replay_starts_fresh() {
    use bruit_client::runtime::{self, Mode};
    use futures_util::{SinkExt, StreamExt};
    use tokio::{net::TcpListener, sync::oneshot};
    use tokio_tungstenite::{accept_async, tungstenite::Message};
    use tokio_util::sync::CancellationToken;
    let path = path();
    let mut c = config(&path);
    let mut reports = Vec::new();
    for first in [true, false] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        c.websocket_url = format!("ws://{}", listener.local_addr().unwrap());
        let (ready, wait) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();
            let _ = socket.next().await;
            socket
                .send(Message::Text(
                    include_str!("../../../fixtures/snapshot.json").into(),
                ))
                .await
                .unwrap();
            if first {
                for _ in 0..2 {
                    socket
                        .send(Message::Text(
                            include_str!("../../../fixtures/update_a.json").into(),
                        ))
                        .await
                        .unwrap();
                }
            }
            socket.send(Message::Ping(vec![1].into())).await.unwrap();
            while let Some(Ok(frame)) = socket.next().await {
                if matches!(frame, Message::Pong(_)) {
                    break;
                }
            }
            ready.send(()).unwrap();
            while socket.next().await.is_some() {}
        });
        let stop = CancellationToken::new();
        let task = tokio::spawn(runtime::run(c.clone(), Mode::Paper, stop.clone()));
        tokio::time::timeout(std::time::Duration::from_secs(5), wait)
            .await
            .unwrap()
            .unwrap();
        stop.cancel();
        reports.push(
            tokio::time::timeout(std::time::Duration::from_secs(3), task)
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
        );
        server.await.unwrap();
    }
    assert_eq!(reports[0].portfolio.as_ref().unwrap().fills, 1);
    assert_eq!(reports[1].metrics.fills, 0);
    assert_eq!(
        serde_json::to_value(&reports[0].portfolio).unwrap(),
        serde_json::to_value(&reports[1].portfolio).unwrap()
    );
    let contents = std::fs::read(&path).unwrap();
    let capture = path.with_extension("jsonl");
    std::fs::write(&capture, include_str!("../../../fixtures/snapshot.json")).unwrap();
    let replay = runtime::replay(&c, &capture).await.unwrap();
    assert_eq!(replay.portfolio.unwrap().fills, 0);
    assert_eq!(contents, std::fs::read(&path).unwrap());
    std::fs::remove_file(capture).unwrap();
    clean(&path);
}

async fn run_frames(mut c: Config, frames: Vec<String>) -> bruit_client::runtime::Report {
    use futures_util::{SinkExt, StreamExt};
    use tokio::{net::TcpListener, sync::oneshot};
    use tokio_tungstenite::{accept_async, tungstenite::Message};
    use tokio_util::sync::CancellationToken;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    c.websocket_url = format!("ws://{}", listener.local_addr().unwrap());
    let (ready, wait) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        socket.next().await.unwrap().unwrap();
        for frame in frames {
            socket.send(Message::Text(frame.into())).await.unwrap();
        }
        socket.send(Message::Ping(vec![1].into())).await.unwrap();
        while let Some(Ok(frame)) = socket.next().await {
            if matches!(frame, Message::Pong(_)) {
                break;
            }
        }
        ready.send(()).unwrap();
        while socket.next().await.is_some() {}
    });
    let stop = CancellationToken::new();
    let task = tokio::spawn(bruit_client::runtime::run(
        c,
        bruit_client::runtime::Mode::Paper,
        stop.clone(),
    ));
    tokio::time::timeout(std::time::Duration::from_secs(3), wait)
        .await
        .unwrap()
        .unwrap();
    stop.cancel();
    let report = tokio::time::timeout(std::time::Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    server.await.unwrap();
    report
}
#[tokio::test]
async fn unclean_paper_restart_cancels_persisted_ioc_before_new_market_data() {
    let path = path();
    let c = config(&path);
    let now = market::now_ms();
    let mut broker = PaperBroker::new(c.risk.clone(), c.simulation.clone());
    broker
        .submit(
            OrderIntent {
                symbol: "TEST/USD".into(),
                side: Side::Buy,
                quantity: d("1"),
                limit_price: d("101"),
            },
            &view(now, 1),
        )
        .unwrap();
    let mut strategy = Imbalance::new(c.strategy.clone());
    assert!(strategy.on_market(&view(now, 1), Decimal::ZERO).is_some());
    let (mut store, _) = PaperStore::open(&path, &c).unwrap();
    store.save(&broker, &strategy).unwrap();
    drop(store);
    let report = run_frames(
        c.clone(),
        vec![
            include_str!("../../../fixtures/snapshot.json").into(),
            include_str!("../../../fixtures/update_a.json").into(),
        ],
    )
    .await;
    assert_eq!(report.paper_account_resumed, Some(true));
    assert_eq!(report.canceled_orders, 1);
    assert_eq!(report.portfolio.unwrap().fills, 0);
    let (_store, Some((resumed, _))) = PaperStore::open(&path, &c).unwrap() else {
        panic!("missing account")
    };
    assert!(!resumed.has_pending("TEST/USD"));
    assert_eq!(resumed.portfolio.cash, d("1000"));
    drop(_store);
    clean(&path);
}
#[tokio::test]
async fn resumed_paper_account_waits_for_all_symbol_valuations_before_submitting() {
    let path = path();
    let mut c = config(&path);
    c.symbols.push("OTHER/USD".into());
    let broker = PaperBroker::new(c.risk.clone(), c.simulation.clone());
    let strategy = Imbalance::new(c.strategy.clone());
    let (mut store, _) = PaperStore::open(&path, &c).unwrap();
    store.save(&broker, &strategy).unwrap();
    drop(store);
    let snapshot = include_str!("../../../fixtures/snapshot.json");
    let report = run_frames(
        c,
        vec![
            snapshot.into(),
            include_str!("../../../fixtures/update_a.json").into(),
            snapshot.replace("TEST/USD", "OTHER/USD"),
        ],
    )
    .await;
    assert_eq!(report.events, 3);
    assert_eq!(report.canceled_orders, 0);
    assert_eq!(report.paper_account_resumed, Some(true));
    assert_eq!(report.portfolio.unwrap().fills, 0);
    clean(&path);
}
