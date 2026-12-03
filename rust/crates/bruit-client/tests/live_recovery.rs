//! Local-only order fault tests: no real exchange endpoints or credentials.
use base64::{Engine as _, engine::general_purpose::STANDARD};
use bruit_client::{
    config::Config,
    error::Error,
    live::{Journal, JournalEntry, LiveBroker},
    market::{self, Books},
    rest::{Credentials, RestClient},
    strategy::{OrderIntent, Side},
};
use serde_json::json;
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

#[derive(Default)]
struct Model {
    id: String,
    adds: usize,
    cancels: Vec<String>,
    closed_calls: usize,
    matching_open: bool,
    invalid: Option<&'static str>,
    lose_ack: bool,
}
struct Fixture {
    config: Config,
    rest: Arc<RestClient>,
    model: Arc<Mutex<Model>>,
    server: tokio::task::JoinHandle<()>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
        let _ = std::fs::remove_file(&self.config.live.journal_path);
    }
}
async fn request(stream: &mut tokio::net::TcpStream) -> String {
    let mut bytes = Vec::new();
    let mut buffer = [0; 4096];
    loop {
        let n = stream.read(&mut buffer).await.unwrap();
        assert!(n > 0);
        bytes.extend_from_slice(&buffer[..n]);
        if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
            let header = String::from_utf8_lossy(&bytes[..end]);
            let length = header
                .lines()
                .find_map(|l| {
                    l.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .map(|v| v.trim().parse::<usize>().unwrap())
                })
                .unwrap_or(0);
            if bytes.len() >= end + 4 + length {
                return String::from_utf8(bytes).unwrap();
            }
        }
    }
}
async fn fixture() -> Fixture {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let model = Arc::new(Mutex::new(Model::default()));
    let shared = model.clone();
    let server = tokio::spawn(async move {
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
            let params: HashMap<String, String> =
                url::form_urlencoded::parse(text.split("\r\n\r\n").nth(1).unwrap_or("").as_bytes())
                    .into_owned()
                    .collect();
            let (result, status) = {
                let mut m = shared.lock().unwrap();
                let mut status = 200;
                let result = if path.ends_with("AssetPairs") {
                    json!({"TESTUSD":{"wsname":"TEST/USD","base":"TEST","quote":"ZUSD","lot_decimals":3,"pair_decimals":2,"ordermin":"0.001","costmin":"1"}})
                } else if path.ends_with("Balance") {
                    if m.id.is_empty() {
                        json!({"ZUSD":"1000","TEST":"0"})
                    } else {
                        json!({"ZUSD":"959.56","TEST":"0.4"})
                    }
                } else if path.ends_with("AddOrder") {
                    m.adds += 1;
                    m.id = params["cl_ord_id"].clone();
                    if m.lose_ack {
                        status = 500;
                        json!({})
                    } else {
                        json!({"txid":["MATCH"]})
                    }
                } else if path.ends_with("OpenOrders") {
                    if m.matching_open {
                        json!({"open":{"MATCH":{"cl_ord_id":m.id},"UNRELATED":{"cl_ord_id":"someone-else"}}})
                    } else {
                        json!({"open":{}})
                    }
                } else if path.ends_with("CancelOrder") {
                    m.cancels.push(params["txid"].clone());
                    m.matching_open = false;
                    json!({"count":1})
                } else if path.ends_with("ClosedOrders") {
                    m.closed_calls += 1;
                    let mut order = json!({"cl_ord_id":m.id,"status":"canceled","vol_exec":"0.4","cost":"40.4","fee":"0.04"});
                    match m.invalid {
                        Some("nonterminal") => order["status"] = json!("open"),
                        Some("overfill") => order["vol_exec"] = json!("2"),
                        Some("missing") => order["cl_ord_id"] = json!("not-ours"),
                        _ => {}
                    }
                    if m.invalid == Some("duplicate") {
                        json!({"closed":{"MATCH":order,"SECOND":order}})
                    } else {
                        json!({"closed":{"MATCH":order}})
                    }
                } else {
                    panic!("unexpected endpoint {path}")
                };
                (result, status)
            };
            let body = json!({"error":[],"result":result}).to_string();
            let response = format!(
                "HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes()).await;
        }
    });
    let mut c = Config {
        symbols: vec!["TEST/USD".into()],
        rest_url: base,
        ..Config::default()
    };
    c.live.enabled = true;
    c.live.journal_path =
        std::env::temp_dir().join(format!("bruit-order-fault-{}.jsonl", uuid::Uuid::new_v4()));
    c.max_event_age_ms = 30_000;
    c.risk.max_position = 10.into();
    c.risk.max_order_notional = 1000.into();
    c.risk.max_spread_bps = 500.into();
    let rest = Arc::new(
        RestClient::new(
            &c.rest_url,
            Some(
                Credentials::new("local-test".into(), &STANDARD.encode(b"test-only-secret"))
                    .unwrap(),
            ),
        )
        .unwrap(),
    );
    Fixture {
        config: c,
        rest,
        model,
        server,
    }
}
fn order() -> OrderIntent {
    OrderIntent {
        symbol: "TEST/USD".into(),
        side: Side::Buy,
        quantity: 1.into(),
        limit_price: 101.into(),
    }
}
fn view() -> market::MarketView {
    Books::new(&["TEST/USD".into()], 10)
        .unwrap()
        .apply(
            bruit_client::book::decode(include_bytes!("../../../fixtures/snapshot.json")).unwrap(),
            market::now_ms(),
            1,
        )
        .unwrap()
}
fn seed(f: &Fixture, accepted: bool) {
    f.model.lock().unwrap().id = "durable-intent".into();
    let mut journal = Journal::open(&f.config.live.journal_path).unwrap();
    journal
        .append(&JournalEntry::Prepared {
            id: "durable-intent".into(),
            order: order(),
            time_ms: 1,
        })
        .unwrap();
    if accepted {
        journal
            .append(&JournalEntry::Accepted {
                id: "durable-intent".into(),
                txid: "MATCH".into(),
            })
            .unwrap();
    }
}
#[tokio::test]
async fn restart_after_prepared_or_accepted_cancels_only_matching_order_and_never_resubmits() {
    for accepted in [false, true] {
        let f = fixture().await;
        seed(&f, accepted);
        f.model.lock().unwrap().matching_open = true;
        let broker = LiveBroker::new(
            f.config.clone(),
            f.rest.clone(),
            Arc::new(AtomicU64::new(1)),
            Arc::new(AtomicU64::new(1)),
        )
        .await
        .unwrap();
        assert_eq!(
            broker.portfolio.position("TEST/USD"),
            rust_decimal::Decimal::new(4, 1)
        );
        assert_eq!(broker.portfolio.cash, rust_decimal::Decimal::new(95956, 2));
        assert_eq!(broker.portfolio.fills, 0); // Recovery balances form a new runtime valuation baseline.
        drop(broker);
        assert!(
            Journal::open(&f.config.live.journal_path)
                .unwrap()
                .pending
                .is_empty()
        );
        let calls = f.model.lock().unwrap().closed_calls;
        let _broker = LiveBroker::new(
            f.config.clone(),
            f.rest.clone(),
            Arc::new(AtomicU64::new(1)),
            Arc::new(AtomicU64::new(1)),
        )
        .await
        .unwrap();
        let m = f.model.lock().unwrap();
        assert_eq!(m.adds, 0);
        assert_eq!(m.cancels, vec!["MATCH"]);
        assert_eq!(m.closed_calls, calls);
    }
}
#[tokio::test]
async fn lost_ack_partial_ioc_is_accounted_once_without_resubmission() {
    let f = fixture().await;
    f.model.lock().unwrap().lose_ack = true;
    let mut broker = LiveBroker::new(
        f.config.clone(),
        f.rest.clone(),
        Arc::new(AtomicU64::new(1)),
        Arc::new(AtomicU64::new(1)),
    )
    .await
    .unwrap();
    let v = view();
    broker.observe(&v);
    broker.submit(order(), &v).await.unwrap();
    broker.recover().await.unwrap();
    assert_eq!(f.model.lock().unwrap().adds, 1);
    assert_eq!(broker.portfolio.fills, 1);
    assert_eq!(broker.portfolio.fees, rust_decimal::Decimal::new(4, 2));
    assert_eq!(
        broker.portfolio.position("TEST/USD"),
        rust_decimal::Decimal::new(4, 1)
    );
    drop(broker);
    assert!(
        Journal::open(&f.config.live.journal_path)
            .unwrap()
            .pending
            .is_empty()
    );
}
#[tokio::test]
async fn ambiguous_nonterminal_overfilled_or_missing_settlement_keeps_intent_unresolved() {
    for invalid in ["duplicate", "nonterminal", "overfill", "missing"] {
        let f = fixture().await;
        seed(&f, true);
        f.model.lock().unwrap().invalid = Some(invalid);
        let result = LiveBroker::new(
            f.config.clone(),
            f.rest.clone(),
            Arc::new(AtomicU64::new(1)),
            Arc::new(AtomicU64::new(1)),
        )
        .await;
        assert!(
            matches!(result, Err(Error::Uncertain(_))),
            "{invalid} must remain unresolved"
        );
        assert_eq!(
            Journal::open(&f.config.live.journal_path)
                .unwrap()
                .pending
                .len(),
            1
        );
        assert_eq!(f.model.lock().unwrap().adds, 0);
    }
}
#[tokio::test]
async fn generation_loss_after_durable_prepare_prevents_wire_submission() {
    let f = fixture().await;
    let private = Arc::new(AtomicU64::new(1));
    let mut broker = LiveBroker::new(
        f.config.clone(),
        f.rest.clone(),
        private.clone(),
        Arc::new(AtomicU64::new(1)),
    )
    .await
    .unwrap();
    let v = view();
    broker.observe(&v);
    let path = f.config.live.journal_path.clone();
    let invalidate = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if std::fs::read_to_string(&path)
                    .unwrap_or_default()
                    .contains("prepared")
                {
                    private.store(0, Ordering::SeqCst);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
    });
    assert!(matches!(
        broker.submit(order(), &v).await,
        Err(Error::Risk(_))
    ));
    invalidate.await.unwrap();
    assert_eq!(f.model.lock().unwrap().adds, 0);
    drop(broker);
    assert!(
        Journal::open(&f.config.live.journal_path)
            .unwrap()
            .pending
            .is_empty()
    );
    let text = std::fs::read_to_string(&f.config.live.journal_path).unwrap();
    assert!(text.contains("rejected"));
}
