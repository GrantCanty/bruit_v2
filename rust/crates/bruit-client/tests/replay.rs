use bruit_client::{config::Config, runtime};
use std::path::PathBuf;
fn temp() -> PathBuf {
    std::env::temp_dir().join(format!("bruit-{}.jsonl", uuid::Uuid::new_v4()))
}
fn fixture(name: &str) -> String {
    std::fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(format!("fixtures/{name}.json")),
    )
    .unwrap()
}
#[tokio::test]
async fn replay_is_deterministic_and_reconnect_needs_snapshot() {
    let path = temp();
    let input = format!(
        "{}{}{}",
        fixture("snapshot"),
        fixture("update_a"),
        fixture("update_b")
    );
    tokio::fs::write(&path, input).await.unwrap();
    let c = Config {
        symbols: vec!["TEST/USD".into()],
        ..Config::default()
    };
    let a = runtime::replay(&c, &path).await.unwrap();
    let b = runtime::replay(&c, &path).await.unwrap();
    assert_eq!(a.events, 3);
    assert_eq!(
        serde_json::to_value(a.portfolio).unwrap(),
        serde_json::to_value(b.portfolio).unwrap()
    );
    let input = format!(
        "{}{}{}",
        serde_json::json!({"kind":"connected","generation":1,"received_ms":1}),
        "\n",
        serde_json::json!({"kind":"message","generation":1,"received_ms":2,"message":serde_json::from_str::<serde_json::Value>(&fixture("update_a")).unwrap()})
    );
    tokio::fs::write(&path, input).await.unwrap();
    assert!(runtime::replay(&c, &path).await.is_err());
    tokio::fs::remove_file(path).await.unwrap();
}
#[tokio::test]
async fn replay_rejects_backwards_time_and_corruption() {
    let path = temp();
    let c = Config::default();
    tokio::fs::write(&path,"{\"kind\":\"connected\",\"generation\":1,\"received_ms\":10}\n{\"kind\":\"disconnected\",\"generation\":1,\"received_ms\":9}\n").await.unwrap();
    assert!(runtime::replay(&c, &path).await.is_err());
    tokio::fs::write(&path, "{broken}").await.unwrap();
    assert!(runtime::replay(&c, &path).await.is_err());
    tokio::fs::remove_file(path).await.unwrap();
}
#[test]
fn journal_survives_restart_and_rejects_concurrent_owners() {
    use bruit_client::{
        live::{Journal, JournalEntry},
        strategy::{OrderIntent, Side},
    };
    let path = temp();
    let order = OrderIntent {
        symbol: "TEST/USD".into(),
        side: Side::Buy,
        quantity: 1.into(),
        limit_price: 100.into(),
    };
    let mut j = Journal::open(&path).unwrap();
    j.append(&JournalEntry::Prepared {
        id: "id".into(),
        order,
        time_ms: 1,
    })
    .unwrap();
    assert!(Journal::open(&path).is_err());
    drop(j);
    let mut j = Journal::open(&path).unwrap();
    assert_eq!(j.pending.len(), 1);
    j.append(&JournalEntry::Settled {
        id: "id".into(),
        result: serde_json::json!({"status":"closed"}),
    })
    .unwrap();
    drop(j);
    assert!(Journal::open(&path).unwrap().pending.is_empty());
    std::fs::remove_file(path).unwrap();
}
#[test]
fn signature_matches_kraken_published_vector() {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    let secret=STANDARD.decode("kQH5HW/8p1uGOVjbgWA7FunAmGO8lsSUXNsu3eow76sz84Q18fWxnyRzBHCd3pd5nE9qa99HAZtuZuj6F1huXg==").unwrap();
    assert_eq!(
        bruit_client::rest::signature(
            "/0/private/AddOrder",
            "1616492376594",
            "nonce=1616492376594&ordertype=limit&pair=XBTUSD&price=37500&type=buy&volume=1.25",
            &secret
        ),
        "4/dpxb3iT4tp/ZCVEwSnEsLxx0bqyhLpdfOpc6fn7OR8+UClSV5n9E6aSS8MPtnRfp32bAb0nmbRn6H8ndwLUQ=="
    );
}

#[tokio::test]
async fn replay_follows_recorded_recovery_after_checksum_failure() {
    let path = temp();
    let c = Config {
        symbols: vec!["TEST/USD".into()],
        ..Config::default()
    };
    let mut bad: serde_json::Value = serde_json::from_str(&fixture("update_a")).unwrap();
    bad["data"][0]["checksum"] = serde_json::json!(0);
    let snapshot: serde_json::Value = serde_json::from_str(&fixture("snapshot")).unwrap();
    let records = [
        serde_json::json!({"kind":"connected","generation":1,"received_ms":1}),
        serde_json::json!({"kind":"message","generation":1,"received_ms":2,"message":snapshot}),
        serde_json::json!({"kind":"message","generation":1,"received_ms":3,"message":bad}),
        serde_json::json!({"kind":"disconnected","generation":1,"received_ms":4}),
        serde_json::json!({"kind":"connected","generation":3,"received_ms":5}),
        serde_json::json!({"kind":"message","generation":3,"received_ms":6,"message":snapshot}),
    ];
    tokio::fs::write(
        &path,
        records.iter().map(|r| format!("{r}\n")).collect::<String>(),
    )
    .await
    .unwrap();
    assert_eq!(runtime::replay(&c, &path).await.unwrap().events, 2);
    tokio::fs::remove_file(path).await.unwrap();
}

#[tokio::test]
async fn shipped_replay_demo_executes_a_causal_round_trip() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let config = Config::load(&root.join("config/replay-demo.toml")).unwrap();
    let report = runtime::replay(&config, &root.join("fixtures/demo.jsonl"))
        .await
        .unwrap();
    assert_eq!(report.events, 4);
    assert_eq!(report.portfolio.as_ref().unwrap().fills, 2);
    assert_eq!(
        report.portfolio.as_ref().unwrap().position("TEST/USD"),
        rust_decimal::Decimal::ZERO
    );
    assert!(report.portfolio.as_ref().unwrap().fees > rust_decimal::Decimal::ZERO);
    assert_eq!(
        report.portfolio.as_ref().unwrap().realized_pnl,
        report.pnl.unwrap()
    );
}

#[tokio::test]
async fn real_kraken_capture_replays_with_valid_checksums() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let report = runtime::replay(
        &Config::default(),
        &root.join("fixtures/kraken-book-sample.jsonl"),
    )
    .await
    .unwrap();
    assert!(report.events >= 10);
    assert_eq!(report.metrics.reconnects, 0);
}

#[test]
fn unknown_exchange_errors_leave_order_outcomes_uncertain() {
    assert!(bruit_client::live::definitive_rejection(
        "EOrder:Insufficient funds"
    ));
    assert!(bruit_client::live::definitive_rejection(
        "EAPI:Invalid nonce"
    ));
    assert!(!bruit_client::live::definitive_rejection(
        "EGeneral:Internal error"
    ));
    assert!(!bruit_client::live::definitive_rejection(
        "EService:Unavailable"
    ));
}

#[tokio::test]
async fn capture_lifecycle_rejects_messages_outside_connections_and_reused_generations() {
    let path = temp();
    let config = Config {
        symbols: vec!["TEST/USD".into()],
        ..Config::default()
    };
    let snapshot: serde_json::Value = serde_json::from_str(&fixture("snapshot")).unwrap();
    let connect = serde_json::json!({"kind":"connected","generation":1,"received_ms":1});
    let disconnect = serde_json::json!({"kind":"disconnected","generation":1,"received_ms":2});
    let message =
        serde_json::json!({"kind":"message","generation":1,"received_ms":3,"message":snapshot});
    for input in [
        format!("{message}\n"),
        format!("{connect}\n{disconnect}\n{message}\n"),
        format!(
            "{connect}\n{disconnect}\n{}\n",
            serde_json::json!({"kind":"connected","generation":1,"received_ms":3})
        ),
    ] {
        tokio::fs::write(&path, input).await.unwrap();
        assert!(runtime::replay(&config, &path).await.is_err());
    }
    tokio::fs::remove_file(path).await.unwrap();
}
#[test]
fn journal_rejects_orphan_transitions_reused_ids_and_torn_records() {
    use bruit_client::{
        live::{Journal, JournalEntry},
        strategy::{OrderIntent, Side},
    };
    let path = temp();
    let mut journal = Journal::open(&path).unwrap();
    assert!(
        journal
            .append(&JournalEntry::Accepted {
                id: "missing".into(),
                txid: "OID".into()
            })
            .is_err()
    );
    let prepared = JournalEntry::Prepared {
        id: "id".into(),
        order: OrderIntent {
            symbol: "TEST/USD".into(),
            side: Side::Buy,
            quantity: 1.into(),
            limit_price: 100.into(),
        },
        time_ms: 1,
    };
    journal.append(&prepared).unwrap();
    journal
        .append(&JournalEntry::Rejected { id: "id".into() })
        .unwrap();
    assert!(journal.append(&prepared).is_err());
    drop(journal);
    std::fs::write(&path, serde_json::to_vec(&prepared).unwrap()).unwrap();
    assert!(Journal::open(&path).is_err());
    std::fs::remove_file(path).unwrap();
}

#[test]
fn accepted_order_cannot_be_rewritten_as_a_rejection() {
    use bruit_client::{
        live::{Journal, JournalEntry},
        strategy::{OrderIntent, Side},
    };
    let path = temp();
    let mut journal = Journal::open(&path).unwrap();
    journal
        .append(&JournalEntry::Prepared {
            id: "id".into(),
            order: OrderIntent {
                symbol: "TEST/USD".into(),
                side: Side::Buy,
                quantity: 1.into(),
                limit_price: 1.into(),
            },
            time_ms: 1,
        })
        .unwrap();
    journal
        .append(&JournalEntry::Accepted {
            id: "id".into(),
            txid: "OID".into(),
        })
        .unwrap();
    let before = std::fs::read(&path).unwrap();
    assert!(
        journal
            .append(&JournalEntry::Rejected { id: "id".into() })
            .is_err()
    );
    assert_eq!(before, std::fs::read(&path).unwrap());
    assert_eq!(journal.pending.len(), 1);
    drop(journal);
    std::fs::remove_file(path).unwrap();
}
