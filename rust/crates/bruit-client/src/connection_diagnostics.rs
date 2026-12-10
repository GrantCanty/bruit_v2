//! Bounded, allow-listed server metadata. Never retain arbitrary control JSON.
use serde::Serialize;
use serde_json::{Value, json};

#[derive(Clone, Debug, Serialize)]
pub struct TlsSession {
    pub protocol: Option<String>,
    pub cipher_suite: Option<String>,
    pub alpn: Option<&'static str>,
}

pub fn tls_session(
    stream: &tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
) -> Option<TlsSession> {
    if let tokio_tungstenite::MaybeTlsStream::Rustls(stream) = stream {
        let session = stream.get_ref().1;
        Some(TlsSession {
            protocol: session.protocol_version().map(|value| format!("{value:?}")),
            cipher_suite: session
                .negotiated_cipher_suite()
                .map(|value| format!("{:?}", value.suite())),
            alpn: match session.alpn_protocol() {
                Some(b"http/1.1") => Some("http/1.1"),
                Some(b"h2") => Some("h2"),
                _ => None,
            },
        })
    } else {
        None
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ServerStatus {
    pub received_ms: u64,
    pub connection_id: Option<u64>,
    pub version: Option<String>,
    pub api_version: Option<&'static str>,
    pub system: Option<&'static str>,
    pub upcoming_maintenance_ids: Vec<u64>,
    pub emergency_ids: Vec<u64>,
    pub maintenance_entries_omitted: usize,
}

pub fn timestamp(value: &Value) -> Option<String> {
    let text = value.as_str()?;
    (text.len() <= 40 && chrono::DateTime::parse_from_rfc3339(text).is_ok())
        .then(|| text.to_owned())
}

impl ServerStatus {
    pub fn from_value(value: &Value, received_ms: u64) -> Self {
        let value = &value["data"][0];
        let version = value["version"]
            .as_str()
            .filter(|text| {
                !text.is_empty()
                    && text.len() <= 32
                    && text
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || byte == b'.')
            })
            .map(str::to_owned);
        let system = match value["system"].as_str() {
            Some("online") => Some("online"),
            Some("maintenance") => Some("maintenance"),
            Some("cancel_only") => Some("cancel_only"),
            Some("post_only") => Some("post_only"),
            _ => None,
        };
        let ids = |name| {
            value[name]
                .as_array()
                .map(|items| {
                    items
                        .iter()
                        .take(16)
                        .filter_map(|item| item["event_id"].as_u64())
                        .collect()
                })
                .unwrap_or_default()
        };
        Self {
            received_ms,
            connection_id: value["connection_id"].as_u64(),
            version,
            api_version: (value["api_version"] == "v2").then_some("v2"),
            system,
            upcoming_maintenance_ids: ids("upcoming_maintenance"),
            emergency_ids: ids("emergency"),
            maintenance_entries_omitted: ["upcoming_maintenance", "emergency"]
                .iter()
                .map(|name| {
                    value[name]
                        .as_array()
                        .map_or(0, |items| items.len().saturating_sub(16))
                })
                .sum(),
        }
    }
}

/// No raw status/subscribe/pong body, error text, token or free-form metadata.
pub fn control(value: &Value, symbols: &[String], generation: u64, received_ms: u64) -> Value {
    let channel = value["channel"]
        .as_str()
        .filter(|name| matches!(*name, "status" | "heartbeat"));
    let method = value["method"]
        .as_str()
        .filter(|name| matches!(*name, "subscribe" | "pong"));
    let mut safe = json!({"channel":channel,"method":method,"success":value["success"].as_bool()});
    if channel == Some("status") {
        safe["type"] = json!("update");
        safe["data"] = json!([ServerStatus::from_value(value, received_ms)]);
    }
    if method == Some("subscribe") {
        let result = &value["result"];
        if matches!(result["channel"].as_str(), Some("level3" | "trade"))
            && result["symbol"]
                .as_str()
                .is_some_and(|symbol| symbols.iter().any(|allowed| allowed == symbol))
        {
            safe["result"] = json!({"channel":result["channel"],"symbol":result["symbol"]});
            if matches!(result["depth"].as_u64(), Some(10 | 100 | 1000)) {
                safe["result"]["depth"] = result["depth"].clone();
            }
        }
        if value["req_id"].as_u64() == Some(generation) {
            safe["req_id"] = json!(generation);
        }
    }
    if method == Some("pong") {
        if let Some(id) = value["req_id"].as_u64() {
            safe["req_id"] = json!(id);
        }
        safe["time_in"] = json!(timestamp(&value["time_in"]));
        safe["time_out"] = json!(timestamp(&value["time_out"]));
    }
    safe
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn status_identifiers_survive_but_unknown_strings_and_secrets_do_not() {
        let value = json!({"channel":"status","token":"secret-marker","data":[{
            "connection_id":u64::MAX,"system":"online","version":"2.0.10","api_version":"v2",
            "upcoming_maintenance":[{"event_id":42,"title":"secret-marker"}],"token":"secret-marker"}]});
        let safe = control(&value, &["BTC/USD".into()], 1, 10);
        assert_eq!(safe["data"][0]["connection_id"], u64::MAX);
        assert_eq!(safe["data"][0]["upcoming_maintenance_ids"], json!([42]));
        assert!(!safe.to_string().contains("secret-marker"));
        let status = ServerStatus::from_value(
            &json!({"data":[{"version":"secret-marker","system":"secret-marker"}]}),
            1,
        );
        assert!(status.version.is_none() && status.system.is_none());
    }
    #[test]
    fn subscription_echo_and_application_pong_are_redacted() {
        let value = json!({"method":"subscribe","success":true,"req_id":2,"result":{
            "channel":"level3","symbol":"BTC/USD","depth":100,"token":"secret-marker"}});
        let safe = control(&value, &["BTC/USD".into()], 2, 1);
        assert_eq!(safe["result"]["symbol"], "BTC/USD");
        assert!(!safe.to_string().contains("secret-marker"));
        let safe = control(
            &json!({"method":"pong","req_id":42,"success":true,
            "time_in":"2026-12-10T12:00:00Z","time_out":"secret-marker","token":"secret-marker"}),
            &[],
            2,
            1,
        );
        assert_eq!(safe["req_id"], 42);
        assert!(!safe.to_string().contains("secret-marker"));
    }
}
