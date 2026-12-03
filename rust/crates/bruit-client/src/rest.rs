use crate::error::{Error, Result};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use hmac::{Hmac, Mac};
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256, Sha512};
use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::Mutex;

pub struct Credentials {
    key: String,
    secret: Vec<u8>,
}
impl Credentials {
    pub fn from_env() -> Result<Self> {
        let key = std::env::var("KRAKEN_API_KEY")
            .map_err(|_| Error::Config("KRAKEN_API_KEY is required for private API".into()))?;
        let secret = std::env::var("KRAKEN_API_SECRET")
            .map_err(|_| Error::Config("KRAKEN_API_SECRET is required for private API".into()))?;
        Self::new(key, &secret)
    }
    pub fn new(key: String, secret: &str) -> Result<Self> {
        let secret = STANDARD
            .decode(secret)
            .map_err(|_| Error::Config("API secret must be base64".into()))?;
        if key.is_empty() || secret.is_empty() {
            return Err(Error::Config("API credentials are empty".into()));
        }
        Ok(Self { key, secret })
    }
}
/// Never derive Debug: credentials and request signatures must not enter logs.
pub struct RestClient {
    http: reqwest::Client,
    base: String,
    credentials: Option<Credentials>,
    nonce: AtomicU64,
    private_lock: Mutex<tokio::time::Instant>,
}
#[derive(Deserialize)]
struct Envelope {
    error: Vec<String>,
    result: Option<Value>,
}
impl RestClient {
    pub fn new(base: &str, credentials: Option<Credentials>) -> Result<Self> {
        Ok(Self {
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            base: base.trim_end_matches('/').into(),
            credentials,
            nonce: AtomicU64::new(0),
            private_lock: Mutex::new(tokio::time::Instant::now()),
        })
    }
    pub async fn public(&self, method: &str, params: &[(&str, String)]) -> Result<Value> {
        if !matches!(
            method,
            "Assets"
                | "AssetPairs"
                | "OHLC"
                | "Trades"
                | "Depth"
                | "Ticker"
                | "Time"
                | "SystemStatus"
        ) {
            return Err(Error::Config("unsupported public method".into()));
        }
        let response = self
            .http
            .get(format!("{}/0/public/{method}", self.base))
            .query(params)
            .send()
            .await?;
        decode_response(response).await
    }
    /// Serialized private requests ensure nonce arrival ordering within this process.
    /// Use a dedicated API key: multiple processes must not share this nonce stream.
    pub async fn private(&self, method: &str, params: Vec<(String, String)>) -> Result<Value> {
        self.private_guarded(method, params, || Ok(())).await
    }
    pub async fn private_guarded<F: FnOnce() -> Result<()> + Send>(
        &self,
        method: &str,
        params: Vec<(String, String)>,
        guard: F,
    ) -> Result<Value> {
        if !matches!(
            method,
            "Balance"
                | "OpenOrders"
                | "ClosedOrders"
                | "QueryOrders"
                | "GetWebSocketsToken"
                | "AddOrder"
                | "CancelOrder"
                | "CancelAll"
                | "CancelAllOrdersAfter"
        ) {
            return Err(Error::Config("unsupported private method".into()));
        }
        if params.iter().any(|(k, _)| k == "nonce") {
            return Err(Error::Config("nonce is internally managed".into()));
        }
        let credentials = self
            .credentials
            .as_ref()
            .ok_or_else(|| Error::Config("private credentials unavailable".into()))?;
        let mut last = self.private_lock.lock().await;
        tokio::time::sleep_until(*last + Duration::from_millis(350)).await;
        let wall = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
            .min(u64::MAX as u128) as u64;
        let nonce = self
            .nonce
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                Some(wall.max(n.saturating_add(1)))
            })
            .unwrap_or_default();
        let nonce = wall.max(nonce.saturating_add(1)).to_string();
        let body = {
            let mut serializer = url::form_urlencoded::Serializer::new(String::new());
            serializer.append_pair("nonce", &nonce);
            for (key, value) in params {
                serializer.append_pair(&key, &value);
            }
            serializer.finish()
        };
        let path = format!("/0/private/{method}");
        let signature = signature(&path, &nonce, &body, &credentials.secret);
        guard()?;
        *last = tokio::time::Instant::now();
        let response = self
            .http
            .post(format!("{}{path}", self.base))
            .header("API-Key", &credentials.key)
            .header("API-Sign", signature)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(body)
            .send()
            .await?;
        decode_response(response).await
    }
}
async fn decode_response(response: reqwest::Response) -> Result<Value> {
    let status = response.status();
    if !status.is_success() {
        return Err(Error::HttpStatus(status.as_u16()));
    }
    let envelope: Envelope = response.json().await?;
    if !envelope.error.is_empty() {
        return Err(Error::Exchange(envelope.error.join("; ")));
    }
    envelope
        .result
        .ok_or_else(|| Error::Protocol("REST result missing".into()))
}
pub fn signature(path: &str, nonce: &str, body: &str, secret: &[u8]) -> String {
    let mut sha = Sha256::new();
    sha.update(nonce.as_bytes());
    sha.update(body.as_bytes());
    let digest = sha.finalize();
    let mut mac = Hmac::<Sha512>::new_from_slice(secret).expect("HMAC accepts any key length");
    mac.update(path.as_bytes());
    mac.update(&digest);
    STANDARD.encode(mac.finalize().into_bytes())
}
