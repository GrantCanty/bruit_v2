#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("HTTP status {0}")]
    HttpStatus(u16),
    #[error("configuration: {0}")]
    Config(String),
    #[error("protocol: {0}")]
    Protocol(String),
    #[error("exchange rejected request: {0}")]
    Exchange(String),
    #[error("risk check: {0}")]
    Risk(String),
    #[error("order outcome uncertain; reconcile before resuming: {0}")]
    Uncertain(String),
    #[error("consumer queue full; rebuilding session")]
    Overloaded,
    #[error("stream ended or timed out")]
    Disconnected,
    #[error("{0}")]
    Io(#[from] std::io::Error),
    #[error("invalid JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("HTTP transport failure")]
    Http(#[from] reqwest::Error),
    #[error("WebSocket transport failure")]
    WebSocket(#[from] tokio_tungstenite::tungstenite::Error),
    #[error("order book: {0}")]
    Book(#[from] crate::book::Error),
    #[error("background task failed: {0}")]
    Task(String),
}
pub type Result<T> = std::result::Result<T, Error>;

impl From<bruit_core::error::Error> for Error {
    fn from(error: bruit_core::error::Error) -> Self {
        match error {
            bruit_core::error::Error::Config(value) => Self::Config(value),
            bruit_core::error::Error::Protocol(value) => Self::Protocol(value),
            bruit_core::error::Error::Exchange(value) => Self::Exchange(value),
            bruit_core::error::Error::Io(value) => Self::Io(value),
            bruit_core::error::Error::Json(value) => Self::Json(value),
            bruit_core::error::Error::Book(value) => Self::Book(value),
            bruit_core::error::Error::Disconnected => Self::Disconnected,
        }
    }
}
