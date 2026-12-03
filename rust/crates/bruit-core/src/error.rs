#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("configuration: {0}")]
    Config(String),
    #[error("protocol: {0}")]
    Protocol(String),
    #[error("exchange rejected request: {0}")]
    Exchange(String),
    #[error("stream ended or timed out")]
    Disconnected,
    #[error("{0}")]
    Io(#[from] std::io::Error),
    #[error("invalid JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("order book: {0}")]
    Book(#[from] crate::book::Error),
}
pub type Result<T> = std::result::Result<T, Error>;
