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
    #[error("market session: {0}")]
    MarketDisconnected(#[from] MarketFailure),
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

/// Only fixed categories and numeric codes: never format the underlying error,
/// URL, HTTP body/headers, WebSocket payload or TLS peer details in a log.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct TransportDiagnostics {
    pub kind: Option<&'static str>,
    pub detail: Option<&'static str>,
    pub io_kind: Option<std::io::ErrorKind>,
    pub os_error: Option<i32>,
    pub http_status: Option<u16>,
}

impl Error {
    pub fn transport_diagnostics(&self) -> TransportDiagnostics {
        use tokio_tungstenite::tungstenite::{Error as Ws, error::ProtocolError};
        let mut diagnostics = TransportDiagnostics::default();
        let io = match self {
            Self::Io(error) => {
                diagnostics.kind = Some("io");
                Some(error)
            }
            Self::WebSocket(error) => {
                diagnostics.kind = Some(match error {
                    Ws::ConnectionClosed => "connection_closed",
                    Ws::AlreadyClosed => "already_closed",
                    Ws::Io(_) => "io",
                    Ws::Tls(_) => "tls",
                    Ws::Capacity(_) => "capacity",
                    Ws::Protocol(_) => "protocol",
                    Ws::WriteBufferFull(_) => "write_buffer_full",
                    Ws::Utf8(_) => "utf8",
                    Ws::AttackAttempt => "attack_attempt",
                    Ws::Url(_) => "url",
                    Ws::Http(_) => "http",
                    Ws::HttpFormat(_) => "http_format",
                });
                if let Ws::Protocol(protocol) = error {
                    diagnostics.detail = Some(match protocol {
                        ProtocolError::ResetWithoutClosingHandshake => {
                            "reset_without_closing_handshake"
                        }
                        ProtocolError::HandshakeIncomplete => "handshake_incomplete",
                        ProtocolError::SendAfterClosing => "send_after_closing",
                        ProtocolError::ReceivedAfterClosing => "received_after_closing",
                        _ => "other_protocol_error",
                    });
                }
                if let Ws::Http(response) = error {
                    diagnostics.http_status = Some(response.status().as_u16());
                }
                if let Ws::Io(error) = error {
                    Some(error)
                } else {
                    None
                }
            }
            _ => None,
        };
        if let Some(io) = io {
            diagnostics.io_kind = Some(io.kind());
            diagnostics.os_error = io.raw_os_error();
        }
        diagnostics
    }

    pub fn market_failure(&self) -> MarketFailure {
        match self {
            Self::MarketDisconnected(reason) => *reason,
            Self::WebSocket(_) | Self::Io(_) => MarketFailure::Transport,
            Self::Book(crate::book::Error::Checksum { .. }) => MarketFailure::Checksum,
            Self::Book(crate::book::Error::NeedsSnapshot) => MarketFailure::SnapshotRequired,
            Self::Book(_) => MarketFailure::InvalidBook,
            Self::Json(_) | Self::Protocol(_) => MarketFailure::Protocol,
            Self::Overloaded => MarketFailure::Overload,
            Self::Exchange(_) => MarketFailure::Exchange,
            Self::Task(_) => MarketFailure::Task,
            _ => MarketFailure::Other,
        }
    }
}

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
/// Bounded, machine-readable reasons for a public market session failure.
#[derive(Debug, Clone, Copy, thiserror::Error)]
pub enum MarketFailure {
    #[error("connect_timeout")]
    ConnectTimeout,
    #[error("subscription_timeout")]
    SubscriptionTimeout,
    #[error("snapshot_timeout")]
    SnapshotTimeout,
    #[error("idle_timeout")]
    IdleTimeout,
    #[error("write_timeout")]
    WriteTimeout,
    #[error("peer_close")]
    PeerClose,
    #[error("end_of_stream")]
    EndOfStream,
    #[error("transport_error")]
    Transport,
    #[error("checksum_failure")]
    Checksum,
    #[error("snapshot_required")]
    SnapshotRequired,
    #[error("invalid_book")]
    InvalidBook,
    #[error("protocol_error")]
    Protocol,
    #[error("consumer_overload")]
    Overload,
    #[error("exchange_rejection")]
    Exchange,
    #[error("recorder_or_diagnostic_failure")]
    Task,
    #[error("other_disconnect")]
    Other,
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio_tungstenite::tungstenite::{Error as Ws, error::ProtocolError};

    const SECRET: &str = "secret-token-must-not-be-logged";

    #[test]
    fn websocket_diagnostics_distinguish_abrupt_eof_from_io_reset() {
        let eof = Error::WebSocket(Ws::Protocol(ProtocolError::ResetWithoutClosingHandshake));
        let detail = eof.transport_diagnostics();
        assert_eq!(detail.kind, Some("protocol"));
        assert_eq!(detail.detail, Some("reset_without_closing_handshake"));
        assert_eq!(detail.io_kind, None);
        let reset = Error::WebSocket(Ws::Io(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            SECRET,
        )));
        let detail = reset.transport_diagnostics();
        assert_eq!(detail.kind, Some("io"));
        assert_eq!(detail.io_kind, Some(std::io::ErrorKind::ConnectionReset));
        assert!(!format!("{detail:?}").contains(SECRET));
        assert!(matches!(reset.market_failure(), MarketFailure::Transport));
    }

    #[test]
    fn diagnostics_keep_os_codes_and_http_status_without_untrusted_details() {
        let error = Error::Io(std::io::Error::from_raw_os_error(13));
        assert_eq!(error.transport_diagnostics().os_error, Some(13));
        let response = tokio_tungstenite::tungstenite::http::Response::builder()
            .status(403)
            .header("x-private", SECRET)
            .body(Some(SECRET.as_bytes().to_vec()))
            .unwrap();
        let http = Error::WebSocket(Ws::Http(Box::new(response)));
        let detail = http.transport_diagnostics();
        assert_eq!(detail.http_status, Some(403));
        assert!(!format!("{detail:?}").contains(SECRET));
        for error in [
            Ws::Utf8(SECRET.into()),
            Ws::Url(
                tokio_tungstenite::tungstenite::error::UrlError::UnableToConnect(SECRET.into()),
            ),
            Ws::WriteBufferFull(Box::new(tokio_tungstenite::tungstenite::Message::Text(
                SECRET.into(),
            ))),
        ] {
            let detail = Error::WebSocket(error).transport_diagnostics();
            assert!(detail.kind.is_some());
            assert!(!format!("{detail:?}").contains(SECRET));
        }
        assert_eq!(
            Error::Protocol(SECRET.into()).transport_diagnostics(),
            TransportDiagnostics::default()
        );
    }
}
