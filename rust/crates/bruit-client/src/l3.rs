//! Read-only L3 + public trades collection, separate connection lifecycles and captures.
//! No order submission, no inferred cancellation/fill labels, no historical reordering.
pub use crate::connection_diagnostics::{ServerStatus, TlsSession};
pub use crate::tcp_diagnostics::TcpSample;
use crate::{
    config::Config,
    error::{Error, MarketFailure, Result, TransportDiagnostics},
    market::{self, MarketView},
    metrics::{Metrics, Snapshot},
    recording::{Record, Recorder},
    rest::{Credentials, RestClient},
};
use bruit_core::{book::Quote, l3};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::{HashMap, VecDeque},
    path::{Path, PathBuf},
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::{Message, protocol::WebSocketConfig};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, Debug)]
enum Feed {
    Book,
    Trades,
}
impl Feed {
    fn name(self) -> &'static str {
        match self {
            Self::Book => "level3",
            Self::Trades => "trade",
        }
    }
    fn filename(self) -> &'static str {
        match self {
            Self::Book => "level3.jsonl",
            Self::Trades => "trades.jsonl",
        }
    }
}
#[derive(Serialize)]
pub struct FeedReport {
    pub feed: &'static str,
    pub events: u64,
    pub metrics: Snapshot,
    pub latency_trace: Option<Vec<crate::latency::Sample>>,
    pub capture_path: Option<PathBuf>,
    pub peak_visible_orders: usize,
    pub failure_details: Vec<SessionFailure>,
    pub failure_details_omitted: u64,
}

const MAX_FAILURE_DETAILS: usize = 64;
const MAX_RECENT_CONTEXT: usize = 64;

#[derive(Clone, Debug, Serialize)]
pub struct RecentContext {
    pub received_ms: u64,
    pub session_elapsed_ms: u64,
    pub tcp: TcpSample,
    /// Delay beyond the scheduled diagnostic timer wake; not pure CPU scheduling time.
    pub diagnostic_tick_lateness_ms: Option<u64>,
    pub frames_received: u64,
    pub data_frames_received: u64,
    pub recorded: u64,
    pub last_data_age_ms: Option<u64>,
    pub last_matched_pong_age_ms: Option<u64>,
    pub pending_ping_age_ms: Option<u64>,
    pub last_control_ping_rtt_ns: Option<u64>,
    pub control_ping_timeouts: u64,
    pub application_ping_timeouts: u64,
    pub last_application_pong: Option<ApplicationPong>,
    /// Since the preceding observation; includes decode, enqueue and book apply/CRC.
    pub max_text_processing_ns: u64,
    pub recording: Option<crate::recording::RecordingPressure>,
    pub process_resources: Option<crate::resources::ProcessResources>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ApplicationPong {
    pub req_id: u64,
    pub received_ms: u64,
    pub rtt_ns: u64,
    pub server_time_in: Option<String>,
    pub server_time_out: Option<String>,
}

/// Failure-only context with fixed categories and narrowly validated server
/// identifiers/version/timestamps. Arbitrary peer text, close reasons, URLs,
/// headers, payloads and authentication remain excluded.
#[derive(Debug, Serialize)]
pub struct SessionFailure {
    pub generation: u64,
    pub failed_ms: u64,
    pub failure_reason: String,
    pub operation: &'static str,
    pub websocket_established: bool,
    pub session_became_ready: bool,
    pub session_elapsed_ms: u64,
    pub peer_addr: Option<std::net::SocketAddr>,
    pub local_port: Option<u16>,
    pub upgrade_received_ms: Option<u64>,
    pub handshake_response_received_ms: Option<u64>,
    pub http_retry_after_seconds: Option<u64>,
    pub cf_ray: Option<String>,
    pub local_addr: Option<std::net::SocketAddr>,
    pub tls_session: Option<TlsSession>,
    pub server_status_history: Vec<ServerStatus>,
    pub server_status_omitted: u64,
    pub recent_context: Vec<RecentContext>,
    pub recent_context_evicted: u64,
    pub in_progress_text_age_ms: Option<u64>,
    pub application_ping_sent: u64,
    pub application_ping_timeouts: u64,
    pub pending_application_ping_age_ms: Option<u64>,
    pub last_application_pong: Option<ApplicationPong>,
    pub tcp_at_connect: Option<TcpSample>,
    pub tcp_latest_sample: Option<TcpSample>,
    pub tcp_at_failure: Option<TcpSample>,
    pub frames_received: u64,
    pub text_frames_received: u64,
    pub text_bytes_received: u64,
    pub data_frames_received: u64,
    pub last_frame_kind: Option<&'static str>,
    pub last_frame_age_ms: Option<u64>,
    pub last_text_age_ms: Option<u64>,
    pub last_data_age_ms: Option<u64>,
    pub last_pong_age_ms: Option<u64>,
    pub last_matching_pong_age_ms: Option<u64>,
    pub last_ping_age_ms: Option<u64>,
    pub last_ping_rtt_ns: Option<u64>,
    pub pending_ping_sequence: Option<u64>,
    pub pending_ping_age_ms: Option<u64>,
    pub ping_timeouts: u64,
    pub close_code: Option<u16>,
    pub close_reason_bytes: Option<usize>,
    pub transport: TransportDiagnostics,
    pub process_resources: Option<crate::resources::ProcessResources>,
}

struct SessionDiagnostics {
    started: Instant,
    operation: &'static str,
    websocket_established: bool,
    ready: bool,
    peer_addr: Option<std::net::SocketAddr>,
    local_port: Option<u16>,
    upgrade_received_ms: Option<u64>,
    handshake_response_received_ms: Option<u64>,
    http_retry_after_seconds: Option<u64>,
    cf_ray: Option<String>,
    local_addr: Option<std::net::SocketAddr>,
    tls_session: Option<TlsSession>,
    server_status_history: VecDeque<ServerStatus>,
    server_status_omitted: u64,
    recent_context: VecDeque<RecentContext>,
    recent_context_evicted: u64,
    text_started: Option<Instant>,
    max_text_processing_ns: u64,
    application_ping_sent: u64,
    application_ping_timeouts: u64,
    pending_application_ping: Option<(u64, Instant)>,
    last_application_pong: Option<ApplicationPong>,
    tcp_at_connect: Option<TcpSample>,
    tcp_latest_sample: Option<TcpSample>,
    tcp_at_failure: Option<TcpSample>,
    frames: u64,
    texts: u64,
    text_bytes: u64,
    data_frames: u64,
    last_frame_kind: Option<&'static str>,
    last_frame: Option<Instant>,
    last_text: Option<Instant>,
    last_data: Option<Instant>,
    last_pong: Option<Instant>,
    last_matching_pong: Option<Instant>,
    last_ping: Option<Instant>,
    last_ping_rtt_ns: Option<u64>,
    pending_ping: Option<(u64, Instant)>,
    ping_timeouts: u64,
    close_code: Option<u16>,
    close_reason_bytes: Option<usize>,
}

impl SessionDiagnostics {
    fn new(started: Instant) -> Self {
        Self {
            started,
            operation: "starting",
            websocket_established: false,
            ready: false,
            peer_addr: None,
            local_port: None,
            upgrade_received_ms: None,
            handshake_response_received_ms: None,
            http_retry_after_seconds: None,
            cf_ray: None,
            local_addr: None,
            tls_session: None,
            server_status_history: VecDeque::new(),
            server_status_omitted: 0,
            recent_context: VecDeque::new(),
            recent_context_evicted: 0,
            text_started: None,
            max_text_processing_ns: 0,
            application_ping_sent: 0,
            application_ping_timeouts: 0,
            pending_application_ping: None,
            last_application_pong: None,
            tcp_at_connect: None,
            tcp_latest_sample: None,
            tcp_at_failure: None,
            frames: 0,
            texts: 0,
            text_bytes: 0,
            data_frames: 0,
            last_frame_kind: None,
            last_frame: None,
            last_text: None,
            last_data: None,
            last_pong: None,
            last_matching_pong: None,
            last_ping: None,
            last_ping_rtt_ns: None,
            pending_ping: None,
            ping_timeouts: 0,
            close_code: None,
            close_reason_bytes: None,
        }
    }

    fn observe_frame(&mut self, frame: &Message, now: Instant) {
        self.frames += 1;
        self.last_frame = Some(now);
        self.last_frame_kind = Some(match frame {
            Message::Text(text) => {
                self.texts += 1;
                self.text_bytes += text.len() as u64;
                self.last_text = Some(now);
                "text"
            }
            Message::Ping(_) => "ping",
            Message::Pong(_) => {
                self.last_pong = Some(now);
                "pong"
            }
            Message::Close(close) => {
                if let Some(close) = close {
                    self.close_code = Some(close.code.into());
                    self.close_reason_bytes = Some(close.reason.len());
                }
                "close"
            }
            _ => "unsupported",
        });
    }

    fn sample_tcp_if_due(&mut self, stream: &tokio::net::TcpStream) -> bool {
        let elapsed = elapsed_ms(self.started.elapsed());
        let previous = self
            .tcp_latest_sample
            .as_ref()
            .or(self.tcp_at_connect.as_ref())
            .map_or(0, |sample| sample.session_elapsed_ms);
        if elapsed.saturating_sub(previous) < 500 {
            return false;
        }
        self.tcp_latest_sample = Some(crate::tcp_diagnostics::sample(stream, elapsed));
        true
    }

    fn observe_context(
        &mut self,
        tcp: TcpSample,
        lateness_ms: Option<u64>,
        recorder: Option<&Recorder>,
        metrics: &Metrics,
    ) {
        let now = Instant::now();
        let age = |then: Option<Instant>| {
            then.map(|value| elapsed_ms(now.saturating_duration_since(value)))
        };
        let elapsed = tcp.session_elapsed_ms;
        while self.recent_context.front().is_some_and(|sample| {
            elapsed.saturating_sub(sample.session_elapsed_ms) > 60_000
                || self.recent_context.len() >= MAX_RECENT_CONTEXT
        }) {
            self.recent_context.pop_front();
            self.recent_context_evicted += 1;
        }
        self.recent_context.push_back(RecentContext {
            received_ms: market::now_ms(),
            session_elapsed_ms: elapsed,
            tcp,
            diagnostic_tick_lateness_ms: lateness_ms,
            frames_received: self.frames,
            data_frames_received: self.data_frames,
            recorded: metrics.recorded.load(Ordering::Relaxed),
            last_data_age_ms: age(self.last_data),
            last_matched_pong_age_ms: age(self.last_matching_pong),
            pending_ping_age_ms: age(self.pending_ping.map(|entry| entry.1)),
            last_control_ping_rtt_ns: self.last_ping_rtt_ns,
            control_ping_timeouts: self.ping_timeouts,
            application_ping_timeouts: self.application_ping_timeouts,
            last_application_pong: self.last_application_pong.clone(),
            max_text_processing_ns: std::mem::take(&mut self.max_text_processing_ns),
            recording: recorder.map(Recorder::pressure),
            process_resources: crate::resources::snapshot(),
        });
    }

    fn observe_status(&mut self, value: &serde_json::Value, received_ms: u64) {
        if self.server_status_history.len() >= 16 {
            self.server_status_history.pop_front();
            self.server_status_omitted += 1;
        }
        self.server_status_history
            .push_back(ServerStatus::from_value(value, received_ms));
    }

    fn failure(
        &self,
        generation: u64,
        reason: MarketFailure,
        error: &Error,
        now: Instant,
    ) -> SessionFailure {
        let age = |then: Option<Instant>| {
            then.map(|then| elapsed_ms(now.saturating_duration_since(then)))
        };
        SessionFailure {
            generation,
            failed_ms: market::now_ms(),
            failure_reason: reason.to_string(),
            operation: self.operation,
            websocket_established: self.websocket_established,
            session_became_ready: self.ready,
            session_elapsed_ms: elapsed_ms(now.saturating_duration_since(self.started)),
            peer_addr: self.peer_addr,
            local_port: self.local_port,
            upgrade_received_ms: self.upgrade_received_ms,
            handshake_response_received_ms: self.handshake_response_received_ms,
            http_retry_after_seconds: self.http_retry_after_seconds,
            cf_ray: self.cf_ray.clone(),
            local_addr: self.local_addr,
            tls_session: self.tls_session.clone(),
            server_status_history: self.server_status_history.iter().cloned().collect(),
            server_status_omitted: self.server_status_omitted,
            recent_context: self.recent_context.iter().cloned().collect(),
            recent_context_evicted: self.recent_context_evicted,
            in_progress_text_age_ms: age(self.text_started),
            application_ping_sent: self.application_ping_sent,
            application_ping_timeouts: self.application_ping_timeouts,
            pending_application_ping_age_ms: age(self
                .pending_application_ping
                .map(|entry| entry.1)),
            last_application_pong: self.last_application_pong.clone(),
            tcp_at_connect: self.tcp_at_connect.clone(),
            tcp_latest_sample: self.tcp_latest_sample.clone(),
            tcp_at_failure: self.tcp_at_failure.clone(),
            frames_received: self.frames,
            text_frames_received: self.texts,
            text_bytes_received: self.text_bytes,
            data_frames_received: self.data_frames,
            last_frame_kind: self.last_frame_kind,
            last_frame_age_ms: age(self.last_frame),
            last_text_age_ms: age(self.last_text),
            last_data_age_ms: age(self.last_data),
            last_pong_age_ms: age(self.last_pong),
            last_matching_pong_age_ms: age(self.last_matching_pong),
            last_ping_age_ms: age(self.last_ping),
            last_ping_rtt_ns: self.last_ping_rtt_ns,
            pending_ping_sequence: self.pending_ping.map(|p| p.0),
            pending_ping_age_ms: age(self.pending_ping.map(|p| p.1)),
            ping_timeouts: self.ping_timeouts,
            close_code: self.close_code,
            close_reason_bytes: self.close_reason_bytes,
            transport: error.transport_diagnostics(),
            process_resources: crate::resources::snapshot(),
        }
    }
}

fn elapsed_ms(duration: Duration) -> u64 {
    duration.as_millis().min(u64::MAX as u128) as u64
}

fn validated_cf_ray(value: &str) -> Option<String> {
    // Deliberately narrow allow-list: 16 hexadecimal characters, '-', and a
    // three-letter uppercase edge code. Unknown forms are omitted, not logged.
    if value.len() != 20 {
        return None;
    }
    let (id, edge) = value.split_once('-')?;
    (id.len() == 16
        && id.bytes().all(|b| b.is_ascii_hexdigit())
        && edge.len() == 3
        && edge.bytes().all(|b| b.is_ascii_uppercase()))
    .then(|| value.to_owned())
}

fn retain_failure(details: &mut Vec<SessionFailure>, omitted: &mut u64, failure: SessionFailure) {
    if details.len() < MAX_FAILURE_DETAILS {
        details.push(failure);
    } else {
        *omitted += 1;
    }
}
#[derive(Serialize)]
pub struct Report {
    pub diagnostic_schema_version: u32,
    pub process_id: u32,
    pub client_version: &'static str,
    pub mode: &'static str,
    pub level3: FeedReport,
    pub trades: FeedReport,
    pub process_resources: Option<crate::resources::ProcessResources>,
}
#[derive(Deserialize)]
struct Header {
    channel: Option<String>,
    method: Option<String>,
    success: Option<bool>,
}

// JSONL cannot embed literal formatting newlines. Remove only insignificant
// whitespace, preserving string contents and every numeric token/decimal scale.
fn compact_json(text: &str) -> String {
    let mut quoted = false;
    let mut escaped = false;
    text.chars()
        .filter(|&c| {
            if quoted {
                if escaped {
                    escaped = false;
                } else if c == '\\' {
                    escaped = true;
                } else if c == '"' {
                    quoted = false;
                }
                true
            } else if c == '"' {
                quoted = true;
                true
            } else {
                !c.is_ascii_whitespace()
            }
        })
        .collect()
}

struct Processor {
    feed: Feed,
    books: HashMap<String, l3::OrderBook>,
    symbols: Vec<String>,
    events: u64,
    sequence: u64,
    peak_orders: usize,
}
impl Processor {
    fn new(config: &Config, feed: Feed) -> Result<Self> {
        let books = config
            .symbols
            .iter()
            .map(|symbol| Ok((symbol.clone(), l3::OrderBook::new(symbol, config.depth)?)))
            .collect::<std::result::Result<_, bruit_core::book::Error>>()?;
        Ok(Self {
            feed,
            books,
            symbols: config.symbols.clone(),
            events: 0,
            sequence: 0,
            peak_orders: 0,
        })
    }
    fn invalidate(&mut self) {
        for book in self.books.values_mut() {
            book.invalidate();
        }
    }
    fn ready(&self) -> bool {
        self.books.values().all(l3::OrderBook::is_valid)
    }
    #[allow(clippy::too_many_arguments)]
    fn apply(
        &mut self,
        bytes: &[u8],
        received_ms: u64,
        started: Instant,
        generation: u64,
        metrics: &Metrics,
        max_age: u64,
        replay: bool,
    ) -> Result<()> {
        match self.feed {
            Feed::Book => {
                let message = l3::decode(bytes)?;
                let event = &message.data[0];
                let symbol = event.symbol.clone();
                let exchange = event.timestamp.timestamp_millis();
                let book = self
                    .books
                    .get_mut(&symbol)
                    .ok_or_else(|| Error::Protocol("unrequested L3 symbol".into()))?;
                book.apply(message)?;
                let bid = book
                    .best_bid()
                    .ok_or_else(|| Error::Protocol("empty L3 bid".into()))?;
                let ask = book
                    .best_ask()
                    .ok_or_else(|| Error::Protocol("empty L3 ask".into()))?;
                self.peak_orders = self
                    .peak_orders
                    .max(self.books.values().map(l3::OrderBook::order_count).sum());
                self.sequence += 1;
                metrics.book_updates.fetch_add(1, Ordering::Relaxed);
                let view = MarketView {
                    symbol,
                    bid,
                    ask,
                    received_ms,
                    exchange_ms: Some(exchange.max(0) as u64),
                    generation,
                    sequence: self.sequence,
                    received_at: started,
                    stages: None,
                };
                metrics.observe_delivery(started.elapsed().as_nanos().min(u64::MAX as u128) as u64);
                if replay
                    || !metrics.reject_stale_at(
                        &view,
                        generation,
                        Instant::now(),
                        market::now_ms(),
                        max_age,
                    )
                {
                    self.events += 1;
                }
            }
            Feed::Trades => {
                let value: serde_json::Value = serde_json::from_slice(bytes)?;
                if value["type"] != "update" {
                    return Err(Error::Protocol(
                        "unsolicited historical trade snapshot".into(),
                    ));
                }
                let market::Incoming::Trades(trades) = market::decode(bytes)? else {
                    return Err(Error::Protocol("expected trade payload".into()));
                };
                for trade in trades {
                    if !self.symbols.contains(&trade.symbol)
                        || trade.price <= rust_decimal::Decimal::ZERO
                        || trade.quantity <= rust_decimal::Decimal::ZERO
                        || !["buy", "sell"].contains(&trade.side.as_str())
                    {
                        return Err(Error::Protocol("invalid trade event".into()));
                    }
                    let exchange = chrono::DateTime::parse_from_rfc3339(&trade.timestamp)
                        .map_err(|_| Error::Protocol("invalid trade timestamp".into()))?
                        .timestamp_millis();
                    metrics.trades.fetch_add(1, Ordering::Relaxed);
                    self.sequence += 1;
                    let quote = Quote {
                        price: trade.price,
                        quantity: trade.quantity,
                    };
                    let view = MarketView {
                        symbol: trade.symbol,
                        bid: quote,
                        ask: quote,
                        received_ms,
                        exchange_ms: Some(exchange.max(0) as u64),
                        generation,
                        sequence: self.sequence,
                        received_at: started,
                        stages: None,
                    };
                    if replay
                        || !metrics.reject_stale_at(
                            &view,
                            generation,
                            Instant::now(),
                            market::now_ms(),
                            max_age,
                        )
                    {
                        self.events += 1;
                    }
                }
            }
        }
        Ok(())
    }
}

pub fn validate(config: &Config) -> Result<()> {
    config.validate()?;
    if config.l3_application_ping_interval_ms != 0
        && !(1000..=60000).contains(&config.l3_application_ping_interval_ms)
    {
        return Err(Error::Config(
            "L3 application ping interval must be zero or 1000..=60000 ms".into(),
        ));
    }
    if ![10, 100, 1000].contains(&config.depth) {
        return Err(Error::Config("L3 depth must be 10, 100 or 1000".into()));
    }
    if config.busy_poll {
        return Err(Error::Config(
            "L3 collection does not implement busy_poll".into(),
        ));
    }
    let url = url::Url::parse(&config.l3_websocket_url)
        .map_err(|_| Error::Config("invalid L3 websocket URL".into()))?;
    if url.scheme() != "wss"
        && !(url.scheme() == "ws"
            && matches!(url.host_str(), Some("127.0.0.1" | "localhost" | "[::1]")))
    {
        return Err(Error::Config(
            "L3 requires TLS except loopback tests".into(),
        ));
    }
    if !url.username().is_empty() || url.password().is_some() || url.query().is_some() {
        return Err(Error::Config(
            "L3 URL must not contain credentials or query parameters".into(),
        ));
    }
    Ok(())
}
pub async fn run(config: Config, stop: CancellationToken) -> Result<Report> {
    validate(&config)?;
    let rest = Arc::new(RestClient::new(
        &config.rest_url,
        Some(Credentials::from_env()?),
    )?);
    run_with_rest(config, stop, rest).await
}
/// Injectable REST client for deterministic local protocol tests; never prints a token.
pub async fn run_with_rest(
    config: Config,
    stop: CancellationToken,
    rest: Arc<RestClient>,
) -> Result<Report> {
    validate(&config)?;
    if let Some(root) = &config.record_path {
        std::fs::create_dir(root)?;
    }
    let child_stop = stop.child_token();
    let mut book = tokio::spawn(feed(
        config.clone(),
        Feed::Book,
        child_stop.clone(),
        Some(rest),
    ));
    let mut trades = tokio::spawn(feed(config, Feed::Trades, child_stop.clone(), None));
    let (book_result, trade_result) = tokio::select! {
        result=&mut book=>{child_stop.cancel();(result,trades.await)},
        result=&mut trades=>{child_stop.cancel();(book.await,result)},
    };
    let level3 = book_result.map_err(|_| Error::Task("L3 collector task failed".into()))??;
    let trades = trade_result.map_err(|_| Error::Task("trade collector task failed".into()))??;
    Ok(Report {
        diagnostic_schema_version: 2,
        process_id: std::process::id(),
        client_version: env!("CARGO_PKG_VERSION"),
        mode: "collect-l3",
        level3,
        trades,
        process_resources: crate::resources::snapshot(),
    })
}

async fn feed(
    config: Config,
    kind: Feed,
    stop: CancellationToken,
    rest: Option<Arc<RestClient>>,
) -> Result<FeedReport> {
    let metrics = Arc::new(Metrics::default());
    metrics.latency_trace.enable(config.latency_trace_capacity);
    let path = config
        .record_path
        .as_ref()
        .map(|root| root.join(kind.filename()));
    let (mut recorder, writer) = if let Some(path) = &path {
        let (r, w) = Recorder::start(path, config.queue_capacity, metrics.clone()).await?;
        (Some(r), Some(w))
    } else {
        (None, None)
    };
    let mut processor = Processor::new(&config, kind)?;
    let mut generation = 0u64;
    let mut attempts = 0u32;
    let mut outcome = Ok(());
    let mut failure_details = Vec::new();
    let mut failure_details_omitted = 0;
    while !stop.is_cancelled() {
        generation += 1;
        processor.invalidate();
        metrics
            .market_sessions_started
            .fetch_add(1, Ordering::Relaxed);
        metrics.market_ready.store(false, Ordering::Relaxed);
        let started = Instant::now();
        let mut diagnostics = SessionDiagnostics::new(started);
        if let Some(r) = &recorder
            && let Err(e) = r.push(Record::Connected {
                generation,
                received_ms: market::now_ms(),
            })
        {
            outcome = Err(e);
            break;
        }
        let result = connected(
            &config,
            kind,
            &stop,
            rest.as_deref(),
            &metrics,
            &mut processor,
            recorder.as_ref(),
            generation,
            &mut diagnostics,
        )
        .await;
        processor.invalidate();
        metrics.invalidations.fetch_add(1, Ordering::Relaxed);
        metrics.market_ready.store(false, Ordering::Relaxed);
        if let Some(r) = &recorder
            && let Err(e) = r.push(Record::Disconnected {
                generation,
                received_ms: market::now_ms(),
            })
        {
            outcome = Err(e);
            break;
        }
        if stop.is_cancelled() {
            break;
        }
        match result {
            Ok(()) => break,
            Err(error) => {
                let reason = error.market_failure();
                let failure = diagnostics.failure(generation, reason, &error, Instant::now());
                let transport = &failure.transport;
                let error_message = match &error {
                    Error::Io(_) => "I/O failure".to_owned(),
                    _ => error.to_string(),
                };
                metrics.market_failure(reason);
                tracing::warn!(feed=kind.name(),failure_reason=%reason,error=%error_message,generation,
                    transport_kind=transport.kind,transport_detail=transport.detail,
                    io_kind=?transport.io_kind,os_error=transport.os_error,http_status=transport.http_status,
                    message_size_bytes=transport.message_size_bytes,message_limit_bytes=transport.message_limit_bytes,
                    source_chain_truncated=transport.source_chain_truncated,
                    session_elapsed_ms=failure.session_elapsed_ms,operation=failure.operation,
                    websocket_established=failure.websocket_established,session_became_ready=failure.session_became_ready,
                    peer_addr=?failure.peer_addr,local_port=failure.local_port,
                    upgrade_received_ms=failure.upgrade_received_ms,cf_ray=failure.cf_ray.as_deref(),
                    handshake_response_received_ms=failure.handshake_response_received_ms,http_retry_after_seconds=failure.http_retry_after_seconds,
                    local_addr=?failure.local_addr,server_status_history=?failure.server_status_history,
                    tls_session=?failure.tls_session,
                    server_status_omitted=failure.server_status_omitted,
                    recent_context=?failure.recent_context,recent_context_evicted=failure.recent_context_evicted,
                    in_progress_text_age_ms=failure.in_progress_text_age_ms,
                    application_ping_sent=failure.application_ping_sent,application_ping_timeouts=failure.application_ping_timeouts,
                    pending_application_ping_age_ms=failure.pending_application_ping_age_ms,last_application_pong=?failure.last_application_pong,
                    tcp_at_connect=?failure.tcp_at_connect,tcp_latest_sample=?failure.tcp_latest_sample,tcp_at_failure=?failure.tcp_at_failure,
                    frames_received=failure.frames_received,data_frames_received=failure.data_frames_received,
                    text_frames_received=failure.text_frames_received,text_bytes_received=failure.text_bytes_received,
                    last_frame_kind=failure.last_frame_kind,last_frame_age_ms=failure.last_frame_age_ms,
                    last_text_age_ms=failure.last_text_age_ms,last_data_age_ms=failure.last_data_age_ms,
                    last_pong_age_ms=failure.last_pong_age_ms,last_matching_pong_age_ms=failure.last_matching_pong_age_ms,
                    last_ping_age_ms=failure.last_ping_age_ms,last_ping_rtt_ns=failure.last_ping_rtt_ns,pending_ping_sequence=failure.pending_ping_sequence,
                    pending_ping_age_ms=failure.pending_ping_age_ms,ping_timeouts=failure.ping_timeouts,
                    close_code=failure.close_code,close_reason_bytes=failure.close_reason_bytes,
                    peak_rss_bytes=failure.process_resources.as_ref().map(|r|r.peak_rss_bytes),
                    user_cpu_us=failure.process_resources.as_ref().map(|r|r.user_cpu_us),
                    system_cpu_us=failure.process_resources.as_ref().map(|r|r.system_cpu_us),
                    "L3 collection session failed");
                retain_failure(&mut failure_details, &mut failure_details_omitted, failure);
                if matches!(
                    error,
                    Error::Exchange(_) | Error::Config(_) | Error::Task(_)
                ) {
                    outcome = Err(error);
                    break;
                }
            }
        }
        if started.elapsed() > Duration::from_secs(60) {
            attempts = 0;
        }
        let delay = crate::session::backoff_ms(&config, attempts, market::now_ms());
        attempts = attempts.saturating_add(1);
        metrics.reconnects.fetch_add(1, Ordering::Relaxed);
        tokio::select! {_=stop.cancelled()=>break,_=tokio::time::sleep(Duration::from_millis(delay))=>{}}
    }
    drop(recorder.take());
    if let Some(writer) = writer {
        writer
            .await
            .map_err(|_| Error::Task("L3 recorder task failed".into()))??;
    }
    outcome?;
    Ok(FeedReport {
        feed: kind.name(),
        events: processor.events,
        metrics: metrics.snapshot(),
        latency_trace: metrics.latency_trace.take(),
        capture_path: path,
        peak_visible_orders: processor.peak_orders,
        failure_details,
        failure_details_omitted,
    })
}

#[allow(clippy::too_many_arguments)]
async fn connected(
    config: &Config,
    kind: Feed,
    stop: &CancellationToken,
    rest: Option<&RestClient>,
    metrics: &Metrics,
    processor: &mut Processor,
    recorder: Option<&Recorder>,
    generation: u64,
    diagnostics: &mut SessionDiagnostics,
) -> Result<()> {
    let started = Instant::now();
    let token = if matches!(kind, Feed::Book) {
        diagnostics.operation = "token_request";
        let value = tokio::select! {_=stop.cancelled()=>return Ok(()),r=rest.ok_or_else(||Error::Config("L3 credentials missing".into()))?.private("GetWebSocketsToken",vec![])=>r?};
        Some(
            value["token"]
                .as_str()
                .ok_or_else(|| Error::Protocol("WebSocket token missing".into()))?
                .to_owned(),
        )
    } else {
        None
    };
    let url = if matches!(kind, Feed::Book) {
        &config.l3_websocket_url
    } else {
        &config.websocket_url
    };
    diagnostics.operation = "connect";
    let dial = tokio_tungstenite::connect_async_with_config(
        url,
        Some(WebSocketConfig::default().max_message_size(Some(64 * 1024 * 1024))),
        config.tcp_nodelay,
    );
    let response = tokio::select! {_=stop.cancelled()=>return Ok(()),r=timeout(Duration::from_millis(config.idle_timeout_ms),dial)=>r.map_err(|_|Error::from(MarketFailure::ConnectTimeout))?};
    let (mut socket, response) = match response {
        Ok(value) => value,
        Err(error) => {
            if let tokio_tungstenite::tungstenite::Error::Http(response) = &error {
                diagnostics.handshake_response_received_ms = Some(market::now_ms());
                diagnostics.cf_ray = response
                    .headers()
                    .get("cf-ray")
                    .and_then(|value| value.to_str().ok())
                    .and_then(validated_cf_ray);
                diagnostics.http_retry_after_seconds = response
                    .headers()
                    .get("retry-after")
                    .and_then(|value| value.to_str().ok())
                    .filter(|value| {
                        value.len() <= 5 && value.bytes().all(|byte| byte.is_ascii_digit())
                    })
                    .and_then(|value| value.parse::<u64>().ok())
                    .filter(|value| *value <= 86400);
            }
            return Err(error.into());
        }
    };
    diagnostics.websocket_established = true;
    diagnostics.local_addr = socket.get_ref().get_ref().local_addr().ok();
    diagnostics.tls_session = crate::connection_diagnostics::tls_session(socket.get_ref());
    diagnostics.peer_addr = socket.get_ref().get_ref().peer_addr().ok();
    diagnostics.local_port = socket
        .get_ref()
        .get_ref()
        .local_addr()
        .ok()
        .map(|addr| addr.port());
    diagnostics.upgrade_received_ms = Some(market::now_ms());
    diagnostics.handshake_response_received_ms = diagnostics.upgrade_received_ms;
    diagnostics.cf_ray = response
        .headers()
        .get("cf-ray")
        .and_then(|value| value.to_str().ok())
        .and_then(validated_cf_ray);
    diagnostics.tcp_at_connect = Some(crate::tcp_diagnostics::sample(
        socket.get_ref().get_ref(),
        elapsed_ms(diagnostics.started.elapsed()),
    ));
    // Keep the socket alive until after the error snapshot. Instrumentation must
    // not change the returned error, recovery decision, reads or subscriptions.
    let result: Result<()> = async {
    let mut params =
        json!({"channel":kind.name(),"symbol":config.symbols,"snapshot":matches!(kind,Feed::Book)});
    if let Some(token) = token {
        params["token"] = json!(token);
        params["depth"] = json!(config.depth);
    }
    diagnostics.operation = "subscribe";
    timeout(
        Duration::from_millis(config.idle_timeout_ms),
        socket.send(Message::Text(
            json!({"method":"subscribe","params":params,"req_id":generation})
                .to_string()
                .into(),
        )),
    )
    .await
    .map_err(|_| Error::from(MarketFailure::SubscriptionTimeout))??;
    let mut last_activity = tokio::time::Instant::now();
    let snapshot_deadline = last_activity + Duration::from_millis(config.snapshot_timeout_ms);
    let mut ready = false;
    let mut acknowledgements = std::collections::HashSet::new();
    let mut log = tokio::time::interval(Duration::from_secs(config.metrics_interval_secs));
    let mut diagnostic_tick=tokio::time::interval_at(tokio::time::Instant::now()+Duration::from_secs(1),Duration::from_secs(1));
    diagnostic_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let app_period=Duration::from_millis(config.l3_application_ping_interval_ms.max(1000));
    let mut app_deadline=tokio::time::Instant::now()+app_period;
    let period = Duration::from_millis(config.latency_probe_interval_ms.max(1));
    let mut probe = tokio::time::Instant::now() + period;
    let mut sequence = 0u64;
    let mut outstanding: Option<(u64, Vec<u8>, Instant)> = None;
    loop {
        diagnostics.operation = "read_frame";
        let idle = last_activity + Duration::from_millis(config.idle_timeout_ms);
        let deadline = if ready {
            idle
        } else {
            idle.min(snapshot_deadline)
        };
        let frame = tokio::select! {
            _=stop.cancelled()=>{
                if let Some((sequence,_,_))=outstanding.take(){metrics.latency_trace.push(crate::latency::Sample::PingCancelled{generation,sequence,offset_ns:crate::latency::ns(started.elapsed()),wall_ms:market::now_ms()})?;}
                let _=timeout(Duration::from_secs(1),socket.close(None)).await;return Ok(())
            },
            due=diagnostic_tick.tick()=>{
                if diagnostics.sample_tcp_if_due(socket.get_ref().get_ref()) {
                    let tcp=diagnostics.tcp_latest_sample.clone().unwrap();
                    diagnostics.observe_context(tcp,Some(elapsed_ms(tokio::time::Instant::now().saturating_duration_since(due))),recorder,metrics);
                }
                continue;
            },
            _=async {if config.l3_application_ping_interval_ms==0 {std::future::pending::<()>().await;}else{tokio::time::sleep_until(app_deadline).await;}}=>{
                diagnostics.operation="send_application_ping";
                if diagnostics.pending_application_ping.take().is_some(){diagnostics.application_ping_timeouts+=1;}
                diagnostics.application_ping_sent+=1;
                let id=1_000_000_000u64.saturating_add(diagnostics.application_ping_sent);
                let sent=Instant::now();
                timeout(Duration::from_secs(2),socket.send(Message::Text(json!({"method":"ping","req_id":id}).to_string().into())))
                    .await.map_err(|_|Error::from(MarketFailure::WriteTimeout))??;
                diagnostics.pending_application_ping=Some((id,sent));
                app_deadline=tokio::time::Instant::now()+app_period;continue;
            },
            _=log.tick()=>{tracing::info!(feed=kind.name(),messages=metrics.messages.load(Ordering::Relaxed),events=processor.events,stale_events=metrics.stale_events.load(Ordering::Relaxed),stale_exchange_events=metrics.stale_exchange_events.load(Ordering::Relaxed),stale_local_events=metrics.stale_local_events.load(Ordering::Relaxed),stale_generation_events=metrics.stale_generation_events.load(Ordering::Relaxed),reconnects=metrics.reconnects.load(Ordering::Relaxed),queue_overflows=metrics.queue_overflows.load(Ordering::Relaxed),peak_rss_bytes=crate::resources::snapshot().map_or(0,|r|r.peak_rss_bytes),"L3 capture progress");continue;},
            _=async {if config.latency_probe_interval_ms==0 {std::future::pending::<()>().await;}else{tokio::time::sleep_until(probe).await;}}=>{
                diagnostics.operation="ping_trace";
                if let Some((seq,_,_))=outstanding.take(){diagnostics.ping_timeouts+=1;diagnostics.pending_ping=None;metrics.latency_trace.push(crate::latency::Sample::PingTimeout{generation,sequence:seq,offset_ns:crate::latency::ns(started.elapsed()),wall_ms:market::now_ms()})?;}
                sequence+=1;let payload=[generation.to_be_bytes(),sequence.to_be_bytes()].concat();
                metrics.latency_trace.push(crate::latency::Sample::PingSent{generation,sequence,offset_ns:crate::latency::ns(started.elapsed()),wall_ms:market::now_ms()})?;
                diagnostics.operation="send_ping";
                let sent=Instant::now();timeout(Duration::from_secs(2),socket.send(Message::Ping(payload.clone().into()))).await.map_err(|_|Error::from(MarketFailure::WriteTimeout))??;
                diagnostics.last_ping=Some(sent);diagnostics.pending_ping=Some((sequence,sent));
                outstanding=Some((sequence,payload,sent));probe=tokio::time::Instant::now()+period;continue;
            },
            frame=tokio::time::timeout_at(deadline,socket.next())=>match frame {
                Err(_)=>return Err(if ready {MarketFailure::IdleTimeout}else{MarketFailure::SnapshotTimeout}.into()),
                Ok(None)=>return Err(MarketFailure::EndOfStream.into()),
                Ok(Some(frame))=>frame?,
            }
        };
        diagnostics.observe_frame(&frame, Instant::now());
        last_activity = tokio::time::Instant::now();
        match frame {
            Message::Text(text) => {
                let received = Instant::now();
                diagnostics.text_started=Some(received);
                let received_ms = market::now_ms();
                diagnostics.operation = "decode_header";
                let header: Header = serde_json::from_str(&text)?;
                let data = header.channel.as_deref() == Some(kind.name());
                if data {
                    diagnostics.last_data = Some(received);
                    diagnostics.data_frames += 1;
                }
                // Authenticated control replies may echo subscription parameters.
                // Record only a minimal control envelope; data number tokens stay exact.
                let raw = if data {
                    compact_json(&text)
                } else {
                    let value:serde_json::Value=serde_json::from_str(&text)?;
                    crate::connection_diagnostics::control(&value,&config.symbols,generation,received_ms).to_string()
                };
                if let Some(r) = recorder {
                    diagnostics.operation = "record_frame";
                    r.push(Record::Message {
                        generation,
                        received_ms,
                        message: serde_json::value::RawValue::from_string(raw)?,
                        received_offset_ns: Some(crate::latency::ns(started.elapsed())),
                    })?;
                }
                metrics.messages.fetch_add(1, Ordering::Relaxed);
                diagnostics.operation = "validate_control";
                if header.success == Some(false) {
                    return Err(Error::Exchange("market-data subscription rejected (server details omitted to protect authentication)".into()));
                }
                if data {
                    diagnostics.operation = "apply_data";
                    processor.apply(
                        text.as_bytes(),
                        received_ms,
                        received,
                        generation,
                        metrics,
                        config.max_event_age_ms,
                        false,
                    )?;
                } else if header.method.as_deref() == Some("subscribe") {
                    diagnostics.operation = "decode_control";
                    let value: serde_json::Value = serde_json::from_str(&text)?;
                    if header.success == Some(true)
                        && value["result"]["channel"] == kind.name()
                        && let Some(symbol) = value["result"]["symbol"].as_str()
                    {
                        acknowledgements.insert(symbol.to_owned());
                    }
                } else if header.method.as_deref()==Some("pong") && config.l3_application_ping_interval_ms>0 {
                    let value:serde_json::Value=serde_json::from_str(&text)?;
                    if let Some((id,sent))=diagnostics.pending_application_ping
                        && value["req_id"].as_u64()==Some(id) {
                        diagnostics.pending_application_ping=None;
                        diagnostics.last_application_pong=Some(ApplicationPong {req_id:id,received_ms,
                            rtt_ns:crate::latency::ns(sent.elapsed()),server_time_in:crate::connection_diagnostics::timestamp(&value["time_in"]),
                            server_time_out:crate::connection_diagnostics::timestamp(&value["time_out"])});
                    }
                } else if !matches!(header.channel.as_deref(), Some("status" | "heartbeat")) {
                    return Err(Error::Protocol("unexpected L3 collection channel".into()));
                }
                if header.channel.as_deref() == Some("status") {
                    diagnostics.operation = "decode_control";
                    let value:serde_json::Value=serde_json::from_str(&text)?;
                    diagnostics.observe_status(&value,received_ms);
                    tracing::info!(feed=kind.name(),generation,status=?diagnostics.server_status_history.back(),"L3 server status");
                    market::decode(text.as_bytes())?;
                }
                if !ready
                    && match kind {
                        Feed::Book => processor.ready(),
                        Feed::Trades => config.symbols.iter().all(|s| acknowledgements.contains(s)),
                    }
                {
                    ready = true;
                    diagnostics.ready = true;
                    metrics
                        .market_sessions_ready
                        .fetch_add(1, Ordering::Relaxed);
                    metrics.market_ready.store(true, Ordering::Relaxed);
                    tracing::info!(feed = kind.name(), generation, "L3 capture feed ready");
                }
                let elapsed=crate::latency::ns(received.elapsed());
                diagnostics.max_text_processing_ns=diagnostics.max_text_processing_ns.max(elapsed);
                diagnostics.text_started=None;
                metrics.observe(elapsed);
            }
            Message::Pong(payload) => {
                if outstanding
                    .as_ref()
                    .is_some_and(|(_, expected, _)| expected.as_slice() == payload.as_ref())
                {
                    let (sequence, _, sent) = outstanding.take().unwrap();
                    diagnostics.pending_ping = None;
                    diagnostics.last_matching_pong = Some(Instant::now());
                    let elapsed_ns = crate::latency::ns(sent.elapsed());
                    diagnostics.last_ping_rtt_ns = Some(elapsed_ns);
                    diagnostics.operation = "pong_trace";
                    metrics
                        .latency_trace
                        .push(crate::latency::Sample::PingRtt {
                            generation,
                            sequence,
                            offset_ns: crate::latency::ns(started.elapsed()),
                            wall_ms: market::now_ms(),
                            elapsed_ns,
                            active_at_send: false,
                            active_at_receive: false,
                        })?;
                }
            }
            Message::Ping(payload) => {
                diagnostics.operation = "send_pong";
                timeout(Duration::from_secs(2), socket.send(Message::Pong(payload)))
                    .await
                    .map_err(|_| Error::from(MarketFailure::WriteTimeout))??;
            }
            Message::Close(_) => return Err(MarketFailure::PeerClose.into()),
            _ => return Err(Error::Protocol("unsupported market-data frame".into())),
        }
    }
    }.await;
    if result.is_err() {
        diagnostics.tcp_at_failure = Some(crate::tcp_diagnostics::sample(
            socket.get_ref().get_ref(),
            elapsed_ms(diagnostics.started.elapsed()),
        ));
        diagnostics.observe_context(
            diagnostics.tcp_at_failure.clone().unwrap(),
            None,
            recorder,
            metrics,
        );
    }
    result
}

/// Event-time integrity replay: preserve each stream's receipt order, don't
/// reapply live wall-clock freshness to historical records.
pub async fn replay(config: &Config, path: &Path, book: bool) -> Result<FeedReport> {
    use tokio::io::{AsyncBufReadExt, BufReader};
    let kind = if book { Feed::Book } else { Feed::Trades };
    let mut processor = Processor::new(config, kind)?;
    let metrics = Metrics::default();
    let mut active = None;
    let mut previous = 0;
    let mut last_ms = 0;
    let mut records = 0;
    let mut last_offset = None;
    let mut lines = BufReader::new(tokio::fs::File::open(path).await?).lines();
    while let Some(line) = lines.next_line().await? {
        let record: Record = serde_json::from_str(&line)?;
        records += 1;
        if record.time_ms() < last_ms {
            return Err(Error::Protocol(
                "L3 replay receipt time moved backwards".into(),
            ));
        }
        last_ms = record.time_ms();
        match record {
            Record::Connected { generation, .. } => {
                if active.is_some() || generation <= previous {
                    return Err(Error::Protocol("invalid replay generation".into()));
                }
                active = Some(generation);
                last_offset = None;
                previous = generation;
                processor.invalidate();
            }
            Record::Disconnected { generation, .. } => {
                if active != Some(generation) {
                    return Err(Error::Protocol("invalid replay disconnect".into()));
                }
                active = None;
                processor.invalidate();
            }
            Record::Message {
                generation,
                received_ms,
                message,
                received_offset_ns,
            } => {
                if active != Some(generation) {
                    return Err(Error::Protocol("replay message outside generation".into()));
                }
                if let Some(offset) = received_offset_ns {
                    if last_offset.is_some_and(|last| offset < last) {
                        return Err(Error::Protocol(
                            "L3 replay monotonic offset moved backwards".into(),
                        ));
                    }
                    last_offset = Some(offset);
                }
                let header: Header = serde_json::from_str(message.get())?;
                metrics.messages.fetch_add(1, Ordering::Relaxed);
                if header.success == Some(false) {
                    return Err(Error::Exchange("recorded subscription rejection".into()));
                }
                if header.channel.as_deref() == Some(kind.name()) {
                    processor.apply(
                        message.get().as_bytes(),
                        received_ms,
                        Instant::now(),
                        generation,
                        &metrics,
                        config.max_event_age_ms,
                        true,
                    )?;
                }
            }
        }
    }
    if records == 0 || active.is_some() {
        return Err(Error::Protocol("empty or unclosed L3 capture".into()));
    }
    metrics.recorded.store(records, Ordering::Relaxed);
    Ok(FeedReport {
        feed: kind.name(),
        events: processor.events,
        metrics: metrics.snapshot(),
        latency_trace: None,
        capture_path: Some(path.into()),
        peak_visible_orders: processor.peak_orders,
        failure_details: Vec::new(),
        failure_details_omitted: 0,
    })
}

#[cfg(test)]
mod diagnostic_tests {
    use super::*;

    #[test]
    fn rolling_context_evicts_old_samples_and_resets_window_maxima() {
        let mut diagnostics = SessionDiagnostics::new(Instant::now());
        let metrics = Metrics::default();
        for index in 0..200 {
            diagnostics.max_text_processing_ns = 42;
            diagnostics.observe_context(
                TcpSample {
                    session_elapsed_ms: index * 1000,
                    info: None,
                    unavailable_reason: Some("unsupported_platform"),
                    os_error: None,
                    kernel_receive_queue_bytes: None,
                    receive_queue_os_error: None,
                },
                Some(7),
                None,
                &metrics,
            );
            assert_eq!(diagnostics.max_text_processing_ns, 0);
        }
        assert!(diagnostics.recent_context.len() <= MAX_RECENT_CONTEXT);
        assert_eq!(
            diagnostics
                .recent_context
                .front()
                .unwrap()
                .session_elapsed_ms,
            139000
        );
        assert_eq!(
            diagnostics
                .recent_context
                .back()
                .unwrap()
                .max_text_processing_ns,
            42
        );
        assert!(diagnostics.recent_context_evicted > 0);
        for _ in 0..100 {
            diagnostics.observe_status(&json!({"data":[{"connection_id":42}]}), 0);
        }
        assert_eq!(diagnostics.server_status_history.len(), 16);
        assert_eq!(diagnostics.server_status_omitted, 84);
    }

    #[test]
    fn correlation_header_is_a_narrow_allow_list() {
        assert_eq!(
            validated_cf_ray("0123456789abcdef-SJC").as_deref(),
            Some("0123456789abcdef-SJC")
        );
        for rejected in [
            "secret-token-never-log",
            "0123456789abcdef-SJC extra",
            "0123456789abcdef-sjc",
            "0123456789abcdeg-SJC",
            "0123456789abcdef-\nXX",
        ] {
            assert_eq!(validated_cf_ray(rejected), None);
        }
    }

    #[tokio::test]
    async fn periodic_tcp_observation_is_throttled_and_bounded() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (_server, _) = listener.accept().await.unwrap();
        let mut diagnostics = SessionDiagnostics::new(Instant::now() - Duration::from_secs(6));
        assert!(diagnostics.sample_tcp_if_due(&client));
        let first = diagnostics
            .tcp_latest_sample
            .as_ref()
            .unwrap()
            .session_elapsed_ms;
        assert!(!diagnostics.sample_tcp_if_due(&client));
        assert_eq!(
            diagnostics
                .tcp_latest_sample
                .as_ref()
                .unwrap()
                .session_elapsed_ms,
            first
        );
    }

    #[test]
    fn failure_context_distinguishes_received_pongs_from_a_still_pending_probe() {
        let now = Instant::now();
        let mut diagnostics = SessionDiagnostics::new(now - Duration::from_secs(5));
        diagnostics.operation = "read_frame";
        diagnostics.observe_frame(
            &Message::Text("control".into()),
            now - Duration::from_secs(2),
        );
        diagnostics.last_data = Some(now - Duration::from_secs(3));
        diagnostics.last_ping = Some(now - Duration::from_millis(700));
        diagnostics.pending_ping = Some((7, now - Duration::from_millis(700)));
        diagnostics.observe_frame(
            &Message::Pong(vec![1].into()),
            now - Duration::from_millis(500),
        );
        let failure = diagnostics.failure(2, MarketFailure::EndOfStream, &Error::Disconnected, now);
        assert_eq!(failure.session_elapsed_ms, 5000);
        assert_eq!(failure.frames_received, 2);
        assert_eq!(failure.text_frames_received, 1);
        assert_eq!(failure.last_frame_kind, Some("pong"));
        assert_eq!(failure.last_text_age_ms, Some(2000));
        assert_eq!(failure.last_data_age_ms, Some(3000));
        assert_eq!(failure.last_pong_age_ms, Some(500));
        assert_eq!(failure.last_matching_pong_age_ms, None);
        assert_eq!(failure.last_ping_rtt_ns, None);
        assert_eq!(failure.pending_ping_sequence, Some(7));
        assert_eq!(failure.pending_ping_age_ms, Some(700));
    }

    #[test]
    fn retained_failure_history_is_bounded_and_reports_omitted_entries() {
        let diagnostics = SessionDiagnostics::new(Instant::now());
        let mut details = Vec::new();
        let mut omitted = 0;
        for generation in 1..=MAX_FAILURE_DETAILS as u64 + 3 {
            let failure = diagnostics.failure(
                generation,
                MarketFailure::EndOfStream,
                &Error::Disconnected,
                Instant::now(),
            );
            retain_failure(&mut details, &mut omitted, failure);
        }
        assert_eq!(details.len(), MAX_FAILURE_DETAILS);
        assert_eq!(details[0].generation, 1);
        assert_eq!(
            details.last().unwrap().generation,
            MAX_FAILURE_DETAILS as u64
        );
        assert_eq!(omitted, 3);
    }
}
