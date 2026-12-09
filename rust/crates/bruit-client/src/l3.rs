//! Read-only L3 + public trades collection, separate connection lifecycles and captures.
//! No order submission, no inferred cancellation/fill labels, no historical reordering.
use crate::{
    config::Config,
    error::{Error, MarketFailure, Result},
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
    collections::HashMap,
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
}
#[derive(Serialize)]
pub struct Report {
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
    while !stop.is_cancelled() {
        generation += 1;
        processor.invalidate();
        metrics
            .market_sessions_started
            .fetch_add(1, Ordering::Relaxed);
        metrics.market_ready.store(false, Ordering::Relaxed);
        let started = Instant::now();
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
                let transport = error.transport_diagnostics();
                metrics.market_failure(reason);
                tracing::warn!(feed=kind.name(),failure_reason=%reason,error=%error,generation,
                    transport_kind=transport.kind,transport_detail=transport.detail,
                    io_kind=?transport.io_kind,os_error=transport.os_error,http_status=transport.http_status,
                    session_elapsed_ms=started.elapsed().as_millis().min(u64::MAX as u128) as u64,
                    "L3 collection session failed");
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
) -> Result<()> {
    let started = Instant::now();
    let token = if matches!(kind, Feed::Book) {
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
    let dial = tokio_tungstenite::connect_async_with_config(
        url,
        Some(WebSocketConfig::default().max_message_size(Some(64 * 1024 * 1024))),
        config.tcp_nodelay,
    );
    let (mut socket, _) = tokio::select! {_=stop.cancelled()=>return Ok(()),r=timeout(Duration::from_millis(config.idle_timeout_ms),dial)=>r.map_err(|_|Error::from(MarketFailure::ConnectTimeout))??};
    let mut params =
        json!({"channel":kind.name(),"symbol":config.symbols,"snapshot":matches!(kind,Feed::Book)});
    if let Some(token) = token {
        params["token"] = json!(token);
        params["depth"] = json!(config.depth);
    }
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
    let period = Duration::from_millis(config.latency_probe_interval_ms.max(1));
    let mut probe = tokio::time::Instant::now() + period;
    let mut sequence = 0u64;
    let mut outstanding: Option<(u64, Vec<u8>, Instant)> = None;
    loop {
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
            _=log.tick()=>{tracing::info!(feed=kind.name(),messages=metrics.messages.load(Ordering::Relaxed),events=processor.events,stale_events=metrics.stale_events.load(Ordering::Relaxed),stale_exchange_events=metrics.stale_exchange_events.load(Ordering::Relaxed),stale_local_events=metrics.stale_local_events.load(Ordering::Relaxed),stale_generation_events=metrics.stale_generation_events.load(Ordering::Relaxed),reconnects=metrics.reconnects.load(Ordering::Relaxed),queue_overflows=metrics.queue_overflows.load(Ordering::Relaxed),peak_rss_bytes=crate::resources::snapshot().map_or(0,|r|r.peak_rss_bytes),"L3 capture progress");continue;},
            _=async {if config.latency_probe_interval_ms==0 {std::future::pending::<()>().await;}else{tokio::time::sleep_until(probe).await;}}=>{
                if let Some((seq,_,_))=outstanding.take(){metrics.latency_trace.push(crate::latency::Sample::PingTimeout{generation,sequence:seq,offset_ns:crate::latency::ns(started.elapsed()),wall_ms:market::now_ms()})?;}
                sequence+=1;let payload=[generation.to_be_bytes(),sequence.to_be_bytes()].concat();
                metrics.latency_trace.push(crate::latency::Sample::PingSent{generation,sequence,offset_ns:crate::latency::ns(started.elapsed()),wall_ms:market::now_ms()})?;
                let sent=Instant::now();timeout(Duration::from_secs(2),socket.send(Message::Ping(payload.clone().into()))).await.map_err(|_|Error::from(MarketFailure::WriteTimeout))??;
                outstanding=Some((sequence,payload,sent));probe=tokio::time::Instant::now()+period;continue;
            },
            frame=tokio::time::timeout_at(deadline,socket.next())=>match frame {
                Err(_)=>return Err(if ready {MarketFailure::IdleTimeout}else{MarketFailure::SnapshotTimeout}.into()),
                Ok(None)=>return Err(MarketFailure::EndOfStream.into()),
                Ok(Some(frame))=>frame?,
            }
        };
        last_activity = tokio::time::Instant::now();
        match frame {
            Message::Text(text) => {
                let received = Instant::now();
                let received_ms = market::now_ms();
                let header: Header = serde_json::from_str(&text)?;
                let data = header.channel.as_deref() == Some(kind.name());
                // Authenticated control replies may echo subscription parameters.
                // Record only a minimal control envelope; data number tokens stay exact.
                let raw = if data {
                    compact_json(&text)
                } else {
                    json!({"channel":header.channel,"method":header.method,"success":header.success}).to_string()
                };
                if let Some(r) = recorder {
                    r.push(Record::Message {
                        generation,
                        received_ms,
                        message: serde_json::value::RawValue::from_string(raw)?,
                        received_offset_ns: Some(crate::latency::ns(started.elapsed())),
                    })?;
                }
                metrics.messages.fetch_add(1, Ordering::Relaxed);
                if header.success == Some(false) {
                    return Err(Error::Exchange("market-data subscription rejected (server details omitted to protect authentication)".into()));
                }
                if data {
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
                    let value: serde_json::Value = serde_json::from_str(&text)?;
                    if header.success == Some(true)
                        && value["result"]["channel"] == kind.name()
                        && let Some(symbol) = value["result"]["symbol"].as_str()
                    {
                        acknowledgements.insert(symbol.to_owned());
                    }
                } else if !matches!(header.channel.as_deref(), Some("status" | "heartbeat")) {
                    return Err(Error::Protocol("unexpected L3 collection channel".into()));
                }
                if header.channel.as_deref() == Some("status") {
                    market::decode(text.as_bytes())?;
                }
                if !ready
                    && match kind {
                        Feed::Book => processor.ready(),
                        Feed::Trades => config.symbols.iter().all(|s| acknowledgements.contains(s)),
                    }
                {
                    ready = true;
                    metrics
                        .market_sessions_ready
                        .fetch_add(1, Ordering::Relaxed);
                    metrics.market_ready.store(true, Ordering::Relaxed);
                    tracing::info!(feed = kind.name(), generation, "L3 capture feed ready");
                }
                metrics.observe(received.elapsed().as_nanos().min(u64::MAX as u128) as u64);
            }
            Message::Pong(payload) => {
                if outstanding
                    .as_ref()
                    .is_some_and(|(_, expected, _)| expected.as_slice() == payload.as_ref())
                {
                    let (sequence, _, sent) = outstanding.take().unwrap();
                    metrics
                        .latency_trace
                        .push(crate::latency::Sample::PingRtt {
                            generation,
                            sequence,
                            offset_ns: crate::latency::ns(started.elapsed()),
                            wall_ms: market::now_ms(),
                            elapsed_ns: crate::latency::ns(sent.elapsed()),
                            active_at_send: false,
                            active_at_receive: false,
                        })?;
                }
            }
            Message::Ping(payload) => {
                timeout(Duration::from_secs(2), socket.send(Message::Pong(payload)))
                    .await
                    .map_err(|_| Error::from(MarketFailure::WriteTimeout))??;
            }
            Message::Close(_) => return Err(MarketFailure::PeerClose.into()),
            _ => return Err(Error::Protocol("unsupported market-data frame".into())),
        }
    }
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
    })
}
