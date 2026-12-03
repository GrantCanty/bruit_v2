//! Public book-frame replay and explicit content/timing fidelity checks.
pub mod error;
use bruit_core::{
    book::Quote,
    capture::{self as recording, Record},
    market::{self, Books, Incoming},
};
use error::{Error, Result};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{BufRead, BufReader, Write},
    net::{TcpListener, TcpStream},
    path::Path,
    time::{Duration, Instant},
};
use tokio_tungstenite::tungstenite::{
    Message, accept,
    protocol::frame::{
        Frame as WebSocketFrame,
        coding::{Data, OpCode},
    },
};

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct LastQuote {
    pub bid: Quote,
    pub ask: Quote,
}
#[derive(Debug, Clone, Serialize)]
pub struct CaptureSummary {
    pub messages: usize,
    pub book_events: usize,
    pub symbols: Vec<String>,
    pub depth: usize,
    pub payload_sha256: String,
    pub timing_source: String,
    pub span_ns: u64,
    pub peak_messages_per_millisecond: usize,
    pub last_quotes: BTreeMap<String, LastQuote>,
}
pub struct Frame {
    pub offset_ns: u64,
    pub text: String,
}
pub struct Capture {
    pub frames: Vec<Frame>,
    pub summary: CaptureSummary,
}
impl Capture {
    pub fn load(path: &Path) -> Result<Self> {
        let file = std::fs::File::open(path)?;
        let mut frames = Vec::new();
        let mut active = None;
        let mut connected = false;
        let mut precise = None;
        let mut first_time = None;
        let mut previous = 0;
        let mut symbols = BTreeSet::new();
        let mut depths = BTreeSet::new();
        for (index, line) in BufReader::new(file).lines().enumerate() {
            let (record, framed) = recording::parse_with_format(&line?, index as u64 + 1)?;
            if !framed {
                return Err(Error::Protocol(
                    "network replay needs capture envelopes with arrival timing".into(),
                ));
            }
            match record {
                Record::Connected { generation, .. } => {
                    if connected {
                        return Err(Error::Protocol(
                            "saved replay currently requires a single connection generation".into(),
                        ));
                    }
                    connected = true;
                    active = Some(generation);
                }
                Record::Disconnected { generation, .. } => {
                    if active != Some(generation) {
                        return Err(Error::Protocol(
                            "capture disconnect generation mismatch".into(),
                        ));
                    }
                    active = None;
                }
                Record::Message {
                    generation,
                    received_ms,
                    message,
                    received_offset_ns,
                } => {
                    if active != Some(generation) {
                        return Err(Error::Protocol("capture message outside connection".into()));
                    }
                    let high_resolution = received_offset_ns.is_some();
                    if precise.is_some_and(|p| p != high_resolution) {
                        return Err(Error::Protocol("mixed timing precision in capture".into()));
                    }
                    precise = Some(high_resolution);
                    let time =
                        received_offset_ns.unwrap_or_else(|| received_ms.saturating_mul(1_000_000));
                    let origin = *first_time.get_or_insert(time);
                    if time < origin || time < previous {
                        return Err(Error::Protocol(
                            "capture arrival clock moved backwards".into(),
                        ));
                    }
                    previous = time;
                    if let Incoming::Book(decoded) = market::decode(message.get().as_bytes())? {
                        let event = &decoded.data[0];
                        symbols.insert(event.symbol.clone());
                        if decoded.kind == bruit_core::book::Kind::Snapshot {
                            depths.insert(event.bids.len().max(event.asks.len()));
                        }
                    } else if matches!(
                        market::decode(message.get().as_bytes())?,
                        Incoming::Trades(_) | Incoming::Candles(_)
                    ) {
                        return Err(Error::Protocol(
                            "replayer supports public book captures only".into(),
                        ));
                    }
                    frames.push(Frame {
                        offset_ns: time - origin,
                        text: message.get().into(),
                    });
                }
            }
        }
        if frames.is_empty() || symbols.is_empty() || depths.len() != 1 {
            return Err(Error::Protocol(
                "capture must include consistent-depth book snapshots".into(),
            ));
        }
        let depth = *depths.first().expect("one depth");
        let symbols: Vec<_> = symbols.into_iter().collect();
        let mut books = Books::new(&symbols, depth)?;
        let mut quotes = BTreeMap::new();
        let mut hash = Sha256::new();
        let mut book_events = 0;
        let mut buckets = BTreeMap::<u64, usize>::new();
        for frame in &frames {
            hash.update((frame.text.len() as u64).to_le_bytes());
            hash.update(frame.text.as_bytes());
            *buckets.entry(frame.offset_ns / 1_000_000).or_default() += 1;
            if let Incoming::Book(message) = market::decode(frame.text.as_bytes())? {
                let view = books.apply(message, 0, 1)?;
                quotes.insert(
                    view.symbol,
                    LastQuote {
                        bid: view.bid,
                        ask: view.ask,
                    },
                );
                book_events += 1;
            }
        }
        let summary = CaptureSummary {
            messages: frames.len(),
            book_events,
            symbols,
            depth,
            payload_sha256: format!("{:x}", hash.finalize()),
            timing_source: if precise == Some(true) {
                "monotonic_ns"
            } else {
                "legacy_wall_ms"
            }
            .into(),
            span_ns: frames.last().expect("frames").offset_ns,
            peak_messages_per_millisecond: buckets.values().copied().max().unwrap_or(0),
            last_quotes: quotes,
        };
        Ok(Self { frames, summary })
    }
}
#[derive(Debug, Default, Clone, Serialize)]
pub struct Distribution {
    pub samples: usize,
    pub p50_ns: u64,
    pub p95_ns: u64,
    pub p99_ns: u64,
    pub max_ns: u64,
}
impl Distribution {
    fn from_samples(mut values: Vec<u64>) -> Self {
        if values.is_empty() {
            return Self::default();
        }
        values.sort_unstable();
        let n = values.len();
        let q = |p: f64| values[((n as f64 * p).ceil() as usize).saturating_sub(1)];
        Self {
            samples: n,
            p50_ns: q(0.5),
            p95_ns: q(0.95),
            p99_ns: q(0.99),
            max_ns: values[n - 1],
        }
    }
}
#[derive(Debug, Serialize)]
pub struct Fidelity {
    pub payloads_and_order_match: bool,
    pub book_counts_match: bool,
    pub final_quotes_match: bool,
    pub reference: CaptureSummary,
    pub observed: CaptureSummary,
    pub arrival_phase_error_abs: Option<Distribution>,
    pub interarrival_error_abs: Option<Distribution>,
    pub last_arrival_drift_ns: Option<i128>,
}
pub fn compare(reference: &Capture, observed: &Capture) -> Fidelity {
    let identical = reference.summary.messages == observed.summary.messages
        && reference.summary.payload_sha256 == observed.summary.payload_sha256;
    let mut phase = Vec::new();
    let mut gaps = Vec::new();
    let mut last = None;
    if identical {
        for (i, (a, b)) in reference.frames.iter().zip(&observed.frames).enumerate() {
            phase.push(a.offset_ns.abs_diff(b.offset_ns));
            last = Some(b.offset_ns as i128 - a.offset_ns as i128);
            if i > 0 {
                let a_gap = a.offset_ns - reference.frames[i - 1].offset_ns;
                let b_gap = b.offset_ns - observed.frames[i - 1].offset_ns;
                gaps.push(a_gap.abs_diff(b_gap));
            }
        }
    }
    Fidelity {
        payloads_and_order_match: identical,
        book_counts_match: reference.summary.book_events == observed.summary.book_events,
        final_quotes_match: reference.summary.last_quotes == observed.summary.last_quotes,
        reference: reference.summary.clone(),
        observed: observed.summary.clone(),
        arrival_phase_error_abs: identical.then(|| Distribution::from_samples(phase)),
        interarrival_error_abs: identical.then(|| Distribution::from_samples(gaps)),
        last_arrival_drift_ns: last,
    }
}
#[derive(Debug, Clone, Copy, clap::ValueEnum, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Pace {
    Saved,
    Fixed,
    Burst,
    Fast,
}
pub struct ServeOptions {
    pub pace: Pace,
    pub interval_us: u64,
    pub burst_size: usize,
    pub burst_gap_ms: u64,
    pub spin_us: u64,
    pub busy_poll: bool,
    pub timeout_secs: u64,
    pub timing_trace: bool,
}
impl ServeOptions {
    pub fn schedule(&self, capture: &Capture) -> Result<Vec<u64>> {
        if self.timeout_secs == 0
            || self.interval_us == 0
            || self.burst_size == 0
            || self.burst_gap_ms == 0
        {
            return Err(Error::Config("pacing bounds must be positive".into()));
        }
        capture
            .frames
            .iter()
            .enumerate()
            .map(|(i, f)| match self.pace {
                Pace::Saved => Ok(f.offset_ns),
                Pace::Fast => Ok(0),
                Pace::Fixed => (i as u64)
                    .checked_mul(self.interval_us)
                    .and_then(|n| n.checked_mul(1000))
                    .ok_or_else(|| Error::Config("pacing overflow".into())),
                Pace::Burst => ((i / self.burst_size) as u64)
                    .checked_mul(self.burst_gap_ms)
                    .and_then(|n| n.checked_mul(1_000_000))
                    .ok_or_else(|| Error::Config("pacing overflow".into())),
            })
            .collect()
    }
}
#[derive(Debug, Serialize)]
pub struct ServeReport {
    pub mode: Pace,
    pub messages_sent: usize,
    pub planned_span_ns: u64,
    pub elapsed_send_ns: u64,
    pub send_start_lateness: Distribution,
    pub send_duration: Distribution,
    pub intersend_error_abs: Distribution,
    pub spin_us: u64,
    pub busy_poll: bool,
    pub preencoded_frames: bool,
    pub socket_writes: usize,
    /// Per-message send-start offsets, including identical offsets for a batched write.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub send_offsets_ns: Vec<u64>,
    pub source: CaptureSummary,
}
fn wait_until(deadline: Instant, spin: Duration) {
    while let Some(remaining) = deadline.checked_duration_since(Instant::now()) {
        if remaining > spin {
            std::thread::sleep(remaining - spin);
        } else {
            std::hint::spin_loop();
        }
    }
}
pub fn serve_once(
    listener: TcpListener,
    capture: &Capture,
    options: &ServeOptions,
) -> Result<ServeReport> {
    let schedule = options.schedule(capture)?;
    let (stream, _) = listener.accept()?;
    configure_stream(&stream, options.timeout_secs)?;
    let mut socket =
        accept(stream).map_err(|_| Error::Protocol("local WebSocket handshake failed".into()))?;
    let request = socket.read()?;
    let request: serde_json::Value = serde_json::from_str(request.to_text()?)?;
    let requested: BTreeSet<_> = request["params"]["symbol"]
        .as_array()
        .ok_or_else(|| Error::Protocol("missing subscription symbols".into()))?
        .iter()
        .filter_map(|s| s.as_str().map(str::to_owned))
        .collect();
    if request["method"] != "subscribe"
        || request["params"]["channel"] != "book"
        || request["params"]["depth"].as_u64() != Some(capture.summary.depth as u64)
        || requested != capture.summary.symbols.iter().cloned().collect()
    {
        return Err(Error::Protocol(
            "subscription must match the capture's book symbols/depth".into(),
        ));
    }
    // Encode known uncompressed server text frames before starting the clock.
    // Handshake/control frames still use tungstenite. This keeps allocation and
    // frame formatting out of the replay deadline path, without changing bytes.
    let mut encoded = Vec::new();
    let mut boundaries = Vec::with_capacity(capture.frames.len() + 1);
    boundaries.push(0);
    for frame in &capture.frames {
        let wire = WebSocketFrame::message(
            frame.text.as_bytes().to_vec(),
            OpCode::Data(Data::Text),
            true,
        );
        wire.format(&mut encoded)?;
        boundaries.push(encoded.len());
    }
    let spin = if options.busy_poll {
        Duration::MAX
    } else {
        Duration::from_micros(options.spin_us)
    };
    let mut lateness = Vec::with_capacity(schedule.len());
    let mut durations = Vec::with_capacity(schedule.len());
    let mut gaps = Vec::with_capacity(schedule.len());
    let mut previous = 0;
    let mut i = 0;
    let mut socket_writes = 0;
    let mut send_offsets_ns = if options.timing_trace {
        Vec::with_capacity(schedule.len())
    } else {
        Vec::new()
    };
    // Allocate all trace storage before starting the pacing clock.
    let epoch = Instant::now();
    while i < schedule.len() {
        let deadline = epoch
            .checked_add(Duration::from_nanos(schedule[i]))
            .ok_or_else(|| Error::Config("pacing deadline overflow".into()))?;
        wait_until(deadline, spin);
        let due = epoch.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        // Catch up frames whose deadlines have already passed in one write.
        // Never send a future frame early. Pre-encoded contiguous bytes retain
        // every WS boundary without allocation/copying in the deadline loop.
        let begin = i;
        while i < schedule.len() && schedule[i] <= due {
            i += 1;
        }
        let start = Instant::now();
        let actual = start.duration_since(epoch).as_nanos().min(u64::MAX as u128) as u64;
        socket
            .get_mut()
            .write_all(&encoded[boundaries[begin]..boundaries[i]])?;
        let duration = start.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        socket_writes += 1;
        durations.push(duration);
        for index in begin..i {
            lateness.push(actual.saturating_sub(schedule[index]));
            if options.timing_trace {
                send_offsets_ns.push(actual);
            }
            if index > 0 {
                gaps.push(
                    actual
                        .saturating_sub(previous)
                        .abs_diff(schedule[index] - schedule[index - 1]),
                );
            }
            previous = actual;
        }
    }
    let elapsed_send_ns = epoch.elapsed().as_nanos().min(u64::MAX as u128) as u64;
    // Hold open after EOF, allowing the client to drain and stop normally. No
    // additional text frames are invented: they would invalidate content fidelity.
    loop {
        match socket.read()? {
            Message::Close(_) => {
                let _ = socket.flush();
                break;
            }
            Message::Ping(data) => socket.send(Message::Pong(data))?,
            Message::Pong(_) => {}
            _ => {
                return Err(Error::Protocol(
                    "unexpected request after subscription".into(),
                ));
            }
        }
    }
    Ok(ServeReport {
        mode: options.pace,
        messages_sent: capture.frames.len(),
        planned_span_ns: *schedule.last().expect("frames"),
        elapsed_send_ns,
        send_start_lateness: Distribution::from_samples(lateness),
        send_duration: Distribution::from_samples(durations),
        intersend_error_abs: Distribution::from_samples(gaps),
        spin_us: options.spin_us,
        busy_poll: options.busy_poll,
        preencoded_frames: true,
        socket_writes,
        send_offsets_ns,
        source: capture.summary.clone(),
    })
}
fn configure_stream(stream: &TcpStream, timeout_secs: u64) -> Result<()> {
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(Duration::from_secs(timeout_secs)))?;
    stream.set_write_timeout(Some(Duration::from_secs(timeout_secs)))?;
    Ok(())
}

#[derive(Debug, Serialize)]
pub struct ReceiveReport {
    pub receiver: &'static str,
    pub messages_received: usize,
    pub payload_bytes: u64,
    pub received_offsets_ns: Vec<u64>,
}
/// A synchronous WebSocket sink: no JSON/book decoding, queue, metrics mutex,
/// payload copy/retention, or disk writes between text frames. WebSocket framing
/// and UTF-8 validation still happen inside tungstenite, as in the live client.
pub fn receive_minimal(
    address: std::net::SocketAddr,
    symbols: &[String],
    depth: usize,
    messages: usize,
    timeout_secs: u64,
) -> Result<ReceiveReport> {
    validate_receiver(address, symbols, depth, messages, timeout_secs)?;
    let mut offsets = Vec::with_capacity(messages);
    let stream = TcpStream::connect_timeout(&address, Duration::from_secs(timeout_secs))?;
    configure_stream(&stream, timeout_secs)?;
    let config = tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default()
        .max_message_size(Some(8 * 1024 * 1024));
    let (mut socket, _) = tokio_tungstenite::tungstenite::client::client_with_config(
        format!("ws://{address}"),
        stream,
        Some(config),
    )
    .map_err(|_| Error::Protocol("minimal receiver handshake failed".into()))?;
    let subscription = serde_json::json!({"method":"subscribe","params":{"channel":"book","symbol":symbols,"depth":depth,"snapshot":true},"req_id":1});
    socket.send(Message::Text(subscription.to_string().into()))?;
    let epoch = Instant::now();
    let mut payload_bytes = 0;
    while offsets.len() < messages {
        let frame = socket.read()?;
        let received = Instant::now();
        match frame {
            Message::Text(text) => {
                offsets.push(
                    received
                        .duration_since(epoch)
                        .as_nanos()
                        .min(u64::MAX as u128) as u64,
                );
                payload_bytes += text.len() as u64;
            }
            Message::Ping(_) => socket.flush()?, // tungstenite queues the pong.
            Message::Pong(_) => {}
            Message::Close(_) => {
                return Err(Error::Protocol(
                    "receiver closed before expected message count".into(),
                ));
            }
            _ => return Err(Error::Protocol("unsupported minimal receiver frame".into())),
        }
    }
    socket.close(None)?;
    Ok(ReceiveReport {
        receiver: "blocking_tungstenite_timestamp_only",
        messages_received: offsets.len(),
        payload_bytes,
        received_offsets_ns: offsets,
    })
}

fn validate_receiver(
    address: std::net::SocketAddr,
    symbols: &[String],
    depth: usize,
    messages: usize,
    timeout_secs: u64,
) -> Result<()> {
    if !address.ip().is_loopback()
        || messages == 0
        || messages > 1_000_000
        || timeout_secs == 0
        || symbols.is_empty()
        || ![10, 25, 100, 500, 1000].contains(&depth)
    {
        return Err(Error::Config("receiver requires loopback, 1..=1000000 messages, valid subscription and positive timeout".into()));
    }
    Ok(())
}

/// Timestamp-only Tokio sink. Matches the live session's async connection,
/// worker-task placement (CLI), frame-size limit, cancellation select and idle
/// timeout pattern, without JSON/book work, queues, metrics or payload recording.
pub async fn receive_minimal_tokio(
    address: std::net::SocketAddr,
    symbols: &[String],
    depth: usize,
    messages: usize,
    timeout_secs: u64,
) -> Result<ReceiveReport> {
    use futures_util::{SinkExt, StreamExt};
    use tokio::time::{Instant, timeout, timeout_at};
    let idle = Duration::from_secs(timeout_secs);
    validate_receiver(address, symbols, depth, messages, timeout_secs)?;
    let mut offsets = Vec::with_capacity(messages);
    let config = tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default()
        .max_message_size(Some(8 * 1024 * 1024));
    let (mut socket, _) = timeout(
        idle,
        tokio_tungstenite::connect_async_with_config(
            format!("ws://{address}"),
            Some(config),
            false,
        ),
    )
    .await
    .map_err(|_| Error::Disconnected)??;
    let subscription = serde_json::json!({"method":"subscribe","params":{"channel":"book","symbol":symbols,"depth":depth,"snapshot":true},"req_id":1});
    timeout(
        idle,
        socket.send(Message::Text(subscription.to_string().into())),
    )
    .await
    .map_err(|_| Error::Disconnected)??;
    let stop = tokio_util::sync::CancellationToken::new();
    let epoch = Instant::now();
    let mut payload_bytes = 0;
    while offsets.len() < messages {
        let deadline = Instant::now() + idle;
        let frame = tokio::select! {
            _ = stop.cancelled() => return Err(Error::Disconnected),
            result = timeout_at(deadline, socket.next()) => result.map_err(|_| Error::Disconnected)?.ok_or(Error::Disconnected)??,
        };
        let received = Instant::now();
        match frame {
            Message::Text(text) => {
                offsets.push(
                    received
                        .duration_since(epoch)
                        .as_nanos()
                        .min(u64::MAX as u128) as u64,
                );
                payload_bytes += text.len() as u64;
            }
            Message::Ping(data) => {
                timeout(Duration::from_secs(2), socket.send(Message::Pong(data)))
                    .await
                    .map_err(|_| Error::Disconnected)??;
            }
            Message::Pong(_) => {}
            Message::Close(_) => {
                return Err(Error::Protocol(
                    "Tokio receiver closed before expected message count".into(),
                ));
            }
            _ => return Err(Error::Protocol("unsupported Tokio receiver frame".into())),
        }
    }
    timeout(Duration::from_secs(1), socket.close(None))
        .await
        .map_err(|_| Error::Disconnected)??;
    Ok(ReceiveReport {
        receiver: "tokio_tungstenite_timestamp_only",
        messages_received: offsets.len(),
        payload_bytes,
        received_offsets_ns: offsets,
    })
}
