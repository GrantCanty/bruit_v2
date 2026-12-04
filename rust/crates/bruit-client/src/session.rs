use crate::{
    config::Config,
    error::{Error, MarketFailure, Result},
    market::{self, Books, Incoming, MarketView},
    metrics::Metrics,
    recording::{Record, Recorder},
};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::mpsc,
    time::{Instant, timeout},
};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, protocol::WebSocketConfig},
};
use tokio_util::sync::CancellationToken;

pub type Epoch = Arc<AtomicU64>;
pub struct Session {
    config: Config,
    metrics: Arc<Metrics>,
    epoch: Epoch,
    output: mpsc::Sender<MarketView>,
    recorder: Option<Recorder>,
    stop: CancellationToken,
}
impl Session {
    pub fn new(
        config: Config,
        metrics: Arc<Metrics>,
        epoch: Epoch,
        output: mpsc::Sender<MarketView>,
        recorder: Option<Recorder>,
        stop: CancellationToken,
    ) -> Self {
        metrics.enable_arrival_trace(config.arrival_trace_capacity);
        metrics.enable_stage_trace(config.stage_trace_capacity);
        metrics.latency_trace.enable(config.latency_trace_capacity);
        Self {
            config,
            metrics,
            epoch,
            output,
            recorder,
            stop,
        }
    }
    fn record(&self, record: Record) -> Result<()> {
        if let Some(r) = &self.recorder {
            r.push(record)?;
        }
        Ok(())
    }
    pub async fn run(self) -> Result<()> {
        let mut attempt = 0u32;
        loop {
            if self.stop.is_cancelled() {
                return Ok(());
            }
            let generation = self.epoch.fetch_add(1, Ordering::SeqCst) + 1;
            self.metrics
                .market_sessions_started
                .fetch_add(1, Ordering::Relaxed);
            self.metrics.market_ready.store(false, Ordering::Relaxed);
            let started = Instant::now();
            self.record(Record::Connected {
                generation,
                received_ms: market::now_ms(),
            })?;
            let result = self.connected(generation, started).await;
            // Invalidate queued market states immediately, before backoff or callbacks.
            self.epoch.fetch_add(1, Ordering::SeqCst);
            self.metrics.invalidations.fetch_add(1, Ordering::Relaxed);
            self.metrics.market_ready.store(false, Ordering::Relaxed);
            self.record(Record::Disconnected {
                generation,
                received_ms: market::now_ms(),
            })?;
            if self.stop.is_cancelled() {
                return Ok(());
            }
            if let Err(error) = &result {
                let reason = error.market_failure();
                self.metrics.market_failure(reason);
                tracing::warn!(failure_reason = %reason, error = %error, generation, "market session failure");
            }
            match result {
                Err(Error::Exchange(e)) => return Err(Error::Exchange(e)),
                Err(Error::Task(e)) => return Err(Error::Task(e)),
                Err(_) => {}
                Ok(()) => return Ok(()),
            }
            if started.elapsed() > Duration::from_secs(60) {
                attempt = 0;
            }
            let delay = backoff_ms(&self.config, attempt, market::now_ms());
            attempt = attempt.saturating_add(1);
            self.metrics.reconnects.fetch_add(1, Ordering::Relaxed);
            tokio::select! { _ = self.stop.cancelled() => return Ok(()), _ = tokio::time::sleep(Duration::from_millis(delay)) => {} }
        }
    }
    async fn connected(&self, generation: u64, generation_started: Instant) -> Result<()> {
        let ws_config = WebSocketConfig::default().max_message_size(Some(8 * 1024 * 1024));
        let dial = tokio_tungstenite::connect_async_with_config(
            &self.config.websocket_url,
            Some(ws_config),
            self.config.tcp_nodelay,
        );
        let (mut socket, _) = tokio::select! {
            _ = self.stop.cancelled() => return Ok(()),
            result = timeout(Duration::from_millis(self.config.idle_timeout_ms), dial) => result.map_err(|_| Error::from(MarketFailure::ConnectTimeout))??,
        };
        let probing = self.config.latency_trace_capacity > 0;
        if probing {
            self.metrics
                .latency_trace
                .push(crate::latency::Sample::Connected {
                    generation,
                    elapsed_ns: crate::latency::ns(generation_started.elapsed()),
                })?;
        }
        let subscription_started_wall_ms = market::now_ms();
        let subscription_started = Instant::now();
        let subscription = json!({"method":"subscribe","params":{"channel":"book","symbol":self.config.symbols,"depth":self.config.depth,"snapshot":true},"req_id":generation});
        timeout(
            Duration::from_millis(self.config.idle_timeout_ms),
            socket.send(Message::Text(subscription.to_string().into())),
        )
        .await
        .map_err(|_| Error::from(MarketFailure::SubscriptionTimeout))??;
        if probing {
            self.metrics
                .latency_trace
                .push(crate::latency::Sample::SubscriptionSent {
                    generation,
                    started_wall_ms: subscription_started_wall_ms,
                    elapsed_ns: crate::latency::ns(subscription_started.elapsed()),
                })?;
        }
        for channel in [
            self.config.trades.then_some("trade"),
            self.config.candle_interval.map(|_| "ohlc"),
        ]
        .into_iter()
        .flatten()
        {
            let mut params =
                json!({"channel":channel,"symbol":self.config.symbols,"snapshot":true});
            if channel == "ohlc" {
                params["interval"] = json!(self.config.candle_interval);
            }
            timeout(
                Duration::from_millis(self.config.idle_timeout_ms),
                socket.send(Message::Text(
                    json!({"method":"subscribe","params":params})
                        .to_string()
                        .into(),
                )),
            )
            .await
            .map_err(|_| Error::from(MarketFailure::SubscriptionTimeout))??;
        }
        tracing::info!(generation, symbols = ?self.config.symbols, "subscribed to market data");
        let mut books = Books::new(&self.config.symbols, self.config.depth)?;
        let snapshot_deadline =
            Instant::now() + Duration::from_millis(self.config.snapshot_timeout_ms);
        let mut last_activity = Instant::now();
        let mut first_books = std::collections::HashSet::new();
        let mut ready_reported = false;
        let probe_period = Duration::from_millis(self.config.latency_probe_interval_ms.max(1));
        let mut next_probe = Instant::now() + probe_period;
        let mut probe_sequence = 0u64;
        let mut outstanding: Option<(u64, Vec<u8>, Instant, bool)> = None;
        loop {
            let idle_deadline = last_activity + Duration::from_millis(self.config.idle_timeout_ms);
            let (deadline, deadline_reason) =
                if !books.ready() && snapshot_deadline <= idle_deadline {
                    (snapshot_deadline, MarketFailure::SnapshotTimeout)
                } else {
                    (idle_deadline, MarketFailure::IdleTimeout)
                };
            let frame = tokio::select! {
                _ = self.stop.cancelled() => {
                    if let Some((sequence, _, _, _)) = outstanding.take() { self.metrics.latency_trace.push(crate::latency::Sample::PingCancelled { generation, sequence, offset_ns: crate::latency::ns(generation_started.elapsed()), wall_ms: market::now_ms() })?; }
                    self.epoch.fetch_add(1, Ordering::SeqCst);
                    let _ = timeout(Duration::from_secs(1), socket.close(None)).await;
                    return Ok(());
                }
                _ = async { if self.config.latency_probe_interval_ms == 0 { std::future::pending::<()>().await; } else { tokio::time::sleep_until(next_probe).await; } } => {
                    if let Some((sequence, _, _, _)) = outstanding.take() { self.metrics.latency_trace.push(crate::latency::Sample::PingTimeout { generation, sequence, offset_ns: crate::latency::ns(generation_started.elapsed()), wall_ms: market::now_ms() })?; }
                    probe_sequence += 1;
                    let payload = [generation.to_be_bytes(), probe_sequence.to_be_bytes()].concat();
                    self.metrics.latency_trace.push(crate::latency::Sample::PingSent { generation, sequence: probe_sequence, offset_ns: crate::latency::ns(generation_started.elapsed()), wall_ms: market::now_ms() })?;
                    let sent = Instant::now();
                    timeout(Duration::from_secs(2), socket.send(Message::Ping(payload.clone().into()))).await.map_err(|_| Error::from(MarketFailure::WriteTimeout))??;
                    outstanding = Some((probe_sequence, payload, sent, self.metrics.polling_active.load(Ordering::Relaxed)));
                    next_probe = Instant::now() + probe_period;
                    continue;
                }
                result = tokio::time::timeout_at(deadline, socket.next()) => match result {
                    Err(_) => return Err(deadline_reason.into()),
                    Ok(None) => return Err(MarketFailure::EndOfStream.into()),
                    Ok(Some(frame)) => frame?,
                },
            };
            last_activity = Instant::now();
            match frame {
                Message::Text(text) => {
                    let started = Instant::now();
                    let received_ms = market::now_ms();
                    let frame_id = self.metrics.messages.fetch_add(1, Ordering::Relaxed) + 1;
                    if self.config.arrival_trace_capacity > 0 {
                        self.metrics.trace_arrival(
                            generation,
                            started
                                .duration_since(generation_started)
                                .as_nanos()
                                .min(u64::MAX as u128) as u64,
                        )?;
                    }
                    if self.recorder.is_some() {
                        self.record(Record::Message {
                            generation,
                            received_ms,
                            message: serde_json::value::RawValue::from_string(text.to_string())?,
                            received_offset_ns: Some(
                                started
                                    .duration_since(generation_started)
                                    .as_nanos()
                                    .min(u64::MAX as u128) as u64,
                            ),
                        })?;
                    }
                    let tracing = self.config.stage_trace_capacity > 0;
                    let decode_started = tracing.then(std::time::Instant::now);
                    let decoded = market::decode(text.as_bytes())?;
                    let decoded_at = tracing.then(std::time::Instant::now);
                    match decoded {
                        Incoming::Book(message) => {
                            let mut view = books.apply(message, received_ms, generation)?;
                            let applied = tracing.then(std::time::Instant::now);
                            view.received_at = started.into_std();
                            if probing && !ready_reported && first_books.insert(view.symbol.clone())
                            {
                                self.metrics.latency_trace.push(
                                    crate::latency::Sample::FirstBook {
                                        generation,
                                        symbol: view.symbol.clone(),
                                        elapsed_ns: crate::latency::ns(
                                            subscription_started.elapsed(),
                                        ),
                                    },
                                )?;
                            }
                            if !ready_reported && books.ready() {
                                ready_reported = true;
                                self.metrics
                                    .market_sessions_ready
                                    .fetch_add(1, Ordering::Relaxed);
                                self.metrics.market_ready.store(true, Ordering::Relaxed);
                                tracing::info!(
                                    generation,
                                    ready_elapsed_ns =
                                        crate::latency::ns(subscription_started.elapsed()),
                                    "all configured books validated"
                                );
                                if probing {
                                    self.metrics.latency_trace.push(
                                        crate::latency::Sample::BooksReady {
                                            generation,
                                            elapsed_ns: crate::latency::ns(
                                                subscription_started.elapsed(),
                                            ),
                                        },
                                    )?;
                                }
                            }
                            self.metrics.book_updates.fetch_add(1, Ordering::Relaxed);
                            if let (Some(decode_started), Some(decoded), Some(applied)) =
                                (decode_started, decoded_at, applied)
                            {
                                view.stages = Some(crate::metrics::StageTiming {
                                    frame_id,
                                    decode_started,
                                    decoded,
                                    applied,
                                    publishing: std::time::Instant::now(),
                                });
                            }
                            match self.output.try_send(view) {
                                Ok(()) => {}
                                Err(mpsc::error::TrySendError::Full(_)) => {
                                    self.metrics.queue_overflows.fetch_add(1, Ordering::Relaxed);
                                    return Err(Error::Overloaded);
                                }
                                Err(mpsc::error::TrySendError::Closed(_)) => return Ok(()),
                            }
                        }
                        Incoming::Trades(trades) => {
                            self.metrics
                                .trades
                                .fetch_add(trades.len() as u64, Ordering::Relaxed);
                        }
                        Incoming::Candles(candles) => {
                            self.metrics
                                .candles
                                .fetch_add(candles.len() as u64, Ordering::Relaxed);
                        }
                        Incoming::Control => {}
                    }
                    self.metrics
                        .observe(started.elapsed().as_nanos().min(u64::MAX as u128) as u64);
                    // A socket may return a long buffered burst without Pending.
                    // Give downstream tasks a poll after publishing each frame.
                    if self.config.busy_poll {
                        crate::runtime::yield_local().await;
                    } else {
                        tokio::task::yield_now().await;
                    }
                }
                Message::Ping(data) => {
                    timeout(Duration::from_secs(2), socket.send(Message::Pong(data)))
                        .await
                        .map_err(|_| Error::from(MarketFailure::WriteTimeout))??;
                }
                Message::Pong(data) => {
                    if outstanding
                        .as_ref()
                        .is_some_and(|(_, payload, _, _)| payload.as_slice() == data.as_ref())
                    {
                        let (sequence, _, sent, active_at_send) =
                            outstanding.take().expect("matched probe");
                        self.metrics
                            .latency_trace
                            .push(crate::latency::Sample::PingRtt {
                                offset_ns: crate::latency::ns(generation_started.elapsed()),
                                wall_ms: market::now_ms(),
                                active_at_send,
                                active_at_receive: self
                                    .metrics
                                    .polling_active
                                    .load(Ordering::Relaxed),
                                generation,
                                sequence,
                                elapsed_ns: crate::latency::ns(sent.elapsed()),
                            })?;
                    }
                }
                Message::Close(_) => return Err(MarketFailure::PeerClose.into()),
                _ => return Err(Error::Protocol("unsupported market frame".into())),
            }
        }
    }
}
pub fn backoff_ms(config: &Config, attempt: u32, jitter_seed: u64) -> u64 {
    let base = config
        .reconnect_min_ms
        .saturating_mul(1u64 << attempt.min(20))
        .min(config.reconnect_max_ms);
    // Bounded positive jitter prevents synchronized reconnects, without exceeding cap.
    base.saturating_add(jitter_seed % (base / 4 + 1))
        .min(config.reconnect_max_ms)
}

/// Private execution feed is supervised independently. Losing it closes the live
/// execution gate; consumers must reconcile REST account state before submission.
pub async fn private_feed(
    rest: Arc<crate::rest::RestClient>,
    url: String,
    ready: Arc<AtomicU64>,
    stop: CancellationToken,
) -> Result<()> {
    loop {
        ready.store(0, Ordering::SeqCst);
        if stop.is_cancelled() {
            return Ok(());
        }
        let result = private_connection(&rest, &url, &ready, &stop).await;
        ready.store(0, Ordering::SeqCst);
        if stop.is_cancelled() {
            return Ok(());
        }
        if let Err(e) = result {
            tracing::warn!(error = %e, "private feed disconnected; execution paused");
        }
        tokio::select! { _ = stop.cancelled() => return Ok(()), _ = tokio::time::sleep(Duration::from_secs(5)) => {} }
    }
}
async fn private_connection(
    rest: &crate::rest::RestClient,
    url: &str,
    ready: &AtomicU64,
    stop: &CancellationToken,
) -> Result<()> {
    let token = rest.private("GetWebSocketsToken", vec![]).await?;
    let token = token["token"]
        .as_str()
        .ok_or_else(|| Error::Protocol("missing websocket token".into()))?;
    let (mut socket, _) = timeout(Duration::from_secs(10), connect_async(url))
        .await
        .map_err(|_| Error::Disconnected)??;
    socket.send(Message::Text(json!({"method":"subscribe","params":{"channel":"executions","token":token,"snap_orders":true,"snap_trades":true},"req_id":1}).to_string().into())).await?;
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut sequence = None;
    loop {
        let next_deadline = if ready.load(Ordering::SeqCst) == 0 {
            deadline
        } else {
            Instant::now() + Duration::from_secs(15)
        };
        let frame = tokio::select! {
            _ = stop.cancelled() => { ready.store(0, Ordering::SeqCst); let _ = timeout(Duration::from_secs(1),socket.close(None)).await; return Ok(()); },
            r = tokio::time::timeout_at(next_deadline, socket.next()) => r.map_err(|_| Error::Disconnected)?.ok_or(Error::Disconnected)??,
        };
        match frame {
            Message::Text(text) => {
                let v: serde_json::Value = serde_json::from_str(&text)?;
                if v["success"] == false {
                    return Err(Error::Exchange("private subscription rejected".into()));
                }
                if v["channel"] == "status"
                    && v["data"][0]["system"]
                        .as_str()
                        .is_some_and(|s| s != "online")
                {
                    return Err(Error::Disconnected);
                }
                if v["channel"] == "executions" {
                    let seq = v["sequence"]
                        .as_u64()
                        .ok_or_else(|| Error::Protocol("missing execution sequence".into()))?;
                    if v["type"] == "snapshot" {
                        sequence = Some(seq);
                        ready.store(market::now_ms().max(1), Ordering::SeqCst);
                    } else {
                        if sequence.is_none_or(|old| seq != old + 1) {
                            return Err(Error::Protocol("execution sequence gap".into()));
                        }
                        sequence = Some(seq);
                    }
                    // No raw execution bodies or tokens in logs. REST is the source
                    // of truth for positions and order settlement before further orders.
                    tracing::debug!(sequence = seq, "received account executions");
                }
            }
            Message::Ping(data) => {
                socket.send(Message::Pong(data)).await?;
            }
            Message::Pong(_) => {}
            Message::Close(_) => return Err(Error::Disconnected),
            _ => return Err(Error::Protocol("unsupported private frame".into())),
        }
    }
}
