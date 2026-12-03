use crate::{
    config::Config,
    error::{Error, Result},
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
            let started = Instant::now();
            self.record(Record::Connected {
                generation,
                received_ms: market::now_ms(),
            })?;
            let result = self.connected(generation, started).await;
            // Invalidate queued market states immediately, before backoff or callbacks.
            self.epoch.fetch_add(1, Ordering::SeqCst);
            self.metrics.invalidations.fetch_add(1, Ordering::Relaxed);
            self.record(Record::Disconnected {
                generation,
                received_ms: market::now_ms(),
            })?;
            if self.stop.is_cancelled() {
                return Ok(());
            }
            match result {
                Err(Error::Exchange(e)) => return Err(Error::Exchange(e)),
                Err(Error::Task(e)) => return Err(Error::Task(e)),
                Err(e) => {
                    tracing::warn!(error = %e, generation, "market session lost; rebuilding books")
                }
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
            false,
        );
        let (mut socket, _) = tokio::select! {
            _ = self.stop.cancelled() => return Ok(()),
            result = timeout(Duration::from_millis(self.config.idle_timeout_ms), dial) => result.map_err(|_| Error::Disconnected)??,
        };
        let subscription = json!({"method":"subscribe","params":{"channel":"book","symbol":self.config.symbols,"depth":self.config.depth,"snapshot":true},"req_id":generation});
        timeout(
            Duration::from_millis(self.config.idle_timeout_ms),
            socket.send(Message::Text(subscription.to_string().into())),
        )
        .await
        .map_err(|_| Error::Disconnected)??;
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
            .map_err(|_| Error::Disconnected)??;
        }
        tracing::info!(generation, symbols = ?self.config.symbols, "subscribed to market data");
        let mut books = Books::new(&self.config.symbols, self.config.depth)?;
        let snapshot_deadline =
            Instant::now() + Duration::from_millis(self.config.snapshot_timeout_ms);
        loop {
            let deadline = if books.ready() {
                Instant::now() + Duration::from_millis(self.config.idle_timeout_ms)
            } else {
                snapshot_deadline
                    .min(Instant::now() + Duration::from_millis(self.config.idle_timeout_ms))
            };
            let frame = tokio::select! {
                _ = self.stop.cancelled() => {
                    self.epoch.fetch_add(1, Ordering::SeqCst);
                    let _ = timeout(Duration::from_secs(1), socket.close(None)).await;
                    return Ok(());
                }
                result = tokio::time::timeout_at(deadline, socket.next()) => result.map_err(|_| Error::Disconnected)?.ok_or(Error::Disconnected)??,
            };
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
                        .map_err(|_| Error::Disconnected)??;
                }
                Message::Pong(_) => {}
                Message::Close(_) => return Err(Error::Disconnected),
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
