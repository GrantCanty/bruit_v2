use crate::{
    config::Config,
    error::{Error, Result},
    execution::PaperBroker,
    live::LiveBroker,
    market::{Books, Incoming, MarketView},
    metrics::Metrics,
    recording::{self, Record, Recorder},
    rest::{Credentials, RestClient},
    session::{self, Session},
    strategy::{Imbalance, Strategy},
};
use serde::Serialize;
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{sync::mpsc, task::JoinHandle};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Collect,
    Paper,
    Live,
}
#[derive(Serialize)]
pub struct Report {
    pub mode: String,
    pub events: u64,
    pub events_by_symbol: std::collections::BTreeMap<String, u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub equity: Option<rust_decimal::Decimal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pnl: Option<rust_decimal::Decimal>,
    pub rejected_orders: u64,
    pub canceled_orders: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub portfolio: Option<crate::execution::Portfolio>,
    pub metrics: crate::metrics::Snapshot,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paper_account_resumed: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub process_resources: Option<crate::resources::ProcessResources>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub arrival_trace: Option<Vec<crate::metrics::Arrival>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stage_trace: Option<Vec<crate::metrics::StageSample>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latency_trace: Option<Vec<crate::latency::Sample>>,
}
struct Engine {
    strategy: Imbalance,
    paper_store: Option<crate::paper_store::PaperStore>,
    paper_resumed: bool,
    paper_seen: std::collections::BTreeSet<String>,
    required_symbols: usize,
    paper: PaperBroker,
    mode: Mode,
    events: u64,
    events_by_symbol: std::collections::BTreeMap<String, u64>,
    metrics: Arc<Metrics>,
    generation: Option<u64>,
}
impl Engine {
    fn new(config: &Config, mode: Mode, metrics: Arc<Metrics>) -> Self {
        Self {
            strategy: Imbalance::new(config.strategy.clone()),
            paper_store: None,
            paper_resumed: false,
            paper_seen: Default::default(),
            required_symbols: config.symbols.len(),
            paper: PaperBroker::new(config.risk.clone(), config.simulation.clone()),
            mode,
            events: 0,
            events_by_symbol: std::collections::BTreeMap::new(),
            metrics,
            generation: None,
        }
    }
    fn restore_paper(&mut self, config: &Config) -> Result<()> {
        if self.mode == Mode::Paper
            && let Some(path) = &config.simulation.state_path
        {
            let (store, restored) = crate::paper_store::PaperStore::open(path, config)?;
            if let Some((mut broker, strategy)) = restored {
                // A restart is a market-data gap. Never fill old IOC intentions.
                broker.cancel_pending();
                self.paper = broker;
                self.strategy = strategy;
                self.paper_resumed = true;
            }
            self.paper_store = Some(store);
            self.checkpoint()?;
        }
        Ok(())
    }
    fn checkpoint(&mut self) -> Result<()> {
        if let Some(store) = &mut self.paper_store {
            store.save(&self.paper, &self.strategy)?;
        }
        Ok(())
    }
    fn process(&mut self, view: &MarketView) -> Result<()> {
        self.events += 1;
        *self
            .events_by_symbol
            .entry(view.symbol.clone())
            .or_default() += 1;
        if self.generation.is_some_and(|g| g != view.generation) {
            self.paper.cancel_pending();
            self.paper_seen.clear();
        }
        self.generation = Some(view.generation);
        if self.mode != Mode::Paper {
            return Ok(());
        }
        self.paper_seen.insert(view.symbol.clone());
        if let Some(fill) = self.paper.on_market(view)? {
            self.metrics.fills.fetch_add(1, Ordering::Relaxed);
            tracing::debug!(?fill, "simulated fill");
        }
        if (!self.paper_resumed || self.paper_seen.len() == self.required_symbols)
            && !self.paper.has_pending(&view.symbol)
            && let Some(intent) = self
                .strategy
                .on_market(view, self.paper.portfolio.position(&view.symbol))
            && let Err(e) = self.paper.submit(intent, view)
        {
            self.metrics.rejected_orders.fetch_add(1, Ordering::Relaxed);
            tracing::debug!(error=%e,"simulated order rejected");
        }
        self.checkpoint()?;
        Ok(())
    }
    fn report(mut self) -> Report {
        self.paper.cancel_pending();
        Report {
            mode: format!("{:?}", self.mode).to_lowercase(),
            events: self.events,
            events_by_symbol: self.events_by_symbol,
            equity: (self.mode != Mode::Collect).then(|| self.paper.portfolio.equity()),
            pnl: (self.mode != Mode::Collect).then(|| self.paper.portfolio.pnl()),
            rejected_orders: self.paper.rejected,
            canceled_orders: self.paper.canceled,
            portfolio: (self.mode != Mode::Collect).then_some(self.paper.portfolio),
            metrics: self.metrics.snapshot(),
            paper_account_resumed: self.paper_store.as_ref().map(|_| self.paper_resumed),
            process_resources: crate::resources::snapshot(),
            arrival_trace: self.metrics.take_arrival_trace(),
            stage_trace: self.metrics.take_stage_trace(),
            latency_trace: self.metrics.latency_trace.take(),
        }
    }
}
/// Deterministic, event-time replay. No networking, wall-clock sleeps, or lookahead.
pub async fn replay(config: &Config, path: &Path) -> Result<Report> {
    config.validate()?;
    let metrics = Arc::new(Metrics::default());
    let mut engine = Engine::new(config, Mode::Paper, metrics.clone());
    let mut books = Books::new(&config.symbols, config.depth)?;
    let mut lines = recording::open(path).await?;
    let mut index = 0u64;
    let mut last_time = 0;
    let mut active_generation = None;
    let mut recovery_error = None;
    let mut framed_format = None;
    let mut last_generation = None;
    while let Some(line) = lines.next_line().await? {
        index += 1;
        if line.trim().is_empty() {
            return Err(Error::Protocol(format!(
                "empty replay record on line {index}"
            )));
        }
        let (record, framed) = recording::parse_with_format(&line, index)?;
        if framed_format.is_some_and(|old| old != framed) {
            return Err(Error::Protocol(
                "cannot mix raw messages and capture envelopes".into(),
            ));
        }
        framed_format = Some(framed);
        if record.time_ms() < last_time {
            return Err(Error::Protocol(format!(
                "replay timestamps moved backwards on line {index}"
            )));
        }
        last_time = record.time_ms();
        match record {
            Record::Connected { generation, .. } => {
                if active_generation.is_some()
                    || last_generation.is_some_and(|old| generation <= old)
                {
                    return Err(Error::Protocol(
                        "invalid replay connection generation".into(),
                    ));
                }
                last_generation = Some(generation);
                books.invalidate();
                engine.paper.cancel_pending();
                active_generation = Some(generation);
                recovery_error = None;
            }
            Record::Disconnected { generation, .. } => {
                if active_generation != Some(generation) {
                    return Err(Error::Protocol(
                        "replay disconnect generation mismatch".into(),
                    ));
                }
                books.invalidate();
                engine.paper.cancel_pending();
                active_generation = None;
                metrics.invalidations.fetch_add(1, Ordering::Relaxed);
            }
            Record::Message {
                generation,
                received_ms,
                message,
                ..
            } => {
                if let Some(error) = recovery_error.take() {
                    return Err(error);
                }
                if (framed && active_generation != Some(generation))
                    || active_generation.is_some_and(|g| g != generation)
                {
                    return Err(Error::Protocol(
                        "message outside its connected replay generation".into(),
                    ));
                }
                // Raw fixtures have no lifecycle records; captures must have them.
                active_generation = Some(generation);
                metrics.messages.fetch_add(1, Ordering::Relaxed);
                let start = std::time::Instant::now();
                match crate::market::decode(message.get().as_bytes())? {
                    Incoming::Book(message) => {
                        match books.apply(message, received_ms, generation) {
                            Ok(view) => {
                                metrics.book_updates.fetch_add(1, Ordering::Relaxed);
                                engine.process(&view)?;
                            }
                            Err(error) => {
                                books.invalidate();
                                engine.paper.cancel_pending();
                                recovery_error = Some(error.into());
                            }
                        }
                    }
                    Incoming::Trades(trades) => {
                        metrics
                            .trades
                            .fetch_add(trades.len() as u64, Ordering::Relaxed);
                    }
                    Incoming::Candles(candles) => {
                        metrics
                            .candles
                            .fetch_add(candles.len() as u64, Ordering::Relaxed);
                    }
                    Incoming::Control => {}
                }
                metrics.observe(start.elapsed().as_nanos().min(u64::MAX as u128) as u64);
            }
        }
    }
    if let Some(error) = recovery_error {
        return Err(error);
    }
    if index == 0 {
        return Err(Error::Protocol("replay input is empty".into()));
    }
    engine.paper.cancel_pending();
    engine.checkpoint()?;
    let mut report = engine.report();
    report.mode = "replay".into();
    Ok(report)
}
async fn task_result(task: &mut JoinHandle<Result<()>>) -> Result<()> {
    task.await.map_err(|e| Error::Task(e.to_string()))?
}
/// Cooperate through the task queue without forcing a reactor park/unpark.
/// The CLI's short event interval independently bounds I/O polling latency.
pub(crate) async fn yield_local() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            std::task::Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    })
    .await
}
pub async fn run(config: Config, mode: Mode, stop: CancellationToken) -> Result<Report> {
    config.validate()?;
    if config.busy_poll && mode != Mode::Collect {
        return Err(Error::Config(
            "busy_poll is supported for collect mode only".into(),
        ));
    }
    if mode == Mode::Live && !config.live.enabled {
        return Err(Error::Config("live requires live.enabled=true".into()));
    }
    let metrics = Arc::new(Metrics::default());
    let mut engine = Engine::new(&config, mode, metrics.clone());
    engine.restore_paper(&config)?;
    let epoch = Arc::new(AtomicU64::new(0));
    let private_ready = Arc::new(AtomicU64::new(0));
    let (sender, mut receiver) = mpsc::channel(config.queue_capacity);
    // Initialize authenticated state before opening the recorder or market stream.
    let rest = if mode == Mode::Live {
        Some(Arc::new(RestClient::new(
            &config.rest_url,
            Some(Credentials::from_env()?),
        )?))
    } else {
        None
    };
    let mut live = if let Some(rest) = &rest {
        Some(
            LiveBroker::new(
                config.clone(),
                rest.clone(),
                private_ready.clone(),
                epoch.clone(),
            )
            .await?,
        )
    } else {
        None
    };
    let (recorder, mut writer) = if let Some(path) = &config.record_path {
        let (r, t) = Recorder::start(path, config.queue_capacity, metrics.clone()).await?;
        (Some(r), Some(t))
    } else {
        (None, None)
    };
    let session = Session::new(
        config.clone(),
        metrics.clone(),
        epoch.clone(),
        sender,
        recorder,
        stop.clone(),
    );
    // Keep the collect executor active in the opt-in latency profile. Network
    // I/O still uses the normal Tokio/Tungstenite transport and certificate checks.
    let poll_stop = stop.clone();
    let poll_metrics = metrics.clone();
    let polling_cycle_ms = config.latency_polling_cycle_ms;
    metrics
        .polling_active
        .store(config.busy_poll, Ordering::Relaxed);
    let mut poll_task = config.busy_poll.then(|| {
        tokio::spawn(async move {
            let cycle_epoch = std::time::Instant::now();
            let mut was_active = true;
            while !poll_stop.is_cancelled() {
                let active = polling_cycle_ms == 0 || (cycle_epoch.elapsed().as_millis() / polling_cycle_ms as u128).is_multiple_of(2);
                if was_active != active {
                    poll_metrics.polling_active.store(active, Ordering::Relaxed);
                    was_active = active;
                }
                if active { yield_local().await; }
                else {
                    let elapsed = cycle_epoch.elapsed().as_millis();
                    let remaining = polling_cycle_ms as u128 - elapsed % polling_cycle_ms as u128;
                    tokio::select! { _ = poll_stop.cancelled() => {}, _ = tokio::time::sleep(Duration::from_millis(remaining as u64)) => {} }
                }
            }
            Ok(())
        })
    });
    let mut market_task = tokio::spawn(session.run());
    let mut private_task = rest.map(|r| {
        tokio::spawn(session::private_feed(
            r,
            config.private_websocket_url.clone(),
            private_ready.clone(),
            stop.clone(),
        ))
    });
    let mut interval = tokio::time::interval(Duration::from_secs(config.metrics_interval_secs));
    let mut market_joined = false;
    let mut writer_joined = false;
    let mut private_joined = false;
    let result: Result<()> = async {
        loop {
            tokio::select! {
                _=stop.cancelled()=>return Ok(()),
                r=task_result(&mut market_task)=>{market_joined=true;return r;},
                r=async { match &mut writer {Some(t)=>task_result(t).await,None=>std::future::pending().await} }=>{writer_joined=true;return r.and(Err(Error::Task("recorder stopped unexpectedly".into())));},
                r=async { match &mut private_task {Some(t)=>task_result(t).await,None=>std::future::pending().await} }=>{private_joined=true;return r.and(Err(Error::Task("private feed stopped unexpectedly".into())));},
                _=interval.tick()=>{let portfolio=live.as_ref().map_or(&engine.paper.portfolio,|b| &b.portfolio);metrics.log((mode != Mode::Collect).then_some(portfolio));},
                view=receiver.recv()=>{
                    let Some(view)=view else{return Ok(());};
                    let dequeued = std::time::Instant::now();
                    metrics.trace_dequeue(&view, dequeued)?;
                    if config.latency_trace_capacity > 0 && config.latency_trace_freshness {
                        let delivery = crate::latency::ns(dequeued.duration_since(view.received_at));
                        let age = view.exchange_ms.map(|t| view.received_ms as i128 - t as i128);
                        metrics.latency_trace.push(crate::latency::Sample::Freshness { active_at_consumer: metrics.polling_active.load(Ordering::Relaxed), generation: view.generation, sequence: view.sequence, symbol: view.symbol.clone(), exchange_ms: view.exchange_ms, received_ms: view.received_ms, local_delivery_ns: delivery, exchange_to_frame_ms: age, exchange_to_consumer_ms: age.map(|v| v + delivery as i128 / 1_000_000) })?;
                    }
                    metrics.observe_delivery(dequeued.duration_since(view.received_at).as_nanos().min(u64::MAX as u128) as u64);
                    if metrics.reject_stale_at(&view, epoch.load(Ordering::SeqCst), std::time::Instant::now(), crate::market::now_ms(), config.max_event_age_ms) {engine.paper.cancel_pending();engine.checkpoint()?;continue;}
                    engine.process(&view)?;
                    if let Some(broker)=&mut live {
                        broker.observe(&view);
                    }
                    if let Some(broker)=&mut live
                        && broker.valuation_ready()
                        && let Some(intent)=engine.strategy.on_market(&view,broker.position(&view.symbol)) {
                            match broker.submit(intent,&view).await {
                                Ok(())=>{},
                                Err(Error::Risk(e))=>{metrics.rejected_orders.fetch_add(1,Ordering::Relaxed);tracing::debug!(reason=%e,"live order rejected");},
                                Err(e)=>return Err(e),
                            }
                    }
                }
            }
        }
    }.await;
    stop.cancel();
    epoch.fetch_add(1, Ordering::SeqCst);
    private_ready.store(0, Ordering::SeqCst);
    // Stop trading immediately, but account for validated views still queued.
    // These are shutdown discards, not normal latency samples or stale quotes.
    let discard_queued = |receiver: &mut mpsc::Receiver<MarketView>| {
        while receiver.try_recv().is_ok() {
            metrics.shutdown_events.fetch_add(1, Ordering::Relaxed);
        }
    };
    discard_queued(&mut receiver);
    // Collect cleanup failures without skipping joins or losing buffered records.
    let mut cleanup = Ok(());
    if !market_joined {
        cleanup = task_result(&mut market_task).await;
    }
    // A producer on another worker may have finished its current frame while
    // cancellation was being observed. Join it before the final queue drain.
    discard_queued(&mut receiver);
    if !private_joined && let Some(task) = &mut private_task {
        let joined = task_result(task).await;
        if cleanup.is_ok() {
            cleanup = joined;
        }
    }
    if !writer_joined && let Some(task) = &mut writer {
        let joined = task_result(task).await;
        if cleanup.is_ok() {
            cleanup = joined;
        }
    }
    if let Some(task) = &mut poll_task {
        let joined = task_result(task).await;
        if cleanup.is_ok() {
            cleanup = joined;
        }
    }
    result?;
    cleanup?;
    engine.paper.cancel_pending();
    engine.checkpoint()?;
    let mut report = engine.report();
    if let Some(broker) = live {
        report.metrics.fills = broker.portfolio.fills;
        report.equity = Some(broker.portfolio.equity());
        report.pnl = Some(broker.portfolio.pnl());
        report.portfolio = Some(broker.portfolio);
    }
    Ok(report)
}
