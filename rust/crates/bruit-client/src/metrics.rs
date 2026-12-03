use hdrhistogram::Histogram;
use serde::Serialize;
use std::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
#[derive(Default)]
pub struct Metrics {
    pub messages: AtomicU64,
    pub trades: AtomicU64,
    pub candles: AtomicU64,
    pub book_updates: AtomicU64,
    pub reconnects: AtomicU64,
    pub market_sessions_started: AtomicU64,
    pub market_sessions_ready: AtomicU64,
    pub market_ready: AtomicBool,
    market_failures: Mutex<std::collections::BTreeMap<String, u64>>,
    pub invalidations: AtomicU64,
    pub queue_overflows: AtomicU64,
    pub stale_events: AtomicU64,
    pub stale_generation_events: AtomicU64,
    pub stale_local_events: AtomicU64,
    pub stale_exchange_events: AtomicU64,
    pub shutdown_events: AtomicU64,
    pub rejected_orders: AtomicU64,
    pub fills: AtomicU64,
    pub recorded: AtomicU64,
    latency: Mutex<Option<Histogram<u64>>>,
    delivery: Mutex<Option<Histogram<u64>>>,
    arrivals: Mutex<Option<Vec<Arrival>>>,
    stages: Mutex<Option<Vec<StageSample>>>,
    pub latency_trace: crate::latency::Trace,
    pub polling_active: AtomicBool,
}
#[derive(Debug, Serialize)]
pub struct Arrival {
    pub generation: u64,
    pub received_offset_ns: u64,
}
pub use bruit_core::timing::StageTiming;
#[derive(Debug, Serialize)]
pub struct StageSample {
    pub generation: u64,
    pub sequence: u64,
    pub frame_id: u64,
    pub preparation_ns: u64,
    pub decode_ns: u64,
    pub book_view_ns: u64,
    pub publish_preparation_ns: u64,
    /// Includes publishing/handoff and wake-up, not pure queue residence.
    pub handoff_ns: u64,
    pub total_ns: u64,
}
#[derive(Debug, Serialize)]
pub struct Snapshot {
    pub messages: u64,
    pub trades: u64,
    pub candles: u64,
    pub book_updates: u64,
    pub reconnects: u64,
    pub market_sessions_started: u64,
    pub market_sessions_ready: u64,
    pub market_ready: bool,
    pub market_failures: std::collections::BTreeMap<String, u64>,
    pub invalidations: u64,
    pub queue_overflows: u64,
    pub stale_events: u64,
    pub stale_generation_events: u64,
    pub stale_local_events: u64,
    pub stale_exchange_events: u64,
    /// Validated views deliberately discarded after cancellation.
    pub shutdown_events: u64,
    pub rejected_orders: u64,
    pub fills: u64,
    pub recorded: u64,
    pub processing_p50_ns: u64,
    pub processing_p95_ns: u64,
    pub processing_p99_ns: u64,
    pub processing_max_ns: u64,
    pub delivery_p50_ns: u64,
    pub delivery_p99_ns: u64,
    pub delivery_max_ns: u64,
}
impl Metrics {
    pub fn market_failure(&self, reason: crate::error::MarketFailure) {
        let mut counters = self
            .market_failures
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *counters.entry(reason.to_string()).or_default() += 1;
    }
    /// Exclusive priority: obsolete generation, local delay, exchange age.
    /// The reason counters sum to stale_events; existing freshness limits stay unchanged.
    pub fn reject_stale_at(
        &self,
        view: &crate::market::MarketView,
        generation: u64,
        now: std::time::Instant,
        wall_ms: u64,
        max_age_ms: u64,
    ) -> bool {
        use crate::market::FreshnessFailure;
        let counter = if view.generation != generation {
            Some(&self.stale_generation_events)
        } else {
            match view.freshness_failure_at(now, wall_ms, max_age_ms) {
                Some(FreshnessFailure::LocalDelay) => Some(&self.stale_local_events),
                Some(FreshnessFailure::ExchangeAge) => Some(&self.stale_exchange_events),
                None => None,
            }
        };
        if let Some(counter) = counter {
            counter.fetch_add(1, Ordering::Relaxed);
            self.stale_events.fetch_add(1, Ordering::Relaxed);
            true
        } else {
            false
        }
    }
    pub fn enable_stage_trace(&self, capacity: usize) {
        if capacity > 0 {
            *self.stages.lock().unwrap_or_else(|e| e.into_inner()) =
                Some(Vec::with_capacity(capacity));
        }
    }
    pub fn trace_dequeue(
        &self,
        view: &crate::market::MarketView,
        dequeued: std::time::Instant,
    ) -> crate::error::Result<()> {
        let Some(t) = &view.stages else {
            return Ok(());
        };
        let ns = |a: std::time::Instant, b: std::time::Instant| {
            b.duration_since(a).as_nanos().min(u64::MAX as u128) as u64
        };
        let mut guard = self.stages.lock().unwrap_or_else(|e| e.into_inner());
        let values = guard
            .as_mut()
            .ok_or_else(|| crate::error::Error::Task("stage trace not initialized".into()))?;
        if values.len() == values.capacity() {
            return Err(crate::error::Error::Task(
                "stage trace capacity exceeded".into(),
            ));
        }
        values.push(StageSample {
            generation: view.generation,
            sequence: view.sequence,
            frame_id: t.frame_id,
            preparation_ns: ns(view.received_at, t.decode_started),
            decode_ns: ns(t.decode_started, t.decoded),
            book_view_ns: ns(t.decoded, t.applied),
            publish_preparation_ns: ns(t.applied, t.publishing),
            handoff_ns: ns(t.publishing, dequeued),
            total_ns: ns(view.received_at, dequeued),
        });
        Ok(())
    }
    pub fn take_stage_trace(&self) -> Option<Vec<StageSample>> {
        self.stages.lock().unwrap_or_else(|e| e.into_inner()).take()
    }
    pub fn enable_arrival_trace(&self, capacity: usize) {
        if capacity > 0 {
            *self.arrivals.lock().unwrap_or_else(|e| e.into_inner()) =
                Some(Vec::with_capacity(capacity));
        }
    }
    pub fn trace_arrival(
        &self,
        generation: u64,
        received_offset_ns: u64,
    ) -> crate::error::Result<()> {
        let mut guard = self.arrivals.lock().unwrap_or_else(|e| e.into_inner());
        let values = guard
            .as_mut()
            .ok_or_else(|| crate::error::Error::Task("arrival trace not initialized".into()))?;
        if values.len() == values.capacity() {
            return Err(crate::error::Error::Task(
                "arrival trace capacity exceeded".into(),
            ));
        }
        values.push(Arrival {
            generation,
            received_offset_ns,
        });
        Ok(())
    }
    pub fn take_arrival_trace(&self) -> Option<Vec<Arrival>> {
        self.arrivals
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
    }

    pub fn observe(&self, nanos: u64) {
        let mut guard = self.latency.lock().unwrap_or_else(|e| e.into_inner());
        let histogram = guard.get_or_insert_with(|| Histogram::new(3).expect("valid precision"));
        let _ = histogram.record(nanos.max(1));
    }
    /// Local frame receipt through decoding, book application and consumer delivery.
    /// Includes queueing, excludes exchange/network time.
    pub fn observe_delivery(&self, nanos: u64) {
        let mut guard = self.delivery.lock().unwrap_or_else(|e| e.into_inner());
        let histogram = guard.get_or_insert_with(|| Histogram::new(3).expect("valid precision"));
        let _ = histogram.record(nanos.max(1));
    }
    pub fn log(&self, portfolio: Option<&crate::execution::Portfolio>) {
        let equity = portfolio.map(|p| p.equity().to_string());
        let pnl = portfolio.map(|p| p.pnl().to_string());
        let s = self.snapshot();
        let resources = crate::resources::snapshot();
        tracing::info!(
            peak_rss_bytes = resources.as_ref().map(|r| r.peak_rss_bytes),
            user_cpu_us = resources.as_ref().map(|r| r.user_cpu_us),
            system_cpu_us = resources.as_ref().map(|r| r.system_cpu_us),
            messages = s.messages,
            book_updates = s.book_updates,
            trades = s.trades,
            candles = s.candles,
            reconnects = s.reconnects,
            market_sessions_started = s.market_sessions_started,
            market_sessions_ready = s.market_sessions_ready,
            market_ready = s.market_ready,
            market_failures = ?s.market_failures,
            invalidations = s.invalidations,
            queue_overflows = s.queue_overflows,
            stale_events = s.stale_events,
            stale_generation_events = s.stale_generation_events,
            stale_local_events = s.stale_local_events,
            stale_exchange_events = s.stale_exchange_events,
            rejected_orders = s.rejected_orders,
            fills = s.fills,
            recorded = s.recorded,
            processing_p50_ns = s.processing_p50_ns,
            processing_p95_ns = s.processing_p95_ns,
            processing_p99_ns = s.processing_p99_ns,
            processing_max_ns = s.processing_max_ns,
            delivery_p99_ns = s.delivery_p99_ns,
            equity = equity.as_deref(),
            pnl = pnl.as_deref(),
            "runtime metrics"
        );
    }
    pub fn snapshot(&self) -> Snapshot {
        let load = |a: &AtomicU64| a.load(Ordering::Relaxed);
        let guard = self.latency.lock().unwrap_or_else(|e| e.into_inner());
        let delivery = self.delivery.lock().unwrap_or_else(|e| e.into_inner());
        let quantile = |q| guard.as_ref().map_or(0, |h| h.value_at_quantile(q));
        Snapshot {
            messages: load(&self.messages),
            trades: load(&self.trades),
            candles: load(&self.candles),
            book_updates: load(&self.book_updates),
            reconnects: load(&self.reconnects),
            market_sessions_started: load(&self.market_sessions_started),
            market_sessions_ready: load(&self.market_sessions_ready),
            market_ready: self.market_ready.load(Ordering::Relaxed),
            market_failures: self
                .market_failures
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
            invalidations: load(&self.invalidations),
            queue_overflows: load(&self.queue_overflows),
            stale_events: load(&self.stale_events),
            stale_generation_events: load(&self.stale_generation_events),
            stale_local_events: load(&self.stale_local_events),
            stale_exchange_events: load(&self.stale_exchange_events),
            shutdown_events: load(&self.shutdown_events),
            rejected_orders: load(&self.rejected_orders),
            fills: load(&self.fills),
            recorded: load(&self.recorded),
            processing_p50_ns: quantile(0.5),
            processing_p95_ns: quantile(0.95),
            processing_p99_ns: quantile(0.99),
            processing_max_ns: guard.as_ref().map_or(0, |h| h.max()),
            delivery_p50_ns: delivery.as_ref().map_or(0, |h| h.value_at_quantile(0.5)),
            delivery_p99_ns: delivery.as_ref().map_or(0, |h| h.value_at_quantile(0.99)),
            delivery_max_ns: delivery.as_ref().map_or(0, |h| h.max()),
        }
    }
}
