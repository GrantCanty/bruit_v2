//! Optional bounded diagnostics. Freshness uses exchange/local wall clocks;
//! RTT and startup use monotonic clocks and are not one-way network latency.
use crate::error::{Error, Result};
use serde::Serialize;
#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Sample {
    Connected {
        generation: u64,
        elapsed_ns: u64,
    },
    SubscriptionSent {
        generation: u64,
        started_wall_ms: u64,
        elapsed_ns: u64,
    },
    FirstBook {
        generation: u64,
        symbol: String,
        elapsed_ns: u64,
    },
    BooksReady {
        generation: u64,
        elapsed_ns: u64,
    },
    PingSent {
        generation: u64,
        sequence: u64,
        offset_ns: u64,
        wall_ms: u64,
    },
    PingRtt {
        generation: u64,
        offset_ns: u64,
        wall_ms: u64,
        active_at_send: bool,
        active_at_receive: bool,
        sequence: u64,
        elapsed_ns: u64,
    },
    PingTimeout {
        generation: u64,
        sequence: u64,
        offset_ns: u64,
        wall_ms: u64,
    },
    PingCancelled {
        generation: u64,
        sequence: u64,
        offset_ns: u64,
        wall_ms: u64,
    },
    Freshness {
        generation: u64,
        active_at_consumer: bool,
        sequence: u64,
        symbol: String,
        exchange_ms: Option<u64>,
        received_ms: u64,
        local_delivery_ns: u64,
        exchange_to_frame_ms: Option<i128>,
        exchange_to_consumer_ms: Option<i128>,
    },
}
#[derive(Default)]
pub struct Trace(std::sync::Mutex<Option<Vec<Sample>>>);
impl Trace {
    pub fn enable(&self, capacity: usize) {
        if capacity > 0 {
            *self.0.lock().unwrap_or_else(|e| e.into_inner()) = Some(Vec::with_capacity(capacity));
        }
    }
    pub fn push(&self, sample: Sample) -> Result<()> {
        let mut guard = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(values) = guard.as_mut() {
            if values.len() == values.capacity() {
                return Err(Error::Task("latency trace capacity exceeded".into()));
            }
            values.push(sample);
        }
        Ok(())
    }
    pub fn take(&self) -> Option<Vec<Sample>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).take()
    }
}
pub fn ns(duration: std::time::Duration) -> u64 {
    duration.as_nanos().min(u64::MAX as u128) as u64
}
