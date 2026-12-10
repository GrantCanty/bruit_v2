//! Kraken networking, collection, recording, and trading runtime.
pub use bruit_core::{book, market};
pub mod config;
mod connection_diagnostics;
pub mod error;
pub mod execution;
pub mod l3;
pub mod latency;
pub mod live;
pub mod metrics;
pub mod paper_store;
pub mod recording;
pub mod resources;
pub mod rest;
pub mod runtime;
pub mod session;
pub mod strategy;
mod tcp_diagnostics;
pub mod validation;
