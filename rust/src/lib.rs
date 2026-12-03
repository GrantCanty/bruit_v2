//! Single-process trading runtime with an exchange-independent strategy core.
pub mod book;
pub mod config;
pub mod error;
pub mod execution;
pub mod feed_replay;
pub mod live;
pub mod market;
pub mod metrics;
pub mod recording;
pub mod rest;
pub mod runtime;
pub mod session;
pub mod strategy;
pub mod validation;
