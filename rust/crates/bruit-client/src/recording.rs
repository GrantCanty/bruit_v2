use crate::{
    error::{Error, Result},
    metrics::Metrics,
};
use std::{
    io::Write,
    path::Path,
    sync::{Arc, atomic::Ordering},
};
use tokio::{
    fs::OpenOptions,
    io::{AsyncBufReadExt, BufReader},
    sync::mpsc,
};

pub use bruit_core::capture::{Record, parse, parse_with_format};

#[derive(Clone)]
pub struct Recorder {
    sender: mpsc::Sender<Record>,
}
impl Recorder {
    pub async fn start(
        path: &Path,
        capacity: usize,
        metrics: Arc<Metrics>,
    ) -> Result<(Self, tokio::task::JoinHandle<Result<()>>)> {
        // Never mix two sessions or silently append to a truncated recording.
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .await?;
        let file = file.into_std().await;
        let (sender, mut receiver) = mpsc::channel::<Record>(capacity);
        // Serialization is CPU work too. Keep it and blocking filesystem work
        // off the market executor so a recorder wake-up cannot precede/delay
        // the consumer of the same book update.
        let task = tokio::task::spawn_blocking(move || {
            let mut writer = std::io::BufWriter::new(file);
            // Reuse the serialization allocation across records, including
            // larger snapshots. Keep complete-line serialization before writes.
            let mut bytes = Vec::new();
            while let Some(record) = receiver.blocking_recv() {
                bytes.clear();
                serde_json::to_writer(&mut bytes, &record)?;
                bytes.push(b'\n');
                writer.write_all(&bytes)?;
                metrics.recorded.fetch_add(1, Ordering::Relaxed);
            }
            writer.flush()?;
            writer.get_ref().sync_all()?;
            Ok(())
        });
        Ok((Self { sender }, task))
    }
    /// A full recorder is fatal: a replay with silent gaps would be misleading.
    pub fn push(&self, record: Record) -> Result<()> {
        self.sender
            .try_send(record)
            .map_err(|_| Error::Task("recording writer unavailable or queue full".into()))
    }
}
pub async fn open(path: &Path) -> Result<tokio::io::Lines<BufReader<tokio::fs::File>>> {
    Ok(BufReader::new(tokio::fs::File::open(path).await?).lines())
}
