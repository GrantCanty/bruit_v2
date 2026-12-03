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
        let (sender, receiver) = mpsc::channel::<Record>(capacity);
        // Serialization is CPU work too. Keep it and blocking filesystem work
        // off the market executor so a recorder wake-up cannot precede/delay
        // the consumer of the same book update.
        let task = tokio::task::spawn_blocking(move || {
            let mut writer = std::io::BufWriter::new(file);
            drain(receiver, &mut writer, &metrics)?;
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
fn drain(
    mut receiver: mpsc::Receiver<Record>,
    writer: &mut impl Write,
    metrics: &Metrics,
) -> Result<()> {
    let mut bytes = Vec::new();
    while let Some(record) = receiver.blocking_recv() {
        bytes.clear();
        serde_json::to_writer(&mut bytes, &record)?;
        bytes.push(b'\n');
        writer.write_all(&bytes)?;
        metrics.recorded.fetch_add(1, Ordering::Relaxed);
    }
    writer.flush()?;
    Ok(())
}

pub async fn open(path: &Path) -> Result<tokio::io::Lines<BufReader<tokio::fs::File>>> {
    Ok(BufReader::new(tokio::fs::File::open(path).await?).lines())
}

#[cfg(test)]
mod tests {
    use super::*;
    struct SlowWriter {
        entered: Option<std::sync::mpsc::Sender<()>>,
        release: std::sync::mpsc::Receiver<()>,
        bytes: Arc<std::sync::Mutex<Vec<u8>>>,
    }
    impl Write for SlowWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if let Some(entered) = self.entered.take() {
                entered.send(()).unwrap();
                self.release.recv().unwrap();
            }
            self.bytes.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    #[tokio::test]
    async fn stalled_storage_fails_bounded_publication_then_drains_all_accepted_records() {
        let metrics = Arc::new(Metrics::default());
        let (sender, receiver) = mpsc::channel(2);
        let recorder = Recorder { sender };
        let bytes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (entered, wait) = std::sync::mpsc::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let mut writer = SlowWriter {
            entered: Some(entered),
            release: blocked,
            bytes: bytes.clone(),
        };
        let writer_metrics = metrics.clone();
        let task =
            tokio::task::spawn_blocking(move || drain(receiver, &mut writer, &writer_metrics));
        let record = || Record::Connected {
            generation: 1,
            received_ms: 1,
        };
        recorder.push(record()).unwrap();
        wait.recv_timeout(std::time::Duration::from_secs(2))
            .unwrap();
        recorder.push(record()).unwrap();
        recorder.push(record()).unwrap();
        assert!(recorder.push(record()).is_err());
        assert_eq!(metrics.recorded.load(Ordering::Relaxed), 0);
        drop(recorder);
        release.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(metrics.recorded.load(Ordering::Relaxed), 3);
        assert_eq!(
            bytes
                .lock()
                .unwrap()
                .iter()
                .filter(|b| **b == b'\n')
                .count(),
            3
        );
    }
}
