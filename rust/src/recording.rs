use crate::{
    error::{Error, Result},
    metrics::Metrics,
};
use serde::{Deserialize, Serialize};
use std::{
    path::Path,
    sync::{Arc, atomic::Ordering},
};
use tokio::{
    fs::OpenOptions,
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter},
    sync::mpsc,
};

#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Record {
    Connected {
        generation: u64,
        received_ms: u64,
    },
    Disconnected {
        generation: u64,
        received_ms: u64,
    },
    Message {
        generation: u64,
        received_ms: u64,
        message: Box<serde_json::value::RawValue>,
        /// Monotonic offset from this connection generation's start, in ns.
        #[serde(skip_serializing_if = "Option::is_none")]
        received_offset_ns: Option<u64>,
    },
}
// Deserialize the envelope directly: an internally tagged serde enum buffers
// its payload and cannot preserve RawValue JSON number tokens.
impl<'de> Deserialize<'de> for Record {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Wire {
            kind: String,
            generation: u64,
            received_ms: u64,
            message: Option<Box<serde_json::value::RawValue>>,
            #[serde(default)]
            received_offset_ns: Option<u64>,
        }
        let wire = Wire::deserialize(deserializer)?;
        let Wire {
            kind,
            generation,
            received_ms,
            message,
            received_offset_ns,
        } = wire;
        match kind.as_str() {
            "connected" => Ok(Self::Connected {
                generation,
                received_ms,
            }),
            "disconnected" => Ok(Self::Disconnected {
                generation,
                received_ms,
            }),
            "message" => Ok(Self::Message {
                generation,
                received_ms,
                message: message
                    .ok_or_else(|| serde::de::Error::custom("record message missing"))?,
                received_offset_ns,
            }),
            _ => Err(serde::de::Error::custom("unknown recording kind")),
        }
    }
}
impl Record {
    pub fn time_ms(&self) -> u64 {
        match self {
            Self::Connected { received_ms, .. }
            | Self::Disconnected { received_ms, .. }
            | Self::Message { received_ms, .. } => *received_ms,
        }
    }
}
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
        let (sender, mut receiver) = mpsc::channel::<Record>(capacity);
        let task = tokio::spawn(async move {
            let mut writer = BufWriter::new(file);
            while let Some(record) = receiver.recv().await {
                let mut bytes = serde_json::to_vec(&record)?;
                bytes.push(b'\n');
                writer.write_all(&bytes).await?;
                metrics.recorded.fetch_add(1, Ordering::Relaxed);
            }
            writer.flush().await?;
            writer.get_ref().sync_all().await?;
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
pub fn parse(line: &str, fallback_ms: u64) -> Result<Record> {
    parse_with_format(line, fallback_ms).map(|(record, _)| record)
}
pub fn parse_with_format(line: &str, fallback_ms: u64) -> Result<(Record, bool)> {
    #[derive(Deserialize)]
    struct Header {
        kind: Option<String>,
    }
    let header: Header = serde_json::from_str(line)?;
    if header.kind.is_some() {
        Ok((serde_json::from_str(line)?, true))
    } else {
        Ok((
            Record::Message {
                generation: 1,
                received_ms: fallback_ms,
                message: serde_json::value::RawValue::from_string(line.into())?,
                received_offset_ns: None,
            },
            false,
        ))
    }
}
