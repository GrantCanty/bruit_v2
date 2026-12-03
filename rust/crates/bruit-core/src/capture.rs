use crate::error::Result;
use serde::{Deserialize, Serialize};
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
