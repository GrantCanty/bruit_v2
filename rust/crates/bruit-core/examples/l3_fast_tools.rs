//! Fast Rust JSONL / `.jsonl.zst` metadata indexer, scanner, and L3 wire auditor.
//!
//! Uses `serde_json` field-skipping to avoid allocating `bids`/`asks` arrays while
//! preserving 100% exact raw wire bytes, SHA-256 digests, and `replay_catalog` /
//! `audit_archive_job` JSON schemas.

use chrono::DateTime;
use ruzstd::StreamingDecoder;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::Path;

const MAX_RECORD_BYTES: usize = 16 * 1024 * 1024;
const DEFAULT_BLOCK_BYTES: u64 = 8 * 1024 * 1024;

#[derive(Deserialize)]
struct MetaEvent<'a> {
    #[serde(borrow, default)]
    symbol: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    timestamp: Option<Cow<'a, str>>,
}

#[derive(Deserialize)]
struct MetaMessage<'a> {
    #[serde(borrow)]
    channel: Option<Cow<'a, str>>,
    #[serde(rename = "type", borrow)]
    msg_type: Option<Cow<'a, str>>,
    #[serde(borrow)]
    data: Option<Vec<MetaEvent<'a>>>,
}

#[derive(Deserialize)]
struct MetaEnvelope<'a> {
    #[serde(borrow)]
    kind: Cow<'a, str>,
    generation: Option<i64>,
    received_ms: Option<i64>,
    #[serde(borrow)]
    message: Option<MetaMessage<'a>>,
}

fn parse_utc_rfc3339_ns(s: &str) -> Result<i64, String> {
    if !s.ends_with('Z') {
        return Err(format!("Expected UTC RFC3339 timestamp ending in Z: {s:?}"));
    }
    let dt = DateTime::parse_from_rfc3339(s)
        .map_err(|e| format!("Invalid RFC3339 timestamp {s:?}: {e}"))?;
    dt.timestamp_nanos_opt()
        .ok_or_else(|| format!("Timestamp out of i64 nanosecond range: {s:?}"))
}

fn open_reader(path: &Path, start_byte: u64) -> Result<Box<dyn BufRead>, String> {
    let is_zst = path.to_str().map(|s| s.ends_with(".zst")).unwrap_or(false);
    let mut file = File::open(path).map_err(|e| format!("Open {}: {e}", path.display()))?;
    if !is_zst {
        if start_byte > 0 {
            file.seek(SeekFrom::Start(start_byte))
                .map_err(|e| format!("Seek {}: {e}", path.display()))?;
        }
        Ok(Box::new(BufReader::with_capacity(256 * 1024, file)))
    } else {
        let dec = StreamingDecoder::new(BufReader::with_capacity(256 * 1024, file))
            .map_err(|e| format!("Zstd init {}: {e}", path.display()))?;
        let mut reader = BufReader::with_capacity(256 * 1024, dec);
        if start_byte > 0 {
            let mut rem = start_byte;
            let mut discard = [0u8; 64 * 1024];
            while rem > 0 {
                let want = (rem as usize).min(discard.len());
                let n = reader
                    .read(&mut discard[..want])
                    .map_err(|e| format!("Zstd skip {}: {e}", path.display()))?;
                if n == 0 {
                    return Err("Unexpected EOF while skipping uncompressed offset".to_string());
                }
                rem -= n as u64;
            }
        }
        Ok(Box::new(reader))
    }
}

fn sha256_file(path: &Path) -> Result<(u64, String), String> {
    let mut file = File::open(path).map_err(|e| format!("Open {}: {e}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1024 * 1024];
    let mut total = 0u64;
    loop {
        let n = file
            .read(&mut buf)
            .map_err(|e| format!("Read {}: {e}", path.display()))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total += n as u64;
    }
    Ok((total, hex_lower(&hasher.finalize())))
}

fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Find the byte span `(start, end)` of the value for top-level JSON key `"generation"`
/// and hash the line with that value replaced by `0`, matching `audit_archive_job.py`.
fn hash_normalized_generation(line: &[u8], hasher: &mut Sha256) -> Result<(), String> {
    let mut i = 0usize;
    let n = line.len();
    let mut depth = 0i32;
    let mut in_str = false;
    let mut escaped = false;
    let mut key_start = None;

    while i < n {
        let b = line[i];
        if in_str {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_str = false;
                if let Some(ks) = key_start.take()
                    && depth == 1
                    && &line[ks..i] == b"generation"
                {
                    let mut j = i + 1;
                    while j < n && line[j].is_ascii_whitespace() {
                        j += 1;
                    }
                    if j < n && line[j] == b':' {
                        j += 1;
                        while j < n && line[j].is_ascii_whitespace() {
                            j += 1;
                        }
                        let val_start = j;
                        while j < n
                            && !matches!(line[j], b',' | b'}' | b']' | b' ' | b'\t' | b'\r' | b'\n')
                        {
                            j += 1;
                        }
                        if val_start < j {
                            hasher.update(&line[..val_start]);
                            hasher.update(b"0");
                            hasher.update(&line[j..]);
                            return Ok(());
                        }
                    }
                }
            }
        } else {
            match b {
                b'"' => {
                    in_str = true;
                    if depth == 1 {
                        key_start = Some(i + 1);
                    }
                }
                b'{' => depth += 1,
                b'}' => depth -= 1,
                _ => {}
            }
        }
        i += 1;
    }
    Err("Missing top-level 'generation' key in capture record".to_string())
}

#[derive(Serialize)]
struct SymbolBounds {
    exchange_min_ns: i64,
    exchange_max_ns: i64,
    events: u64,
}

#[derive(Serialize)]
struct SnapshotRef {
    byte: u64,
    record: u64,
    exchange_ns: i64,
    received_ms: i64,
}

#[derive(Serialize)]
struct GenerationEntry {
    generation: i64,
    start_byte: u64,
    first_record: u64,
    snapshots: BTreeMap<String, Vec<SnapshotRef>>,
    connected_ms: i64,
    symbol_exchange_bounds: BTreeMap<String, SymbolBounds>,
    exchange_min_ns: Option<i64>,
    exchange_max_ns: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    end_byte: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_record: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    disconnected_ms: Option<i64>,
}

#[derive(Serialize)]
struct BlockEntry {
    start_byte: u64,
    first_record: u64,
    exchange_min_ns: Option<i64>,
    exchange_max_ns: Option<i64>,
    receipt_min_ms: Option<i64>,
    receipt_max_ms: Option<i64>,
    end_byte: u64,
    last_record: u64,
}

#[derive(Serialize)]
struct CaptureIndex {
    schema_version: u32,
    kind: &'static str,
    integrity: &'static str,
    feed: String,
    source: String,
    sha256: String,
    bytes: u64,
    records: u64,
    blocks: Vec<BlockEntry>,
    generations: Vec<GenerationEntry>,
    #[serde(skip_serializing_if = "Option::is_none")]
    uncompressed_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    uncompressed_sha256: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    compression: Option<&'static str>,
}

fn cmd_index(path: &Path, feed: &str, block_bytes: u64) -> Result<(), String> {
    if (feed != "level3" && feed != "trades") || block_bytes == 0 {
        return Err("Invalid feed or block_bytes".to_string());
    }
    let expected_channel = if feed == "level3" { "level3" } else { "trade" };
    let mut reader = open_reader(path, 0)?;
    let mut line = Vec::with_capacity(8192);
    let mut hasher = Sha256::new();
    let mut blocks: Vec<BlockEntry> = Vec::new();
    let mut generations: Vec<GenerationEntry> = Vec::new();
    let mut offset = 0u64;
    let mut count = 0u64;
    let mut active_idx: Option<usize> = None;
    let mut last_generation = -1i64;
    let mut block: Option<BlockEntry> = None;

    loop {
        line.clear();
        let n = reader
            .read_until(b'\n', &mut line)
            .map_err(|e| format!("Read error: {e}"))?;
        if n == 0 {
            break;
        }
        if n > MAX_RECORD_BYTES || !line.ends_with(b"\n") {
            return Err("Oversized or unterminated record".to_string());
        }
        let env: MetaEnvelope<'_> =
            serde_json::from_slice(&line).map_err(|e| format!("JSON parse error: {e}"))?;
        let generation = env
            .generation
            .filter(|&g| g >= 0)
            .ok_or_else(|| "Invalid generation".to_string())?;
        let received = env
            .received_ms
            .filter(|&r| r >= 0)
            .ok_or_else(|| "Invalid receipt time".to_string())?;

        match env.kind.as_ref() {
            "connected" => {
                if active_idx.is_some() || generation <= last_generation {
                    return Err("Invalid connection lifecycle".to_string());
                }
                generations.push(GenerationEntry {
                    generation,
                    start_byte: offset,
                    first_record: count + 1,
                    snapshots: BTreeMap::new(),
                    connected_ms: received,
                    symbol_exchange_bounds: BTreeMap::new(),
                    exchange_min_ns: None,
                    exchange_max_ns: None,
                    end_byte: None,
                    last_record: None,
                    disconnected_ms: None,
                });
                active_idx = Some(generations.len() - 1);
                last_generation = generation;
            }
            "message" | "disconnected" => {
                let idx =
                    active_idx.ok_or_else(|| "Record outside connection generation".to_string())?;
                if generation != generations[idx].generation {
                    return Err("Record outside connection generation".to_string());
                }
            }
            _ => return Err("Unknown capture record kind".to_string()),
        }

        let b = block.get_or_insert(BlockEntry {
            start_byte: offset,
            first_record: count + 1,
            exchange_min_ns: None,
            exchange_max_ns: None,
            receipt_min_ms: None,
            receipt_max_ms: None,
            end_byte: 0,
            last_record: 0,
        });
        b.receipt_min_ms = Some(b.receipt_min_ms.map_or(received, |m| m.min(received)));
        b.receipt_max_ms = Some(b.receipt_max_ms.map_or(received, |m| m.max(received)));

        let active = &mut generations[active_idx.unwrap()];
        if env.kind == "message"
            && let Some(msg) = env.message.as_ref()
            && msg.channel.as_deref() == Some(expected_channel)
            && let Some(data) = msg.data.as_ref()
        {
            let is_snapshot = feed == "level3" && msg.msg_type.as_deref() == Some("snapshot");
            let track_support = feed == "level3" || msg.msg_type.as_deref() == Some("update");
            for ev in data {
                let sym = ev
                    .symbol
                    .as_deref()
                    .ok_or_else(|| "Missing symbol in market event".to_string())?;
                let ts_str = ev
                    .timestamp
                    .as_deref()
                    .ok_or_else(|| "Missing timestamp in market event".to_string())?;
                let ts = parse_utc_rfc3339_ns(ts_str)?;
                if track_support {
                    let entry = active
                        .symbol_exchange_bounds
                        .entry(sym.to_string())
                        .or_insert(SymbolBounds {
                            exchange_min_ns: ts,
                            exchange_max_ns: ts,
                            events: 0,
                        });
                    entry.exchange_min_ns = entry.exchange_min_ns.min(ts);
                    entry.exchange_max_ns = entry.exchange_max_ns.max(ts);
                    entry.events += 1;
                }
                b.exchange_min_ns = Some(b.exchange_min_ns.map_or(ts, |m| m.min(ts)));
                b.exchange_max_ns = Some(b.exchange_max_ns.map_or(ts, |m| m.max(ts)));
                active.exchange_min_ns = Some(active.exchange_min_ns.map_or(ts, |m| m.min(ts)));
                active.exchange_max_ns = Some(active.exchange_max_ns.map_or(ts, |m| m.max(ts)));
                if is_snapshot {
                    active
                        .snapshots
                        .entry(sym.to_string())
                        .or_default()
                        .push(SnapshotRef {
                            byte: offset,
                            record: count + 1,
                            exchange_ns: ts,
                            received_ms: received,
                        });
                }
            }
        }

        hasher.update(&line);
        offset += n as u64;
        count += 1;

        if env.kind == "disconnected" {
            let active = &mut generations[active_idx.unwrap()];
            active.end_byte = Some(offset);
            active.last_record = Some(count);
            active.disconnected_ms = Some(received);
            active_idx = None;
        }

        if offset - block.as_ref().unwrap().start_byte >= block_bytes {
            let mut finished = block.take().unwrap();
            finished.end_byte = offset;
            finished.last_record = count;
            blocks.push(finished);
        }
    }

    if let Some(mut finished) = block.take() {
        finished.end_byte = offset;
        finished.last_record = count;
        blocks.push(finished);
    }
    if count == 0 || active_idx.is_some() {
        return Err("Empty or unclosed capture; preserve for separate recovery".to_string());
    }

    let uncomp_sha = hex_lower(&hasher.finalize());
    let is_zst = path.to_str().map(|s| s.ends_with(".zst")).unwrap_or(false);
    let (file_bytes, file_sha, uncomp_bytes, uncomp_sha_opt, compression) = if is_zst {
        let (fb, fsha) = sha256_file(path)?;
        (fb, fsha, Some(offset), Some(uncomp_sha), Some("zstd"))
    } else {
        (offset, uncomp_sha, None, None, None)
    };

    let result = CaptureIndex {
        schema_version: 1,
        kind: "single_capture_sparse_index",
        integrity: "byte_index_only_not_crc_validated",
        feed: feed.to_string(),
        source: path.to_string_lossy().into_owned(),
        sha256: file_sha,
        bytes: file_bytes,
        records: count,
        blocks,
        generations,
        uncompressed_bytes: uncomp_bytes,
        uncompressed_sha256: uncomp_sha_opt,
        compression,
    };

    let stdout = io::stdout();
    let mut out = BufWriter::new(stdout.lock());
    serde_json::to_writer(&mut out, &result).map_err(|e| format!("JSON write error: {e}"))?;
    out.write_all(b"\n").map_err(|e| e.to_string())?;
    out.flush().map_err(|e| e.to_string())
}

#[derive(Serialize)]
struct AuditL3Result {
    sha256: String,
    counts: BTreeMap<String, u64>,
}

fn cmd_audit_l3(low: i64, high: Option<i64>, paths: &[String]) -> Result<(), String> {
    let mut hasher = Sha256::new();
    let mut counts: BTreeMap<String, u64> = BTreeMap::new();
    let mut line = Vec::with_capacity(8192);

    for p in paths {
        let mut reader = open_reader(Path::new(p), 0)?;
        loop {
            line.clear();
            let n = reader
                .read_until(b'\n', &mut line)
                .map_err(|e| format!("Read error in {p}: {e}"))?;
            if n == 0 {
                break;
            }
            if n > MAX_RECORD_BYTES || !line.ends_with(b"\n") {
                return Err("Oversized or unterminated record".to_string());
            }
            let env: MetaEnvelope<'_> =
                serde_json::from_slice(&line).map_err(|e| format!("JSON parse error: {e}"))?;
            if let Some(msg) = env.message.as_ref()
                && msg.channel.as_deref() == Some("level3")
            {
                let data = msg
                    .data
                    .as_ref()
                    .ok_or_else(|| "Missing level3 data array".to_string())?;
                if data.len() != 1 {
                    return Err("Native L3 schema requires one symbol per envelope".to_string());
                }
                let ev = &data[0];
                let sym = ev
                    .symbol
                    .as_deref()
                    .ok_or_else(|| "Missing symbol in level3 event".to_string())?;
                let ts_str = ev
                    .timestamp
                    .as_deref()
                    .ok_or_else(|| "Missing timestamp in level3 event".to_string())?;
                let ts = parse_utc_rfc3339_ns(ts_str)?;
                if ts >= low && high.is_none_or(|h| ts < h) {
                    hash_normalized_generation(&line, &mut hasher)?;
                    *counts.entry(sym.to_string()).or_insert(0) += 1;
                }
            }
        }
    }

    let result = AuditL3Result {
        sha256: hex_lower(&hasher.finalize()),
        counts,
    };
    let stdout = io::stdout();
    let mut out = BufWriter::new(stdout.lock());
    serde_json::to_writer(&mut out, &result).map_err(|e| format!("JSON write error: {e}"))?;
    out.write_all(b"\n").map_err(|e| e.to_string())?;
    out.flush().map_err(|e| e.to_string())
}

fn cmd_scan_meta(
    path: &Path,
    feed: &str,
    start_byte: u64,
    end_byte: Option<u64>,
) -> Result<(), String> {
    let expected_channel = if feed == "level3" { "level3" } else { "trade" };
    let mut reader = open_reader(path, start_byte)?;
    let mut line = Vec::with_capacity(8192);
    let mut offset = start_byte;
    let stdout = io::stdout();
    let mut out = BufWriter::with_capacity(256 * 1024, stdout.lock());

    while end_byte.is_none_or(|e| offset < e) {
        line.clear();
        let n = reader
            .read_until(b'\n', &mut line)
            .map_err(|e| format!("Read error: {e}"))?;
        if n == 0 {
            break;
        }
        if n > MAX_RECORD_BYTES || !line.ends_with(b"\n") {
            return Err("Oversized or unterminated record".to_string());
        }
        let env: MetaEnvelope<'_> =
            serde_json::from_slice(&line).map_err(|e| format!("JSON parse error: {e}"))?;
        let gen_id = env.generation.unwrap_or(-1);
        let recv_ms = env.received_ms.unwrap_or(-1);
        let (chan, mtype) = match env.message.as_ref() {
            Some(m) => (
                m.channel.as_deref().unwrap_or(""),
                m.msg_type.as_deref().unwrap_or(""),
            ),
            None => ("", ""),
        };
        write!(
            out,
            "{offset}\t{n}\t{}\t{gen_id}\t{recv_ms}\t{chan}\t{mtype}\t",
            env.kind
        )
        .map_err(|e| e.to_string())?;
        if env.kind == "message"
            && chan == expected_channel
            && let Some(data) = env.message.as_ref().and_then(|m| m.data.as_ref())
        {
            for (idx, ev) in data.iter().enumerate() {
                let sym = ev
                    .symbol
                    .as_deref()
                    .ok_or_else(|| "Missing symbol in market event".to_string())?;
                let ts_str = ev
                    .timestamp
                    .as_deref()
                    .ok_or_else(|| "Missing timestamp in market event".to_string())?;
                let ts = parse_utc_rfc3339_ns(ts_str)?;
                if idx > 0 {
                    out.write_all(b",").map_err(|e| e.to_string())?;
                }
                write!(out, "{sym}={ts}").map_err(|e| e.to_string())?;
            }
        }
        out.write_all(b"\n").map_err(|e| e.to_string())?;
        offset += n as u64;
    }
    out.flush().map_err(|e| e.to_string())
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let res = match args.first().map(String::as_str) {
        Some("index") => {
            let mut path = None;
            let mut feed = None;
            let mut block_bytes = DEFAULT_BLOCK_BYTES;
            let mut i = 1;
            while i < args.len() {
                match args[i].as_str() {
                    "--feed" => {
                        i += 1;
                        feed = args.get(i).cloned();
                    }
                    "--block-bytes" => {
                        i += 1;
                        block_bytes = args.get(i).and_then(|v| v.parse().ok()).unwrap_or(0);
                    }
                    other => path = Some(other.to_string()),
                }
                i += 1;
            }
            match (path, feed) {
                (Some(p), Some(f)) => cmd_index(Path::new(&p), &f, block_bytes),
                _ => Err(
                    "Usage: l3_fast_tools index <path> --feed <level3|trades> [--block-bytes N]"
                        .to_string(),
                ),
            }
        }
        Some("audit-l3") => {
            let mut low = None;
            let mut high = None;
            let mut files = Vec::new();
            let mut i = 1;
            while i < args.len() {
                match args[i].as_str() {
                    "--low" => {
                        i += 1;
                        low = args.get(i).and_then(|v| v.parse().ok());
                    }
                    "--high" => {
                        i += 1;
                        high = args.get(i).and_then(|v| v.parse().ok());
                    }
                    other => files.push(other.to_string()),
                }
                i += 1;
            }
            match low {
                Some(l) if !files.is_empty() => cmd_audit_l3(l, high, &files),
                _ => Err(
                    "Usage: l3_fast_tools audit-l3 --low <ns> [--high <ns>] <files...>".to_string(),
                ),
            }
        }
        Some("scan-meta") => {
            let mut path = None;
            let mut feed = None;
            let mut start_byte = 0u64;
            let mut end_byte = None;
            let mut i = 1;
            while i < args.len() {
                match args[i].as_str() {
                    "--feed" => {
                        i += 1;
                        feed = args.get(i).cloned();
                    }
                    "--start-byte" => {
                        i += 1;
                        start_byte = args.get(i).and_then(|v| v.parse().ok()).unwrap_or(0);
                    }
                    "--end-byte" => {
                        i += 1;
                        end_byte = args.get(i).and_then(|v| v.parse().ok());
                    }
                    other => path = Some(other.to_string()),
                }
                i += 1;
            }
            match (path, feed) {
                (Some(p), Some(f)) => cmd_scan_meta(Path::new(&p), &f, start_byte, end_byte),
                _ => Err("Usage: l3_fast_tools scan-meta <path> --feed <level3|trades> [--start-byte N] [--end-byte N]".to_string()),
            }
        }
        _ => Err("Usage: l3_fast_tools <index|audit-l3|scan-meta> ...".to_string()),
    };

    if let Err(err) = res {
        eprintln!("l3_fast_tools error: {err}");
        std::process::exit(1);
    }
}
