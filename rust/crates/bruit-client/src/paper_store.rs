//! Locked, synced paper-state journal with atomic compaction. Raw replay never writes here.
use crate::{
    config::Config,
    error::{Error, Result},
    execution::PaperBroker,
    strategy::Imbalance,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
};

const VERSION: u32 = 1;
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SavedState {
    broker: PaperBroker,
    strategy: Imbalance,
}
#[derive(Serialize)]
struct StateRef<'a> {
    broker: &'a PaperBroker,
    strategy: &'a Imbalance,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope<'a> {
    version: u32,
    sequence: u64,
    settings_hash: String,
    #[serde(borrow)]
    state: &'a serde_json::value::RawValue,
    digest: String,
}

pub struct PaperStore {
    path: PathBuf,
    _lock: File,
    settings_hash: String,
    config: Config,
    sequence: u64,
    last_state: Vec<u8>,
    poisoned: bool,
    file: Option<File>,
    journal_bytes: u64,
    compact_after: u64,
}
fn settings_hash(config: &Config) -> Result<String> {
    let mut simulation = config.simulation.clone();
    simulation.state_path = None;
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&(
            &config.symbols,
            config.depth,
            &config.risk,
            simulation,
            &config.strategy
        ))?)
    ))
}
fn digest(
    version: u32,
    sequence: u64,
    settings: &str,
    state: &serde_json::value::RawValue,
) -> Result<String> {
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&(version, sequence, settings, state))?)
    ))
}
impl PaperStore {
    pub fn open(path: &Path, config: &Config) -> Result<(Self, Option<(PaperBroker, Imbalance)>)> {
        let filename = path
            .file_name()
            .ok_or_else(|| Error::Config("paper state filename required".into()))?;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let path = parent.canonicalize()?.join(filename);
        if path.is_symlink() {
            return Err(Error::Config("paper state must not be a symlink".into()));
        }
        let mut lock_path = path.as_os_str().to_os_string();
        lock_path.push(".lock");
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(PathBuf::from(lock_path))?;
        lock.try_lock()
            .map_err(|_| Error::Config("paper account already in use".into()))?;
        let settings_hash = settings_hash(config)?;
        let mut store = Self {
            path,
            _lock: lock,
            settings_hash,
            config: config.clone(),
            sequence: 0,
            last_state: Vec::new(),
            poisoned: false,
            file: None,
            journal_bytes: 0,
            compact_after: 4 * 1024 * 1024,
        };
        let file = match OpenOptions::new().read(true).append(true).open(&store.path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok((store, None)),
            Err(error) => return Err(error.into()),
        };
        let mut reader = BufReader::new(&file);
        let mut line = Vec::new();
        loop {
            line.clear();
            if reader.read_until(b'\n', &mut line)? == 0 {
                break;
            }
            if !line.ends_with(b"\n") {
                if store.sequence == 0 {
                    return Err(Error::Protocol(
                        "paper journal has no complete checkpoint".into(),
                    ));
                }
                // A crash mid-append can leave only an incomplete final record.
                // Full records with bad checksums/versions are never discarded.
                file.set_len(store.journal_bytes)?;
                file.sync_all()?;
                tracing::warn!(
                    discarded_bytes = line.len(),
                    "recovered incomplete paper journal tail"
                );
                break;
            }
            let envelope: Envelope<'_> = serde_json::from_slice(&line)?;
            if envelope.version != VERSION
                || envelope.sequence == 0
                || (store.sequence > 0 && store.sequence.checked_add(1) != Some(envelope.sequence))
                || envelope.settings_hash != store.settings_hash
                || envelope.digest
                    != digest(
                        envelope.version,
                        envelope.sequence,
                        &envelope.settings_hash,
                        envelope.state,
                    )?
            {
                return Err(Error::Config(
                    "paper checkpoint version, sequence, configuration or checksum mismatch".into(),
                ));
            }
            store.sequence = envelope.sequence;
            store.last_state = envelope.state.get().as_bytes().to_vec();
            store.journal_bytes += line.len() as u64;
        }
        if store.sequence == 0 {
            return Err(Error::Protocol("empty paper account journal".into()));
        }
        let state: SavedState = serde_json::from_slice(&store.last_state)?;
        state.broker.validate_checkpoint(config)?;
        if state.strategy.config != config.strategy {
            return Err(Error::Config(
                "paper strategy configuration mismatch".into(),
            ));
        }
        drop(reader);
        store.file = Some(file);
        Ok((store, Some((state.broker, state.strategy))))
    }
    /// Writes only changed state. A failed write poisons this handle: stop rather
    /// than continuing with possibly uncommitted financial state.
    pub fn save(&mut self, broker: &PaperBroker, strategy: &Imbalance) -> Result<()> {
        if self.poisoned {
            return Err(Error::Task(
                "paper checkpoint writer failed previously".into(),
            ));
        }
        broker.validate_checkpoint(&self.config)?;
        if strategy.config != self.config.strategy {
            return Err(Error::Config(
                "paper strategy configuration mismatch".into(),
            ));
        }
        let state = serde_json::to_vec(&StateRef { broker, strategy })?;
        if state == self.last_state {
            return Ok(());
        }
        let raw: &serde_json::value::RawValue = serde_json::from_slice(&state)?;
        let sequence = self
            .sequence
            .checked_add(1)
            .ok_or_else(|| Error::Task("paper checkpoint sequence exhausted".into()))?;
        let envelope = Envelope {
            version: VERSION,
            sequence,
            settings_hash: self.settings_hash.clone(),
            state: raw,
            digest: digest(VERSION, sequence, &self.settings_hash, raw)?,
        };
        let mut bytes = serde_json::to_vec(&envelope)?;
        bytes.push(b'\n');
        let temp = self
            .path
            .with_file_name(format!(".paper-{}.tmp", uuid::Uuid::new_v4()));
        self.poisoned = true;
        let result = (|| -> Result<()> {
            if let Some(file) = &mut self.file {
                let on_disk = std::fs::metadata(&self.path)?;
                let opened = file.metadata()?;
                if !on_disk.is_file() || on_disk.len() != self.journal_bytes {
                    return Err(Error::Task(
                        "paper journal changed outside its writer".into(),
                    ));
                }
                #[cfg(unix)]
                {
                    use std::os::unix::fs::MetadataExt;
                    if on_disk.ino() != opened.ino() || on_disk.dev() != opened.dev() {
                        return Err(Error::Task(
                            "paper journal was replaced outside its writer".into(),
                        ));
                    }
                }
                #[cfg(not(unix))]
                let _ = opened;
                if self.journal_bytes < self.compact_after {
                    file.write_all(&bytes)?;
                    file.sync_data()?;
                    self.journal_bytes += bytes.len() as u64;
                    return Ok(());
                }
            }
            // Initialization/compaction uses replace-by-rename. Ordinary commits
            // use one append + sync, avoiding per-event directory metadata work.
            let mut file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&temp)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            std::fs::rename(&temp, &self.path)?;
            #[cfg(unix)]
            File::open(self.path.parent().expect("canonical parent"))?.sync_all()?;
            self.file = Some(
                OpenOptions::new()
                    .read(true)
                    .append(true)
                    .open(&self.path)?,
            );
            self.journal_bytes = bytes.len() as u64;
            Ok(())
        })();
        if result.is_err() {
            let _ = std::fs::remove_file(&temp);
        }
        result?;
        self.sequence = sequence;
        self.last_state = state;
        self.poisoned = false;
        tracing::debug!(
            sequence = self.sequence,
            account_fills = broker.portfolio.fills,
            "paper state committed"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn setup() -> (PathBuf, Config, PaperBroker, Imbalance) {
        let path = std::env::temp_dir().join(format!("bruit-store-{}.jsonl", uuid::Uuid::new_v4()));
        let mut config = Config::default();
        config.simulation.state_path = Some(path.clone());
        let broker = PaperBroker::new(config.risk.clone(), config.simulation.clone());
        let strategy = Imbalance::new(config.strategy.clone());
        (path, config, broker, strategy)
    }
    fn clean(path: &Path) {
        let _ = std::fs::remove_file(path);
        let mut lock = path.as_os_str().to_os_string();
        lock.push(".lock");
        let _ = std::fs::remove_file(PathBuf::from(lock));
    }
    #[test]
    fn journal_recovers_only_a_torn_final_append_and_refuses_complete_corruption() {
        let (path, config, broker, strategy) = setup();
        let (mut store, _) = PaperStore::open(&path, &config).unwrap();
        store.save(&broker, &strategy).unwrap();
        drop(store);
        let committed = std::fs::read(&path).unwrap();
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(b"{\"version\":").unwrap();
        drop(file);
        let (store, Some((restored, _))) = PaperStore::open(&path, &config).unwrap() else {
            panic!("missing account")
        };
        assert_eq!(restored.portfolio.cash, broker.portfolio.cash);
        assert_eq!(std::fs::read(&path).unwrap(), committed);
        drop(store);
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(b"{broken}\n").unwrap();
        drop(file);
        assert!(PaperStore::open(&path, &config).is_err());
        assert!(std::fs::read(&path).unwrap().ends_with(b"{broken}\n"));
        clean(&path);
    }
    #[test]
    fn compaction_keeps_latest_account_sequence_and_exclusive_writer() {
        let (path, config, mut broker, strategy) = setup();
        let (mut store, _) = PaperStore::open(&path, &config).unwrap();
        store.save(&broker, &strategy).unwrap();
        broker.portfolio.cash -= rust_decimal::Decimal::ONE;
        store.save(&broker, &strategy).unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap().lines().count(), 2);
        store.compact_after = 1;
        broker.portfolio.cash -= rust_decimal::Decimal::ONE;
        store.save(&broker, &strategy).unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap().lines().count(), 1);
        assert!(PaperStore::open(&path, &config).is_err());
        drop(store);
        let (mut store, Some((mut restored, strategy))) = PaperStore::open(&path, &config).unwrap()
        else {
            panic!("missing account")
        };
        assert_eq!(store.sequence, 3);
        assert_eq!(restored.portfolio.cash, broker.portfolio.cash);
        restored.portfolio.cash -= rust_decimal::Decimal::ONE;
        store.save(&restored, &strategy).unwrap();
        assert_eq!(store.sequence, 4);
        drop(store);
        clean(&path);
    }
}
