//! Append-only journal of message-level changes layered on top of
//! `state.json`.
//!
//! `persist()` re-encodes and rewrites every queue's every message, so
//! SendMessage / ReceiveMessage / DeleteMessage on a deep backlog paid time
//! proportional to the whole backlog. Once the snapshot is large enough to
//! matter, those operations instead append one line per operation to
//! `state.journal`:
//!
//! ```text
//! {"snapshot":"<len>:<fnv64 hex>"}           <- header: the snapshot it extends
//! {"queues":[{"name":..,"sequence":n,"dedup":{..}|absent,
//!             "removed":[ids],"upserts":[MessageState..]}]}
//! ```
//!
//! Replay applies, per queue and in order: drop `removed` message ids, then
//! replace each upserted message in place by id or append it (messages are
//! only ever appended, modified in place, or removed, so this reproduces the
//! slice order). Records carry resulting values, so replay is idempotent.
//!
//! Any other mutation, or the journal outgrowing the snapshot, rewrites
//! `state.json` and starts a fresh journal bound to it. A journal whose
//! header does not match `state.json` is stale and ignored; a torn final
//! line (crash mid-append) is ignored — that operation was never
//! acknowledged.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::model::{DeduplicationState, MessageState};

pub(crate) const JOURNAL_FILE: &str = "state.journal";

/// Snapshots smaller than this are rewritten on every write, as before.
pub(crate) const DEFAULT_JOURNAL_THRESHOLD: u64 = 256 * 1024;

/// Compact once the journal exceeds `max(snapshot size, this)`.
pub(crate) const MIN_COMPACT_BYTES: u64 = 4 * 1024 * 1024;

/// 64-bit FNV-1a; persisted, so it must be stable across toolchains.
fn fnv1a64(data: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in data {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn snapshot_tag(snapshot: &[u8]) -> String {
    format!("{}:{:016x}", snapshot.len(), fnv1a64(snapshot))
}

#[derive(Serialize, Deserialize)]
struct Header {
    snapshot: String,
}

#[derive(Deserialize)]
pub(crate) struct QueueChange {
    pub name: String,
    pub sequence: u64,
    #[serde(default)]
    pub dedup: Option<BTreeMap<String, DeduplicationState>>,
    pub removed: Vec<String>,
    pub upserts: Vec<MessageState>,
}

#[derive(Deserialize)]
pub(crate) struct Record {
    pub queues: Vec<QueueChange>,
}

#[derive(Serialize)]
pub(crate) struct QueueChangeRef<'a> {
    pub name: &'a str,
    pub sequence: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dedup: Option<&'a BTreeMap<String, DeduplicationState>>,
    pub removed: &'a [String],
    pub upserts: Vec<&'a MessageState>,
}

#[derive(Serialize)]
struct RecordRef<'a> {
    queues: &'a [QueueChangeRef<'a>],
}

pub(crate) struct Journal {
    file: std::fs::File,
    pub bytes: u64,
}

pub(crate) fn journal_path(dir: &Path) -> PathBuf {
    dir.join(JOURNAL_FILE)
}

impl Journal {
    /// Atomically replaces any journal with an empty one bound to `snapshot`.
    pub fn start(dir: &Path, snapshot: &[u8]) -> std::io::Result<Journal> {
        let mut header = serde_json::to_vec(&Header {
            snapshot: snapshot_tag(snapshot),
        })
        .map_err(std::io::Error::other)?;
        header.push(b'\n');
        let path = journal_path(dir);
        let tmp = path.with_extension("journal.tmp");
        std::fs::write(&tmp, &header)?;
        std::fs::rename(&tmp, &path)?;
        let file = std::fs::OpenOptions::new().append(true).open(&path)?;
        Ok(Journal {
            file,
            bytes: header.len() as u64,
        })
    }

    /// Appends one record (one operation) with a single write.
    pub fn append(&mut self, queues: &[QueueChangeRef<'_>]) -> std::io::Result<()> {
        let mut line = serde_json::to_vec(&RecordRef { queues }).map_err(std::io::Error::other)?;
        line.push(b'\n');
        self.file.write_all(&line)?;
        self.bytes += line.len() as u64;
        Ok(())
    }
}

pub(crate) struct Replay {
    pub records: Vec<Record>,
    pub file_present: bool,
}

/// Reads the complete records that extend `snapshot` (none if the journal is
/// missing, stale, or unreadable; stops at the first torn line).
pub(crate) fn read(dir: &Path, snapshot: &[u8]) -> Replay {
    let data = match std::fs::read(journal_path(dir)) {
        Ok(d) => d,
        Err(_) => {
            return Replay {
                records: Vec::new(),
                file_present: false,
            }
        }
    };
    let mut records = Vec::new();
    let mut lines = data.split_inclusive(|&b| b == b'\n');
    let header_ok = lines
        .next()
        .filter(|l| l.ends_with(b"\n"))
        .and_then(|l| serde_json::from_slice::<Header>(l).ok())
        .is_some_and(|h| h.snapshot == snapshot_tag(snapshot));
    if header_ok {
        for line in lines {
            if !line.ends_with(b"\n") {
                break;
            }
            match serde_json::from_slice::<Record>(line) {
                Ok(r) => records.push(r),
                Err(_) => break,
            }
        }
    }
    Replay {
        records,
        file_present: true,
    }
}

/// Replays journal records onto one queue's message slice.
///
/// Holds an id index for the whole replay, so applying R records to a queue
/// of N messages costs O(N + total record size) rather than O(R * N)
/// (rebuilding the index per record made a restart over a deep queue take
/// minutes).
pub(crate) struct QueueReplay {
    slots: Vec<Option<MessageState>>,
    index: std::collections::HashMap<String, usize>,
}

impl QueueReplay {
    pub fn new(messages: Vec<MessageState>) -> Self {
        let index = messages
            .iter()
            .enumerate()
            .map(|(i, m)| (m.id.clone(), i))
            .collect();
        QueueReplay {
            slots: messages.into_iter().map(Some).collect(),
            index,
        }
    }

    /// Drops `removed` ids, then replaces each upsert in place by id or
    /// appends it — the order the live slice had.
    pub fn apply(&mut self, change: QueueChange) {
        for id in &change.removed {
            if let Some(i) = self.index.remove(id) {
                self.slots[i] = None;
            }
        }
        for message in change.upserts {
            match self.index.get(&message.id) {
                Some(&i) => self.slots[i] = Some(message),
                None => {
                    self.index.insert(message.id.clone(), self.slots.len());
                    self.slots.push(Some(message));
                }
            }
        }
    }

    pub fn finish(self) -> Vec<MessageState> {
        self.slots.into_iter().flatten().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fnv_is_stable() {
        assert_eq!(fnv1a64(b"a"), 0xaf63_dc4c_8601_ec8c);
    }

    fn msg(id: &str, body: &str) -> MessageState {
        MessageState {
            id: id.to_string(),
            body: body.to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn apply_removes_then_upserts_in_place_or_appends() {
        let mut replay = QueueReplay::new(vec![msg("a", "1"), msg("b", "1"), msg("c", "1")]);
        replay.apply(QueueChange {
            name: "q".into(),
            sequence: 0,
            dedup: None,
            removed: vec!["a".into()],
            upserts: vec![msg("c", "2"), msg("d", "1")],
        });
        // A later record re-adding a removed id appends it.
        replay.apply(QueueChange {
            name: "q".into(),
            sequence: 0,
            dedup: None,
            removed: vec!["b".into()],
            upserts: vec![msg("a", "3")],
        });
        let messages = replay.finish();
        let got: Vec<(&str, &str)> = messages
            .iter()
            .map(|m| (m.id.as_str(), m.body.as_str()))
            .collect();
        assert_eq!(got, vec![("c", "2"), ("d", "1"), ("a", "3")]);
    }
}
