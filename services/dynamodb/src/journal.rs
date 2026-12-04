//! Append-only journal of item-level writes layered on top of `state.json`.
//!
//! `state.json` is a full snapshot; rewriting it costs time proportional to
//! the whole database, which made every PutItem/UpdateItem/DeleteItem on a
//! large table pay for re-encoding and rewriting the entire table. Once the
//! snapshot is large enough to matter, item writes instead append one line
//! per operation to `state.journal`:
//!
//! ```text
//! {"snapshot":"<len>:<fnv64 hex>"}            <- header: the snapshot it extends
//! {"tables":[{"name":..,"description":..,"items":{key: item|null},
//!             "streamFrom":n,"streamRecords":[..]}]}
//! ...
//! ```
//!
//! Each record is written with a single `write` before the operation is
//! acknowledged, exactly like the snapshot rename it replaces, so an
//! acknowledged write survives a process crash. Every record carries the
//! *resulting* state of what it touched (item values or tombstones, the table
//! description, and the stream tail from `streamFrom`), so replaying records
//! in order is idempotent.
//!
//! Any other mutation (or the journal outgrowing the snapshot) rewrites
//! `state.json` and starts a fresh journal whose header names the new
//! snapshot. A journal whose header does not match `state.json` byte-for-byte
//! is stale — it was superseded by that snapshot — and is ignored on load. A
//! torn final line (crash mid-append) is ignored too: that operation was
//! never acknowledged.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::model::{Item, StreamRecord, TableDescription};

pub(crate) const JOURNAL_FILE: &str = "state.journal";

/// Snapshots smaller than this are rewritten on every write, as before:
/// they are cheap, and keeping `state.json` current is convenient for
/// inspection.
pub(crate) const DEFAULT_JOURNAL_THRESHOLD: u64 = 256 * 1024;

/// The journal is folded back into a snapshot once it grows past
/// `max(snapshot size, this)`, bounding both disk use and replay time at
/// roughly one snapshot's worth.
pub(crate) const MIN_COMPACT_BYTES: u64 = 4 * 1024 * 1024;

/// 64-bit FNV-1a. Implemented here (not `DefaultHasher`) because the value is
/// persisted and must be stable across toolchains.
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

/// One table's changes in a journal record (owned form, for replay).
#[derive(Deserialize)]
pub(crate) struct TableChange {
    pub name: String,
    pub description: TableDescription,
    pub items: BTreeMap<String, Option<Item>>,
    #[serde(rename = "streamFrom")]
    pub stream_from: usize,
    #[serde(rename = "streamRecords")]
    pub stream_records: Vec<StreamRecord>,
}

#[derive(Deserialize)]
pub(crate) struct Record {
    pub tables: Vec<TableChange>,
}

/// Borrowed form of [`TableChange`], so appending does not clone items.
#[derive(Serialize)]
pub(crate) struct TableChangeRef<'a> {
    pub name: &'a str,
    pub description: &'a TableDescription,
    pub items: BTreeMap<&'a str, Option<&'a Item>>,
    #[serde(rename = "streamFrom")]
    pub stream_from: usize,
    #[serde(rename = "streamRecords")]
    pub stream_records: &'a [StreamRecord],
}

#[derive(Serialize)]
struct RecordRef<'a> {
    tables: &'a [TableChangeRef<'a>],
}

/// An open journal extending the current snapshot.
pub(crate) struct Journal {
    file: std::fs::File,
    /// Bytes in the journal file, header included.
    pub bytes: u64,
}

pub(crate) fn journal_path(dir: &Path) -> PathBuf {
    dir.join(JOURNAL_FILE)
}

impl Journal {
    /// Atomically replaces any existing journal with an empty one bound to
    /// `snapshot` (the exact bytes just written to `state.json`).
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
    pub fn append(&mut self, tables: &[TableChangeRef<'_>]) -> std::io::Result<()> {
        let mut line = serde_json::to_vec(&RecordRef { tables }).map_err(std::io::Error::other)?;
        line.push(b'\n');
        self.file.write_all(&line)?;
        self.bytes += line.len() as u64;
        Ok(())
    }
}

/// What [`read`] found next to a snapshot.
pub(crate) struct Replay {
    /// Complete records that extend `snapshot`, in order.
    pub records: Vec<Record>,
    /// Whether a journal file exists at all (stale or not).
    pub file_present: bool,
}

/// Reads the journal records that extend `snapshot`. A missing journal, a
/// stale one (header names another snapshot), or an unreadable one yields no
/// records; reading stops at the first torn or undecodable line.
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fnv_is_stable() {
        // Persisted on disk: must never change.
        assert_eq!(fnv1a64(b""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(fnv1a64(b"a"), 0xaf63_dc4c_8601_ec8c);
    }

    #[test]
    fn stale_and_torn_journals_are_ignored() {
        let dir = std::env::temp_dir().join(format!(
            "ddb-journal-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let desc: TableDescription = serde_json::from_value(serde_json::json!({
            "CreationDateTime": 0, "ItemCount": 0, "TableArn": "arn", "TableName": "t",
            "TableSizeBytes": 0, "TableStatus": "ACTIVE"
        }))
        .unwrap();
        let item: Item = Item::new();
        let mut j = Journal::start(&dir, b"snap-1").unwrap();
        let change = |k: &'static str| TableChangeRef {
            name: "t",
            description: &desc,
            items: BTreeMap::from([(k, Some(&item))]),
            stream_from: 0,
            stream_records: &[],
        };
        j.append(&[change("a")]).unwrap();
        j.append(&[change("b")]).unwrap();
        assert_eq!(read(&dir, b"snap-1").records.len(), 2);
        // A different snapshot supersedes the journal.
        let stale = read(&dir, b"snap-2");
        assert!(stale.records.is_empty() && stale.file_present);
        // A torn tail is dropped; complete records before it survive.
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(journal_path(&dir))
            .unwrap();
        f.write_all(b"{\"tables\":[{\"na").unwrap();
        assert_eq!(read(&dir, b"snap-1").records.len(), 2);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
