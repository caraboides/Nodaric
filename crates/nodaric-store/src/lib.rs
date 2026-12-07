//! `nodaric-store` is the lowest storage layer of the metadata plane.
//!
//! The crate is a pure `redb` wrapper without a dependency on `nodaric-core`
//! or openraft. All Raft tables share one addressing scheme: the key is
//! always the 8-byte group id (big-endian) followed by the actual inner
//! key. A range `group..group + 1` therefore hits exactly one group, and
//! one table suffices for all groups.
//!
//! Durability: `redb` is itself WAL-free (copy-on-write); the fsync happens
//! in the caller flow in `WriteTransaction::commit()`.

use std::path::Path;

use redb::{ReadTransaction, TableDefinition, WriteTransaction};

/// Errors of the storage layer.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The database file could not be opened or created.
    #[error("database could not be opened: {0}")]
    Database(#[from] redb::DatabaseError),
    /// The transaction could not be started (boxed: the redb error is
    /// large; clippy `result_large_err` on every Result return).
    #[error("transaction could not be started: {0}")]
    Transaction(#[source] Box<redb::TransactionError>),
}

impl From<redb::TransactionError> for Error {
    fn from(e: redb::TransactionError) -> Self {
        Self::Transaction(Box::new(e))
    }
}

/// Raft log table: key = group (8 B) ++ index (8 B), value = entry bytes.
pub const LOG_TABLE: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("raft_log");

/// Table of applied state machine data: key = group (8 B) ++ inner bytes.
pub const SM_TABLE: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("raft_sm");

/// A single `redb` database file as the storage of one node.
pub struct Store {
    db: redb::Database,
}

impl Store {
    /// Opens the database at `path`; creates it if the file is missing.
    ///
    /// redb does not hold the exclusive lock in the `Database` handle alone,
    /// but in its transaction reference graph: after the last `Arc<Store>`
    /// drop (shutdown wait loop) the release can be delayed by scheduler
    /// deadlines — under CPU load an immediate re-open already fell through
    /// as `DatabaseAlreadyOpen` (ledger cluster_http flake). Hence: exactly
    /// this error is retried with a bound (the holders run out, the lock
    /// release is synchronous to the drop); all other errors propagate
    /// immediately. If the lock stays held for good (two real holders on
    /// the same file), the error arrives unchanged after the deadline.
    pub fn open(path: &Path) -> Result<Self, Error> {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            match redb::Database::create(path) {
                Ok(db) => return Ok(Self { db }),
                Err(e @ redb::DatabaseError::DatabaseAlreadyOpen) => {
                    if std::time::Instant::now() >= deadline {
                        return Err(Error::Database(e));
                    }
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                Err(e) => return Err(Error::Database(e)),
            }
        }
    }

    /// Begins a write transaction. Committing (incl. fsync) via
    /// `WriteTransaction::commit()`; the caller propagates errors from there.
    pub fn writer(&self) -> Result<WriteTransaction, Error> {
        Ok(self.db.begin_write()?)
    }

    /// Begins a snapshot read transaction.
    pub fn reader(&self) -> Result<ReadTransaction, Error> {
        Ok(self.db.begin_read()?)
    }
}

/// Builds the table key: group prefix (8 B, big-endian) ++ inner key.
pub fn group_key(group_id: u64, inner: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(8 + inner.len());
    key.extend_from_slice(&group_id.to_be_bytes());
    key.extend_from_slice(inner);
    key
}

/// Key of a log row: group prefix ++ index (8 B, big-endian).
pub fn log_key(group_id: u64, index: u64) -> Vec<u8> {
    group_key(group_id, &index.to_be_bytes())
}

/// Range bounds of a group: `start` inclusive, end exclusive (prefix of the
/// next group). `None` as end only for `group_id == u64::MAX`; there use
/// unbounded `start..`.
pub fn group_bounds(group_id: u64) -> (Vec<u8>, Option<Vec<u8>>) {
    (
        group_id.to_be_bytes().to_vec(),
        group_id
            .checked_add(1)
            .map(|next| next.to_be_bytes().to_vec()),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_log_rows() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(&dir.path().join("store.redb")).unwrap();

        let tx = store.writer().unwrap();
        {
            let mut log = tx.open_table(LOG_TABLE).unwrap();
            for index in 0..3u64 {
                let key = log_key(1, index);
                log.insert(&key[..], b"payload".as_slice()).unwrap();
            }
        }
        tx.commit().unwrap();

        let rx = store.reader().unwrap();
        let log = rx.open_table(LOG_TABLE).unwrap();
        let (start, end) = group_bounds(1);
        let end = end.unwrap();
        let rows: Vec<(Vec<u8>, Vec<u8>)> = log
            .range(&start[..]..&end[..])
            .unwrap()
            .map(|entry| {
                let (k, v) = entry.unwrap();
                (k.value().to_vec(), v.value().to_vec())
            })
            .collect();
        assert_eq!(rows.len(), 3);
        for (index, row) in rows.iter().enumerate() {
            assert_eq!(row.0, log_key(1, index as u64));
            assert_eq!(row.1, b"payload".as_slice());
        }

        let (start2, end2) = group_bounds(2);
        let end2 = end2.unwrap();
        assert_eq!(log.range(&start2[..]..&end2[..]).unwrap().count(), 0);
    }

    /// Task 18 (cluster_http flake class): an open on a still-locked file
    /// must hold out the DEADLINE until the holder falls — here: the
    /// holder drop from another thread after ~200 ms.
    #[test]
    fn open_waits_bounded_for_lock_release() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.redb");
        let holder = Store::open(&path).unwrap();
        let t = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(200));
            drop(holder);
        });
        let reopened = Store::open(&path).expect("open waits out the release");
        t.join().unwrap();
        drop(reopened);
    }
}
