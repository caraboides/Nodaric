//! `nodaric-store` ist die unterste Speicherschicht der Metadata-Ebene.
//!
//! Das Crate ist ein reiner `redb`-Wrapper ohne Abhaengigkeit von `nodaric-core`
//! oder openraft. Alle Raft-Tabellen teilen ein Adressschema: Der Schluessel ist
//! immer die 8 Byte grosse Gruppen-ID (big-endian) gefolgt vom eigentlichen
//! Innenschluessel. Ein Bereich `group..group + 1` trifft damit exakt eine
//! Gruppe, und eine Tabelle genuegt fuer alle Gruppen.
//!
//! Haltbarkeit: `redb` ist selbst WAL-frei (Copy-on-Write); der fsync passiert
//! im Aufruferfluss in `WriteTransaction::commit()`.

use std::path::Path;

use redb::{ReadTransaction, TableDefinition, WriteTransaction};

/// Fehler der Speicherschicht.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Datenbankdatei konnte nicht geoeffnet oder angelegt werden.
    #[error("Datenbank konnte nicht geoeffnet werden: {0}")]
    Database(#[from] redb::DatabaseError),
    /// Transaktion konnte nicht begonnen werden.
    #[error("Transaktion konnte nicht begonnen werden: {0}")]
    Transaction(#[from] redb::TransactionError),
}

/// Raft-Log-Tabelle: Schluessel = Gruppe (8 B) ++ Index (8 B), Wert = Entry-Bytes.
pub const LOG_TABLE: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("raft_log");

/// Tabelle der angewandten State-Machine-Daten: Schluessel = Gruppe (8 B) ++ innere Bytes.
pub const SM_TABLE: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("raft_sm");

/// Dynamische Meta-Tabelle pro Namen (z. B. `"meta_buckets"`). Der Rueckgabewert
/// lebt so lange wie `name`; Tabellen werden bei `open_table` automatisch angelegt.
pub fn meta_table(name: &str) -> TableDefinition<'_, &[u8], &[u8]> {
    TableDefinition::new(name)
}

/// Einzelne `redb`-Datenbankdatei als Speicher eines Knotens.
pub struct Store {
    db: redb::Database,
}

impl Store {
    /// Oeffnet die Datenbank in `path`; legt sie an, wenn die Datei fehlt.
    ///
    /// redb haelt die Exklusiv-Sperre nicht im `Database`-Handle allein,
    /// sondern in dessen Transaktions-Referenzgraph: Nach dem letzten
    /// `Arc<Store>`-Drop (shutdown-Warteschleife) kann die Freigabe um
    /// Scheduler-Fristen verspaetet sein — unter CPU-Last fiel ein
    /// sofortiger Re-Open schon als `DatabaseAlreadyOpen` durch (Ledger
    /// cluster_http-Flake). Daher: genau dieser Fehler wird bounded
    /// nachgewaehlt (die Halter werden gelaufen, der Sperr-Release ist
    /// synchron zum Drop); alle anderen Fehler propagieren sofort. Bleibt
    /// die Sperre dauerhaft belegt (zwei echte Halter auf derselben
    /// Datei), kommt der Fehler nach der Frist unveraendert.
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

    /// Beginnt eine Schreibtransaktion. Committen (inkl. fsync) ueber
    /// `WriteTransaction::commit()`; Fehler dorthin propagiert der Aufrufer.
    pub fn writer(&self) -> Result<WriteTransaction, Error> {
        Ok(self.db.begin_write()?)
    }

    /// Beginnt eine Snapshot-Lesetransaktion.
    pub fn reader(&self) -> Result<ReadTransaction, Error> {
        Ok(self.db.begin_read()?)
    }
}

/// Baut den Tabellen-Schluessel: Gruppen-Praefix (8 B, big-endian) ++ Innenschluessel.
pub fn group_key(group_id: u64, inner: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(8 + inner.len());
    key.extend_from_slice(&group_id.to_be_bytes());
    key.extend_from_slice(inner);
    key
}

/// Schluessel einer Log-Zeile: Gruppen-Praefix ++ Index (8 B, big-endian).
pub fn log_key(group_id: u64, index: u64) -> Vec<u8> {
    group_key(group_id, &index.to_be_bytes())
}

/// Bereichsgrenzen einer Gruppe: `start` inklusiv, Ende exklusiv (Praefix der
/// naechsten Gruppe). `None` als Ende nur bei `group_id == u64::MAX`; dort dann
/// unbounded `start..` verwenden.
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
    use redb::ReadableTable;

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

    /// Task 18 (cluster_http-Flake-Klasse): ein Open auf eine noch gesperrte
    /// Datei muss die FRIST durchhalten, bis der Halter faellt — hier: der
    /// Holder-Drop aus einem anderen Thread nach ~200 ms.
    #[test]
    fn open_wartet_bounded_auf_lockfreigabe() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.redb");
        let holder = Store::open(&path).unwrap();
        let t = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(200));
            drop(holder);
        });
        let reopened = Store::open(&path).expect("open waitet die Freigabe ab");
        t.join().unwrap();
        drop(reopened);
    }
}
