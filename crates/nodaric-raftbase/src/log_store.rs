//! Persistenter OpenRaft-Log-Store auf `nodaric-store` (redb).
//!
//! Ein `LogStore<C>` ist die Log-Schicht EINER Raft-Gruppe; er adressiert im
//! geteilten redb die Tabellen `LOG_TABLE` (Gruppe ++ Index -> Entry-JSON) und
//! `STATE_TABLE` (Gruppe -> {last_purged, committed, vote}).
//!
//! Haltbarkeit: Jede Mutation laeuft in EINER Schreibtransaktion; die
//! `IOFlushed`-Rueckmeldung in `append` erfolgt erst NACH `tx.commit()`
//! (fsync-before-reply, analog zu den Haltbarkeitsregeln aus plan-2-design).
//! Leser oeffnen pro Aufruf eine frische Lesetransaktion, ein einmal
//! erzeugter `LogReader` sieht also auch spaeter angehaengte Entries.

use std::io;
use std::marker::PhantomData;
use std::ops::RangeBounds;
use std::sync::Arc;

use nodaric_store::{group_bounds, log_key, Store};
use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage};
use openraft::type_config::alias::{LogIdOf, VoteOf};
use openraft::RaftTypeConfig;
use redb::{ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};

use crate::types::{GroupId, NodeId, NodeInfo};

/// Gruppe -> persistenter Log-Zustand als JSON ({last_purged, committed, vote}).
pub const STATE_TABLE: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("raft_state");

/// Zustand einer Gruppe, wie er in `STATE_TABLE` liegt.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(bound = "")]
struct GroupState<C: RaftTypeConfig> {
    last_purged: Option<LogIdOf<C>>,
    committed: Option<LogIdOf<C>>,
    vote: Option<VoteOf<C>>,
}

/// Persistenter Log-Speicher einer Raft-Gruppe auf der geteilten redb-Datei.
///
/// `C::NodeId`/`C::Node` sind auf die Metadata-Ebenen-Typen festgelegt; die
/// Serde-Schranken ergeben sich aus der JSON-Ablage von Entries und Zustand.
pub struct LogStore<C>
where
    C: RaftTypeConfig<NodeId = NodeId, Node = NodeInfo>,
    C::Entry: Serialize + for<'de> Deserialize<'de>,
    LogIdOf<C>: Serialize + for<'de> Deserialize<'de>,
    VoteOf<C>: Serialize + for<'de> Deserialize<'de>,
{
    store: Arc<Store>,
    group: GroupId,
    _c: PhantomData<C>,
}

impl<C> Clone for LogStore<C>
where
    C: RaftTypeConfig<NodeId = NodeId, Node = NodeInfo>,
    C::Entry: Serialize + for<'de> Deserialize<'de>,
    LogIdOf<C>: Serialize + for<'de> Deserialize<'de>,
    VoteOf<C>: Serialize + for<'de> Deserialize<'de>,
{
    fn clone(&self) -> Self {
        Self {
            store: self.store.clone(),
            group: self.group,
            _c: PhantomData,
        }
    }
}

impl<C> LogStore<C>
where
    C: RaftTypeConfig<NodeId = NodeId, Node = NodeInfo>,
    C::Entry: Serialize + for<'de> Deserialize<'de>,
    LogIdOf<C>: Serialize + for<'de> Deserialize<'de>,
    VoteOf<C>: Serialize + for<'de> Deserialize<'de>,
{
    /// Bindet die Gruppe `group` an die gemeinsame Datenbank `store`.
    pub fn new(store: Arc<Store>, group: GroupId) -> Self {
        Self {
            store,
            group,
            _c: PhantomData,
        }
    }

    /// Zeilen schluessel der STATE-Tabelle: reines Gruppen-Praefix (8 B BE).
    fn state_key(&self) -> Vec<u8> {
        group_bounds(self.group.0).0
    }

    /// Laedt den Zustand mit frischer Lesetransaktion.
    fn read_state_rx(&self, rx: &redb::ReadTransaction) -> Result<GroupState<C>, io::Error> {
        let key = self.state_key();
        // Frische DB: Tabelle kann fehlen; open_table wuerfe, fehlend = leer.
        let Some(table) = read_table(rx, STATE_TABLE)? else {
            return Ok(GroupState::default());
        };
        let json = table
            .get(&key[..])
            .map_err(io_err)?
            .map(|v| v.value().to_vec());
        state_from_json(&json)
    }

    /// Liest den Zustand innerhalb einer offenen Schreibtransaktion.
    fn read_state_tx(&self, tx: &mut redb::WriteTransaction) -> Result<GroupState<C>, io::Error> {
        let key = self.state_key();
        let table = tx.open_table(STATE_TABLE).map_err(io_err)?;
        let json = table
            .get(&key[..])
            .map_err(io_err)?
            .map(|v| v.value().to_vec());
        state_from_json(&json)
    }

    /// Schreibt den Zustand in eine offene Schreibtransaktion (Commit dort).
    fn write_state_tx(
        &self,
        tx: &mut redb::WriteTransaction,
        state: &GroupState<C>,
    ) -> Result<(), io::Error> {
        let json = serde_json::to_vec(state).map_err(io_err)?;
        let key = self.state_key();
        let mut table = tx.open_table(STATE_TABLE).map_err(io_err)?;
        table.insert(&key[..], json.as_slice()).map_err(io_err)?;
        Ok(())
    }

    /// LogId des letzten vorhandenen Entries der Gruppe (ohne Entschluesselung
    /// aller Zeilen: Rueckwaerts ueber die BE-Byte-Schluessel).
    fn last_entry_log_id(
        &self,
        table: &impl ReadableTable<&'static [u8], &'static [u8]>,
    ) -> Result<Option<LogIdOf<C>>, io::Error> {
        let (start, end) = group_bounds(self.group.0);
        let range: (std::ops::Bound<&[u8]>, std::ops::Bound<&[u8]>) = (
            std::ops::Bound::Included(&start[..]),
            end.as_ref().map_or(std::ops::Bound::Unbounded, |e| {
                std::ops::Bound::Excluded(&e[..])
            }),
        );
        let mut iter = table.range::<&[u8]>(range).map_err(io_err)?;
        match iter.next_back().transpose().map_err(io_err)? {
            Some((_, v)) => {
                let entry: C::Entry = serde_json::from_slice(v.value()).map_err(io_err)?;
                Ok(Some(entry.log_id()))
            }
            None => Ok(None),
        }
    }
}

/// Alle redb-/Serde-Fehler werden zu `io::Error` gefaltet (offenes API der
/// Storage-Traits); die Meldung bleibt lesbar.
fn io_err<E: std::fmt::Display>(e: E) -> io::Error {
    io::Error::other(e.to_string())
}

/// Hebt den gespeicherten JSON-Wert zurueck; fehlende Zeile = Default-Zustand.
fn state_from_json<C>(json: &Option<Vec<u8>>) -> Result<GroupState<C>, io::Error>
where
    C: RaftTypeConfig<NodeId = NodeId, Node = NodeInfo>,
    C::Entry: Serialize + for<'de> Deserialize<'de>,
    LogIdOf<C>: Serialize + for<'de> Deserialize<'de>,
    VoteOf<C>: Serialize + for<'de> Deserialize<'de>,
{
    match json.as_deref() {
        Some(bytes) => Ok(serde_json::from_slice(bytes).map_err(io_err)?),
        None => Ok(GroupState::default()),
    }
}

/// Oeffnet eine Lesetabelle; eine fehlende Tabelle (frische DB) bedeutet leer.
fn read_table<K, V>(
    rx: &redb::ReadTransaction,
    def: TableDefinition<'_, K, V>,
) -> Result<Option<redb::ReadOnlyTable<K, V>>, io::Error>
where
    K: redb::Key + 'static,
    V: redb::Value + 'static,
{
    match rx.open_table(def) {
        Ok(t) => Ok(Some(t)),
        Err(redb::TableError::TableDoesNotExist(_)) => Ok(None),
        Err(e) => Err(io_err(e)),
    }
}

impl<C> RaftLogReader<C> for LogStore<C>
where
    C: RaftTypeConfig<NodeId = NodeId, Node = NodeInfo>,
    C::Entry: Serialize + for<'de> Deserialize<'de>,
    LogIdOf<C>: Serialize + for<'de> Deserialize<'de>,
    VoteOf<C>: Serialize + for<'de> Deserialize<'de>,
{
    /// Oeffnet pro Aufruf eine frische Lesetransaktion; ein Reader sieht damit
    /// auch nach seiner Erzeugung geschriebene Entries (Suite:
    /// `log_reader_reads_new_entries`).
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + std::fmt::Debug + Send>(
        &mut self,
        range: RB,
    ) -> Result<Vec<C::Entry>, io::Error> {
        use std::ops::Bound;
        // Unter/ober Grenze in Index-Raum; die Index-Bytes sind BE, also ist
        // die BYTE-Reihenfolge im Gruppenbereich gleich der Index-Reihenfolge.
        let from: u64 = match range.start_bound() {
            Bound::Included(i) => *i,
            Bound::Excluded(i) => i.saturating_add(1),
            Bound::Unbounded => 0,
        };
        let to_excl: u128 = match range.end_bound() {
            Bound::Included(i) => *i as u128 + 1,
            Bound::Excluded(i) => *i as u128,
            Bound::Unbounded => u64::MAX as u128 + 1,
        };
        if from as u128 >= to_excl {
            return Ok(Vec::new());
        }
        let rx = self.store.reader().map_err(io_err)?;
        let Some(table) = read_table(&rx, nodaric_store::LOG_TABLE)? else {
            return Ok(Vec::new()); // frische DB: noch keine Entries
        };
        let lo = log_key(self.group.0, from);
        let (prefix, end) = group_bounds(self.group.0);
        let bounds: (Bound<&[u8]>, Bound<&[u8]>) = (
            Bound::Included(&lo[..]),
            end.as_ref()
                .map_or(Bound::Unbounded, |e| Bound::Excluded(&e[..])),
        );
        let mut out = Vec::new();
        let mut iter = table.range::<&[u8]>(bounds).map_err(io_err)?;
        while let Some((k, v)) = iter.next().transpose().map_err(io_err)? {
            // Nach dem Gruppen-Praefix stehen 8 Index-Bytes; Gruppe pruefen
            // (noetig bei lo aus der naechsten Gruppe) und Index filtern.
            let key = k.value();
            if key.len() < 16 || key[..8] != prefix[..] {
                break;
            }
            let index = u64::from_be_bytes(key[8..16].try_into().unwrap());
            if index as u128 >= to_excl {
                break;
            }
            out.push(serde_json::from_slice(v.value()).map_err(io_err)?);
        }
        Ok(out)
    }

    async fn read_vote(&mut self) -> Result<Option<VoteOf<C>>, io::Error> {
        let rx = self.store.reader().map_err(io_err)?;
        Ok(self.read_state_rx(&rx)?.vote)
    }
}

impl<C> RaftLogStorage<C> for LogStore<C>
where
    C: RaftTypeConfig<NodeId = NodeId, Node = NodeInfo>,
    C::Entry: Serialize + for<'de> Deserialize<'de>,
    LogIdOf<C>: Serialize + for<'de> Deserialize<'de>,
    VoteOf<C>: Serialize + for<'de> Deserialize<'de>,
{
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<C>, io::Error> {
        let rx = self.store.reader().map_err(io_err)?;
        let state = self.read_state_rx(&rx)?;
        let last = match read_table(&rx, nodaric_store::LOG_TABLE)? {
            Some(table) => self.last_entry_log_id(&table)?,
            None => None,
        }
        .or_else(|| state.last_purged.clone());
        Ok(LogState {
            last_purged_log_id: state.last_purged,
            last_log_id: last,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<C>) -> Result<(), io::Error> {
        let mut tx = self.store.writer().map_err(io_err)?;
        let mut state = self.read_state_tx(&mut tx)?;
        state.vote = Some(vote.clone());
        self.write_state_tx(&mut tx, &state)?;
        // Persistenz vor Rueckkehr (Trait-Vertrag).
        tx.commit().map_err(io_err)?;
        Ok(())
    }

    async fn save_committed(&mut self, committed: Option<LogIdOf<C>>) -> Result<(), io::Error> {
        let mut tx = self.store.writer().map_err(io_err)?;
        let mut state = self.read_state_tx(&mut tx)?;
        state.committed = committed;
        self.write_state_tx(&mut tx, &state)?;
        tx.commit().map_err(io_err)?;
        Ok(())
    }

    async fn read_committed(&mut self) -> Result<Option<LogIdOf<C>>, io::Error> {
        let rx = self.store.reader().map_err(io_err)?;
        Ok(self.read_state_rx(&rx)?.committed)
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<C>) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = C::Entry>,
        I::IntoIter: Send,
    {
        let result = (|| -> Result<(), io::Error> {
            let tx = self.store.writer().map_err(io_err)?;
            {
                let mut table = tx.open_table(nodaric_store::LOG_TABLE).map_err(io_err)?;
                for entry in entries {
                    let key = log_key(self.group.0, entry.index());
                    let json = serde_json::to_vec(&entry).map_err(io_err)?;
                    table.insert(&key[..], json.as_slice()).map_err(io_err)?;
                }
            }
            tx.commit().map_err(io_err)
        })();
        // fsync-before-reply: der Callback feuert erst nach erfolgreichem
        // Commit; bei Fehler wird er mit dem Fehler informiert.
        match result {
            Ok(()) => callback.io_completed(Ok(())),
            Err(e) => {
                let msg = e.to_string();
                callback.io_completed(Err(io::Error::other(msg.clone())));
                return Err(io::Error::other(msg));
            }
        }
        Ok(())
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogIdOf<C>>) -> Result<(), io::Error> {
        // from = Index hinter dem zu haltenden Entry; bei u64::MAX gibt es
        // nichts zu schneiden (checked, damit kein Overflow aus dem Add kommt).
        let from = match last_log_id {
            None => 0,
            Some(id) => match id.index().checked_add(1) {
                Some(next) => next,
                None => return Ok(()),
            },
        };
        let tx = self.store.writer().map_err(io_err)?;
        {
            let mut table = tx.open_table(nodaric_store::LOG_TABLE).map_err(io_err)?;
            let lo = log_key(self.group.0, from);
            let (_, end) = group_bounds(self.group.0);
            let bounds: (std::ops::Bound<&[u8]>, std::ops::Bound<&[u8]>) = (
                std::ops::Bound::Included(&lo[..]),
                end.as_ref().map_or(std::ops::Bound::Unbounded, |e| {
                    std::ops::Bound::Excluded(&e[..])
                }),
            );
            let keys: Vec<Vec<u8>> = table
                .range::<&[u8]>(bounds)
                .map_err(io_err)?
                .map(|r| r.map(|(k, _)| k.value().to_vec()))
                .collect::<Result<_, _>>()
                .map_err(io_err)?;
            for k in keys {
                table.remove(&k[..]).map_err(io_err)?;
            }
        }
        tx.commit().map_err(io_err)?;
        Ok(())
    }

    async fn purge(&mut self, log_id: LogIdOf<C>) -> Result<(), io::Error> {
        // Entfernt alles bis inkl. `log_id` und setzt last_purged — in EINER
        // Transaktion, damit kein Reader je ein Loch sieht.
        let mut tx = self.store.writer().map_err(io_err)?;
        {
            let mut table = tx.open_table(nodaric_store::LOG_TABLE).map_err(io_err)?;
            let lo = log_key(self.group.0, 0);
            let hi = log_key(self.group.0, log_id.index());
            let keys: Vec<Vec<u8>> = table
                .range(&lo[..]..=&hi[..])
                .map_err(io_err)?
                .map(|r| r.map(|(k, _)| k.value().to_vec()))
                .collect::<Result<_, _>>()
                .map_err(io_err)?;
            for k in keys {
                table.remove(&k[..]).map_err(io_err)?;
            }
        }
        let mut state = self.read_state_tx(&mut tx)?;
        state.last_purged = Some(log_id);
        self.write_state_tx(&mut tx, &state)?;
        tx.commit().map_err(io_err)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    use futures::stream::TryStreamExt;
    use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine};
    use openraft::testing::log::{StoreBuilder, Suite};
    use openraft::type_config::alias::{SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
    use openraft::type_config::TypeConfigExt;
    use openraft::vote::RaftLeaderIdExt;
    use openraft::{OptionalSend, StorageError, StoredMembership};
    use tempfile::TempDir;

    // Die Suite konstruiert Test-Knoten aus u64 (C::NodeId: From<u64>).
    // Nur im Test: Identitaet bleibt der 16-Byte-Wert, u64-Ableitungen sind
    // laut design.md keine Identitaet.
    impl From<u64> for NodeId {
        fn from(n: u64) -> Self {
            NodeId((n as u128).to_be_bytes())
        }
    }

    openraft::declare_raft_types!(
        pub TestConfig:
            NodeId = NodeId,
            Node = NodeInfo,
    );

    fn log_id(term: u64, index: u64) -> LogIdOf<TestConfig> {
        LogIdOf::<TestConfig>::new(
            <TestConfig as RaftTypeConfig>::LeaderId::new_committed(term, NodeId::from(1u64)),
            index,
        )
    }

    fn blank(term: u64, index: u64) -> <TestConfig as RaftTypeConfig>::Entry {
        <TestConfig as RaftTypeConfig>::Entry::new_blank(log_id(term, index))
    }

    async fn append(
        store: &mut LogStore<TestConfig>,
        entries: Vec<<TestConfig as RaftTypeConfig>::Entry>,
    ) {
        store.append(entries, IOFlushed::noop()).await.unwrap();
    }

    fn open_store(dir: &TempDir) -> Arc<Store> {
        Arc::new(Store::open(&dir.path().join("raft.redb")).unwrap())
    }

    // ---------------------------------------------------------------------
    // In-Memory-State-Machine (nur fuer die Suite noetig; LogStore ist Task 3)
    // ---------------------------------------------------------------------

    #[derive(Debug, Default)]
    struct SmInner {
        last_applied: Option<LogIdOf<TestConfig>>,
        last_membership: StoredMembershipOf<TestConfig>,
        snapshot: Option<(SnapshotMetaOf<TestConfig>, Vec<u8>)>,
    }

    /// Snapshot-Inhalt: die beiden Zeiger des SM (kein echter Anwendungs-
    /// zustand — die Suite prueft nur Meta und applied_state).
    #[derive(Debug, Serialize, Deserialize)]
    struct SmPersist {
        last_applied: Option<LogIdOf<TestConfig>>,
        last_membership: StoredMembershipOf<TestConfig>,
    }

    #[derive(Clone, Debug, Default)]
    struct MemSM(Arc<tokio::sync::Mutex<SmInner>>);

    type SnapshotData = Cursor<Vec<u8>>;

    impl RaftSnapshotBuilder<TestConfig> for MemSM {
        type SnapshotData = SnapshotData;

        async fn build_snapshot(
            &mut self,
        ) -> Result<SnapshotOf<TestConfig, SnapshotData>, io::Error> {
            let mut inner = self.0.lock().await;
            let data = serde_json::to_vec(&SmPersist {
                last_applied: inner.last_applied,
                last_membership: inner.last_membership.clone(),
            })
            .map_err(io_err)?;
            let meta = SnapshotMetaOf::<TestConfig> {
                last_log_id: inner.last_applied,
                last_membership: inner.last_membership.clone(),
            };
            inner.snapshot = Some((meta.clone(), data.clone()));
            Ok(SnapshotOf::<TestConfig, SnapshotData> {
                meta,
                snapshot: Cursor::new(data),
            })
        }
    }

    impl RaftStateMachine<TestConfig> for MemSM {
        type SnapshotData = SnapshotData;
        type SnapshotBuilder = Self;

        async fn applied_state(
            &mut self,
        ) -> Result<(Option<LogIdOf<TestConfig>>, StoredMembershipOf<TestConfig>), io::Error>
        {
            let inner = self.0.lock().await;
            Ok((inner.last_applied, inner.last_membership.clone()))
        }

        async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
        where
            Strm: futures::Stream<Item = Result<EntryResponder<TestConfig>, io::Error>>
                + Unpin
                + OptionalSend,
        {
            let mut inner = self.0.lock().await;
            while let Some((entry, responder)) = entries.try_next().await? {
                let log_id = entry.log_id();
                inner.last_applied = Some(log_id);
                if let openraft::EntryPayload::Membership(m) = entry.payload {
                    inner.last_membership = StoredMembership::new(Some(log_id), m);
                }
                if let Some(r) = responder {
                    r.send(format!("{log_id}"));
                }
            }
            Ok(())
        }

        async fn install_snapshot(
            &mut self,
            meta: &SnapshotMetaOf<TestConfig>,
            snapshot: SnapshotData,
        ) -> Result<(), io::Error> {
            let data = snapshot.into_inner();
            let persist: SmPersist = serde_json::from_slice(&data).map_err(io_err)?;
            let mut inner = self.0.lock().await;
            inner.last_applied = persist.last_applied;
            inner.last_membership = persist.last_membership;
            inner.snapshot = Some((meta.clone(), data));
            Ok(())
        }

        async fn get_current_snapshot(
            &mut self,
        ) -> Result<Option<SnapshotOf<TestConfig, SnapshotData>>, io::Error> {
            let inner = self.0.lock().await;
            Ok(inner
                .snapshot
                .as_ref()
                .map(|(meta, data)| SnapshotOf::<TestConfig, SnapshotData> {
                    meta: meta.clone(),
                    snapshot: Cursor::new(data.clone()),
                }))
        }

        async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
            self.clone()
        }
    }

    struct TestBuilder;

    impl StoreBuilder<TestConfig, LogStore<TestConfig>, MemSM, TempDir> for TestBuilder {
        async fn build(
            &self,
        ) -> Result<(TempDir, LogStore<TestConfig>, MemSM), StorageError<TestConfig>> {
            let dir = TempDir::new().expect("tempdir anlegen");
            let store = open_store(&dir);
            Ok((dir, LogStore::new(store, GroupId(1)), MemSM::default()))
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn suite_passes() {
        Suite::test_all(TestBuilder)
            .await
            .expect("openraft Log-Suite");
    }

    // ---------------------------------------------------------------------
    // Handtests: Persistenz ueber Neustart, Semantik-Grenzen
    // ---------------------------------------------------------------------

    #[tokio::test(flavor = "multi_thread")]
    async fn state_survives_reopen() {
        let dir = TempDir::new().unwrap();
        {
            let store = open_store(&dir);
            let mut ls = LogStore::<TestConfig>::new(store.clone(), GroupId(7));
            append(&mut ls, vec![blank(1, 0), blank(1, 1), blank(2, 2)]).await;
            ls.save_vote(&VoteOf::<TestConfig>::new(5u64, NodeId::from(9u64)))
                .await
                .unwrap();
            ls.save_committed(Some(log_id(1, 1))).await.unwrap();
            ls.purge(log_id(1, 1)).await.unwrap();
            drop(ls);
            drop(store);
        }
        // Neustart: neue Store-Instanz auf derselben Datei.
        let store = open_store(&dir);
        let mut ls = LogStore::<TestConfig>::new(store.clone(), GroupId(7));
        let state = ls.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id.as_ref(), Some(&log_id(1, 1)));
        assert_eq!(state.last_log_id.as_ref(), Some(&log_id(2, 2)));
        assert_eq!(
            ls.read_committed().await.unwrap().as_ref(),
            Some(&log_id(1, 1))
        );
        let vote = ls.read_vote().await.unwrap();
        assert_eq!(
            vote,
            Some(VoteOf::<TestConfig>::new(5u64, NodeId::from(9u64)))
        );
        let entries = ls.try_get_log_entries(0..10).await.unwrap();
        assert_eq!(
            entries.iter().map(|e| e.log_id()).collect::<Vec<_>>(),
            vec![log_id(2, 2)]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn purge_truncate_semantics() {
        let dir = TempDir::new().unwrap();
        let store = open_store(&dir);
        let mut ls = LogStore::<TestConfig>::new(store.clone(), GroupId(3));

        // purge(loescht id selbst und alles darunter)
        append(&mut ls, (0..=3u64).map(|i| blank(1, i)).collect()).await;
        ls.purge(log_id(1, 2)).await.unwrap();
        let ids = ls
            .try_get_log_entries(0..10)
            .await
            .unwrap()
            .iter()
            .map(|e| e.index())
            .collect::<Vec<_>>();
        assert_eq!(ids, vec![3]);
        ls.purge(log_id(1, 3)).await.unwrap();
        let state = ls.get_log_state().await.unwrap();
        // leer: last_log_id == last_purged
        assert_eq!(state.last_purged_log_id.as_ref(), Some(&log_id(1, 3)));
        assert_eq!(state.last_log_id, state.last_purged_log_id);

        // truncate_after(Some) haelt id und alles darunter; None loescht alles
        append(&mut ls, (4..=6u64).map(|i| blank(2, i)).collect()).await;
        ls.truncate_after(Some(log_id(2, 5))).await.unwrap();
        let ids = ls
            .try_get_log_entries(0..10)
            .await
            .unwrap()
            .iter()
            .map(|e| e.index())
            .collect::<Vec<_>>();
        assert_eq!(ids, vec![4, 5]);
        ls.truncate_after(None).await.unwrap();
        assert!(ls.try_get_log_entries(0..10).await.unwrap().is_empty());
        let state = ls.get_log_state().await.unwrap();
        assert_eq!(state.last_log_id, state.last_purged_log_id);
        // u64::MAX-Grenze: kein Overflow im "Index + 1"
        ls.truncate_after(Some(log_id(2, u64::MAX))).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn append_callback_fires_after_commit() {
        let dir = TempDir::new().unwrap();
        let store = open_store(&dir);
        let mut ls = LogStore::<TestConfig>::new(store.clone(), GroupId(1));
        let (tx, rx) = TestConfig::oneshot::<Result<(), io::Error>>();
        ls.append(vec![blank(1, 0)], IOFlushed::signal(tx))
            .await
            .unwrap();
        // Callback erst nach tx.commit() — nach Erhalt MUSS ein frischer
        // Reader (neue Lesetransaktion) den Entry sehen.
        rx.await.unwrap().unwrap();
        assert_eq!(ls.try_get_log_entries(0..1).await.unwrap().len(), 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn groups_are_isolated_in_shared_store() {
        let dir = TempDir::new().unwrap();
        let store = open_store(&dir);
        let mut a = LogStore::<TestConfig>::new(store.clone(), GroupId(1));
        let mut b = LogStore::<TestConfig>::new(store.clone(), GroupId(2));
        append(&mut a, vec![blank(1, 0), blank(1, 1)]).await;
        append(&mut b, vec![blank(1, 0)]).await;
        a.purge(log_id(1, 0)).await.unwrap();
        assert_eq!(a.try_get_log_entries(0..10).await.unwrap().len(), 1);
        assert_eq!(b.try_get_log_entries(0..10).await.unwrap().len(), 1);
        assert_eq!(
            b.get_log_state().await.unwrap().last_purged_log_id,
            None,
            "purge der Gruppe 1 darf Gruppe 2 nicht anfassen"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn group_id_max_boundary_isolated() {
        // GroupId(u64::MAX) hat keine naechste Gruppe: group_bounds liefert
        // None-Ende -> Unbounded-Zweig in Lese-, Truncate- und Purge-Pfad.
        let dir = TempDir::new().unwrap();
        let store = open_store(&dir);
        let mut last = LogStore::<TestConfig>::new(store.clone(), GroupId(u64::MAX));
        let mut before = LogStore::<TestConfig>::new(store.clone(), GroupId(u64::MAX - 1));
        append(&mut last, vec![blank(1, 0), blank(1, 1)]).await;
        append(&mut before, vec![blank(1, 0)]).await;

        assert_eq!(last.try_get_log_entries(0..10).await.unwrap().len(), 2);
        assert_eq!(before.try_get_log_entries(0..10).await.unwrap().len(), 1);
        assert_eq!(
            last.get_log_state().await.unwrap().last_log_id.as_ref(),
            Some(&log_id(1, 1))
        );

        last.truncate_after(Some(log_id(1, 0))).await.unwrap();
        assert_eq!(last.try_get_log_entries(0..10).await.unwrap().len(), 1);
        assert_eq!(before.try_get_log_entries(0..10).await.unwrap().len(), 1);

        last.purge(log_id(1, 0)).await.unwrap();
        assert!(last.try_get_log_entries(0..10).await.unwrap().is_empty());
        let last_state = last.get_log_state().await.unwrap();
        assert_eq!(last_state.last_purged_log_id.as_ref(), Some(&log_id(1, 0)));
        assert_eq!(last_state.last_log_id, last_state.last_purged_log_id);
        assert_eq!(
            before.get_log_state().await.unwrap().last_purged_log_id,
            None,
            "MAX-Gruppe darf auf Unbounded-Ende nicht in Gruppe MAX-1 greifen"
        );
    }
}
