//! The shard state machine: object metadata as redb rows under the
//! group prefix, consensus-led via one own OpenRaft group per shard.
//!
//! Row layout (shared `SM_TABLE`): key = group (8 B BE) ++ MetaKey,
//! value = version (8 B BE, = index of the committed log entry) ++ object
//! bytes. The applied pointer (`last_applied`, `last_membership`) lives
//! as mini-JSON in its own table (`SM_STATE_TABLE`, key = pure group
//! prefix), so the data-area iteration (snapshot, `list`) only sees
//! object rows. Durability like everywhere in the plan: all row changes
//! of ONE apply batch + marker in ONE `redb` tx; `tx.commit()` (fsync)
//! before the answer to the client.

use std::fmt;
use std::io;
use std::ops::Bound;
use std::sync::Arc;

use futures::stream::TryStreamExt;
use futures::StreamExt;
use nodaric_raftbase::{GroupId, NodeId, NodeInfo, SnapshotBytes};
use nodaric_store::{group_bounds, group_key, Store, SM_TABLE};
use openraft::entry::RaftEntry;
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine};
use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::{EntryPayload, OptionalSend, Raft, StoredMembership};
use redb::{ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};

openraft::declare_raft_types!(
    /// One meta shard group: 16-byte `NodeId`, command = Put/Delete.
    pub MetaTypeConfig:
        NodeId = NodeId,
        Node = NodeInfo,
        D = MetaCmd,
        R = MetaResp,
);

/// `Raft` alias of this group (form like `ConfigRaft` in nodaric-config).
pub type MetaRaft = Raft<MetaTypeConfig, MetaStateMachine>;

/// Marker row per group: the JSON {last_applied, last_membership, counters}
/// row that the state machine reads at start (analogue to the `STATE` row
/// of the config group, but own table, so `SM_TABLE` holds pure data).
pub const SM_STATE_TABLE: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("meta_sm_state");

/// Command of a meta shard group. The key is the encoded MetaKey
/// (`bucket ++ [0] ++ path`, Task 9); for the SM it is opaque material.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum MetaCmd {
    #[error("Put({})", String::from_utf8_lossy(key))]
    Put { key: Vec<u8>, value: Vec<u8> },
    #[error("Delete({})", String::from_utf8_lossy(key))]
    Delete { key: Vec<u8> },
    /// Conditional Put (Task 7, fence TOCTOU): applied ONLY if the
    /// target row still carries the version the caller's fence read saw
    /// (`expected_version`; `None` = the row was absent at the fence
    /// read). A mismatch means the row changed since the fence read (a
    /// racing data-plane register commit in between) — the row stays
    /// untouched and the answer is marked `rejected`. The data plane
    /// keeps using the plain `Put`/`Delete` (unconditional).
    #[error("PutConditional({})", String::from_utf8_lossy(key))]
    PutConditional {
        key: Vec<u8>,
        value: Vec<u8>,
        expected_version: Option<u64>,
    },
    /// Conditional Delete (Task 7): the same version check as
    /// `PutConditional`, applied to `Delete`.
    #[error("DeleteConditional({})", String::from_utf8_lossy(key))]
    DeleteConditional {
        key: Vec<u8>,
        expected_version: Option<u64>,
    },
}

/// Answer to every client_write: `version` = index of the applied log
/// entry (convention like in nodaric-config: log index as version
/// number), `existed` = whether the key was present before (Put:
/// replaced, Delete: really deleted), `rejected` = the conditional
/// apply (Task 7) refused the write because the target row changed
/// since the fence read — no row was written or deleted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetaResp {
    pub version: u64,
    pub existed: bool,
    #[serde(default)]
    pub rejected: bool,
}

impl MetaResp {
    fn for_log(log_index: u64) -> Self {
        Self {
            version: log_index,
            existed: false,
            rejected: false,
        }
    }
}

impl fmt::Display for MetaResp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "version={} existed={} rejected={}",
            self.version, self.existed, self.rejected
        )
    }
}

/// Read object value: version index plus payload bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetaValue {
    pub version: u64,
    pub value: Vec<u8>,
}

/// One hit from `list` (key + value with version).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListEntry {
    pub key: Vec<u8>,
    pub version: u64,
    pub value: Vec<u8>,
}

#[derive(Debug, Default)]
struct SmInner {
    last_applied: Option<LogIdOf<MetaTypeConfig>>,
    last_membership: StoredMembershipOf<MetaTypeConfig>,
    /// Counters of this group (Task 12); made durable in the same apply
    /// tx as the data rows in the marker row.
    counters: SmCounters,
    /// Last built/installed snapshot data (RAM cache). After restart it
    /// is empty; `get_current_snapshot` then lazily rebuilds the
    /// snapshot from redb (no persisted snapshot pointer — for Task
    /// 13/18 the rebuild suffices, otherwise pull up to file storage).
    snapshot: Option<(SnapshotMetaOf<MetaTypeConfig>, Vec<u8>)>,
}

/// Group counters for the planner (Task 12, spec §6 auto-split
/// inputs). Durability: the same marker row as `last_applied` (one tx
/// per batch), replication equality: all replicas apply the same
/// entries, the state on all is identical. `size_bytes` is the CURRENT
/// storage size (sum of key.len()+value.len() over the rows),
/// `writes_total` the cumulative number of applied Put+Delete commands.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SmCounters {
    #[serde(default)]
    pub writes_total: u64,
    #[serde(default)]
    pub size_bytes: u64,
}

/// Persisted marker row of the applied state.
#[derive(Debug, Serialize, Deserialize)]
#[serde(bound = "")]
struct SmPersist {
    last_applied: Option<LogIdOf<MetaTypeConfig>>,
    last_membership: StoredMembershipOf<MetaTypeConfig>,
    #[serde(default)]
    counters: SmCounters,
}

/// The persisted state machine of a meta shard group.
#[derive(Clone)]
pub struct MetaStateMachine {
    store: Arc<Store>,
    group: GroupId,
    inner: Arc<tokio::sync::Mutex<SmInner>>,
    /// Quiesce gate (Task 13, split part A).
    gate: QuiesceGate,
}

/// Quiesce gate of a group (Task 13): `Some((w, expires))` parks at
/// the apply head every batch whose FIRST entry lies above `w` —
/// batches that already run or start at `<= w` run fully through
/// (straddle: the applied pointer may shoot past the watermark; the
/// right group is later inoculated from the snapshot at the stable
/// applied point, not from the watermark number). `None` = open. The
/// parking happens WITHOUT inner mutex and WITHOUT writer tx, so reads
/// (`get`/`list`), stats and snapshot build keep running during the
/// quiesce. Shared clamp: the clone of the SM (and thus the route on
/// every node that hosts the group) switches the same gate — quiesce
/// must be set on ALL replicas, so that on a leadership change inside
/// the window no un-gated successor can ack.
///
/// Task 14 (hardening against the T13 residue "rollback-POST error ->
/// gate stays closed"): the gate carries an EXPIRY. When it expires,
/// the gate releases itself (warn) and the writes flow on — a quiesce
/// was never meant to survive a living driver. Safety: the auto
/// release opens the crash window again, but the witness check of the
/// commit (`applied > stable => re-prepare`, split.rs) closes it again
/// before every map COMMIT — an acked write above the inoculation
/// point is never committed blind.
#[derive(Clone)]
pub struct QuiesceGate {
    tx: Arc<tokio::sync::watch::Sender<Option<(u64, tokio::time::Instant)>>>,
}

/// Standard expiry of a gate (Task 14 backstop). Clearly above a
/// normal prepare+commit run (~2–6 s), far below human reaction time —
/// a stuck driver does not block the group for good.
pub const GATE_TTL: std::time::Duration = std::time::Duration::from_secs(10);

impl Default for QuiesceGate {
    fn default() -> Self {
        Self {
            tx: Arc::new(tokio::sync::watch::channel(None).0),
        }
    }
}

impl QuiesceGate {
    /// Close gate: new batches with start > `watermark` park until
    /// the release or until the standard TTL expires (auto-release with
    /// warn).
    pub fn quiesce(&self, watermark: u64) {
        self.quiesce_ttl(watermark, GATE_TTL);
    }

    /// Close gate with explicit deadline (test seam of the quiesce
    /// route: `ttl_ms`; the driver uses the standard TTL).
    pub fn quiesce_ttl(&self, watermark: u64, ttl: std::time::Duration) {
        let expires = tokio::time::Instant::now() + ttl;
        self.tx.send_replace(Some((watermark, expires)));
    }

    /// Open gate: parked batches run in order.
    pub fn resume(&self) {
        self.tx.send_replace(None);
    }

    pub fn is_gated(&self) -> bool {
        self.tx.borrow().is_some()
    }

    fn subscribe(&self) -> tokio::sync::watch::Receiver<Option<(u64, tokio::time::Instant)>> {
        self.tx.subscribe()
    }
}

pub type SnapshotData = SnapshotBytes;

fn io_err<E: fmt::Display>(e: E) -> io::Error {
    io::Error::other(e.to_string())
}

fn invalid_data(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

/// Opens a read table; a missing table (fresh DB) means empty.
type ReadOnlyRows = redb::ReadOnlyTable<&'static [u8], &'static [u8]>;

fn read_table(
    rx: &redb::ReadTransaction,
    def: TableDefinition<'_, &[u8], &[u8]>,
) -> Result<Option<ReadOnlyRows>, io::Error> {
    match rx.open_table(def) {
        Ok(t) => Ok(Some(t)),
        Err(redb::TableError::TableDoesNotExist(_)) => Ok(None),
        Err(e) => Err(io_err(e)),
    }
}

/// Value bytes of a row: version (8 B BE) ++ object bytes.
fn encode_row_value(version: u64, value: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + value.len());
    out.extend_from_slice(&version.to_be_bytes());
    out.extend_from_slice(value);
    out
}

fn decode_row_value(bytes: &[u8]) -> Result<MetaValue, io::Error> {
    let version = bytes
        .get(..8)
        .and_then(|b| TryInto::<[u8; 8]>::try_into(b).ok())
        .ok_or_else(|| invalid_data("SM row too short for version prefix"))?;
    Ok(MetaValue {
        version: u64::from_be_bytes(version),
        value: bytes[8..].to_vec(),
    })
}

/// (start inclusive, end exclusive) of a group as redb range.
fn group_bounds_ref<'a>(
    start: &'a [u8],
    end: &'a Option<Vec<u8>>,
) -> (Bound<&'a [u8]>, Bound<&'a [u8]>) {
    (
        Bound::Included(start),
        match end {
            Some(e) => Bound::Excluded(e.as_slice()),
            None => Bound::Unbounded,
        },
    )
}

impl MetaStateMachine {
    /// Opens the SM via the shared database and reads the persisted
    /// applied pointer (missing marker row = fresh group).
    pub fn open(store: Arc<Store>, group: GroupId) -> Result<Self, io::Error> {
        let inner = load_persisted(&store, group)?;
        Ok(Self {
            store,
            group,
            inner: Arc::new(tokio::sync::Mutex::new(inner)),
            gate: QuiesceGate::default(),
        })
    }

    /// The quiesce gate of this group (Task 13): all clones of this SM
    /// share it.
    pub fn gate(&self) -> QuiesceGate {
        self.gate.clone()
    }

    /// Point read helper (Task 9): current value + version of a key.
    pub fn get(&self, key: &[u8]) -> Result<Option<MetaValue>, io::Error> {
        let rx = self.store.reader().map_err(io_err)?;
        let Some(table) = read_table(&rx, SM_TABLE)? else {
            return Ok(None);
        };
        let row_key = group_key(self.group.0, key);
        match table.get(&row_key[..]).map_err(io_err)? {
            Some(g) => decode_row_value(g.value()).map(Some),
            None => Ok(None),
        }
    }

    /// Sorted prefix scan (Task 10): keys with `prefix`, strictly after
    /// `start_after`, at most `limit` hits (limit at the scan, not
    /// after). The SM stays raw — delimiter/cursor semantics sit in the
    /// API merge (`api::merge_list`), not here.
    pub fn list(
        &self,
        prefix: &[u8],
        start_after: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<ListEntry>, io::Error> {
        let rx = self.store.reader().map_err(io_err)?;
        let Some(table) = read_table(&rx, SM_TABLE)? else {
            return Ok(Vec::new());
        };
        let (_gstart, gend) = group_bounds(self.group.0);
        // Cursor: start_after exclusive, but never below the prefix
        // start.
        let lo_key = match start_after {
            Some(after) if after >= prefix => group_key(self.group.0, after),
            _ => group_key(self.group.0, prefix),
        };
        let after_used = matches!(start_after, Some(a) if a >= prefix);
        let low = if after_used {
            Bound::Excluded(lo_key.as_slice())
        } else {
            Bound::Included(lo_key.as_slice())
        };
        let high = match gend.as_deref() {
            Some(e) => Bound::Excluded(e),
            None => Bound::Unbounded,
        };
        let mut out = Vec::new();
        let mut iter = table.range::<&[u8]>((low, high)).map_err(io_err)?;
        while let Some((k, v)) = iter.next().transpose().map_err(io_err)? {
            if out.len() >= limit {
                break; // Limit at the scan, not afterwards
            }
            let inner_key = &k.value()[8..];
            if !inner_key.starts_with(prefix) {
                break; // sorted: prefix window left
            }
            let value = decode_row_value(v.value())?;
            out.push(ListEntry {
                key: inner_key.to_vec(),
                version: value.version,
                value: value.value,
            });
        }
        Ok(out)
    }

    /// Current version of a row (version prefix = log index of the
    /// entry that last wrote it); `None` = row absent. The
    /// conditional-apply check (Task 7) compares this at apply time
    /// against the version the fence read saw.
    fn row_version(
        table: &redb::Table<'_, &'static [u8], &'static [u8]>,
        group: GroupId,
        key: &[u8],
    ) -> Result<Option<u64>, io::Error> {
        let row_key = group_key(group.0, key);
        match table.get(&row_key[..]).map_err(io_err)? {
            Some(g) => Ok(Some(decode_row_value(g.value())?.version)),
            None => Ok(None),
        }
    }

    /// The Put body (shared by the plain and the conditional Put):
    /// writes the row, adjusts the size counters, answers `existed`.
    fn put_row(
        table: &mut redb::Table<'_, &'static [u8], &'static [u8]>,
        group: GroupId,
        log_index: u64,
        key: &[u8],
        value: &[u8],
        counters: &mut SmCounters,
    ) -> Result<MetaResp, io::Error> {
        let row_key = group_key(group.0, key);
        // Get old value length (without version prefix); the
        // guard falls at the end of the expression, before
        // `insert` needs mutability.
        let old = table
            .get(&row_key[..])
            .map_err(io_err)?
            .map(|g| g.value().len().saturating_sub(8) as u64);
        let encoded = encode_row_value(log_index, value);
        table
            .insert(&row_key[..], encoded.as_slice())
            .map_err(io_err)?;
        match old {
            None => counters.size_bytes += key.len() as u64 + value.len() as u64,
            Some(o) => {
                counters.size_bytes = counters
                    .size_bytes
                    .saturating_sub(o)
                    .saturating_add(value.len() as u64)
            }
        }
        Ok(MetaResp {
            version: log_index,
            existed: old.is_some(),
            rejected: false,
        })
    }

    /// The Delete body (shared by the plain and the conditional
    /// Delete): removes the row, adjusts the size counters, answers
    /// `existed`.
    fn delete_row(
        table: &mut redb::Table<'_, &'static [u8], &'static [u8]>,
        group: GroupId,
        log_index: u64,
        key: &[u8],
        counters: &mut SmCounters,
    ) -> Result<MetaResp, io::Error> {
        let row_key = group_key(group.0, key);
        let removed = table
            .remove(&row_key[..])
            .map_err(io_err)?
            .map(|g| g.value().len().saturating_sub(8) as u64);
        if let Some(o) = removed {
            counters.size_bytes = counters.size_bytes.saturating_sub(key.len() as u64 + o);
        }
        Ok(MetaResp {
            version: log_index,
            existed: removed.is_some(),
            rejected: false,
        })
    }

    /// Applies one command to an open write transaction and returns
    /// the answer (version number = log index). A batch `apply` and the
    /// tests use exactly this step. The counters (Task 12) run HERE —
    /// same tx as the rows, so durably rooted with the write.
    /// Exactness: `size_bytes` always stays the sum
    /// `key.len()+value.len()` over the present rows — on overwrite the
    /// OLD value bytes are subtracted, a delete only reduces if the row
    /// exists. A rejected conditional write (Task 7) counts as an
    /// applied entry (it consumed log capacity like any entry) but
    /// changes no row bytes.
    fn exec(
        tx: &mut redb::WriteTransaction,
        group: GroupId,
        log_index: u64,
        cmd: &MetaCmd,
        counters: &mut SmCounters,
    ) -> Result<MetaResp, io::Error> {
        let mut table = tx.open_table(SM_TABLE).map_err(io_err)?;
        counters.writes_total += 1;
        match cmd {
            MetaCmd::Put { key, value } => {
                Self::put_row(&mut table, group, log_index, key, value, counters)
            }
            MetaCmd::Delete { key } => {
                Self::delete_row(&mut table, group, log_index, key, counters)
            }
            MetaCmd::PutConditional {
                key,
                value,
                expected_version,
            } => {
                // Conditional apply (Task 7, fence TOCTOU): the row
                // must still carry the version the fence read saw
                // (`None` = row absent at the fence read). A mismatch
                // = the row changed since (a racing data-plane write
                // in between) — reject, the row stays untouched.
                if Self::row_version(&table, group, key)? != *expected_version {
                    return Ok(MetaResp {
                        version: log_index,
                        existed: false,
                        rejected: true,
                    });
                }
                Self::put_row(&mut table, group, log_index, key, value, counters)
            }
            MetaCmd::DeleteConditional {
                key,
                expected_version,
            } => {
                if Self::row_version(&table, group, key)? != *expected_version {
                    return Ok(MetaResp {
                        version: log_index,
                        existed: false,
                        rejected: true,
                    });
                }
                Self::delete_row(&mut table, group, log_index, key, counters)
            }
        }
    }

    /// Writes the marker row (last_applied + last_membership + counters)
    /// into an open transaction; commit (fsync) is taken over by the
    /// caller.
    fn write_marker(
        tx: &mut redb::WriteTransaction,
        group: GroupId,
        inner: &SmInner,
    ) -> Result<(), io::Error> {
        let json = serde_json::to_vec(&SmPersist {
            last_applied: inner.last_applied,
            last_membership: inner.last_membership.clone(),
            counters: inner.counters,
        })
        .map_err(io_err)?;
        let key = group_bounds(group.0).0;
        let mut table = tx.open_table(SM_STATE_TABLE).map_err(io_err)?;
        table.insert(&key[..], json.as_slice()).map_err(io_err)?;
        Ok(())
    }

    /// Counter state of this group from disk (marker row) — read source
    /// of the stats route (Task 12); missing row (never applied):
    /// zeros.
    pub fn counters(&self) -> Result<SmCounters, io::Error> {
        read_counters(&self.store, self.group)
    }

    /// Snapshot of the current persisted state as (meta, data bytes).
    /// Task 13: specifiable DIRECTLY at the SM clone (split snapshot
    /// route), because the apply worker is parked during the quiesce
    /// and the `with_state_machine` channel hangs behind it. Takes the
    /// inner mutex briefly — the parked `apply` does not hold it.
    pub async fn snapshot_now(
        &self,
    ) -> Result<(SnapshotMetaOf<MetaTypeConfig>, Vec<u8>), io::Error> {
        let mut inner = self.inner.lock().await;
        // Data state = last committed (and fsynced) apply run.
        let rx = self.store.reader().map_err(io_err)?;
        let mut rows: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        if let Some(table) = read_table(&rx, SM_TABLE)? {
            let (start, end) = group_bounds(self.group.0);
            let mut iter = table
                .range::<&[u8]>(group_bounds_ref(&start, &end))
                .map_err(io_err)?;
            while let Some((k, v)) = iter.next().transpose().map_err(io_err)? {
                rows.push((k.value()[8..].to_vec(), v.value().to_vec()));
            }
        }
        drop(rx);
        let last_applied = inner
            .last_applied
            .as_ref()
            .map(|id| id.index())
            .unwrap_or(0);
        let data = encode_snapshot(&rows, last_applied, inner.counters.writes_total)?;
        let meta = SnapshotMetaOf::<MetaTypeConfig> {
            last_log_id: inner.last_applied,
            last_membership: inner.last_membership.clone(),
        };
        inner.snapshot = Some((meta.clone(), data.clone()));
        Ok((meta, data))
    }

    /// Split filter (Task 13, spec §5): parse mother snapshot strictly
    /// (T7 rule — defect => `InvalidData`, never a half image), keep
    /// rows `>= split_key`, re-encode format unchanged (same trailer).
    /// Pure function without state change; the atomizity of the install
    /// is carried by the strict parse-before-write in `install_snapshot`.
    pub fn filter_snapshot(data: &[u8], split_key: &[u8]) -> Result<Vec<u8>, io::Error> {
        let (rows, trailer_applied, writes_total) = parse_snapshot(data)?;
        let kept: Vec<(Vec<u8>, Vec<u8>)> = rows
            .into_iter()
            .filter(|(key, _)| key.as_slice() >= split_key)
            .collect();
        encode_snapshot(&kept, trailer_applied, writes_total)
    }

    /// Median split key (Task 16, spec §6): the EXACT key median of
    /// this group within the shard range `[start, end)` — two passes
    /// over the sorted scan (values are never decoded, O(1) memory):
    /// pass 1 counts, pass 2 keeps only the key at index `count / 2`
    /// (on an even number the UPPER middle — contract as before: n=5 ->
    /// index 2, n=6 -> index 3). Both children are non-empty and the cut
    /// is balanced, however the rows lie over the range (review I1: a
    /// first-N window would have delivered a left-skewed median at ~10k
    /// rows — long below 64 MiB — with KB rows). Under two different
    /// keys in the range -> `None` (degenerate: one child would be
    /// empty — the planner must not split). The range border keeps
    /// mother residues beyond the committed range (T14 superset) out:
    /// a split key from the residue would be outside `[start, end)` and
    /// discarded by `compute_plan`.
    ///
    /// shortcut: O(2n) key iterations per split decision, the memory
    /// does not grow with n — cheap for shards up to the size threshold
    /// (~64 MiB, with KB rows up to ~64k keys); only at clearly larger
    /// groups pull up to a persistent counter or counter search.
    pub fn median_key(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
    ) -> Result<Option<Vec<u8>>, io::Error> {
        let rx = self.store.reader().map_err(io_err)?;
        let Some(table) = read_table(&rx, SM_TABLE)? else {
            return Ok(None);
        };
        let (gstart, gend) = group_bounds(self.group.0);
        let high = match gend.as_deref() {
            Some(e) => Bound::Excluded(e),
            None => Bound::Unbounded,
        };
        let range = (Bound::Included(gstart.as_slice()), high);
        // Pass 1: count only — range semantics like in the single scan
        // before (sorted, break at range end).
        let mut count = 0usize;
        {
            let mut iter = table.range::<&[u8]>(range).map_err(io_err)?;
            while let Some((k, _)) = iter.next().transpose().map_err(io_err)? {
                let inner = &k.value()[8..];
                if inner < start {
                    continue;
                }
                if end.is_some_and(|e| inner >= e) {
                    break; // sorted: range left
                }
                count += 1;
            }
        }
        if count < 2 {
            return Ok(None);
        }
        // Pass 2: only the middle key. A `None` at the end is
        // unreachable (the counter guaranteed to pass index count/2).
        let want = count / 2;
        let mut seen = 0usize;
        let mut iter = table.range::<&[u8]>(range).map_err(io_err)?;
        while let Some((k, _)) = iter.next().transpose().map_err(io_err)? {
            let inner = &k.value()[8..];
            if inner < start {
                continue;
            }
            if end.is_some_and(|e| inner >= e) {
                break;
            }
            if seen == want {
                return Ok(Some(inner.to_vec()));
            }
            seen += 1;
        }
        Ok(None)
    }
}

/// Read the marker row of a group (None = never applied).
fn load_persist_row(store: &Store, group: GroupId) -> Result<Option<SmPersist>, io::Error> {
    let rx = store.reader().map_err(io_err)?;
    let Some(table) = read_table(&rx, SM_STATE_TABLE)? else {
        return Ok(None);
    };
    let key = group_bounds(group.0).0;
    let Some(json) = table
        .get(&key[..])
        .map_err(io_err)?
        .map(|v| v.value().to_vec())
    else {
        return Ok(None);
    };
    Ok(Some(serde_json::from_slice(&json).map_err(io_err)?))
}

/// Counter state of a group directly from disk (marker row, Task 12).
pub fn read_counters(store: &Store, group: GroupId) -> Result<SmCounters, io::Error> {
    Ok(load_persist_row(store, group)?
        .map(|p| p.counters)
        .unwrap_or_default())
}

fn load_persisted(store: &Store, group: GroupId) -> Result<SmInner, io::Error> {
    Ok(match load_persist_row(store, group)? {
        Some(persist) => SmInner {
            last_applied: persist.last_applied,
            last_membership: persist.last_membership,
            counters: persist.counters,
            snapshot: None,
        },
        None => SmInner::default(),
    })
}

/// Snapshot encoding: u64 BE count, then per (u32 BE klen, key, u32 BE
/// vlen, value bytes incl. version prefix), ending u64 BE last_applied
/// (index) ++ u64 BE writes_total (Task-12 counters — after log purge
/// there is no replay source left, so the snapshot must carry it;
/// size_bytes is recomputed from the rows at install and is thus always
/// exact).
fn encode_snapshot(
    rows: &[(Vec<u8>, Vec<u8>)],
    last_applied: u64,
    writes_total: u64,
) -> Result<Vec<u8>, io::Error> {
    let mut out = Vec::new();
    out.extend_from_slice(&(rows.len() as u64).to_be_bytes());
    for (key, value) in rows {
        let klen = u32::try_from(key.len()).map_err(io_err)?;
        let vlen = u32::try_from(value.len()).map_err(io_err)?;
        out.extend_from_slice(&klen.to_be_bytes());
        out.extend_from_slice(key);
        out.extend_from_slice(&vlen.to_be_bytes());
        out.extend_from_slice(value);
    }
    out.extend_from_slice(&last_applied.to_be_bytes());
    out.extend_from_slice(&writes_total.to_be_bytes());
    Ok(out)
}

/// Strict parser: every structural error (truncated, junk, trailing)
/// becomes `InvalidData`, BEFORE the target is touched. The trailer
/// last-applied is read (format), the decisive pointer comes from the
/// snapshot meta row. Return: (rows, trailer last-applied, writes_total
/// from the trailer).
type SnapshotRows = Vec<(Vec<u8>, Vec<u8>)>;

fn parse_snapshot(data: &[u8]) -> Result<(SnapshotRows, u64, u64), io::Error> {
    let mut cur = SnapshotCursor::new(data);
    let count = cur.u64()?;
    let mut rows = Vec::new();
    for _ in 0..count {
        let key = cur.bytes_u32()?;
        let value = cur.bytes_u32()?;
        rows.push((key, value));
    }
    let trailer_applied = cur.u64()?;
    let writes_total = cur.u64()?;
    if !cur.done() {
        return Err(invalid_data("snapshot: trailing bytes after trailer"));
    }
    Ok((rows, trailer_applied, writes_total))
}

struct SnapshotCursor<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> SnapshotCursor<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], io::Error> {
        let end = self
            .pos
            .checked_add(n)
            .filter(|e| *e <= self.data.len())
            .ok_or_else(|| invalid_data("snapshot truncated"))?;
        let out = &self.data[self.pos..end];
        self.pos = end;
        Ok(out)
    }

    fn u64(&mut self) -> Result<u64, io::Error> {
        let b: [u8; 8] = self.take(8)?.try_into().unwrap();
        Ok(u64::from_be_bytes(b))
    }

    fn u32(&mut self) -> Result<u32, io::Error> {
        let b: [u8; 4] = self.take(4)?.try_into().unwrap();
        Ok(u32::from_be_bytes(b))
    }

    fn bytes_u32(&mut self) -> Result<Vec<u8>, io::Error> {
        let len = self.u32()? as usize;
        Ok(self.take(len)?.to_vec())
    }

    fn done(&self) -> bool {
        self.pos == self.data.len()
    }
}

impl RaftSnapshotBuilder<MetaTypeConfig> for MetaStateMachine {
    type SnapshotData = SnapshotData;

    async fn build_snapshot(
        &mut self,
    ) -> Result<SnapshotOf<MetaTypeConfig, SnapshotData>, io::Error> {
        let (meta, data) = self.snapshot_now().await?;
        Ok(SnapshotOf::<MetaTypeConfig, SnapshotData> {
            meta,
            snapshot: SnapshotBytes::new(data),
        })
    }
}

impl RaftStateMachine<MetaTypeConfig> for MetaStateMachine {
    type SnapshotData = SnapshotData;
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<
        (
            Option<LogIdOf<MetaTypeConfig>>,
            StoredMembershipOf<MetaTypeConfig>,
        ),
        io::Error,
    > {
        let inner = self.inner.lock().await;
        Ok((inner.last_applied, inner.last_membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: futures::Stream<Item = Result<EntryResponder<MetaTypeConfig>, io::Error>>
            + Unpin
            + OptionalSend,
    {
        // Quiesce gate BEFORE mutex and writer tx (Task 13): the first
        // entry decides. Batches with start <= watermark run fully
        // through (straddle — applied may shoot past the watermark;
        // the right group is inoculated from the snapshot at the stable
        // point, not from the watermark number). Batches with start >
        // watermark park here until the gate opens: without mutex,
        // without tx — reads, stats and snapshot build stay possible,
        // and the worker holds the entries in the call (nothing is lost,
        // the follow-up stays in order, because openraft feeds the apply
        // commands sequentially). Task 14: the park loop respects the
        // gate TTL — expiry => auto-release with warn (the witness check
        // of the commit keeps the correction ready).
        let mut rx = self.gate.subscribe();
        let mut head: Vec<EntryResponder<MetaTypeConfig>> = Vec::new();
        loop {
            let Some((watermark, expires)) = *rx.borrow_and_update() else {
                break; // open
            };
            if head.is_empty() {
                match entries.try_next().await? {
                    None => break, // empty batch: nothing to do
                    Some(pair) => head.push(pair),
                }
            }
            if head[0].0.log_id().index() <= watermark {
                break; // straddle or below: batch runs fully
            }
            let now = tokio::time::Instant::now();
            if now >= expires {
                tracing::warn!(
                    "quiesce-gate {}: TTL expired — auto-release (watermark {watermark})",
                    self.group.0
                );
                self.gate.resume();
                break;
            }
            tokio::select! {
                changed = rx.changed() => {
                    if changed.is_err() {
                        break; // sender gone: do not block forever
                    }
                }
                _ = tokio::time::sleep_until(expires) => {}
            }
        }
        let batch = futures::stream::iter(head.into_iter().map(Ok)).chain(entries);
        let mut entries = Box::pin(batch);
        let mut inner = self.inner.lock().await;
        // One tx per batch: all row changes + marker, fsync before
        // answer.
        let mut tx = self.store.writer().map_err(io_err)?;
        let mut responders = Vec::new();
        while let Some((entry, responder)) = entries.try_next().await? {
            let log_id = entry.log_id();
            inner.last_applied = Some(log_id);
            let resp = match entry.payload {
                EntryPayload::Normal(cmd) => MetaStateMachine::exec(
                    &mut tx,
                    self.group,
                    log_id.index(),
                    &cmd,
                    &mut inner.counters,
                )?,
                EntryPayload::Membership(mem) => {
                    inner.last_membership = StoredMembership::new(Some(log_id), mem);
                    MetaResp::for_log(log_id.index())
                }
                EntryPayload::Blank => MetaResp::for_log(log_id.index()),
            };
            responders.push((responder, resp));
        }
        MetaStateMachine::write_marker(&mut tx, self.group, &inner)?;
        // fsync-before-reply: first commit (redb syncs), then answer
        // the client.
        tx.commit().map_err(io_err)?;
        for (responder, resp) in responders {
            if let Some(responder) = responder {
                responder.send(resp);
            }
        }
        Ok(())
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<MetaTypeConfig>,
        snapshot: SnapshotData,
    ) -> Result<(), io::Error> {
        let data = snapshot.into_inner();
        // Parse strictly, BEFORE anything is written: defective
        // snapshot = error, the existing state stays untouched.
        let (rows, _trailer_applied, writes_total) = parse_snapshot(&data)?;
        // Task 12: size_bytes recomputed from the rows at install —
        // exact, also after log purge (no replay source). writes_total
        // comes in the trailer (state of the build node; identical
        // entries, so correct).
        let size_bytes = rows.iter().fold(0u64, |acc, (k, v)| {
            acc + k.len() as u64 + v.len().saturating_sub(8) as u64
        });
        let mut inner = self.inner.lock().await;
        let mut tx = self.store.writer().map_err(io_err)?;
        {
            let mut table = tx.open_table(SM_TABLE).map_err(io_err)?;
            // REPLACE the group area: old rows out, snapshot rows in.
            let (start, end) = group_bounds(self.group.0);
            let stale: Vec<Vec<u8>> = table
                .range::<&[u8]>(group_bounds_ref(&start, &end))
                .map_err(io_err)?
                .map(|r| r.map(|(k, _)| k.value().to_vec()))
                .collect::<Result<_, _>>()
                .map_err(io_err)?;
            for k in stale {
                table.remove(&k[..]).map_err(io_err)?;
            }
            for (key, value) in &rows {
                let row_key = group_key(self.group.0, key);
                table
                    .insert(&row_key[..], value.as_slice())
                    .map_err(io_err)?;
            }
        }
        inner.last_applied = meta.last_log_id;
        inner.last_membership = meta.last_membership.clone();
        inner.counters = SmCounters {
            writes_total,
            size_bytes,
        };
        inner.snapshot = Some((meta.clone(), data));
        MetaStateMachine::write_marker(&mut tx, self.group, &inner)?;
        tx.commit().map_err(io_err)
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<MetaTypeConfig, SnapshotData>>, io::Error> {
        let cached = self.inner.lock().await.snapshot.clone();
        if let Some((meta, data)) = cached {
            return Ok(Some(SnapshotOf::<MetaTypeConfig, SnapshotData> {
                meta,
                snapshot: SnapshotBytes::new(data),
            }));
        }
        // Cache miss (restart: RAM cache empty) -> lazily rebuild from
        // redb. A None here would be poison: openraft 0.10.2 takes a
        // left-behind follower without snapshot and without log with
        // StorageError->Fatal out of the main loop — the group would be
        // dead. No nested lock: the upper guard is gone, before
        // build_snapshot (as usual) locks itself.
        self.build_snapshot().await.map(Some)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodaric_raftbase::LogStore;
    use openraft::storage::{IOFlushed, RaftLogReader, RaftLogStorage};
    use openraft::type_config::alias::EntryOf;
    use openraft::vote::RaftLeaderIdExt;
    use openraft::RaftTypeConfig;
    use tempfile::TempDir;

    fn test_store(dir: &TempDir) -> Arc<Store> {
        Arc::new(Store::open(&dir.path().join("meta.redb")).unwrap())
    }

    fn leader(term: u64) -> <MetaTypeConfig as RaftTypeConfig>::LeaderId {
        <MetaTypeConfig as RaftTypeConfig>::LeaderId::new_committed(term, NodeId([7; 16]))
    }

    fn log_id(term: u64, index: u64) -> LogIdOf<MetaTypeConfig> {
        LogIdOf::<MetaTypeConfig>::new(leader(term), index)
    }

    fn put(key: &[u8], value: &[u8]) -> MetaCmd {
        MetaCmd::Put {
            key: key.to_vec(),
            value: value.to_vec(),
        }
    }

    fn del(key: &[u8]) -> MetaCmd {
        MetaCmd::Delete { key: key.to_vec() }
    }

    async fn apply_batch(sm: &mut MetaStateMachine, term: u64, cmds: &[(u64, MetaCmd)]) {
        let items: Vec<Result<EntryResponder<MetaTypeConfig>, io::Error>> = cmds
            .iter()
            .map(|(index, cmd)| {
                let entry =
                    EntryOf::<MetaTypeConfig>::new_normal(log_id(term, *index), cmd.clone());
                Ok((entry, None))
            })
            .collect();
        sm.apply(futures::stream::iter(items)).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn apply_put_delete_order() {
        let dir = TempDir::new().unwrap();
        let store = test_store(&dir);
        let mut sm = MetaStateMachine::open(store.clone(), GroupId(1)).unwrap();

        apply_batch(
            &mut sm,
            1,
            &[
                (1, put(b"a", b"v1")),
                (2, put(b"a", b"v2")),
                (3, put(b"b", b"w")),
                (4, del(b"a")),
            ],
        )
        .await;

        // Version = log index, monotone; the last write wins.
        assert_eq!(sm.get(b"a").unwrap(), None, "Delete removed a");
        let b = sm.get(b"b").unwrap().expect("b present");
        assert_eq!((b.version, b.value.as_slice()), (3, &b"w"[..]));
        assert_eq!(
            sm.applied_state().await.unwrap().0.as_ref(),
            Some(&log_id(1, 4)),
            "applied pointer = last entry"
        );

        // existed semantics at the pure apply step (uncommitted, own
        // tx).
        let mut tx = store.writer().unwrap();
        let mut c = SmCounters::default();
        let r = MetaStateMachine::exec(&mut tx, GroupId(1), 5, &put(b"c", b"x"), &mut c).unwrap();
        assert_eq!((r.version, r.existed), (5, false), "new key");
        let r = MetaStateMachine::exec(&mut tx, GroupId(1), 6, &put(b"c", b"y"), &mut c).unwrap();
        assert_eq!((r.version, r.existed), (6, true), "overwrite");
        let r = MetaStateMachine::exec(&mut tx, GroupId(1), 7, &del(b"c"), &mut c).unwrap();
        assert_eq!((r.version, r.existed), (7, true), "Delete present");
        let r = MetaStateMachine::exec(&mut tx, GroupId(1), 8, &del(b"c"), &mut c).unwrap();
        assert_eq!((r.version, r.existed), (8, false), "Delete missing");
        // Counters at the same step: 4 writes, size ends at 0 (all
        // out).
        assert_eq!((c.writes_total, c.size_bytes), (4, 0), "delta at exec");
        tx.abort().unwrap();
    }

    /// Task 12: the counters run exactly — Put, overwrite (OLD row
    /// bytes SUBTRACTED, not counted twice), Delete present (size
    /// shrinks), Delete missing (unchanged, still counts as write) —
    /// and they survive a restart via the marker row.
    #[tokio::test(flavor = "multi_thread")]
    async fn counters_exact_through_put_delete_and_reload() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("meta.redb");
        let store = Arc::new(Store::open(&path).unwrap());
        let mut sm = MetaStateMachine::open(store.clone(), GroupId(1)).unwrap();
        apply_batch(
            &mut sm,
            1,
            &[
                (1, put(b"a", b"v1")),   // + (1+2) = 3
                (2, put(b"a", b"")),     // overwrites: old 2 value bytes out -> 1
                (3, put(b"bb", b"xyz")), // + (2+3) = 6
                (4, del(b"a")),          // - (1+0) = 5
                (5, del(b"missing")),    // no size change, count +1
            ],
        )
        .await;
        let c = sm.counters().unwrap();
        assert_eq!(
            (c.size_bytes, c.writes_total),
            (5, 5),
            "size = sum over rows (bb: 2+3), writes = Put+Delete applied"
        );

        // Restart: the marker row carries the counters (same tx as the
        // data rows), read_counters reads them directly from disk.
        drop(sm);
        drop(store);
        let store = Arc::new(Store::open(&path).unwrap());
        assert_eq!(
            read_counters(&store, GroupId(1)).unwrap(),
            SmCounters {
                writes_total: 5,
                size_bytes: 5
            },
            "marker reload carries the counters exactly"
        );
        let sm = MetaStateMachine::open(store.clone(), GroupId(1)).unwrap();
        assert_eq!(sm.counters().unwrap().size_bytes, 5);

        // Group without marker row (never applied) = zero, no error.
        assert_eq!(
            read_counters(&store, GroupId(9)).unwrap(),
            SmCounters::default()
        );
    }

    /// Task 12: snapshot build/install carries the counters —
    /// `size_bytes` is recomputed EXACTLY from the rows at install
    /// (after log purge there is no replay source left), `writes_total`
    /// comes in the trailer. An install OVERWRITES own counters of the
    /// target (like the rows), and the target group counts on from the
    /// snapshot state afterwards.
    #[tokio::test(flavor = "multi_thread")]
    async fn snapshot_install_carries_counters() {
        let dir = TempDir::new().unwrap();
        let store = test_store(&dir);
        let mut a = MetaStateMachine::open(store.clone(), GroupId(12)).unwrap();
        apply_batch(
            &mut a,
            1,
            &[(1, put(b"x", b"1")), (2, put(b"y", b"22")), (3, del(b"x"))],
        )
        .await;
        let ca = a.counters().unwrap();
        assert_eq!((ca.size_bytes, ca.writes_total), (3, 3));
        let snap = a.build_snapshot().await.unwrap();

        let mut b = MetaStateMachine::open(store.clone(), GroupId(13)).unwrap();
        apply_batch(
            &mut b,
            7,
            &[(100, put(b"old", b"junk")), (101, put(b"junk", b"xx"))],
        )
        .await;
        assert!(b.counters().unwrap().size_bytes > 3, "junk counts before");
        b.install_snapshot(&snap.meta, snap.snapshot.clone())
            .await
            .unwrap();
        let cb = b.counters().unwrap();
        assert_eq!(
            (cb.size_bytes, cb.writes_total),
            (3, 3),
            "install: size from snapshot rows exact, writes from the trailer"
        );

        // Count on from snapshot state.
        apply_batch(&mut b, 7, &[(200, put(b"z", b"abc"))]).await;
        let cb = b.counters().unwrap();
        assert_eq!((cb.size_bytes, cb.writes_total), (7, 4));

        // And the state lies on disk (marker in install/apply tx):
        let sm = MetaStateMachine::open(store.clone(), GroupId(13)).unwrap();
        assert_eq!(
            (
                sm.counters().unwrap().size_bytes,
                sm.counters().unwrap().writes_total
            ),
            (7, 4),
            "counters persistent after reload"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn build_then_install_snapshot_matches_state() {
        let dir = TempDir::new().unwrap();
        let store = test_store(&dir);
        let mut a = MetaStateMachine::open(store.clone(), GroupId(10)).unwrap();
        apply_batch(
            &mut a,
            1,
            &[
                (1, put(b"bucket\x00key1", b"val1")),
                (2, put(&[0x00, 0xff, 0x01], &[0xf0, 0x00, 0x9c])),
                (3, put(b"z", b"")),
                (4, del(b"bucket\x00key1")),
                (5, put(b"\xff\xff", b"tail")),
            ],
        )
        .await;
        let snap = a.build_snapshot().await.unwrap();
        let data = snap.snapshot.clone().into_inner();

        let mut b = MetaStateMachine::open(store.clone(), GroupId(11)).unwrap();
        // Fill B with own junk — an install must REPLACE it.
        apply_batch(&mut b, 7, &[(100, put(b"old", b"junk"))]).await;
        b.install_snapshot(&snap.meta, SnapshotBytes::new(data.clone()))
            .await
            .unwrap();

        for key in [&[0x00u8, 0xff, 0x01][..], b"z", b"\xff\xff"] {
            assert_eq!(
                b.get(key).unwrap(),
                a.get(key).unwrap(),
                "snapshot key equal: {key:?}"
            );
        }
        assert_eq!(b.get(b"bucket\x00key1").unwrap(), None, "deleted stays out");
        assert_eq!(b.get(b"old").unwrap(), None, "install replaces target rows");
        assert_eq!(b.list(b"", None, 100).unwrap().len(), 3);
        assert_eq!(
            b.applied_state().await.unwrap().0,
            snap.meta.last_log_id,
            "applied pointer from snapshot meta"
        );

        // Defective snapshot (last byte missing) -> error, target state
        // untouched.
        let mut truncated = data.clone();
        truncated.pop();
        let err = b
            .install_snapshot(&snap.meta, SnapshotBytes::new(truncated))
            .await
            .expect_err("truncated snapshot must reject");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(b.list(b"", None, 100).unwrap().len(), 3, "rows stay");
        assert_eq!(b.applied_state().await.unwrap().0, snap.meta.last_log_id);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn snapshot_roundtrip_empty_and_single_key() {
        let dir = TempDir::new().unwrap();
        let store = test_store(&dir);
        // Empty state: only count + trailer (last_applied,
        // writes_total).
        let mut a = MetaStateMachine::open(store.clone(), GroupId(20)).unwrap();
        let snap = a.build_snapshot().await.unwrap();
        assert_eq!(snap.snapshot.clone().into_inner().len(), 24);
        let mut b = MetaStateMachine::open(store.clone(), GroupId(21)).unwrap();
        b.install_snapshot(&snap.meta, snap.snapshot.clone())
            .await
            .unwrap();
        assert!(b.list(b"", None, 10).unwrap().is_empty());
        assert_eq!(b.applied_state().await.unwrap().0, None);

        // Single key with empty value.
        apply_batch(&mut a, 2, &[(1, put(b"k", b""))]).await;
        let snap2 = a.build_snapshot().await.unwrap();
        b.install_snapshot(&snap2.meta, snap2.snapshot.clone())
            .await
            .unwrap();
        let v = b.get(b"k").unwrap().expect("k present");
        assert_eq!((v.version, v.value.as_slice()), (1, &b""[..]));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn restart_replays_committed_entries() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("meta.redb");
        {
            let store = Arc::new(Store::open(&path).unwrap());
            let mut sm = MetaStateMachine::open(store.clone(), GroupId(3)).unwrap();
            let mut log = LogStore::<MetaTypeConfig>::new(store.clone(), GroupId(3));
            let entries: Vec<EntryOf<MetaTypeConfig>> = [
                (1u64, put(b"k1", b"one")),
                (2, put(b"k2", b"two")),
                (3, del(b"k1")),
            ]
            .into_iter()
            .map(|(i, c)| EntryOf::<MetaTypeConfig>::new_normal(log_id(1, i), c))
            .collect();
            log.append(entries, IOFlushed::noop()).await.unwrap();
            log.save_committed(Some(log_id(1, 3))).await.unwrap();
            apply_batch(
                &mut sm,
                1,
                &[
                    (1, put(b"k1", b"one")),
                    (2, put(b"k2", b"two")),
                    (3, del(b"k1")),
                ],
            )
            .await;
        }
        // Restart: fresh store instance on the same file.
        let store = Arc::new(Store::open(&path).unwrap());
        let mut sm = MetaStateMachine::open(store.clone(), GroupId(3)).unwrap();
        assert_eq!(
            sm.applied_state().await.unwrap().0.as_ref(),
            Some(&log_id(1, 3)),
            "applied pointer restored from marker row"
        );
        // LogStore sees the same file and the same committed state:
        // Raft would only replay entries > applied (here: none).
        let mut log = LogStore::<MetaTypeConfig>::new(store.clone(), GroupId(3));
        assert_eq!(
            log.read_committed().await.unwrap().as_ref(),
            Some(&log_id(1, 3))
        );
        assert_eq!(log.try_get_log_entries(0..10).await.unwrap().len(), 3);
        // Applied values are readable unchanged.
        assert_eq!(sm.get(b"k1").unwrap(), None);
        assert_eq!(sm.get(b"k2").unwrap().map(|v| v.version), Some(2));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn get_current_snapshot_rebuilds_after_restart() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("meta.redb");
        let before;
        {
            let store = Arc::new(Store::open(&path).unwrap());
            let mut a = MetaStateMachine::open(store.clone(), GroupId(30)).unwrap();
            apply_batch(
                &mut a,
                1,
                &[
                    (1, put(b"k1", b"one")),
                    (2, put(b"k2", b"two")),
                    (3, del(b"k1")),
                ],
            )
            .await;
            before = a.build_snapshot().await.unwrap();
        }
        // Restart: RAM cache empty — get_current_snapshot must lazily
        // rebuild from redb (None would be a group killer for
        // catching-up followers).
        let store = Arc::new(Store::open(&path).unwrap());
        let mut a = MetaStateMachine::open(store.clone(), GroupId(30)).unwrap();
        let after = a
            .get_current_snapshot()
            .await
            .unwrap()
            .expect("snapshot is rebuilt after restart");
        assert_eq!(after.meta.last_log_id, before.meta.last_log_id);
        let rebuilt = after.snapshot.into_inner();
        assert_eq!(
            rebuilt,
            before.snapshot.clone().into_inner(),
            "rebuild is content-identical (keys+versions)"
        );
        let rows = parse_snapshot(&rebuilt).unwrap().0;
        assert_eq!(
            rows.iter().map(|(k, _)| k.as_slice()).collect::<Vec<_>>(),
            vec![b"k2"],
            "k1 stayed deleted, k2 with version from log index"
        );
        assert_eq!(a.get(b"k2").unwrap().map(|v| v.version), Some(2));
        // After the rebuild, apply + new build run on as usual.
        apply_batch(&mut a, 2, &[(4, put(b"k3", b"three"))]).await;
        let next = a.build_snapshot().await.unwrap();
        assert_eq!(next.meta.last_log_id.as_ref(), Some(&log_id(2, 4)));
        assert_eq!(
            parse_snapshot(&next.snapshot.into_inner()).unwrap().0.len(),
            2
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn group_isolation_meta_rows() {
        let dir = TempDir::new().unwrap();
        let store = test_store(&dir);
        let mut a = MetaStateMachine::open(store.clone(), GroupId(1)).unwrap();
        let mut b = MetaStateMachine::open(store.clone(), GroupId(2)).unwrap();
        apply_batch(&mut a, 1, &[(1, put(b"k", b"in-a"))]).await;
        apply_batch(
            &mut b,
            1,
            &[(1, put(b"other", b"in-b")), (2, put(b"second", b"mark"))],
        )
        .await;

        assert_eq!(
            a.get(b"k").unwrap().map(|v| v.value),
            Some(b"in-a".to_vec())
        );
        assert_eq!(
            b.get(b"k").unwrap(),
            None,
            "group 2 does not see the group-1 row"
        );
        assert_eq!(a.get(b"other").unwrap(), None);
        assert_eq!(a.list(b"", None, 10).unwrap().len(), 1);
        assert_eq!(b.list(b"k", None, 10).unwrap().len(), 0);

        // Snapshots also stay group-dense.
        let snap = a.build_snapshot().await.unwrap().snapshot.into_inner();
        assert!(snap.windows(4).any(|w| w == b"in-a"));
        let snap_b = b.build_snapshot().await.unwrap().snapshot.into_inner();
        assert!(!snap_b.windows(4).any(|w| w == b"in-a"));

        // Marker rows (SM_STATE_TABLE) stay separate: B has two entries
        // due, A one — same prefix length, different content.
        assert_eq!(
            b.applied_state().await.unwrap().0.as_ref(),
            Some(&log_id(1, 2)),
            "marker of group 2 = its own last entry"
        );
        assert_eq!(
            a.applied_state().await.unwrap().0.as_ref(),
            Some(&log_id(1, 1)),
            "marker of group 1 untouched by group-2 apply"
        );
    }

    /// Task 13: the quiesce gate parks batches whose first entry lies
    /// above the watermark, at the apply head — WITHOUT holding inner
    /// mutex or writer tx (reads, stats and snapshot build keep running)
    /// — and lets them run in order after release (no loss, no
    /// duplicate: the worker feeds sequentially, the parked entries live
    /// in the call itself). A straddling batch (start <= watermark)
    /// runs fully through: the applied pointer may shoot past the
    /// watermark — the right group is inoculated from the snapshot at
    /// the STABLE applied point, not from the watermark number.
    #[tokio::test(flavor = "multi_thread")]
    async fn quiesce_gate_parks_batches_and_drains_in_order() {
        let dir = TempDir::new().unwrap();
        let store = test_store(&dir);
        let mut sm = MetaStateMachine::open(store.clone(), GroupId(7)).unwrap();
        let gate = sm.gate();

        // Gate closed (watermark 0): batch [1,2] parks at the head.
        gate.quiesce(0);
        let mut parked = sm.clone();
        let h = tokio::spawn(async move {
            apply_batch(
                &mut parked,
                1,
                &[(1, put(b"a", b"1")), (2, put(b"b", b"2"))],
            )
            .await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert_eq!(sm.applied_state().await.unwrap().0, None, "batch parks");
        assert_eq!(sm.get(b"a").unwrap(), None, "no half apply");
        assert!(!h.is_finished(), "apply stays parked");
        // Reads and snapshot build work during the park (no lock).
        assert_eq!(sm.list(b"", None, 10).unwrap().len(), 0);
        let mut snapper = sm.clone();
        snapper
            .build_snapshot()
            .await
            .expect("snapshot build does not hang on the gate");

        // Release: the parked batch runs through in order.
        gate.resume();
        tokio::time::timeout(std::time::Duration::from_secs(5), h)
            .await
            .expect("release wakes the worker")
            .expect("apply task without panic");
        assert_eq!(
            sm.applied_state().await.unwrap().0.as_ref(),
            Some(&log_id(1, 2)),
            "drain in order"
        );
        assert_eq!(sm.get(b"a").unwrap().map(|v| v.version), Some(1));
        assert_eq!(sm.get(b"b").unwrap().map(|v| v.version), Some(2));

        // Straddle: gate at watermark 3 — batch [3,4] starts <= 3 and
        // runs fully (applied shoots to 4 past the watermark).
        gate.quiesce(3);
        apply_batch(&mut sm, 1, &[(3, put(b"c", b"3")), (4, put(b"d", b"4"))]).await;
        assert_eq!(
            sm.applied_state().await.unwrap().0.as_ref(),
            Some(&log_id(1, 4)),
            "overshoot is allowed and documented"
        );

        // Next batch [5] starts > 3 -> parks again; release drains.
        let mut parked2 = sm.clone();
        let h2 = tokio::spawn(async move {
            apply_batch(&mut parked2, 1, &[(5, put(b"e", b"5"))]).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert_eq!(sm.get(b"e").unwrap(), None, "parks above the watermark");
        gate.resume();
        tokio::time::timeout(std::time::Duration::from_secs(5), h2)
            .await
            .expect("release")
            .expect("no panic");
        assert_eq!(sm.get(b"e").unwrap().map(|v| v.version), Some(5));

        // No loss, no duplicate: exactly a..e once each, version = log
        // index.
        let got: Vec<(Vec<u8>, u64)> = sm
            .list(b"", None, 100)
            .unwrap()
            .into_iter()
            .map(|e| (e.key, e.version))
            .collect();
        assert_eq!(
            got,
            vec![
                (b"a".to_vec(), 1),
                (b"b".to_vec(), 2),
                (b"c".to_vec(), 3),
                (b"d".to_vec(), 4),
                (b"e".to_vec(), 5),
            ]
        );
    }

    /// Task 14 (hardening 5b): the gate TTL releases a forgotten
    /// gate. A parked batch runs off automatically after expiry (warn),
    /// without anyone calling `resume` — writes flow again. Deliberately
    /// short ticked (ttl_ms seam), so the test does not sit on the 10-s
    /// standard deadline. Safety justified in the gate docs: the commit
    /// witness check (split.rs) catches the re-opened difference next
    /// time.
    #[tokio::test(flavor = "multi_thread")]
    async fn gate_ttl_releases_parked_batch_auto() {
        let dir = TempDir::new().unwrap();
        let store = test_store(&dir);
        let mut sm = MetaStateMachine::open(store.clone(), GroupId(8)).unwrap();
        let gate = sm.gate();
        gate.quiesce_ttl(0, std::time::Duration::from_millis(400));
        let mut parked = sm.clone();
        let h = tokio::spawn(async move {
            apply_batch(&mut parked, 1, &[(1, put(b"a", b"1"))]).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert!(gate.is_gated(), "still closed before the deadline");
        assert_eq!(sm.get(b"a").unwrap(), None, "batch still parks");
        // Auto-release: the worker releases itself after TTL.
        tokio::time::timeout(std::time::Duration::from_secs(5), h)
            .await
            .expect("TTL releases the worker without resume")
            .expect("no panic");
        assert_eq!(sm.get(b"a").unwrap().map(|v| v.version), Some(1));
        assert!(!gate.is_gated(), "gate is open after auto-release");
        // After the release: further write runs through immediately
        // (writes flow).
        apply_batch(&mut sm, 1, &[(2, put(b"b", b"2"))]).await;
        assert_eq!(sm.get(b"b").unwrap().map(|v| v.version), Some(2));
    }

    /// Task 13: the split filter on the mother snapshot — rows >=
    /// split_key stay, the trailer (last_applied, writes_total) survives
    /// unchanged; defective input is strictly rejected (T7 rule). The
    /// install of the filtered image replaces the target rows atomically:
    /// a rejected install leaves the state untouched.
    #[tokio::test(flavor = "multi_thread")]
    async fn split_filter_keeps_right_range_and_rejects_garbage() {
        let dir = TempDir::new().unwrap();
        let store = test_store(&dir);
        let mut mother = MetaStateMachine::open(store.clone(), GroupId(40)).unwrap();
        apply_batch(
            &mut mother,
            3,
            &[
                (10, put(b"k\x00a", b"1")),
                (11, put(b"k\x00b", b"2")),
                (12, put(b"k\x00m", b"3")),
                (13, put(b"k\x00z", b"4")),
            ],
        )
        .await;
        let built = mother.build_snapshot().await.unwrap();
        let snap = built.snapshot.clone().into_inner();

        let kept = MetaStateMachine::filter_snapshot(&snap, b"k\x00m").unwrap();
        let (rows, trailer_applied, writes) = parse_snapshot(&kept).unwrap();
        assert_eq!(
            rows.iter().map(|(k, _)| k.as_slice()).collect::<Vec<_>>(),
            vec![&b"k\x00m"[..], b"k\x00z"],
            "only rows >= split_key"
        );
        assert_eq!(
            (trailer_applied, writes),
            (13, 4),
            "trailer stays when filtering"
        );

        // Borders: key below all rows = full copy, above all = empty.
        let all = MetaStateMachine::filter_snapshot(&snap, b"").unwrap();
        assert_eq!(parse_snapshot(&all).unwrap().0.len(), 4);
        let none = MetaStateMachine::filter_snapshot(&snap, b"k\xff").unwrap();
        assert!(parse_snapshot(&none).unwrap().0.is_empty());

        // Defective input -> InvalidData, never a half image.
        let mut broken = snap.clone();
        broken.pop();
        let err = MetaStateMachine::filter_snapshot(&broken, b"k\x00m").unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);

        // Install of the filtered image into the right group; the
        // rejected defective install leaves the target state untouched
        // (T7 pattern).
        let mut right = MetaStateMachine::open(store.clone(), GroupId(41)).unwrap();
        right
            .install_snapshot(&built.meta, SnapshotBytes::new(kept.clone()))
            .await
            .unwrap();
        let keys: Vec<Vec<u8>> = right
            .list(b"", None, 10)
            .unwrap()
            .into_iter()
            .map(|e| e.key)
            .collect();
        assert_eq!(keys, vec![b"k\x00m".to_vec(), b"k\x00z".to_vec()]);
        assert_eq!(
            right.applied_state().await.unwrap().0,
            built.meta.last_log_id,
            "applied pointer from the snapshot meta row"
        );
        let err = right
            .install_snapshot(&built.meta, SnapshotBytes::new(broken))
            .await
            .expect_err("defective snapshot must reject");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        let keys_after: Vec<Vec<u8>> = right
            .list(b"", None, 10)
            .unwrap()
            .into_iter()
            .map(|e| e.key)
            .collect();
        assert_eq!(keys_after, keys, "rejected install changes nothing");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn list_prefix_cursor_and_limit() {
        let dir = TempDir::new().unwrap();
        let store = test_store(&dir);
        let mut a = MetaStateMachine::open(store.clone(), GroupId(5)).unwrap();
        apply_batch(
            &mut a,
            1,
            &[
                (1, put(b"b\x00a", b"1")),
                (2, put(b"b\x00b", b"2")),
                (3, put(b"b\x00c", b"3")),
                (4, put(b"c\x00a", b"4")),
            ],
        )
        .await;
        let all = a.list(b"", None, 10).unwrap();
        assert_eq!(
            all.iter().map(|e| e.key.as_slice()).collect::<Vec<_>>(),
            vec![&b"b\x00a"[..], b"b\x00b", b"b\x00c", b"c\x00a"]
        );
        let pref = a.list(b"b\x00", None, 10).unwrap();
        assert_eq!(pref.len(), 3);
        let cur = a.list(b"b\x00", Some(b"b\x00b"), 10).unwrap();
        assert_eq!(
            cur.iter().map(|e| e.key.clone()).collect::<Vec<_>>(),
            vec![b"b\x00c"]
        );
        let lim = a.list(b"", Some(b"b\x00a"), 1).unwrap();
        assert_eq!(
            lim.iter().map(|e| e.key.clone()).collect::<Vec<_>>(),
            vec![b"b\x00b"]
        );
        // Cursor lexicographically BELOW the prefix: scan starts at the
        // prefix head.
        let below = a.list(b"c\x00", Some(b"b\x00b"), 10).unwrap();
        assert_eq!(
            below.iter().map(|e| e.key.clone()).collect::<Vec<_>>(),
            vec![b"c\x00a"],
            "cursor below the prefix is ignored (prefix head wins)"
        );
        assert!(a.list(b"", None, 0).unwrap().is_empty(), "limit 0 = empty");
    }

    /// Task 16: median split key (two-pass, exact). Odd (5 keys ->
    /// middle = index 2) and even (index n/2 = UPPER middle) count,
    /// both children non-empty; degenerate (0/1 keys) -> None; range
    /// border excludes residues outside `[start, end)` from the median.
    #[tokio::test(flavor = "multi_thread")]
    async fn median_key_picks_middle_and_rejects_degenerate() {
        let dir = TempDir::new().unwrap();
        let store = test_store(&dir);
        let mut sm = MetaStateMachine::open(store.clone(), GroupId(60)).unwrap();
        // Empty group: no split key possible.
        assert_eq!(sm.median_key(b"", None).unwrap(), None);
        // One key: degenerate (one child would be empty).
        apply_batch(&mut sm, 1, &[(1, put(b"k1", b"v"))]).await;
        assert_eq!(sm.median_key(b"", None).unwrap(), None);
        // 5 keys (odd): middle = index 2 -> "k3". Both sides filled.
        apply_batch(
            &mut sm,
            1,
            &[
                (2, put(b"k2", b"v")),
                (3, put(b"k3", b"v")),
                (4, put(b"k4", b"v")),
                (5, put(b"k5", b"v")),
            ],
        )
        .await;
        assert_eq!(
            sm.median_key(b"", None).unwrap().as_deref(),
            Some(&b"k3"[..])
        );
        // 4 keys in range (range [k1, k5) drops k5 -> n=4): index 2 =
        // "k3".
        assert_eq!(
            sm.median_key(b"", Some(b"k5")).unwrap().as_deref(),
            Some(&b"k3"[..]),
            "even number in the filtered range"
        );
        // Range border: residues >= end do not count — [k4, ∞) sees
        // only {k4, k5} -> median "k5" (left k4, right k5: both
        // non-empty).
        assert_eq!(
            sm.median_key(b"k4", None).unwrap().as_deref(),
            Some(&b"k5"[..])
        );
        // Deleted keys are out: delete all five down to two -> median
        // of the remaining {a, d} = "d".
        let mut sm2 = MetaStateMachine::open(store.clone(), GroupId(61)).unwrap();
        apply_batch(
            &mut sm2,
            1,
            &[
                (1, put(b"a", b"v")),
                (2, put(b"b", b"v")),
                (3, put(b"c", b"v")),
                (4, put(b"d", b"v")),
                (5, del(b"b")),
                (6, del(b"c")),
            ],
        )
        .await;
        assert_eq!(
            sm2.median_key(b"", None).unwrap().as_deref(),
            Some(&b"d"[..])
        );
        // Neighbor group does not see the rows (group prefix isolation).
        let neighbor = MetaStateMachine::open(store.clone(), GroupId(62)).unwrap();
        assert_eq!(neighbor.median_key(b"", None).unwrap(), None);
    }

    /// Task 16 review I1: the counter median is EXACT, also beyond an
    /// earlier 10k window. 12_001 keys -> true median index 6000 =
    /// "k06000"; a first-10k sampling would have delivered "k05000"
    /// (middle of the window) and starved the left child to ~40% of the
    /// rows (linear split walk instead of log2). Range pre-cut shifts
    /// the median accordingly (count over the FILTERED range).
    #[tokio::test(flavor = "multi_thread")]
    async fn median_key_balances_large_and_skewed_ranges() {
        let dir = TempDir::new().unwrap();
        let store = test_store(&dir);
        let mut sm = MetaStateMachine::open(store.clone(), GroupId(63)).unwrap();
        let batch: Vec<(u64, MetaCmd)> = (0..12_001u64)
            .map(|i| (i + 1, put(format!("k{i:05}").as_bytes(), b"v")))
            .collect();
        apply_batch(&mut sm, 1, &batch).await;
        assert_eq!(
            sm.median_key(b"", None).unwrap().as_deref(),
            Some(&b"k06000"[..]),
            "true count-median over 12001 keys (not window middle k05000)"
        );
        // Skewed range: only [k10000, ∞) sees 2001 keys -> median
        // "k11000".
        assert_eq!(
            sm.median_key(b"k10000", None).unwrap().as_deref(),
            Some(&b"k11000"[..]),
            "median follows the filtered range, not the total count"
        );
        // And the report case: a KB-heavy outlier at the upper edge
        // shifts the counter median by only one position (n=12002 ->
        // upper middle index 6001), NOT by half the data volume.
        apply_batch(
            &mut sm,
            1,
            &[(12_002, put(b"z\x00outlier", &vec![9u8; 4096]))],
        )
        .await;
        assert_eq!(
            sm.median_key(b"", None).unwrap().as_deref(),
            Some(&b"k06001"[..]),
            "upper middle on even number, outlier counts as one key"
        );
    }

    /// Task 7 (fence TOCTOU, conditional apply): the fence read of a
    /// meta write captures the row version; a data-plane register
    /// commit on the SAME key lands before the meta apply; the meta
    /// commit attempt must NOT clobber the fresh register row. The
    /// window is simulated deterministically (no timing): fence read
    /// -> interleaved data write -> meta commit attempt. Non-racing
    /// conditional writes (row unchanged since the fence read) apply
    /// exactly like plain writes — LAN-trust semantics unchanged.
    #[tokio::test(flavor = "multi_thread")]
    async fn conditional_put_rejects_row_changed_since_fence_read() {
        let dir = TempDir::new().unwrap();
        let store = test_store(&dir);
        let mut sm = MetaStateMachine::open(store.clone(), GroupId(40)).unwrap();
        let key = b"race\0obj.bin";
        let meta_value = b"{\"etag\":\"m1\",\"size\":1}";
        let reg = crate::object::ObjectRegister {
            size: 7,
            etag: "d41d8cd98f00b204e9800998ecf8427e".to_string(),
            manifest_hash: [0xAB; 32],
            mtime_ms: 1_764_979_200_000,
            content_type: None,
        };
        let reg_value = crate::object::register_bytes(&reg);

        // (1) meta row exists; the fence read captures version 1.
        apply_batch(&mut sm, 1, &[(1, put(key, meta_value))]).await;
        let fence_version = sm.get(key).unwrap().map(|v| v.version);
        assert_eq!(fence_version, Some(1), "fence read sees version 1");

        // (2) interleaved data-plane write: register commit on the
        // same key (the data-plane command — a plain Put, version 2).
        apply_batch(&mut sm, 1, &[(2, put(key, &reg_value))]).await;

        // (3) meta commit attempt: conditional Put carrying the
        // fence-read version — rejected, the register row survives.
        apply_batch(
            &mut sm,
            1,
            &[(
                3,
                MetaCmd::PutConditional {
                    key: key.to_vec(),
                    value: meta_value.to_vec(),
                    expected_version: fence_version,
                },
            )],
        )
        .await;
        let row = sm.get(key).unwrap().expect("row still present");
        assert_eq!(row.value, reg_value, "fresh register row NOT clobbered");
        assert_eq!(row.version, 2, "row version stays at the data-plane commit");

        // The response carries the rejection (same exec step the apply
        // runs; own tx, aborted — the rejected write changed nothing).
        let mut tx = store.writer().unwrap();
        let mut c = SmCounters::default();
        let r = MetaStateMachine::exec(
            &mut tx,
            GroupId(40),
            4,
            &MetaCmd::PutConditional {
                key: key.to_vec(),
                value: meta_value.to_vec(),
                expected_version: Some(1),
            },
            &mut c,
        )
        .unwrap();
        assert!(r.rejected, "stale conditional Put rejected");
        assert_eq!((r.version, r.existed), (4, false));
        // The rejection counts as an applied entry (it consumed log
        // capacity like any entry) but writes no row bytes.
        assert_eq!(c.writes_total, 1);
        assert_eq!(c.size_bytes, 0);
        tx.abort().unwrap();

        // Non-racing case UNCHANGED: row untouched since the fence
        // read -> the conditional Put applies like a plain Put.
        apply_batch(&mut sm, 1, &[(5, put(b"free\0k", b"v1"))]).await;
        let fence2 = sm.get(b"free\0k").unwrap().map(|v| v.version);
        apply_batch(
            &mut sm,
            1,
            &[(
                6,
                MetaCmd::PutConditional {
                    key: b"free\0k".to_vec(),
                    value: b"v2".to_vec(),
                    expected_version: fence2,
                },
            )],
        )
        .await;
        let v = sm.get(b"free\0k").unwrap().expect("applied");
        assert_eq!((v.version, v.value.as_slice()), (6, &b"v2"[..]));

        // Race on an ABSENT row: the fence read saw no row (expected
        // None); a data-plane write creates it meanwhile -> rejected,
        // the fresh row survives.
        apply_batch(&mut sm, 1, &[(8, put(b"fresh\0k", &reg_value))]).await;
        let mut tx = store.writer().unwrap();
        let mut c = SmCounters::default();
        let r = MetaStateMachine::exec(
            &mut tx,
            GroupId(40),
            9,
            &MetaCmd::PutConditional {
                key: b"fresh\0k".to_vec(),
                value: meta_value.to_vec(),
                expected_version: None,
            },
            &mut c,
        )
        .unwrap();
        assert!(
            r.rejected,
            "create-meant write rejected: the row appeared after the fence read"
        );
        tx.abort().unwrap();
        let row = sm.get(b"fresh\0k").unwrap().expect("fresh row present");
        assert_eq!(row.value, reg_value, "fresh row untouched by the rejection");
    }

    /// Task 7 (fence TOCTOU, conditional apply) — Delete arm: a
    /// conditional Delete whose target row changed since the fence
    /// read (a data-plane register commit in between) is rejected; the
    /// fresh register row survives the delete attempt. Non-racing
    /// conditional Delete (row unchanged) deletes like a plain Delete.
    #[tokio::test(flavor = "multi_thread")]
    async fn conditional_delete_rejects_row_changed_since_fence_read() {
        let dir = TempDir::new().unwrap();
        let store = test_store(&dir);
        let mut sm = MetaStateMachine::open(store.clone(), GroupId(41)).unwrap();
        let key = b"race\0obj.bin";
        let reg = crate::object::ObjectRegister {
            size: 7,
            etag: "d41d8cd98f00b204e9800998ecf8427e".to_string(),
            manifest_hash: [0xAB; 32],
            mtime_ms: 1_764_979_200_000,
            content_type: None,
        };
        let reg_value = crate::object::register_bytes(&reg);

        // (1) meta row exists; the fence read captures version 1.
        apply_batch(&mut sm, 1, &[(1, put(key, b"{\"etag\":\"m1\"}"))]).await;
        let fence_version = sm.get(key).unwrap().map(|v| v.version);
        assert_eq!(fence_version, Some(1), "fence read sees version 1");

        // (2) interleaved data-plane write: register commit, same key.
        apply_batch(&mut sm, 1, &[(2, put(key, &reg_value))]).await;

        // (3) meta delete attempt: conditional Delete carrying the
        // fence-read version — rejected, the register row survives.
        apply_batch(
            &mut sm,
            1,
            &[(
                3,
                MetaCmd::DeleteConditional {
                    key: key.to_vec(),
                    expected_version: fence_version,
                },
            )],
        )
        .await;
        let row = sm.get(key).unwrap().expect("row still present");
        assert_eq!(row.value, reg_value, "register row NOT deleted by the race");

        // The response carries the rejection (own tx, aborted).
        let mut tx = store.writer().unwrap();
        let mut c = SmCounters::default();
        let r = MetaStateMachine::exec(
            &mut tx,
            GroupId(41),
            4,
            &MetaCmd::DeleteConditional {
                key: key.to_vec(),
                expected_version: Some(1),
            },
            &mut c,
        )
        .unwrap();
        assert!(r.rejected, "stale conditional Delete rejected");
        assert_eq!((r.version, r.existed), (4, false));
        tx.abort().unwrap();

        // Non-racing case UNCHANGED: row untouched since the fence
        // read -> the conditional Delete deletes like a plain Delete.
        let mut tx = store.writer().unwrap();
        let mut c = SmCounters::default();
        let r = MetaStateMachine::exec(
            &mut tx,
            GroupId(41),
            5,
            &MetaCmd::DeleteConditional {
                key: key.to_vec(),
                expected_version: Some(2),
            },
            &mut c,
        )
        .unwrap();
        assert!(!r.rejected, "fresh conditional Delete applies");
        assert_eq!((r.version, r.existed), (5, true), "row really deleted");
        tx.commit().unwrap();
        assert_eq!(sm.get(key).unwrap(), None, "delete committed");

        // Race on an ABSENT row: the fence read saw no row; a
        // data-plane write creates it meanwhile -> the delete is
        // rejected, the fresh row survives.
        apply_batch(&mut sm, 1, &[(7, put(b"fresh\0k", &reg_value))]).await;
        let mut tx = store.writer().unwrap();
        let mut c = SmCounters::default();
        let r = MetaStateMachine::exec(
            &mut tx,
            GroupId(41),
            8,
            &MetaCmd::DeleteConditional {
                key: b"fresh\0k".to_vec(),
                expected_version: None,
            },
            &mut c,
        )
        .unwrap();
        assert!(
            r.rejected,
            "delete rejected: the row appeared after the fence read"
        );
        tx.abort().unwrap();
        assert!(
            sm.get(b"fresh\0k").unwrap().is_some(),
            "fresh row survives the rejected delete"
        );
    }
}
