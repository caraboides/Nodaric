//! `nodaric-data` is the content layer of the object data plane (Plan 3,
//! Task 1). The `ChunkStore` stores object data as content-addressed files:
//! one file per BLAKE3 hash (32 bytes), named `<hex>.chunk` directly under
//! the passed directory — the node layout uses `data_dir/chunks/` for it.
//!
//! The crate deliberately hangs on nothing: no `nodaric-store`, no redb,
//! no Raft — the data plane grows independently of the metadata plane.
//! Exception (Task 5): `write` integrates the object pipeline with the
//! meta SM (`nodaric-meta`) — the content layer (`ChunkStore`, http,
//! placement) stays dependency-free.
//!
//! Durability discipline like in the whole plan, only at file level:
//! atomic writing via tmp file (0600, pattern from `nodaric-core::identity`)
//! + `rename`, `fsync` of the file contents before the answer, plus a
//! directory `fsync` after the rename, so the rename itself is crash-proof.
//! During `put` the incoming stream is hashed incrementally with BLAKE3; if
//! it deviates from the declared hash, it is aborted (`Err` with
//! `InvalidData`) and the tmp file is deleted — an existing chunk with the
//! same hash stays untouched, the rename never happens in that case.
//!
//! Idempotence is inherent: the same hash means the same content, an
//! overwrite can never go wrong content-wise. `put` is async (stream),
//! `get`/`delete`/`inventory`/`size_on_disk` work synchronously — the
//! files are small (fragments up to 16 MiB) and sit in the page cache.

pub mod ec;
pub mod http;
pub mod multipart;
pub mod placement;
pub mod rebuild;
pub mod write;

use std::fs;
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use futures::AsyncRead;
use futures::AsyncReadExt;

/// Read buffer of the put stream: 64 KiB — small overhead per syscall,
/// large enough for BLAKE3 and the write operations.
const READ_BUF: usize = 64 * 1024;

/// Counter for unique tmp file names. Besides the PID: multiple processes
/// in the same directory do not collide either; `create_new` makes a
/// collision a hard error, never stale data.
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Task 7 (orphan GC): per-chunk stat of the inventory scan — the grace
/// needs the file age (mtime), the delete accounting the size.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkStat {
    pub hash: [u8; 32],
    pub size: u64,
    /// Milliseconds since the epoch (file mtime); an unreadable or
    /// pre-epochal mtime counts as 0 (i.e. "very old").
    pub mtime_ms: u64,
}

/// Content-addressed chunk storage on disk: one file per BLAKE3 hash.
#[derive(Debug)]
pub struct ChunkStore {
    dir: PathBuf,
}

impl ChunkStore {
    /// Opens the chunk directory and creates it if missing
    /// (create-or-open, analogue to `Store::open` in nodaric-store).
    /// On open, surviving put tmp files are reaped (T1-M1: a SIGKILL
    /// mid-put leaves `*.chunk.*.tmp` behind that the inventory never
    /// sees). This is safe because a living writer owns its tmp files
    /// itself (put cleans up in the error path) and the directory belongs
    /// to exactly ONE store per node (`open` runs once before the traffic)
    /// — every tmp file at open is surviving junk of a dead process.
    pub fn open(dir: &Path) -> io::Result<Self> {
        fs::create_dir_all(dir)?;
        reap_stale_tmp(dir);
        Ok(Self {
            dir: dir.to_path_buf(),
        })
    }

    /// Stores the chunk under `hash` and returns the file size.
    ///
    /// `bytes` is read in 64-KiB chunks and hashed incrementally with
    /// BLAKE3. If the hash deviates from the declared `hash`, it is
    /// aborted: `Err` with `InvalidData`, the tmp file is deleted, and a
    /// possibly existing chunk with the same hash stays untouched.
    /// Idempotent: same hash, same content — a second put overwrites
    /// nothing content-wise.
    ///
    /// Flow: fresh tmp file (0600) → write the stream in and hash →
    /// `fsync` the file → `rename` to the target path → `fsync` the
    /// directory; all before the answer.
    pub async fn put<R>(&self, hash: &[u8; 32], bytes: R) -> io::Result<u64>
    where
        R: AsyncRead + Unpin,
    {
        let hex = hash_hex(hash);
        let tmp = self.dir.join(format!(
            "{hex}.chunk.{}.{}.tmp",
            std::process::id(),
            TMP_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        match stream_to_tmp(bytes, &tmp, hash).await {
            Ok(size) => {
                fs::rename(&tmp, self.chunk_path(hash))?;
                // Directory fsync: makes the rename itself crash-proof,
                // so a "put Ok" survives a restart.
                fs::File::open(&self.dir)?.sync_all()?;
                Ok(size)
            }
            Err(e) => {
                // On stream error or hash deviation no tmp file may be
                // left; the target path is never touched.
                let _ = fs::remove_file(&tmp);
                Err(e)
            }
        }
    }

    /// Returns the chunk content; `None` if the chunk does not exist.
    pub fn get(&self, hash: &[u8; 32]) -> io::Result<Option<Vec<u8>>> {
        match fs::read(self.chunk_path(hash)) {
            Ok(content) => Ok(Some(content)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Removes the chunk and returns whether it existed before
    /// (idempotent: a missing chunk is not an error).
    pub fn delete(&self, hash: &[u8; 32]) -> io::Result<bool> {
        Ok(self.remove_chunk(hash, None)?.0)
    }

    /// Task 7 (orphan GC): removes the chunk — with optional grace at the
    /// place of the deletion. `max_age_ms = Some(t)`: only delete if the
    /// file is at least `t` ms old; a younger chunk stays. This closes the
    /// TOCTOU window between inventory scan and DELETE: a chunk rewritten
    /// in the meantime (in-flight put) is fresh at delete time and is
    /// rejected, instead of destroying a living object. `None` =
    /// unconditional deletion (T2 contract).
    /// Return: `(existed, deleted)` — `existed` = the file was there,
    /// `deleted` = it is gone now.
    pub fn remove_chunk(
        &self,
        hash: &[u8; 32],
        max_age_ms: Option<u64>,
    ) -> io::Result<(bool, bool)> {
        let path = self.chunk_path(hash);
        let md = match fs::metadata(&path) {
            Ok(md) => md,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok((false, false)),
            Err(e) => return Err(e),
        };
        if let Some(max_age_ms) = max_age_ms {
            let age_ms = epoch_millis_of(md.modified().ok());
            if epoch_now_ms().saturating_sub(age_ms) < max_age_ms {
                return Ok((true, false)); // too fresh: grace protection on site.
            }
        }
        match fs::remove_file(&path) {
            Ok(()) => Ok((true, true)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok((false, false)),
            Err(e) => Err(e),
        }
    }

    /// All stored hashes, sorted ascending — deterministic scan order for
    /// consumers like GC and rebuild.
    pub fn inventory(&self) -> io::Result<Vec<[u8; 32]>> {
        let mut hashes: Vec<[u8; 32]> = self
            .chunk_files()?
            .into_iter()
            .map(|(_, hash)| hash)
            .collect();
        hashes.sort_unstable();
        Ok(hashes)
    }

    /// Task 7 (orphan GC): inventory with per-chunk stats (size + mtime),
    /// ascending by hash. The sister route to the pure hash list
    /// (forward compatibility, T2 doc): a top-level array cannot carry
    /// additional fields without breaking consumers. A chunk that vanished
    /// in the meantime (file missing at stat) is skipped — a single
    /// dropout must not tip over the scan.
    pub fn inventory_stats(&self) -> io::Result<Vec<ChunkStat>> {
        let mut out = Vec::new();
        for (path, hash) in self.chunk_files()? {
            let md = match fs::metadata(&path) {
                Ok(md) => md,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            out.push(ChunkStat {
                hash,
                size: md.len(),
                mtime_ms: epoch_millis_of(md.modified().ok()),
            });
        }
        out.sort_unstable_by_key(|s| s.hash);
        Ok(out)
    }

    /// Sum of the chunk sizes on disk; tmp files do not count.
    pub fn size_on_disk(&self) -> io::Result<u64> {
        let mut total = 0u64;
        for (path, _) in self.chunk_files()? {
            total += fs::metadata(&path)?.len();
        }
        Ok(total)
    }

    /// Target path of a chunk: `<dir>/<hex>.chunk`.
    fn chunk_path(&self, hash: &[u8; 32]) -> PathBuf {
        self.dir.join(format!("{}.chunk", hash_hex(hash)))
    }

    /// All valid chunk files of the directory as (path, hash).
    /// Foreign and tmp files are skipped: a defective or foreign file
    /// should not cripple the data area.
    fn chunk_files(&self) -> io::Result<Vec<(PathBuf, [u8; 32])>> {
        let mut out = Vec::new();
        for entry in fs::read_dir(&self.dir)? {
            let path = entry?.path();
            let is_chunk = path.extension().and_then(|e| e.to_str()) == Some("chunk");
            let hash = path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .and_then(hash_from_hex);
            if is_chunk {
                if let Some(hash) = hash {
                    out.push((path, hash));
                }
            }
        }
        Ok(out)
    }
}

/// Reads `bytes` in 64-KiB chunks, hashes them incrementally (BLAKE3) and
/// writes them into the fresh tmp file `tmp`; returns the total size.
/// On hash deviation: `Err` with `InvalidData`. The tmp file stays on
/// every error — the cleanup is handled by `put`.
async fn stream_to_tmp<R>(mut bytes: R, tmp: &Path, hash: &[u8; 32]) -> io::Result<u64>
where
    R: AsyncRead + Unpin,
{
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(tmp)?;
    let mut hasher = blake3::Hasher::new();
    let mut buf = vec![0u8; READ_BUF];
    let mut size = 0u64;
    loop {
        let n = bytes.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        file.write_all(&buf[..n])?;
        size += n as u64;
    }
    let actual = hasher.finalize();
    if actual.as_bytes() != hash {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "BLAKE3 mismatch: declared {}, stream yields {}",
                hash_hex(hash),
                hash_hex(actual.as_bytes())
            ),
        ));
    }
    file.sync_all()?;
    Ok(size)
}

/// Lowercase hex (like `raft_secret_hex` in nodaric-raftbase).
pub(crate) fn hash_hex(hash: &[u8; 32]) -> String {
    hash.iter().map(|b| format!("{b:02x}")).collect()
}

/// Decodes 64-digit hex (both spellings) to a hash; `None` for everything
/// else. Manual nibble decoding instead of `from_str_radix`, so no sign
/// forms like `+1` get through.
pub(crate) fn hash_from_hex(stem: &str) -> Option<[u8; 32]> {
    let bytes = stem.as_bytes();
    if bytes.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (i, pair) in bytes.as_chunks::<2>().0.iter().enumerate() {
        out[i] = nibble(pair[0])? * 16 + nibble(pair[1])?;
    }
    Some(out)
}

/// Nibble decoding (house discipline, see `hash_from_hex`): manual instead
/// of `from_str_radix`, so no sign forms like `+1` get through.
/// pub(crate) for reuse (Task 14: queue file codec).
pub(crate) fn nibble(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

/// Task 7 / T1-M1: removes surviving put tmp files
/// (`<hex>.chunk.<pid>.<seq>.tmp`) from `dir` — at `open` of the store.
/// Per-file errors are harmless: a foreign or locked file must not cripple
/// opening the data area (pattern `chunk_files`: defective files are
/// skipped, never propagated).
fn reap_stale_tmp(dir: &Path) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let is_tmp = path.extension().and_then(|e| e.to_str()) == Some("tmp");
        let chunk_tmp = path
            .file_stem()
            .and_then(|s| s.to_str())
            .is_some_and(|stem| stem.contains(".chunk."));
        if is_tmp && chunk_tmp {
            let _ = fs::remove_file(&path);
        }
    }
}

/// Mtime (or another timestamp) as milliseconds since the epoch;
/// unreadable or pre-epochal counts as 0 ("very old" — the safe direction
/// for the grace: a chunk without a usable mtime is not falsely treated as
/// fresh and survives).
fn epoch_millis_of(mtime: Option<std::time::SystemTime>) -> u64 {
    mtime
        .and_then(|m| m.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_millis().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}

/// Now as milliseconds since the epoch; a clock before the epoch (typical
/// only in tests) counts as u64::MAX — so EVERY file is "old enough".
fn epoch_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis().min(u64::MAX as u128) as u64)
        .unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    /// Fresh temp directory with an opened ChunkStore inside it
    /// (`<tempdir>/<name>`). The TempDir must stay bound, otherwise it
    /// disappears mid-test.
    fn store_in_tempdir(name: &str) -> (tempfile::TempDir, ChunkStore) {
        let dir = tempfile::tempdir().unwrap();
        let store = ChunkStore::open(&dir.path().join(name)).unwrap();
        (dir, store)
    }

    fn hash_of(bytes: &[u8]) -> [u8; 32] {
        *blake3::hash(bytes).as_bytes()
    }

    #[tokio::test]
    async fn roundtrip_binary_bytes() {
        let (_dir, store) = store_in_tempdir("chunks");

        // 0x00/0xFF alternating.
        let content: Vec<u8> = (0..4096)
            .map(|i| if i % 2 == 0 { 0x00 } else { 0xFF })
            .collect();
        let hash = hash_of(&content);
        let size = store.put(&hash, content.as_slice()).await.unwrap();
        assert_eq!(size, content.len() as u64);
        assert_eq!(store.get(&hash).unwrap(), Some(content));

        // Empty chunk: size 0, Some(empty).
        let empty: &[u8] = &[];
        let empty_hash = hash_of(empty);
        assert_eq!(store.put(&empty_hash, empty).await.unwrap(), 0);
        assert_eq!(store.get(&empty_hash).unwrap(), Some(Vec::new()));
    }

    #[tokio::test]
    async fn put_idempotent_same_hash() {
        let (dir, store) = store_in_tempdir("chunks");
        let content = b"same content".to_vec();
        let hash = hash_of(&content);

        let size_1 = store.put(&hash, content.as_slice()).await.unwrap();
        let size_2 = store.put(&hash, content.as_slice()).await.unwrap();
        assert_eq!(size_1, size_2);
        assert_eq!(store.get(&hash).unwrap(), Some(content));
        // Exactly one file: no tmp junk, no duplicate stored.
        assert_eq!(fs::read_dir(dir.path().join("chunks")).unwrap().count(), 1);
    }

    #[tokio::test]
    async fn delete_removes_only_the_chunk() {
        let (_dir, store) = store_in_tempdir("chunks");
        let chunk_a = b"chunk-a".to_vec();
        let chunk_b = b"chunk-b".to_vec();
        let hash_a = hash_of(&chunk_a);
        let hash_b = hash_of(&chunk_b);
        store.put(&hash_a, chunk_a.as_slice()).await.unwrap();
        store.put(&hash_b, chunk_b.as_slice()).await.unwrap();

        assert!(store.delete(&hash_a).unwrap());
        assert_eq!(store.get(&hash_a).unwrap(), None);
        assert_eq!(store.get(&hash_b).unwrap(), Some(chunk_b));
        // Deleting again: it was no longer there.
        assert!(!store.delete(&hash_a).unwrap());
    }

    #[tokio::test]
    async fn inventory_sorted() {
        let (_dir, store) = store_in_tempdir("chunks");
        assert!(store.inventory().unwrap().is_empty());

        // Store deliberately unsorted.
        let contents = [b"zulu".to_vec(), b"alpha".to_vec(), b"zeta".to_vec()];
        let mut hashes: Vec<[u8; 32]> = contents.iter().map(|c| hash_of(c)).collect();
        for (content, hash) in contents.iter().zip(hashes.iter()) {
            store.put(hash, content.as_slice()).await.unwrap();
        }
        hashes.sort_unstable();
        assert_eq!(store.inventory().unwrap(), hashes);

        // A delete shows up in the inventory.
        store.delete(&hashes[0]).unwrap();
        let mut expected = hashes.clone();
        expected.remove(0);
        assert_eq!(store.inventory().unwrap(), expected);
    }

    #[tokio::test]
    async fn restart_keeps_all_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("chunks");
        let contents = [b"first".to_vec(), b"second".to_vec(), b"third".to_vec()];

        let (inventory, size) = {
            let store = ChunkStore::open(&path).unwrap();
            let mut hashes = Vec::new();
            for content in &contents {
                let hash = hash_of(content);
                store.put(&hash, content.as_slice()).await.unwrap();
                hashes.push(hash);
            }
            hashes.sort_unstable();
            (store.inventory().unwrap(), store.size_on_disk().unwrap())
        }; // Store dropped here; restart from the same directory.

        let store = ChunkStore::open(&path).unwrap();
        for content in &contents {
            assert_eq!(store.get(&hash_of(content)).unwrap(), Some(content.clone()));
        }
        assert_eq!(store.inventory().unwrap(), inventory);
        assert_eq!(store.size_on_disk().unwrap(), size);
        assert!(size > 0);
    }

    #[tokio::test]
    async fn put_rejects_wrong_bytes() {
        let (dir, store) = store_in_tempdir("chunks");
        let good = b"correct content".to_vec();
        let hash_good = hash_of(&good);
        store.put(&hash_good, good.as_slice()).await.unwrap();

        // Claimed hash does not match the stream: rejection, the existing
        // chunk with the same hash stays untouched.
        let bogus = b"completely different bytes".to_vec();
        let err = store.put(&hash_good, bogus.as_slice()).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(store.get(&hash_good).unwrap(), Some(good));

        // For a fresh hash: nothing is stored at all.
        let hash_foreign = hash_of(b"foreign");
        assert!(store.put(&hash_foreign, bogus.as_slice()).await.is_err());
        assert_eq!(store.get(&hash_foreign).unwrap(), None);
        // No tmp junk in the directory.
        assert_eq!(fs::read_dir(dir.path().join("chunks")).unwrap().count(), 1);
    }

    /// T1-M1 (ledger): a SIGKILL mid-put leaves
    /// `<hex>.chunk.<pid>.<seq>.tmp` behind — `open` reaps it at the next
    /// start. Foreign files (no `.chunk.` stem) and existing chunks stay
    /// untouched.
    #[test]
    fn open_removes_stale_tmp_files() {
        let dir = tempfile::tempdir().unwrap();
        let chunks = dir.path().join("chunks");
        fs::create_dir_all(&chunks).unwrap();

        // Orphan tmp in put form + one foreign file (no chunk stem).
        let stale = chunks.join(format!(
            "{}.chunk.{}.{}.tmp",
            hash_hex(&hash_of(b"orphan-put")),
            4242,
            7
        ));
        fs::write(&stale, b"part-written").unwrap();
        let foreign = chunks.join("notes.txt");
        fs::write(&foreign, b"foreign").unwrap();

        // The stale tmp file is gone at open; foreign stays untouched.
        let store = ChunkStore::open(&chunks).unwrap();
        assert!(!stale.exists(), "stale tmp file is reaped");
        assert!(foreign.exists(), "foreign file untouched");
        assert!(
            store.inventory().unwrap().is_empty(),
            "open leaves the (empty) chunk area intact"
        );
        // A second open is idempotent (nothing left to reap).
        let _store2 = ChunkStore::open(&chunks).unwrap();
        assert!(foreign.exists());
    }

    /// Task 7: `remove_chunk` checks the grace AT THE PLACE of the
    /// deletion — a younger chunk stays (in-flight protection against the
    /// TOCTOU window inventory scan -> DELETE), `max_age_ms = 0` and
    /// `None` delete unconditionally.
    #[tokio::test]
    async fn remove_chunk_grace_at_delete_time() {
        let (_dir, store) = store_in_tempdir("chunks");
        let content = b"grace-test chunk".to_vec();
        let hash = hash_of(&content);
        store.put(&hash, content.as_slice()).await.unwrap();

        // Huge grace: file is younger -> stays (existed, not deleted).
        assert_eq!(
            store.remove_chunk(&hash, Some(3_600_000)).unwrap(),
            (true, false),
            "fresh chunk: grace protection"
        );
        assert_eq!(store.get(&hash).unwrap(), Some(content.clone()));

        // Grace 0: gone unconditionally — and the response pair matches.
        assert_eq!(store.remove_chunk(&hash, Some(0)).unwrap(), (true, true));
        assert_eq!(store.get(&hash).unwrap(), None);

        // Missing chunk: (false, false) — idempotent like `delete`.
        assert_eq!(store.remove_chunk(&hash, Some(0)).unwrap(), (false, false));
        assert_eq!(store.remove_chunk(&hash, None).unwrap(), (false, false));

        // None = unconditional deletion (T2 contract of `delete`).
        store.put(&hash, content.as_slice()).await.unwrap();
        assert_eq!(store.remove_chunk(&hash, None).unwrap(), (true, true));
        assert_eq!(store.get(&hash).unwrap(), None);
    }
}
