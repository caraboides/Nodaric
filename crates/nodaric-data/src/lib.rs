//! `nodaric-data` ist die Content-Schicht der Objekt-Datenbene (Plan 3,
//! Task 1). Der `ChunkStore` legt Objektdaten als Content-Addressed-Dateien
//! ab: eine Datei pro BLAKE3-Hash (32 Bytes), Name `<hex>.chunk` direkt
//! unter dem übergebenen Verzeichnis — die Node-Ablage nutzt dafür
//! `data_dir/chunks/`.
//!
//! Das Crate hängt absichtlich an nichts: kein `nodaric-store`, kein redb,
//! kein Raft — die Datenbene wächst unabhängig von der Metadata-Ebene.
//! Ausnahme (Task 5): `write` integriert die Objekt-Pipeline mit der
//! Meta-SM (`nodaric-meta`) — die Content-Schicht (`ChunkStore`, http,
//! placement) bleibt dep-frei.
//!
//! Haltbarkeitsdisziplin wie im ganzen Plan, nur auf Datei-Ebene:
//! atomisches Schreiben über tmp-Datei (0600, Muster aus
//! `nodaric-core::identity`) + `rename`, `fsync` der Dateiinhalte vor der
//! Antwort, plus ein Verzeichnis-`fsync` nach dem Rename, damit auch das
//! Rename selbst crash-fest ist. Beim `put` wird der eingehende Strom
//! inkrementell mit BLAKE3 gehasht; weicht er vom deklarierten Hash ab, wird
//! abgebrochen (`Err` mit `InvalidData`) und das tmp-File gelöscht — ein
//! vorhandener Chunk mit demselben Hash bleibt unangetastet, das Rename
//! passiert in diesem Fall nie.
//!
//! Idempotenz ist inhärent: derselbe Hash bedeutet derselbe Inhalt, ein
//! Überschreiben kann inhaltlich nie schiefgehen. `put` ist async (Stream),
//! `get`/`delete`/`inventory`/`size_on_disk` arbeiten synchron — die
//! Dateien sind klein (Fragments bis 16 MiB) und liegen im Page-Cache.

pub mod http;
pub mod placement;
pub mod write;

use std::fs;
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use futures::AsyncRead;
use futures::AsyncReadExt;

/// Lesepuffer des put-Streams: 64 KiB — kleiner Overhead pro Syscall, für
/// BLAKE3 und die Schreibvorgänge gross genug.
const READ_BUF: usize = 64 * 1024;

/// Zähler für eindeutige tmp-Dateinamen. Neben der PID: auch mehrere
/// Prozesse im selben Verzeichnis kollidieren nicht; `create_new` macht eine
/// Kollision zum harten Fehler, nie zu stale Daten.
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Content-Addressed-Chunk-Ablage auf der Festplatte: eine Datei pro
/// BLAKE3-Hash.
#[derive(Debug)]
pub struct ChunkStore {
    dir: PathBuf,
}

impl ChunkStore {
    /// Öffnet das Chunk-Verzeichnis und legt es an, falls es fehlt
    /// (create-or-open, Analogon zu `Store::open` in nodaric-store).
    pub fn open(dir: &Path) -> io::Result<Self> {
        fs::create_dir_all(dir)?;
        Ok(Self {
            dir: dir.to_path_buf(),
        })
    }

    /// Legt den Chunk unter `hash` ab und gibt die Dateigrösse zurück.
    ///
    /// `bytes` wird in 64-KiB-Happen gelesen und dabei inkrementell mit
    /// BLAKE3 gehasht. Weicht der Hash vom deklarierten `hash` ab, wird
    /// abgebrochen: `Err` mit `InvalidData`, das tmp-File wird gelöscht und
    /// ein ggf. vorhandener Chunk mit demselben Hash bleibt unangetastet.
    /// Idempotent: gleicher Hash, gleicher Inhalt — ein zweiter put
    /// überschreibt inhaltlich nichts.
    ///
    /// Ablauf: frisches tmp-File (0600) → Strom hineinschreiben und hashen
    /// → `fsync` der Datei → `rename` über den Zielpfad → `fsync` des
    /// Verzeichnisses; alles vor der Antwort.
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
                // Verzeichnis-fsync: macht das Rename selbst crash-fest,
                // damit ein "put Ok" einen Neustart überlebt.
                fs::File::open(&self.dir)?.sync_all()?;
                Ok(size)
            }
            Err(e) => {
                // Bei Stream-Fehler oder Hash-Abweichung darf kein
                // tmp-File übrig bleiben; der Zielpfad wird nie berührt.
                let _ = fs::remove_file(&tmp);
                Err(e)
            }
        }
    }

    /// Liefert den Chunk-Inhalt; `None`, wenn der Chunk nicht existiert.
    pub fn get(&self, hash: &[u8; 32]) -> io::Result<Option<Vec<u8>>> {
        match fs::read(self.chunk_path(hash)) {
            Ok(content) => Ok(Some(content)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Entfernt den Chunk und gibt zurück, ob er vorher vorhanden war
    /// (idempotent: ein fehlender Chunk ist kein Fehler).
    pub fn delete(&self, hash: &[u8; 32]) -> io::Result<bool> {
        match fs::remove_file(self.chunk_path(hash)) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Alle abgelagerten Hashes, aufsteigend sortiert — deterministische
    /// Scan-Reihenfolge für Konsumenten wie GC und Rebuild.
    pub fn inventory(&self) -> io::Result<Vec<[u8; 32]>> {
        let mut hashes: Vec<[u8; 32]> = self
            .chunk_files()?
            .into_iter()
            .map(|(_, hash)| hash)
            .collect();
        hashes.sort_unstable();
        Ok(hashes)
    }

    /// Summe der Chunk-Grössen auf der Festplatte; tmp-Dateien zählen nicht
    /// mit.
    pub fn size_on_disk(&self) -> io::Result<u64> {
        let mut total = 0u64;
        for (path, _) in self.chunk_files()? {
            total += fs::metadata(&path)?.len();
        }
        Ok(total)
    }

    /// Zielpfad eines Chunks: `<dir>/<hex>.chunk`.
    fn chunk_path(&self, hash: &[u8; 32]) -> PathBuf {
        self.dir.join(format!("{}.chunk", hash_hex(hash)))
    }

    /// Alle gültigen Chunk-Dateien des Verzeichnisses als (Pfad, Hash).
    /// Fremd- und tmp-Dateien werden übersprungen: eine defekte oder fremde
    /// Datei soll den Datenbereich nicht lahmlegen.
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

/// Liest `bytes` in 64-KiB-Happen, hasht sie inkrementell (BLAKE3) und
/// schreibt sie in das frische tmp-File `tmp`; gibt die Gesamtgrösse
/// zurück. Bei Hash-Abweichung: `Err` mit `InvalidData`. Das tmp-File bleibt
/// bei jedem Fehler liegen — die Aufräumung übernimmt `put`.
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
                "BLAKE3-Abweichung: deklariert {}, Strom ergibt {}",
                hash_hex(hash),
                hash_hex(actual.as_bytes())
            ),
        ));
    }
    file.sync_all()?;
    Ok(size)
}

/// Kleinbuchstaben-Hex (wie `raft_secret_hex` in nodaric-raftbase).
pub(crate) fn hash_hex(hash: &[u8; 32]) -> String {
    hash.iter().map(|b| format!("{b:02x}")).collect()
}

/// Dekodiert 64-stelliges Hex (beide Schreibweisen) zu einem Hash; `None`
/// bei allem anderen. Manuelle Nibble-Dekodierung statt `from_str_radix`,
/// damit keine Vorzeichen-Formen wie `+1` durchgehen.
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

fn nibble(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    /// Frisches Temp-Verzeichnis mit geöffnetem ChunkStore darin
    /// (`<tempdir>/<name>`). Das TempDir muss gebunden bleiben, sonst
    /// verschwindet es mitten im Test.
    fn store_in_tempdir(name: &str) -> (tempfile::TempDir, ChunkStore) {
        let dir = tempfile::tempdir().unwrap();
        let store = ChunkStore::open(&dir.path().join(name)).unwrap();
        (dir, store)
    }

    fn hash_of(bytes: &[u8]) -> [u8; 32] {
        *blake3::hash(bytes).as_bytes()
    }

    #[tokio::test]
    async fn roundtrip_binfaellige_bytes() {
        let (_dir, store) = store_in_tempdir("chunks");

        // 0x00/0xFF im Wechsel.
        let content: Vec<u8> = (0..4096).map(|i| if i % 2 == 0 { 0x00 } else { 0xFF }).collect();
        let hash = hash_of(&content);
        let size = store.put(&hash, content.as_slice()).await.unwrap();
        assert_eq!(size, content.len() as u64);
        assert_eq!(store.get(&hash).unwrap(), Some(content));

        // Leerer Chunk: Grösse 0, Some(leer).
        let empty: &[u8] = &[];
        let empty_hash = hash_of(empty);
        assert_eq!(store.put(&empty_hash, empty).await.unwrap(), 0);
        assert_eq!(store.get(&empty_hash).unwrap(), Some(Vec::new()));
    }

    #[tokio::test]
    async fn put_idempotent_gleicher_hash() {
        let (dir, store) = store_in_tempdir("chunks");
        let content = b"gleicher Inhalt".to_vec();
        let hash = hash_of(&content);

        let size_1 = store.put(&hash, content.as_slice()).await.unwrap();
        let size_2 = store.put(&hash, content.as_slice()).await.unwrap();
        assert_eq!(size_1, size_2);
        assert_eq!(store.get(&hash).unwrap(), Some(content));
        // Genau eine Datei: kein tmp-Müll, kein Doppel abgelegt.
        assert_eq!(fs::read_dir(dir.path().join("chunks")).unwrap().count(), 1);
    }

    #[tokio::test]
    async fn delete_entfernt_nur_das_chunk() {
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
        // Erneutes Löschen: war nicht mehr da.
        assert!(!store.delete(&hash_a).unwrap());
    }

    #[tokio::test]
    async fn inventory_sortiert() {
        let (_dir, store) = store_in_tempdir("chunks");
        assert!(store.inventory().unwrap().is_empty());

        // Absichtlich unsortiert ablegen.
        let contents = [b"zulu".to_vec(), b"alpha".to_vec(), b"miete".to_vec()];
        let mut hashes: Vec<[u8; 32]> = contents.iter().map(|c| hash_of(c)).collect();
        for (content, hash) in contents.iter().zip(hashes.iter()) {
            store.put(hash, content.as_slice()).await.unwrap();
        }
        hashes.sort_unstable();
        assert_eq!(store.inventory().unwrap(), hashes);

        // Ein Delete wirkt sich im Inventory aus.
        store.delete(&hashes[0]).unwrap();
        let mut expected = hashes.clone();
        expected.remove(0);
        assert_eq!(store.inventory().unwrap(), expected);
    }

    #[tokio::test]
    async fn restart_behaelt_alle_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("chunks");
        let contents = [b"erster".to_vec(), b"zweiter".to_vec(), b"dritter".to_vec()];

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
        }; // Store hier gedroppt; Neustart aus demselben Verzeichnis.

        let store = ChunkStore::open(&path).unwrap();
        for content in &contents {
            assert_eq!(store.get(&hash_of(content)).unwrap(), Some(content.clone()));
        }
        assert_eq!(store.inventory().unwrap(), inventory);
        assert_eq!(store.size_on_disk().unwrap(), size);
        assert!(size > 0);
    }

    #[tokio::test]
    async fn put_falsche_bytes_werden_abgelehnt() {
        let (dir, store) = store_in_tempdir("chunks");
        let good = b"korrekter Inhalt".to_vec();
        let hash_good = hash_of(&good);
        store.put(&hash_good, good.as_slice()).await.unwrap();

        // Behaupteter Hash passt nicht zum Strom: Ablehnung, der vorhandene
        // Chunk mit demselben Hash bleibt unangetastet.
        let bogus = b"ganz andere Bytes".to_vec();
        let err = store.put(&hash_good, bogus.as_slice()).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(store.get(&hash_good).unwrap(), Some(good));

        // Für einen frischen Hash: es wird gar nichts abgelegt.
        let hash_foreign = hash_of(b"fremd");
        assert!(store.put(&hash_foreign, bogus.as_slice()).await.is_err());
        assert_eq!(store.get(&hash_foreign).unwrap(), None);
        // Kein tmp-Müll im Verzeichnis.
        assert_eq!(fs::read_dir(dir.path().join("chunks")).unwrap().count(), 1);
    }
}