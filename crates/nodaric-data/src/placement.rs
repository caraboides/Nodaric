//! Token-Ring-Platzierung für Chunks (Plan 3, Task 3): reine Logik, kein
//! I/O, kein Async, kein Node-Wiring — die Runtime-Integration ist Task 5.
//!
//! Der Ring aus Node-Tokens dient ausschliesslich dem Routing und als
//! Platzierungshinweis (design.md:120-124): ein Chunk geht an die ersten `r`
//! verschiedenen Kandidaten mit Daten-Gewicht, zählt ab dem Ring-Startpunkt
//! des Chunk-Keys und wrapped über das Ringende. Die Besitzer werden im
//! Manifest festgehalten und nicht bei jedem Zugriff neu berechnet
//! (design.md:158-160); der Ring ist nur Hinweis für Reparatur und
//! Neuplatzierung.
//!
//! Eigener `NodeId`-Typ statt `nodaric-raftbase::types::NodeId`: das Crate
//! hält bewusst keine Abhängigkeit auf andere nodaric-Crates (Muster wie
//! `http::AUTH_HEADER`, Ledger-Entscheidung Task 2). Die 16 Bytes und die
//! Hex-Konvention sind identisch zu `nodaric-raftbase`/`nodaric-core`;
//! Task 5 konvertiert per `NodeId(id.0)` aus dem raftbase-Typ.

/// Node-Kennung: 16 Bytes, byte-identische Konvention wie
/// `nodaric-raftbase::types::NodeId` und `nodaric_core::identity::NodeId`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId(pub [u8; 16]);

/// Ein Platzierungskandidat. Ebener Datenträger (kein Builder, keine
/// Logik): Task 5 fuellt ihn aus `PeerWire` (public_key -> Token,
/// data_weight direkt).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Candidate {
    pub id: NodeId,
    /// Ring-Position des Nodes: `keyspace_token(cluster_id, public_key)`.
    pub token: u64,
    /// Daten-Gewicht des Nodes; 0 bedeutet "nie wählen".
    pub data_weight: u16,
}

/// Fehler der Platzierung.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlacementError {
    /// Es gibt weniger Kandidaten mit Daten-Gewicht als Replikate gewünscht.
    NotEnoughDataNodes,
}

impl std::fmt::Display for PlacementError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotEnoughDataNodes => write!(f, "zu wenige Knoten mit Daten-Gewicht"),
        }
    }
}

impl std::error::Error for PlacementError {}

/// Keyspace-Token eines Nodes: BLAKE3(`cluster_id || public_key_hex`),
/// erste 8 Bytes big-endian als u64 (design.md:120-122). Deterministisch;
/// `cluster_id` stammt aus dem Join-Token bzw. der `[cluster]`-Config.
pub fn keyspace_token(cluster_id: &str, public_key_hex: &str) -> u64 {
    let mut hasher = blake3::Hasher::new();
    hasher.update(cluster_id.as_bytes());
    hasher.update(public_key_hex.as_bytes());
    first8_big_endian(hasher.finalize().as_bytes())
}

/// Platzierung: wählt die ersten `r` verschiedenen Kandidaten mit
/// `data_weight > 0`, gezählt ab dem Ring-Startpunkt des Chunk-Keys und mit
/// Wrap über das Ringende. Deterministisch: gleicher Input -> gleiche
/// Reihenfolge.
///
/// Ablauf: Kandidaten mit `data_weight > 0` filtern, nach
/// `(token, id)` sortieren (Aufstieg, Tie-Break über die ID-Bytes damit
/// gleiche Tokens nie von der Eingangsreihenfolge abhängen können),
/// Doppel-IDs entfernen, dann ab dem ersten Eintrag mit
/// `token >= start_token` im Wrap die ersten `r` ids sammeln.
pub fn place(
    chunk_key: &[u8],
    candidates: &[Candidate],
    r: usize,
) -> Result<Vec<NodeId>, PlacementError> {
    let mut ring: Vec<Candidate> = candidates
        .iter()
        .filter(|c| c.data_weight > 0)
        .copied()
        .collect();
    ring.sort_by_key(|c| (c.token, c.id.0));

    // Doppelte Node-IDs (gleicher Knoten, mehrere Einträge) einmal zählen;
    // der Eintrag mit dem kleineren Token gewinnt (sortiert zuerst).
    let mut seen = std::collections::HashSet::new();
    ring.retain(|c| seen.insert(c.id));

    if ring.len() < r {
        return Err(PlacementError::NotEnoughDataNodes);
    }
    if r == 0 {
        return Ok(Vec::new());
    }

    // Ring-Startpunkt des Chunk-Keys: erster Eintrag mit Token >= Start,
    // sonst Wrap auf den kleinsten Token (halboffen wie die Shard-Grenzen).
    let start = first8_big_endian(blake3::hash(chunk_key).as_bytes());
    // Liegt der Start über dem letzten Token, zeigt partition_point auf
    // ring.len(): das ist der Wrap-Punkt und wird auf Index 0 gebogen.
    let mut idx = ring.partition_point(|c| c.token < start) % ring.len();
    let mut out = Vec::with_capacity(r);
    while out.len() < r {
        out.push(ring[idx].id);
        idx = (idx + 1) % ring.len();
    }
    Ok(out)
}

/// Erste 8 Bytes eines BLAKE3-Digests, big-endian als u64 — gleiche
/// Konvention wie `group_id_for_range` in nodaric-raftbase.
fn first8_big_endian(digest: &[u8; 32]) -> u64 {
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&digest[..8]);
    u64::from_be_bytes(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cand(id_byte: u8, token: u64, weight: u16) -> Candidate {
        Candidate {
            id: NodeId([id_byte; 16]),
            token,
            data_weight: weight,
        }
    }

    /// Start-Token eines Chunk-Keys, unabhängig von der Implementierung
    /// nachgerechnet (BLAKE3, erste 8 Bytes big-endian).
    fn start_of(chunk_key: &[u8]) -> u64 {
        let digest = blake3::hash(chunk_key);
        let mut bytes = [0u8; 8];
        bytes.copy_from_slice(&digest.as_bytes()[..8]);
        u64::from_be_bytes(bytes)
    }

    #[test]
    fn ring_start_rotation() {
        // Vier Keys mit verschiedenen Start-Tokens suchen; deren Startwerte dienen
        // als Ring-Tokens. Dann muss jeder Key genau seinen eigenen Knoten
        // als Besitzer liefern (halboffen: Token == Start zählt) — der
        // Startpunkt rotiert mit dem Chunk-Key, die Reihenfolge bleibt
        // deterministisch.
        let mut picked: Vec<(String, u64)> = Vec::new();
        let mut seen_starts = std::collections::HashSet::new();
        for i in 0..200u32 {
            let key = format!("chunk-{i}");
            let start = start_of(key.as_bytes());
            if seen_starts.insert(start) {
                picked.push((key, start));
                if picked.len() == 4 {
                    break;
                }
            }
        }
        assert_eq!(picked.len(), 4);
        picked.sort_by_key(|(_, start)| *start);

        let mut ring: Vec<Candidate> = picked
            .iter()
            .enumerate()
            .map(|(i, (_, start))| cand(i as u8 + 1, *start, 1))
            .collect();
        ring.sort_by_key(|c| c.token);

        let mut owners = std::collections::HashSet::new();
        for (i, (key, _start)) in picked.iter().enumerate() {
            // Determinismus: gleicher Key, gleiches Ergebnis.
            let got = place(key.as_bytes(), &ring, 1).unwrap();
            assert_eq!(got, place(key.as_bytes(), &ring, 1).unwrap());
            assert_eq!(
                got,
                vec![ring[i].id],
                "Key {key} landete auf dem falschen Knoten"
            );
            owners.insert(got[0]);
        }
        assert_eq!(owners.len(), 4, "Startpunkt rotiert nicht über den Ring");
    }

    #[test]
    fn disjunkt_und_gewicht_gefiltert() {
        // Knoten 2 hat data_weight=0: darf nie gewählt werden.
        let ring = [
            cand(1, 10, 1),
            cand(2, 20, 0),
            cand(3, 30, 2),
            cand(4, 40, 1),
        ];
        for i in 0..30u8 {
            let key = format!("k{i}");
            let got = place(key.as_bytes(), &ring, 2).unwrap();
            assert_eq!(got.len(), 2);
            assert_ne!(got[0], got[1], "Replikate müssen disjunkt sein");
            assert!(
                got.iter().all(|id| *id != NodeId([2; 16])),
                "Knoten ohne Daten-Gewicht wurde gewählt"
            );
        }
    }

    #[test]
    fn doppelte_node_id_wird_nicht_doppelt_platziert() {
        // Dieselbe Node-ID mit zwei Tokens zählt nur einmal.
        let ring = [
            Candidate {
                id: NodeId([7; 16]),
                token: 10,
                data_weight: 1,
            },
            Candidate {
                id: NodeId([7; 16]),
                token: 90,
                data_weight: 1,
            },
            cand(8, 50, 1),
        ];
        let got = place(b"dup-key", &ring, 2).unwrap();
        assert_eq!(got.len(), 2);
        assert_ne!(got[0], got[1]);
    }

    #[test]
    fn zu_wenig_knoten_fehler() {
        // Nur 2 Kandidaten mit Gewicht (Knoten 2 zählt wegen Gewicht 0 nie):
        // r=3 ist nicht erfüllbar.
        let ring = [cand(1, 10, 1), cand(2, 20, 0), cand(3, 30, 1)];
        assert_eq!(
            place(b"x", &ring, 3),
            Err(PlacementError::NotEnoughDataNodes)
        );
        // Leerer Ring mit r >= 1: ebenfalls Fehler.
        assert_eq!(place(b"x", &[], 1), Err(PlacementError::NotEnoughDataNodes));
        // r=0 ist erlaubt und ergibt eine leere Auswahl.
        assert_eq!(place(b"x", &ring, 0).unwrap(), Vec::new());
    }

    #[test]
    fn wrap_über_ringende() {
        // Tokens werden aus dem Start-Token eines festen Keys abgeleitet:
        // der Ring ist 2^64 breit, kleine feste Tokens liegen fast nie
        // über dem Startpunkt — dann wäre der Wrap-Fall untestbar.
        let key: &[u8] = b"wrap-test";
        let start = start_of(key);

        // Fall 1: Start zwischen den Tokens — zuerst der Knoten mit dem
        // Token >= Start, dann Wrap auf den kleinsten Token.
        let between = [
            cand(1, start.saturating_sub(10), 1),
            cand(2, start.saturating_add(10), 1),
        ];
        assert_eq!(
            place(key, &between, 2).unwrap(),
            vec![NodeId([2; 16]), NodeId([1; 16])]
        );

        // Fall 2: Start über beiden Tokens (reiner Wrap) — der Zähler
        // beginnt beim kleinsten Token und läuft normal weiter.
        let above = [
            cand(1, start.saturating_add(1), 1),
            cand(2, start.saturating_add(2), 1),
        ];
        assert_eq!(
            place(key, &above, 2).unwrap(),
            vec![NodeId([1; 16]), NodeId([2; 16])]
        );
    }

    #[test]
    fn keyspace_token_deterministisch_und_sensitiv() {
        assert_eq!(
            keyspace_token("cluster-a", "abcd"),
            keyspace_token("cluster-a", "abcd")
        );
        assert_ne!(
            keyspace_token("cluster-a", "abcd"),
            keyspace_token("cluster-b", "abcd")
        );
        assert_ne!(
            keyspace_token("cluster-a", "abcd"),
            keyspace_token("cluster-a", "abce")
        );
    }
}
