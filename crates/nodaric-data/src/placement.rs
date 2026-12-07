//! Token-ring placement for chunks (Plan 3, Task 3): pure logic, no
//! I/O, no async, no node wiring — the runtime integration is Task 5.
//!
//! The ring of node tokens serves only routing and as a placement hint
//! (design.md:120-124): a chunk goes to the first `r` distinct candidates
//! with data weight, counted from the ring start point of the chunk key
//! and wrapping over the ring end. The owners are recorded in the manifest
//! and not recomputed on every access (design.md:158-160); the ring is
//! only a hint for repair and replacement.
//!
//! Own `NodeId` type instead of `nodaric-raftbase::types::NodeId`: the
//! crate deliberately keeps no dependency on other nodaric crates (pattern
//! like `http::AUTH_HEADER`, ledger decision Task 2). The 16 bytes and the
//! hex convention are identical to `nodaric-raftbase`/`nodaric-core`;
//! Task 5 converts via `NodeId(id.0)` from the raftbase type.

/// Node identifier: 16 bytes, byte-identical convention like
/// `nodaric-raftbase::types::NodeId` and `nodaric_core::identity::NodeId`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId(pub [u8; 16]);

/// A placement candidate. Plain data carrier (no builder, no logic):
/// Task 5 fills it from `PeerWire` (public_key -> token, data_weight
/// directly).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Candidate {
    pub id: NodeId,
    /// Ring position of the node: `keyspace_token(cluster_id, public_key)`.
    pub token: u64,
    /// Data weight of the node; 0 means "never choose".
    pub data_weight: u16,
}

/// Errors of the placement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlacementError {
    /// There are fewer candidates with data weight than replicas desired.
    NotEnoughDataNodes,
}

impl std::fmt::Display for PlacementError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotEnoughDataNodes => write!(f, "too few nodes with data weight"),
        }
    }
}

impl std::error::Error for PlacementError {}

/// Keyspace token of a node: BLAKE3(`cluster_id || public_key_hex`),
/// first 8 bytes big-endian as u64 (design.md:120-122). Deterministic;
/// `cluster_id` comes from the join token resp. the `[cluster]` config.
pub fn keyspace_token(cluster_id: &str, public_key_hex: &str) -> u64 {
    let mut hasher = blake3::Hasher::new();
    hasher.update(cluster_id.as_bytes());
    hasher.update(public_key_hex.as_bytes());
    first8_big_endian(hasher.finalize().as_bytes())
}

/// Placement: chooses the first `r` distinct candidates with
/// `data_weight > 0`, counted from the ring start point of the chunk key
/// with wrap over the ring end. Deterministic: same input -> same order.
///
/// Flow: filter candidates with `data_weight > 0`, sort by
/// `(token, id)` (ascending, tie-break over the id bytes so equal tokens
/// can never depend on the input order), remove duplicate ids, then
/// collect the first `r` ids starting at the first entry with
/// `token >= start_token`, wrapping.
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

    // Duplicate node ids (same node, several entries) count once; the
    // entry with the smaller token wins (sorted first).
    let mut seen = std::collections::HashSet::new();
    ring.retain(|c| seen.insert(c.id));

    if ring.len() < r {
        return Err(PlacementError::NotEnoughDataNodes);
    }
    if r == 0 {
        return Ok(Vec::new());
    }

    // Ring start point of the chunk key: first entry with token >= start,
    // else wrap to the smallest token (half-open like the shard bounds).
    let start = first8_big_endian(blake3::hash(chunk_key).as_bytes());
    // If the start lies above the last token, partition_point points at
    // ring.len(): that is the wrap point and bends to index 0.
    let mut idx = ring.partition_point(|c| c.token < start) % ring.len();
    let mut out = Vec::with_capacity(r);
    while out.len() < r {
        out.push(ring[idx].id);
        idx = (idx + 1) % ring.len();
    }
    Ok(out)
}

/// First 8 bytes of a BLAKE3 digest, big-endian as u64 — same convention
/// as `group_id_for_range` in nodaric-raftbase.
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

    /// Start token of a chunk key, recomputed independently of the
    /// implementation (BLAKE3, first 8 bytes big-endian).
    fn start_of(chunk_key: &[u8]) -> u64 {
        let digest = blake3::hash(chunk_key);
        let mut bytes = [0u8; 8];
        bytes.copy_from_slice(&digest.as_bytes()[..8]);
        u64::from_be_bytes(bytes)
    }

    #[test]
    fn ring_start_rotation() {
        // Search for four keys with different start tokens; their start
        // values serve as ring tokens. Then every key must deliver exactly
        // its own node as owner (half-open: token == start counts) — the
        // start point rotates with the chunk key, the order stays
        // deterministic.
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
            // Determinism: same key, same result.
            let got = place(key.as_bytes(), &ring, 1).unwrap();
            assert_eq!(got, place(key.as_bytes(), &ring, 1).unwrap());
            assert_eq!(got, vec![ring[i].id], "key {key} landed on the wrong node");
            owners.insert(got[0]);
        }
        assert_eq!(owners.len(), 4, "start point does not rotate over the ring");
    }

    #[test]
    fn disjoint_and_zero_weight_filtered() {
        // Node 2 has data_weight=0: must never be chosen.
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
            assert_ne!(got[0], got[1], "replicas must be disjoint");
            assert!(
                got.iter().all(|id| *id != NodeId([2; 16])),
                "node without data weight was chosen"
            );
        }
    }

    #[test]
    fn duplicate_node_id_is_not_placed_twice() {
        // The same node id with two tokens counts only once.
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
    fn too_few_nodes_error() {
        // Only 2 candidates with weight (node 2 never counts due to weight
        // 0): r=3 is not satisfiable.
        let ring = [cand(1, 10, 1), cand(2, 20, 0), cand(3, 30, 1)];
        assert_eq!(
            place(b"x", &ring, 3),
            Err(PlacementError::NotEnoughDataNodes)
        );
        // Empty ring with r >= 1: also an error.
        assert_eq!(place(b"x", &[], 1), Err(PlacementError::NotEnoughDataNodes));
        // r=0 is allowed and yields an empty selection.
        assert_eq!(place(b"x", &ring, 0).unwrap(), Vec::new());
    }

    #[test]
    fn wrap_over_ring_end() {
        // Tokens are derived from the start token of a fixed key: the ring
        // is 2^64 wide, small fixed tokens almost never lie above the
        // start point — then the wrap case would be untestable.
        let key: &[u8] = b"wrap-test";
        let start = start_of(key);

        // Case 1: start between the tokens — first the node with the
        // token >= start, then wrap to the smallest token.
        let between = [
            cand(1, start.saturating_sub(10), 1),
            cand(2, start.saturating_add(10), 1),
        ];
        assert_eq!(
            place(key, &between, 2).unwrap(),
            vec![NodeId([2; 16]), NodeId([1; 16])]
        );

        // Case 2: start above both tokens (pure wrap) — the counter starts
        // at the smallest token and continues normally.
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
    fn keyspace_token_deterministic_and_sensitive() {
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
