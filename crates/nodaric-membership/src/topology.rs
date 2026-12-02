//! T-Man-Ringordnung: Zieltopologie ist ein Ring über den Node-Positionen.
//! Wie im XtreemOS-Bericht D3.2.7 gehalten: die View besteht zur Hälfte aus
//! nächsten Vorgängern und zur Hälfte aus nächsten Nachfolgern.

use nodaric_core::identity::NodeId;

use crate::view::PeerEntry;

/// Position eines Nodes auf dem 64-Bit-Ring: erstes Big-Endian-Prefix der Node-ID.
pub fn ring_pos(id: &NodeId) -> u64 {
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&id.as_bytes()[..8]);
    u64::from_be_bytes(bytes)
}

/// Kreisabstand zweier Ringpositionen: min(d, 2^64 - d).
pub fn ring_distance(a: u64, b: u64) -> u64 {
    let d = a.abs_diff(b);
    d.min(d.wrapping_neg())
}

/// Ist `other` auf dem Ring ein Nachfolger von `me` (im Uhrzeigersinn)?
fn is_successor(me: u64, other: u64) -> bool {
    other != me && other.wrapping_sub(me) <= (u64::MAX / 2)
}

/// Nach T-Man: k/2 nächste Vorgänger + k/2 nächste Nachfolger; bei ungeradem k
/// erhält der Successor-Bereich den Rest.
pub fn tman_select(self_id: &NodeId, peers: &[PeerEntry], k: usize) -> Vec<PeerEntry> {
    let me = ring_pos(self_id);
    let mut successors: Vec<&PeerEntry> = peers
        .iter()
        .filter(|p| is_successor(me, ring_pos(&p.node_id)))
        .collect();
    let mut predecessors: Vec<&PeerEntry> = peers
        .iter()
        .filter(|p| !is_successor(me, ring_pos(&p.node_id)))
        .filter(|p| ring_pos(&p.node_id) != me)
        .collect();
    successors.sort_by_key(|p| ring_pos(&p.node_id).wrapping_sub(me));
    predecessors.sort_by_key(|p| me.wrapping_sub(ring_pos(&p.node_id)));

    let half = k / 2;
    let succ_take = k - half;
    let mut out: Vec<PeerEntry> = successors
        .into_iter()
        .take(succ_take)
        .chain(predecessors.into_iter().take(half))
        .cloned()
        .collect();
    out.sort_by_key(|p| p.node_id);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::SigningKey;
    use nodaric_core::config::Weights;

    fn peer(seed_byte: u8) -> PeerEntry {
        let id = NodeId::from_public_key(&SigningKey::from_bytes(&[seed_byte; 32]).verifying_key());
        PeerEntry {
            node_id: id,
            public_key: "k".into(),
            addr: "127.0.0.1:9001".parse().unwrap(),
            weights: Weights {
                metadata: 5000,
                data: 5000,
            },
            generation: 1,
        }
    }

    #[test]
    fn selects_half_predecessors_and_half_successors() {
        let me = NodeId::from_public_key(&SigningKey::from_bytes(&[0u8; 32]).verifying_key());
        let peers: Vec<PeerEntry> = (1..=9u8).map(peer).collect();
        let selected = tman_select(&me, &peers, 8);
        assert_eq!(selected.len(), 8);
        let my_pos = ring_pos(&me);
        let succ = selected
            .iter()
            .filter(|p| is_successor(my_pos, ring_pos(&p.node_id)))
            .count();
        let pred = selected.len() - succ;
        assert_eq!((succ, pred), (4, 4));
    }

    #[test]
    fn distance_wraps_around_the_ring() {
        assert_eq!(ring_distance(0, u64::MAX), 1);
        assert_eq!(ring_distance(10, 10), 0);
    }

    #[test]
    fn nearest_successor_wins_over_far_one() {
        let me = NodeId::from_bytes([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
        let base = PeerEntry {
            node_id: me,
            public_key: "k".into(),
            addr: "127.0.0.1:9001".parse().unwrap(),
            weights: Weights {
                metadata: 5000,
                data: 5000,
            },
            generation: 1,
        };
        let close = PeerEntry {
            node_id: NodeId::from_bytes([0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0]),
            ..base.clone()
        };
        let far = PeerEntry {
            node_id: NodeId::from_bytes([0, 0, 0, 0, 0, 0, 0, 64, 0, 0, 0, 0, 0, 0, 0, 0]),
            ..base.clone()
        };
        let pred = PeerEntry {
            node_id: NodeId::from_bytes([
                0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFE, 0, 0, 0, 0, 0, 0, 0, 0,
            ]),
            ..base
        };
        // k = 2 -> ein Successor, ein Vorgänger; der nähere Successor gewinnt.
        let selected = tman_select(&me, &[far.clone(), close.clone(), pred.clone()], 2);
        assert!(selected.contains(&close));
        assert!(selected.contains(&pred));
        assert!(!selected.contains(&far));
    }
}
