//! Cyclon-artige Peer-View: begrenzte Menge bekannter Nodes mit Shuffle-Austausch.

use std::collections::HashMap;
use std::net::SocketAddr;

use nodaric_core::config::Weights;
use nodaric_core::identity::NodeId;
use rand::{Rng, RngExt};
use serde::{Deserialize, Serialize};

/// Ein bekannter Node. `generation` steigt mit jeder Zustandsänderung (Adress- oder
/// Gewichtswechsel); die höhere Generation gewinnt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerEntry {
    pub node_id: NodeId,
    /// Base64 des Ed25519-Public-Keys; dient der Identitätsprüfung.
    pub public_key: String,
    pub addr: SocketAddr,
    pub weights: Weights,
    pub generation: u64,
}

/// Standardgröße der View (wie in Scalaris: k = 8).
pub const DEFAULT_VIEW_SIZE: usize = 8;

#[derive(Debug, Clone)]
pub struct PeerView {
    k: usize,
    peers: HashMap<NodeId, PeerEntry>,
}

impl PeerView {
    pub fn new(k: usize) -> Self {
        Self { k, peers: HashMap::new() }
    }

    /// Übernimmt eingehende Einträge: gleiche ID mit gleicher Generation oder
    /// jünger wird ignoriert; gleiche ID mit anderem public_key wird verworfen
    /// (Identität ist an den Schlüssel gebunden, nicht austauschbar).
    pub fn merge(&mut self, incoming: Vec<PeerEntry>) {
        for entry in incoming {
            if entry.public_key.is_empty() {
                continue;
            }
            match self.peers.get(&entry.node_id) {
                Some(existing) => {
                    if existing.public_key != entry.public_key {
                        continue;
                    }
                    if entry.generation > existing.generation {
                        self.peers.insert(entry.node_id, entry);
                    }
                }
                None => {
                    self.peers.insert(entry.node_id, entry);
                }
            }
        }
        self.trim();
    }

    /// Hält die k Einträge mit der höchsten Generation.
    fn trim(&mut self) {
        if self.peers.len() <= self.k {
            return;
        }
        let mut by_gen: Vec<(u64, NodeId)> =
            self.peers.values().map(|p| (p.generation, p.node_id)).collect();
        by_gen.sort_unstable();
        let drop_count = self.peers.len() - self.k;
        for (_, id) in by_gen.into_iter().take(drop_count) {
            self.peers.remove(&id);
        }
    }

    pub fn len(&self) -> usize {
        self.peers.len()
    }

    /// Entfernt einen Node aus der View (z. B. nach Dead-Erklärung).
    pub fn remove(&mut self, id: &NodeId) {
        self.peers.remove(id);
    }

    pub fn is_empty(&self) -> bool {
        self.peers.is_empty()
    }

    /// Deterministische Ansicht (nach Node-ID sortiert).
    pub fn entries(&self) -> Vec<PeerEntry> {
        let mut v: Vec<PeerEntry> = self.peers.values().cloned().collect();
        v.sort_by_key(|p| p.node_id);
        v
    }

    /// Zufälliger Peer für die nächste Shuffle-Runde.
    pub fn random_peer(&self, rng: &mut (impl Rng + RngExt)) -> Option<PeerEntry> {
        let index = rng.random_range(0..self.peers.len());
        self.entries().into_iter().nth(index)
    }

    /// Shuffle im Sinne von Cyclon: Ziel-Peer auswählen, eigene View (ohne Ziel)
    /// halbieren und beides zum Austausch zurückgeben.
    pub fn shuffle_out(&mut self, rng: &mut (impl Rng + RngExt)) -> Option<(PeerEntry, Vec<PeerEntry>)> {
        let target = self.random_peer(rng)?;
        self.peers.remove(&target.node_id);
        let mut sample = self.entries();
        sample.truncate((sample.len() + 1) / 2);
        Some((target, sample))
    }

    /// Antwort auf einen Shuffle: Sender und dessen View einpflegen.
    pub fn shuffle_in(&mut self, sender: PeerEntry, incoming: Vec<PeerEntry>) {
        let mut all = incoming;
        all.push(sender);
        self.merge(all);
    }
}

/// `POST /v1/gossip/shuffle`: eigene Sampler werden aus der Verbindung nicht übertragen –
/// der Absender steht im Feld `sender`, die Adresse kommt serverseitig aus ConnectInfo.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShuffleRequest {
    pub sender: PeerEntry,
    pub sample: Vec<PeerEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShuffleResponse {
    pub sample: Vec<PeerEntry>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer(i: u8, generation: u64, key: &str) -> PeerEntry {
        let id = NodeId::from_public_key(
            &ed25519_dalek::SigningKey::from_bytes(&[i; 32]).verifying_key(),
        );
        PeerEntry {
            node_id: id,
            public_key: key.into(),
            addr: format!("127.0.0.1:{}", 9000 + i as u16).parse().unwrap(),
            weights: Weights { metadata: 5000, data: 5000 },
            generation,
        }
    }

    #[test]
    fn merge_keeps_view_size_and_deduplicates() {
        let mut view = PeerView::new(8);
        let incoming: Vec<PeerEntry> = (1..=12u8).map(|i| peer(i, 1, "k")).collect();
        let mut with_dup = incoming.clone();
        with_dup.push(incoming[0].clone());
        view.merge(with_dup);
        assert_eq!(view.len(), 8);
        let ids: Vec<NodeId> = view.entries().iter().map(|e| e.node_id).collect();
        assert_eq!(ids.len(), ids.iter().collect::<std::collections::HashSet<_>>().len());
    }

    #[test]
    fn newer_generation_wins() {
        let mut view = PeerView::new(8);
        view.merge(vec![peer(1, 1, "k")]);
        view.merge(vec![peer(1, 5, "k")]);
        assert_eq!(view.entries()[0].generation, 5);
    }

    #[test]
    fn same_id_with_new_key_is_rejected() {
        let mut view = PeerView::new(8);
        let old = peer(1, 1, "old");
        view.merge(vec![old.clone()]);
        view.merge(vec![peer(1, 9, "new")]);
        assert_eq!(view.entries()[0].public_key, "old");
    }

    #[test]
    fn shuffle_out_targets_a_known_peer_and_bounds_the_sample() {
        let mut view = PeerView::new(8);
        view.merge((1..=8u8).map(|i| peer(i, 1, "k")).collect());
        let (target, sample) = view.shuffle_out(&mut rand::rng()).unwrap();
        assert!(!sample.iter().any(|p| p.node_id == target.node_id));
        assert!(sample.len() <= 4);
        assert_eq!(view.len(), 7);
    }
}
