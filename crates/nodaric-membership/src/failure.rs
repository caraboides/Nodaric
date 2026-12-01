//! Ausfallserkennung und Dead-Node-Cache.
//!
//! Modell aus dem XtreemOS-Bericht D3.2.7: ein als verdächtig gemerkter Node
//! wird tot, wenn er die Timeout-Spanne ohne erfolgreiche Kontaktaufnahme
//! überdauert. Tote Nodes wandern in einen FIFO-Cache und werden periodisch
//! erneut geprüft, damit sie nach Reparatur einer Partition wieder auftauchen.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use nodaric_core::identity::NodeId;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerState {
    Alive,
    Suspect,
    Dead,
}

#[derive(Debug)]
struct Track {
    state: PeerState,
    since: Instant,
}

#[derive(Debug)]
pub struct FailureDetector {
    timeout: Duration,
    tracked: HashMap<NodeId, Track>,
}

impl FailureDetector {
    pub fn new(timeout: Duration) -> Self {
        Self { timeout, tracked: HashMap::new() }
    }

    pub fn state(&self, id: &NodeId) -> PeerState {
        self.tracked.get(id).map(|t| t.state).unwrap_or(PeerState::Alive)
    }

    /// Kontakt erfolgreich: zurück auf Alive.
    pub fn record_success(&mut self, id: &NodeId) {
        self.tracked.remove(id);
    }

    /// Kontakt fehlgeschlagen. `true`, wenn der Node dadurch auf Dead wechselt.
    pub fn record_failure(&mut self, id: &NodeId, now: Instant) -> bool {
        match self.tracked.get_mut(id) {
            None => {
                self.tracked.insert(*id, Track { state: PeerState::Suspect, since: now });
                false
            }
            Some(t) if t.state == PeerState::Dead => false,
            Some(t) => {
                if now.duration_since(t.since) >= self.timeout {
                    t.state = PeerState::Dead;
                    true
                } else {
                    false
                }
            }
        }
    }
}

/// FIFO-Cache toter Nodes mit fester Größe; Periodik für erneute Kontakte.
#[derive(Debug)]
pub struct DeadNodeCache {
    capacity: usize,
    order: VecDeque<(NodeId, Instant)>,
    seen: HashMap<NodeId, Instant>,
}

impl DeadNodeCache {
    pub fn new(capacity: usize) -> Self {
        Self { capacity, order: VecDeque::new(), seen: HashMap::new() }
    }

    /// Merkt einen toten Node (erneuter Eintrag hält die Einfügereihenfolge).
    pub fn push(&mut self, id: NodeId, now: Instant) {
        if self.seen.contains_key(&id) {
            self.seen.insert(id, now);
            return;
        }
        if self.order.len() == self.capacity {
            if let Some((evicted, _)) = self.order.pop_front() {
                self.seen.remove(&evicted);
            }
        }
        self.order.push_back((id, now));
        self.seen.insert(id, now);
    }

    /// Nodes, deren nächste Prüfung ansteht; setzt deren Zeitmarke auf `now`.
    pub fn due(&mut self, now: Instant, interval: Duration) -> Vec<NodeId> {
        let mut out = Vec::new();
        for (id, last) in self.order.iter_mut() {
            if now.duration_since(*last) >= interval {
                *last = now;
                self.seen.insert(*id, now);
                out.push(*id);
            }
        }
        out
    }

    /// Node lebt wieder: aus dem Cache entfernen.
    pub fn remove(&mut self, id: &NodeId) {
        self.order.retain(|(candidate, _)| candidate != id);
        self.seen.remove(id);
    }

    pub fn len(&self) -> usize {
        self.order.len()
    }

    pub fn is_empty(&self) -> bool {
        self.order.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(byte: u8) -> NodeId {
        NodeId::from_bytes([byte; 16])
    }

    #[test]
    fn marks_peer_dead_after_timeout() {
        let mut fd = FailureDetector::new(Duration::from_secs(3));
        let t0 = Instant::now();
        let a = id(1);
        assert!(!fd.record_failure(&a, t0));
        assert_eq!(fd.state(&a), PeerState::Suspect);
        assert!(!fd.record_failure(&a, t0 + Duration::from_secs(1)));
        assert!(fd.record_failure(&a, t0 + Duration::from_secs(4)));
        assert_eq!(fd.state(&a), PeerState::Dead);
    }

    #[test]
    fn success_resets_suspicion() {
        let mut fd = FailureDetector::new(Duration::from_secs(3));
        let t0 = Instant::now();
        let a = id(2);
        fd.record_failure(&a, t0);
        fd.record_success(&a);
        assert_eq!(fd.state(&a), PeerState::Alive);
        assert!(!fd.record_failure(&a, t0 + Duration::from_secs(10)));
        assert_eq!(fd.state(&a), PeerState::Suspect);
    }

    #[test]
    fn dead_node_cache_is_fifo_and_bounded() {
        let now = Instant::now();
        let mut cache = DeadNodeCache::new(10);
        for i in 0..12u8 {
            cache.push(id(i), now);
        }
        assert_eq!(cache.len(), 10);
        // die ersten beiden sind verdrängt
        assert_eq!(cache.due(now, Duration::ZERO).len(), 10);
        assert!(!cache.due(now, Duration::from_secs(60)).contains(&id(9)));
    }

    #[test]
    fn remove_drops_from_cache() {
        let now = Instant::now();
        let mut cache = DeadNodeCache::new(4);
        cache.push(id(1), now);
        cache.push(id(2), now);
        cache.remove(&id(1));
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.due(now, Duration::ZERO), vec![id(2)]);
    }
}
