//! Failure detection and dead-node cache.
//!
//! Model from the XtreemOS report D3.2.7: a node marked suspicious becomes
//! dead when it survives the timeout span without a successful contact.
//! Dead nodes move into a FIFO cache and are re-checked periodically, so
//! they reappear after a partition repair.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use nodaric_core::identity::NodeId;

use crate::view::PeerEntry;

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
        Self {
            timeout,
            tracked: HashMap::new(),
        }
    }

    pub fn state(&self, id: &NodeId) -> PeerState {
        self.tracked
            .get(id)
            .map(|t| t.state)
            .unwrap_or(PeerState::Alive)
    }

    /// Contact successful: back to Alive.
    pub fn record_success(&mut self, id: &NodeId) {
        self.tracked.remove(id);
    }

    /// Contact failed. `true` when the node switches to Dead as a result.
    pub fn record_failure(&mut self, id: &NodeId, now: Instant) -> bool {
        match self.tracked.get_mut(id) {
            None => {
                self.tracked.insert(
                    *id,
                    Track {
                        state: PeerState::Suspect,
                        since: now,
                    },
                );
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

/// FIFO cache of dead nodes (full entry for later revival).
#[derive(Debug)]
pub struct DeadNodeCache {
    capacity: usize,
    order: VecDeque<(PeerEntry, Instant)>,
    seen: HashMap<NodeId, Instant>,
}

impl DeadNodeCache {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            order: VecDeque::new(),
            seen: HashMap::new(),
        }
    }

    /// Remembers a dead node (a re-entry keeps the insert order).
    pub fn push(&mut self, entry: PeerEntry, now: Instant) {
        let id = entry.node_id;
        if self.seen.contains_key(&id) {
            self.seen.insert(id, now);
            if let Some(slot) = self.order.iter_mut().find(|(e, _)| e.node_id == id) {
                slot.0 = entry;
                slot.1 = now;
            }
            return;
        }
        if self.order.len() == self.capacity {
            if let Some((evicted, _)) = self.order.pop_front() {
                self.seen.remove(&evicted.node_id);
            }
        }
        self.order.push_back((entry, now));
        self.seen.insert(id, now);
    }

    /// Nodes whose next check is due; sets their time marker to `now`.
    pub fn due(&mut self, now: Instant, interval: Duration) -> Vec<PeerEntry> {
        let mut out = Vec::new();
        for (entry, last) in self.order.iter_mut() {
            if now.duration_since(*last) >= interval {
                *last = now;
                self.seen.insert(entry.node_id, now);
                out.push(entry.clone());
            }
        }
        out
    }

    /// Node is alive again: remove from the cache.
    pub fn remove(&mut self, id: &NodeId) {
        self.order.retain(|(entry, _)| entry.node_id != *id);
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

    fn entry(byte: u8) -> PeerEntry {
        PeerEntry {
            node_id: id(byte),
            public_key: "k".into(),
            addr: format!("127.0.0.1:{}", 9000 + byte as u16).parse().unwrap(),
            weights: nodaric_core::config::Weights {
                metadata: 5000,
                data: 5000,
            },
            generation: 1,
        }
    }

    #[test]
    fn dead_node_cache_is_fifo_and_bounded() {
        let now = Instant::now();
        let mut cache = DeadNodeCache::new(10);
        for i in 0..12u8 {
            cache.push(entry(i), now);
        }
        assert_eq!(cache.len(), 10);
        // the first two were evicted
        let due = cache.due(now, Duration::ZERO);
        assert_eq!(due.len(), 10);
        assert!(!due.iter().any(|e| e.node_id == id(1)));
        // just checked -> due again only after the interval
        assert!(cache.due(now, Duration::from_secs(60)).is_empty());
    }

    #[test]
    fn remove_drops_from_cache() {
        let now = Instant::now();
        let mut cache = DeadNodeCache::new(4);
        cache.push(entry(1), now);
        cache.push(entry(2), now);
        cache.remove(&id(1));
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.due(now, Duration::ZERO), vec![entry(2)]);
    }
}
