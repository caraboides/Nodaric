//! Dienstkapseln: Ports und ein Shaku-Modul als Kompositionswurzel.

use std::sync::RwLock;
use std::time::{Duration, Instant, SystemTime};

use nodaric_core::identity::NodeId;
use nodaric_membership::failure::{DeadNodeCache, FailureDetector, PeerState};
use nodaric_membership::view::{PeerEntry, PeerView};
use shaku::{Component, Interface, Module, ModuleBuildContext};

/// Zeitquelle, austauschbar für Tests.
pub trait Clock: Interface {
    fn now(&self) -> SystemTime;
}

/// Gemeinsame Sicht auf den Cluster: Peer-View plus Fehlerzustand.
pub trait ViewStore: Interface {
    fn snapshot(&self) -> Vec<PeerEntry>;
    fn merge(&self, incoming: Vec<PeerEntry>);
    fn shuffle_in(&self, sender: PeerEntry, incoming: Vec<PeerEntry>);
    /// In Plan 1: beschreibbar, wenn >= 3 Mitglieder und alle erreichbar.
    /// Später ersetzt durch Replikat-Health je Shard (Plan 2/3).
    fn writable(&self) -> bool;
    fn state_of(&self, id: &NodeId) -> PeerState;
    fn record_success(&self, id: &NodeId);
    /// true, wenn der Node dadurch auf Dead wechselt; er wird aus der View entfernt.
    fn record_failure(&self, entry: &PeerEntry) -> bool;
    /// Zu überprüfende tote Nodes; setzt ihre Zeitmarke auf jetzt.
    fn due_dead_nodes(&self) -> Vec<PeerEntry>;
    fn revive_dead_node(&self, entry: PeerEntry);
}

#[derive(Debug, Component)]
#[shaku(interface = Clock)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> SystemTime {
        SystemTime::now()
    }
}

/// Feste Zeitquelle für Tests; wird per `with_component_override` eingesetzt.
#[derive(Debug)]
pub struct FixedClock {
    pub at: SystemTime,
}

impl Clock for FixedClock {
    fn now(&self) -> SystemTime {
        self.at
    }
}

/// Von Shaku verwaltete Instanz der Peer-View.
#[derive(Debug)]
pub struct SharedView {
    self_entry: PeerEntry,
    view: RwLock<PeerView>,
    detector: RwLock<FailureDetector>,
    dead: RwLock<DeadNodeCache>,
}

pub struct SharedViewParams {
    pub k: usize,
    pub self_entry: PeerEntry,
}

impl Default for SharedViewParams {
    fn default() -> Self {
        Self {
            k: 8,
            self_entry: PeerEntry {
                node_id: NodeId::from_bytes([0; 16]),
                public_key: String::new(),
                addr: "127.0.0.1:0".parse().unwrap(),
                weights: nodaric_core::config::Weights {
                    metadata: 0,
                    data: 10000,
                },
                generation: 0,
            },
        }
    }
}

impl SharedView {
    pub fn new(k: usize, self_entry: PeerEntry) -> Self {
        let mut view = PeerView::new(k);
        view.merge(vec![self_entry.clone()]);
        Self {
            self_entry,
            view: RwLock::new(view),
            detector: RwLock::new(FailureDetector::new(Duration::from_secs(3))),
            dead: RwLock::new(DeadNodeCache::new(10)),
        }
    }

    pub fn self_entry(&self) -> &PeerEntry {
        &self.self_entry
    }
}

impl<M: Module> Component<M> for SharedView {
    type Interface = dyn ViewStore;
    type Parameters = SharedViewParams;

    fn build(
        _context: &mut ModuleBuildContext<M>,
        params: Self::Parameters,
    ) -> Box<Self::Interface> {
        Box::new(SharedView::new(params.k, params.self_entry))
    }
}

impl ViewStore for SharedView {
    fn snapshot(&self) -> Vec<PeerEntry> {
        self.view.read().unwrap().entries()
    }

    fn merge(&self, incoming: Vec<PeerEntry>) {
        self.view.write().unwrap().merge(incoming);
    }

    fn shuffle_in(&self, sender: PeerEntry, incoming: Vec<PeerEntry>) {
        self.view.write().unwrap().shuffle_in(sender, incoming);
    }

    fn writable(&self) -> bool {
        let view = self.view.read().unwrap();
        if view.len() < 3 {
            return false;
        }
        // Review-Fix #2: nur lebende Mitglieder zählen; tote/unerreichbare
        // erhöhen die Zahl nicht künstlich.
        let detector = self.detector.read().unwrap();
        view.entries()
            .iter()
            .all(|p| detector.state(&p.node_id) == PeerState::Alive)
    }

    fn state_of(&self, id: &NodeId) -> PeerState {
        self.detector.read().unwrap().state(id)
    }

    fn record_success(&self, id: &NodeId) {
        self.detector.write().unwrap().record_success(id);
        self.dead.write().unwrap().remove(id);
    }

    fn record_failure(&self, entry: &PeerEntry) -> bool {
        let dead = self
            .detector
            .write()
            .unwrap()
            .record_failure(&entry.node_id, Instant::now());
        if dead {
            self.dead
                .write()
                .unwrap()
                .push(entry.clone(), Instant::now());
            self.view.write().unwrap().remove(&entry.node_id);
        }
        dead
    }

    fn due_dead_nodes(&self) -> Vec<PeerEntry> {
        self.dead
            .write()
            .unwrap()
            .due(Instant::now(), Duration::ZERO)
    }

    fn revive_dead_node(&self, entry: PeerEntry) {
        self.detector
            .write()
            .unwrap()
            .record_success(&entry.node_id);
        self.dead.write().unwrap().remove(&entry.node_id);
        self.view.write().unwrap().merge(vec![entry]);
    }
}

shaku::module! {
    pub AppModule {
        components = [SystemClock, SharedView],
        providers = []
    }
}

#[cfg(test)]
mod tests {
    use base64::Engine;

    use super::*;
    use nodaric_core::config::Weights;
    use shaku::HasComponent;

    fn self_entry() -> PeerEntry {
        let identity = nodaric_core::identity::NodeIdentity::generate();
        PeerEntry {
            node_id: identity.node_id(),
            public_key: base64::engine::general_purpose::STANDARD
                .encode(identity.public_key().as_bytes()),
            addr: "127.0.0.1:9001".parse().unwrap(),
            weights: Weights {
                metadata: 5000,
                data: 5000,
            },
            generation: 1,
        }
    }

    fn params() -> SharedViewParams {
        SharedViewParams {
            k: 8,
            self_entry: self_entry(),
        }
    }

    #[test]
    fn resolves_clock_and_view() {
        let module = AppModule::builder()
            .with_component_parameters::<SharedView>(params())
            .build();
        let clock: &dyn Clock = module.resolve_ref();
        assert!(clock.now() <= SystemTime::now());
        let view: &dyn ViewStore = module.resolve_ref();
        assert_eq!(view.snapshot().len(), 1);
        assert!(!view.writable());
    }

    #[test]
    fn component_override_replaces_clock() {
        let fixed = SystemTime::UNIX_EPOCH + Duration::from_secs(1234);
        let module = AppModule::builder()
            .with_component_parameters::<SharedView>(params())
            .with_component_override::<dyn Clock>(Box::new(FixedClock { at: fixed }))
            .build();
        let clock: &dyn Clock = module.resolve_ref();
        assert_eq!(clock.now(), fixed);
    }
}
