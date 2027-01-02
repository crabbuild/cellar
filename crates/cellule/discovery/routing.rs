// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Advisory selection within an already authorized dependency. The admission
//! check is repeated under the lock because concurrent calls can race ranking.
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU16,
    sync::Arc,
    time::Duration,
};

const SLOTS: usize = 1024;

type Key = [u8; 32];

/// Ordinary Fleet assignment I/O across clones of one routing policy.
/// Counts adapter requests, excluding internal provider retries, watches,
/// registration, background leases and catalog traffic.
#[derive(Clone, Copy, Debug, Default)]
pub struct FleetAssignmentTraffic {
    pub selection_gets: u64,
    pub publication_gets: u64,
    pub lease_gets: u64,
    pub read_bytes: u64,
    pub failed_gets: u64,
    pub cancelled_gets: u64,
    pub elapsed_us: u64,
    pub shared_waiters: u64,
    pub candidate_hits: u64,
    pub verified_assignments: u64,
}

/// Per-dependency routing policy. Ties retain the directory's rotating order.
/// By default, three failed handshakes isolate a publication for five seconds.
#[derive(Clone)]
pub struct ServiceRouting {
    pub(crate) reuse: bool,
    pub(crate) coalesce: bool,
    pub(crate) traffic: Arc<Mutex<FleetAssignmentTraffic>>,
    local: Arc<BTreeSet<String>>,
    capacity: usize,
    threshold: u16,
    cooldown_ms: u64,
}

impl Default for ServiceRouting {
    fn default() -> Self {
        Self {
            reuse: false,
            coalesce: false,
            traffic: Default::default(),
            local: Default::default(),
            capacity: usize::MAX,
            threshold: 3,
            cooldown_ms: 5000,
        }
    }
}

impl ServiceRouting {
    /// Reuse positive candidate hints for up to one second. New instances
    /// may take that long to enter the sample. Every dial still verifies
    /// current authority. Disabled by default.
    pub fn reuse_candidates(mut self, enabled: bool) -> Self {
        self.reuse = enabled;
        self
    }

    /// Collect concurrent Fleet reads for one millisecond per object and
    /// handshake phase. Configure both peers to share on both sides.
    /// Disabled by default. Managed readers have their own catalog policy.
    pub fn coalesce_fleet_reads(mut self, enabled: bool) -> Self {
        self.coalesce = enabled;
        self
    }

    /// Snapshot the counters shared by clones, including both directions
    /// if callers and providers use the same policy.
    pub fn fleet_assignment_traffic(&self) -> FleetAssignmentTraffic {
        *self.traffic.lock()
    }

    /// Platform-supplied members of the caller's zone. Use Fleet node names
    /// or lowercase hex catalog node IDs. Remote candidates remain eligible.
    pub fn prefer_zone(mut self, nodes: impl IntoIterator<Item = String>) -> Self {
        self.local = Arc::new(nodes.into_iter().collect());
        self
    }

    /// Limit simultaneous handshakes and active assignments per publication.
    pub fn per_endpoint(mut self, limit: NonZeroU16) -> Self {
        self.capacity = usize::from(limit.get());
        self
    }

    /// A single probe is allowed after the cooldown. Only pre-dispatch
    /// failures affect the circuit, never an application error.
    pub fn circuit_breaker(
        mut self,
        failures: NonZeroU16,
        cooldown: Duration,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            (Duration::from_millis(1)..=Duration::from_secs(3600)).contains(&cooldown),
            "invalid service circuit cooldown"
        );
        self.threshold = failures.get();
        self.cooldown_ms = cooldown.as_millis() as u64;
        Ok(self)
    }
}

#[derive(Clone, Default)]
pub(crate) struct Router {
    policy: ServiceRouting,
    state: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
    endpoints: BTreeMap<Key, Endpoint>,
    counters: Counters,
}

#[derive(Default)]
struct Endpoint {
    active: usize,
    failures: u16,
    until: Option<u64>,
    probing: bool,
    used: u64,
}

#[derive(Default, Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Counters {
    pub verified: u64,
    pub failed: u64,
    pub rejected: u64,
    pub skipped: u64,
    pub in_flight: usize,
    pub circuits: usize,
}

pub(crate) struct Assignment {
    router: Router,
    key: Key,
    probe: bool,
}

pub(crate) enum Refusal {
    Busy,
    Open,
}

impl Router {
    pub(crate) fn reuse_candidates(&self) -> bool {
        self.policy.reuse
    }

    pub(crate) fn new(policy: &ServiceRouting) -> Self {
        Self {
            policy: policy.clone(),
            ..Default::default()
        }
    }

    pub(crate) fn counts(&self) -> Counters {
        let state = self.state.lock();
        let mut counters = state.counters.clone();
        for endpoint in state.endpoints.values() {
            counters.in_flight += endpoint.active;
            counters.circuits += usize::from(endpoint.until.is_some());
        }
        counters
    }

    pub(crate) fn affinity(&self) -> bool {
        !self.policy.local.is_empty()
    }

    pub(crate) fn rank(&self, node: &str, key: Key) -> (bool, usize) {
        let active = self
            .state
            .lock()
            .endpoints
            .get(&key)
            .map_or(0, |e| e.active);
        (!self.policy.local.contains(node), active)
    }

    pub(crate) fn reject(&self) {
        self.state.lock().counters.rejected += 1;
    }

    pub(crate) fn admit(&self, key: Key, now: u64) -> Result<Assignment, Refusal> {
        let mut state = self.state.lock();
        if state.endpoints.len() >= SLOTS && !state.endpoints.contains_key(&key) {
            // Keep live permits and unexpired circuits even under churn.
            let oldest = state
                .endpoints
                .iter()
                .filter(|(_, e)| e.active == 0 && e.until.is_none_or(|until| until <= now))
                .min_by_key(|(_, e)| e.used)
                .map(|(key, _)| *key);
            let Some(oldest) = oldest else {
                state.counters.rejected += 1;
                return Err(Refusal::Busy);
            };
            state.endpoints.remove(&oldest);
        }
        let endpoint = state.endpoints.entry(key).or_default();
        if endpoint.probing || endpoint.until.is_some_and(|t| now < t) {
            state.counters.skipped += 1;
            return Err(Refusal::Open);
        }
        if endpoint.active >= self.policy.capacity {
            state.counters.rejected += 1;
            return Err(Refusal::Busy);
        }
        endpoint.used = now;
        endpoint.active += 1;
        endpoint.probing = endpoint.until.is_some();
        Ok(Assignment {
            router: self.clone(),
            key,
            probe: endpoint.probing,
        })
    }
}

impl Assignment {
    pub(crate) fn verified(&mut self) {
        let mut state = self.router.state.lock();
        state.counters.verified += 1;
        let endpoint = state.endpoints.get_mut(&self.key).expect("active route");
        // A late success from before the trip cannot release the probe.
        if self.probe || endpoint.until.is_none() {
            endpoint.failures = 0;
            endpoint.until = None;
            endpoint.probing = false;
            self.probe = false;
        }
    }

    pub(crate) fn failed(self, now: u64) {
        let mut state = self.router.state.lock();
        state.counters.failed += 1;
        let endpoint = state.endpoints.get_mut(&self.key).expect("active route");
        if self.probe || endpoint.until.is_none() {
            endpoint.failures = endpoint.failures.saturating_add(1);
            if endpoint.failures >= self.router.policy.threshold {
                endpoint.until = Some(now.saturating_add(self.router.policy.cooldown_ms));
            }
        }
    }
}

impl Drop for Assignment {
    fn drop(&mut self) {
        let mut state = self.router.state.lock();
        let endpoint = state.endpoints.get_mut(&self.key).expect("active route");
        endpoint.active -= 1;
        if self.probe {
            endpoint.probing = false;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zone_load_and_capacity_are_shared_and_cancellation_safe() {
        let router = Router::new(
            &ServiceRouting::default()
                .prefer_zone(["here".into()])
                .per_endpoint(NonZeroU16::MIN),
        );
        let mut permit = router.admit([1; 32], 0).ok().unwrap();
        permit.verified();
        assert!(router.rank("here", [1; 32]) < router.rank("away", [2; 32]));
        assert!(router.rank("here", [2; 32]) < router.rank("here", [1; 32]));
        assert!(matches!(
            router.clone().admit([1; 32], 1),
            Err(Refusal::Busy)
        ));
        assert_eq!(router.counts().in_flight, 1);
        drop(permit);
        assert_eq!(router.counts().in_flight, 0);
        assert!(router.admit([1; 32], 2).is_ok());
    }

    #[test]
    fn one_recovery_probe_and_independent_replacement() {
        let router = Router::default();
        let key = [1; 32];
        for _ in 0..3 {
            router.admit(key, 0).ok().unwrap().failed(10);
        }
        assert!(matches!(router.admit(key, 5009), Err(Refusal::Open)));
        assert!(router.admit([2; 32], 11).is_ok());
        let probe = router.admit(key, 5010).ok().unwrap();
        assert!(matches!(router.admit(key, 5010), Err(Refusal::Open)));
        drop(probe);
        router.admit(key, 5011).ok().unwrap().verified();
        let stats = router.counts();
        assert_eq!(
            (stats.circuits, stats.failed, stats.skipped, stats.verified),
            (0, 3, 2, 1)
        );
    }
}
