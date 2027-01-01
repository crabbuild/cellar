// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Settled routing history must not retain every business identity ever seen.

use cellule_logic::{
    on_event, AdoptedCell, CasOutcome, Config, Effect, Event, EvictError, EvictRefusal, Failure,
    NodeLeaseRecord, OwnerRecord, OwnershipOnEvict, Phase, RestoreOutcome, Route, State, Timer,
};
use std::collections::VecDeque;

fn capacity_fixture(cache_limit: usize) -> State {
    capacity_fixture_slots(cache_limit, 1)
}

fn capacity_fixture_slots(cache_limit: usize, max_resident: usize) -> State {
    use cellule_logic::{LeaseCasOutcome, NodeLeaseSpec};
    let mut limits = config();
    limits.max_cached_routes = cache_limit;
    limits.max_resident = max_resident;
    limits.require_node_lease = true;
    let mut state = State::new("origin", limits);
    let effects = on_event(
        &mut state,
        Event::StartNodeLease {
            now_ms: 0,
            now_mono_ms: 0,
            spec: NodeLeaseSpec {
                lineage: None,
                addr: "origin:8081".into(),
                peer_protocol: 1,
                generation: "origin-generation".into(),
                resume_generation: None,
                ttl_ms: 100_000,
            },
        },
    );
    let op = effects
        .iter()
        .find_map(|e| match e {
            Effect::ReadSelfNodeLease { op } => Some(*op),
            _ => None,
        })
        .unwrap();
    let effects = on_event(
        &mut state,
        Event::SelfNodeLeaseRead {
            op,
            now_ms: 0,
            now_mono_ms: 0,
            result: Ok(None),
        },
    );
    let op = effects
        .iter()
        .find_map(|e| match e {
            Effect::CasNodeLease { op, .. } => Some(*op),
            _ => None,
        })
        .unwrap();
    on_event(
        &mut state,
        Event::NodeLeaseCasCompleted {
            op,
            now_ms: 0,
            now_mono_ms: 0,
            result: Ok(LeaseCasOutcome::Applied {
                etag: "lease".into(),
            }),
            stamped_log_state: None,
        },
    );
    assert!(state.node_authoritative());
    // An unresolved local activation holds the sole residency slot. New
    // unowned cells must consult fleet capacity without evicting that work.
    let op = request(&mut state, 1, "Account:held");
    on_event(
        &mut state,
        Event::OwnerRead {
            op,
            now_ms: 0,
            result: Ok(None),
        },
    );
    assert!(matches!(
        state.phase("Account:held"),
        Some(Phase::Acquiring { .. })
    ));
    state
}

fn capacity_route(state: &mut State, request_id: u64, cell: &str, sample: u64) -> Vec<Effect> {
    capacity_route_with_peers(state, request_id, cell, vec![capacity_peer(sample)])
}

fn capacity_peer(sample: u64) -> cellule_logic::CapacityPeer {
    cellule_logic::CapacityPeer {
        native_container_slots: None,
        node: "peer".into(),
        addr: "peer:8081".into(),
        expires_ms: 100_000,
        peer_protocol: 1,
        sampled_ms: sample,
        owned_cells: Some(1),
        placement_weight: Some(1),
        bucket_format: Some(1),
        resident_cells: 1,
        host_websockets: 0,
        rss_bytes: 1,
        in_use_bytes: Some(1),
        pressured: false,
        memory_headroom: Some(true),
        restoring: 0,
        paced_handoff: true,
        rebalance_paused: false,
        draining: false,
    }
}

fn capacity_route_with_peers(
    state: &mut State,
    request_id: u64,
    cell: &str,
    peers: Vec<cellule_logic::CapacityPeer>,
) -> Vec<Effect> {
    let op = request(state, request_id, cell);
    let effects = on_event(
        state,
        Event::OwnerRead {
            op,
            now_ms: 0,
            result: Ok(None),
        },
    );
    let op = effects
        .iter()
        .find_map(|e| match e {
            Effect::ReadCapacityPeers { op, .. } => Some(*op),
            _ => None,
        })
        .expect("a full origin must consult fleet capacity");
    let effects = on_event(
        state,
        Event::CapacityPeersRead {
            op,
            now_ms: 300,
            result: Ok(peers),
        },
    );
    state.validate().unwrap();
    effects
}

#[test]
fn an_old_refusal_does_not_erase_reservations_against_a_newer_sample() {
    let mut state = capacity_fixture(0);
    capacity_route(&mut state, 2, "Account:old", 100);
    capacity_route(&mut state, 3, "Account:reserved", 200);
    on_event(
        &mut state,
        Event::InvalidateRemote {
            cell: "Account:old".into(),
            node: "peer".into(),
            epoch: 0,
            capacity_sample_ms: Some(100),
        },
    );
    let mut alternative = capacity_peer(200);
    alternative.node = "peer-two".into();
    alternative.addr = "peer-two:8081".into();
    let effects = capacity_route_with_peers(
        &mut state,
        4,
        "Account:next",
        vec![capacity_peer(200), alternative],
    );
    assert!(
        effects.iter().any(|e| matches!(e, Effect::Complete {
        result: Ok(Route::Remote { node, .. }), ..
    } if node == "peer-two")),
        "a delayed refusal erased newer admission reservations"
    );
}

#[test]
fn capacity_refusal_survives_disabling_or_evicting_its_route_cache_entry() {
    for cache_limit in [0, 1] {
        let mut state = capacity_fixture(cache_limit);
        let effects = capacity_route(&mut state, 2, "Account:refused", 100);
        let sample = effects
            .iter()
            .find_map(|e| match e {
                Effect::Complete {
                    result:
                        Ok(Route::Remote {
                            epoch: 0,
                            capacity_sample_ms,
                            ..
                        }),
                    ..
                } => *capacity_sample_ms,
                _ => None,
            })
            .expect("the dispatch must retain its capacity sample");
        if cache_limit == 1 {
            capacity_route(&mut state, 3, "Account:other", 100);
        }
        assert!(state.phase("Account:refused").is_none());
        on_event(
            &mut state,
            Event::InvalidateRemote {
                cell: "Account:refused".into(),
                node: "peer".into(),
                epoch: 0,
                capacity_sample_ms: Some(sample),
            },
        );
        let retry = capacity_route(&mut state, 4, "Account:retry", 100);
        assert!(
            !retry.iter().any(|e| matches!(
                e,
                Effect::Complete {
                    result: Ok(Route::Remote { .. }),
                    ..
                }
            )),
            "reused a refused capacity sample with cache limit {cache_limit}"
        );
        assert_eq!(state.phase("Account:retry"), Some(&Phase::WaitingCapacity));
        assert!(state.cached_routes() <= cache_limit);
    }
}

#[test]
fn delayed_capacity_refusal_preserves_a_newer_sample_and_route() {
    let mut state = capacity_fixture(8);
    capacity_route(&mut state, 2, "Account:old", 100);
    capacity_route(&mut state, 3, "Account:new", 200);
    on_event(
        &mut state,
        Event::InvalidateRemote {
            cell: "Account:new".into(),
            node: "peer".into(),
            epoch: 0,
            capacity_sample_ms: Some(100),
        },
    );
    assert!(matches!(
        state.phase("Account:new"),
        Some(Phase::Remote { .. })
    ));
    let reused = on_event(
        &mut state,
        Event::Request {
            request: 4,
            cell: "Account:new".into(),
        },
    );
    assert!(reused.iter().any(|e| matches!(
        e,
        Effect::Complete {
            result: Ok(Route::Remote {
                capacity_sample_ms: Some(200),
                ..
            }),
            ..
        }
    )));
    // Once the newer observation is refused, an older late callback cannot
    // lower that rejection watermark and make the rejected sample usable.
    for sample in [200, 100] {
        on_event(
            &mut state,
            Event::InvalidateRemote {
                cell: "Account:new".into(),
                node: "peer".into(),
                epoch: 0,
                capacity_sample_ms: Some(sample),
            },
        );
    }
    let retry = capacity_route(&mut state, 5, "Account:blocked", 200);
    assert!(!retry.iter().any(|e| matches!(
        e,
        Effect::Complete {
            result: Ok(Route::Remote { .. }),
            ..
        }
    )));
    let fresh = capacity_route(&mut state, 6, "Account:fresh", 300);
    assert!(fresh.iter().any(|e| matches!(
        e,
        Effect::Complete {
            result: Ok(Route::Remote {
                capacity_sample_ms: Some(300),
                ..
            }),
            ..
        }
    )));
    state.validate().unwrap();
}

#[test]
fn a_capacity_hint_cannot_invalidate_owner_authority_or_an_unobserved_sample() {
    let mut state = capacity_fixture(8);
    remote(&mut state, 2, "Account:owned");
    for (epoch, capacity_sample_ms) in [(0, Some(100)), (7, Some(100)), (6, None)] {
        on_event(
            &mut state,
            Event::InvalidateRemote {
                cell: "Account:owned".into(),
                node: "peer".into(),
                epoch,
                capacity_sample_ms,
            },
        );
        assert!(matches!(
            state.phase("Account:owned"),
            Some(Phase::Remote { epoch: 7, .. })
        ));
    }
    on_event(
        &mut state,
        Event::InvalidateRemote {
            cell: "Account:owned".into(),
            node: "peer".into(),
            epoch: 7,
            capacity_sample_ms: None,
        },
    );
    assert_eq!(state.phase("Account:owned"), Some(&Phase::Inactive));
    capacity_route(&mut state, 3, "Account:capacity", 100);
    for sample in [None, Some(0), Some(200)] {
        on_event(
            &mut state,
            Event::InvalidateRemote {
                cell: "Account:capacity".into(),
                node: "peer".into(),
                epoch: 0,
                capacity_sample_ms: sample,
            },
        );
        assert!(matches!(
            state.phase("Account:capacity"),
            Some(Phase::Remote { epoch: 0, .. })
        ));
    }
    state.validate().unwrap();
}

fn config() -> Config {
    Config {
        max_resident: 8,
        max_cached_routes: 8,
        max_activations: 8,
        max_evictions: 4,
        max_releases: 4,
        max_outbound_websockets: 8,
        ownership_on_evict: OwnershipOnEvict::Release,
        require_node_lease: false,
        peer_protocol: 1,
        operation_deadline_ms: Some(30_000),
        owner_log_recovery_backoff_ms: 1_000,
        owner_log_recovery_attempts: 2,
        alarm_resident_ms: 1_000,
        idle_evict_ms: None,
        pressure: Default::default(),
    }
}

fn request(state: &mut State, request: u64, cell: &str) -> u64 {
    on_event(
        state,
        Event::Request {
            request,
            cell: cell.into(),
        },
    )
    .into_iter()
    .find_map(|effect| match effect {
        Effect::ReadOwner { op, .. } => Some(op),
        _ => None,
    })
    .expect("a new cell must read ownership")
}

fn fail(state: &mut State, request: u64, op: u64) -> Vec<Effect> {
    let effects = on_event(
        state,
        Event::OwnerRead {
            op,
            now_ms: request * 60_000,
            result: Err(Failure::Definite),
        },
    );
    assert!(effects.iter().any(|effect| matches!(effect,
        Effect::Complete { request: completed, result: Err(_), .. } if *completed == request)));
    state.validate().unwrap();
    effects
}

fn remote(state: &mut State, id: u64, cell: &str) {
    let op = request(state, id, cell);
    let mut effects = on_event(
        state,
        Event::OwnerRead {
            op,
            now_ms: 0,
            result: Ok(Some(OwnerRecord {
                lineage: None,
                node: Some("peer".into()),
                epoch: 7,
                etag: "owner".into(),
            })),
        },
    );
    if let Some(op) = effects.iter().find_map(|effect| match effect {
        Effect::ReadNodeLease { op, .. } => Some(*op),
        _ => None,
    }) {
        effects = on_event(
            state,
            Event::NodeLeaseRead {
                op,
                now_ms: 0,
                result: Ok(Some(NodeLeaseRecord {
                    lineage: None,
                    node: "peer".into(),
                    addr: "peer:8081".into(),
                    expires_ms: 1_000_000,
                    peer_protocol: 1,
                    generation: "generation".into(),
                    log_state: None,
                    etag: "lease".into(),
                })),
            },
        );
    }
    assert!(effects.iter().any(|effect| matches!(effect,
        Effect::Complete { request, result: Ok(Route::Remote { epoch: 7, .. }) } if *request == id)));
    state.validate().unwrap();
}

#[test]
fn live_remote_routes_reuse_authority_and_evict_the_least_recently_used_record() {
    let mut limits = config();
    limits.max_cached_routes = 2;
    let mut state = State::new("routes", limits);
    remote(&mut state, 1, "Account:a");
    remote(&mut state, 2, "Account:b");
    let reuse = on_event(
        &mut state,
        Event::Request {
            request: 3,
            cell: "Account:a".into(),
        },
    );
    assert!(reuse.iter().any(|effect| matches!(
        effect,
        Effect::Complete {
            request: 3,
            result: Ok(Route::Remote { epoch: 7, .. })
        }
    )));
    assert!(!reuse
        .iter()
        .any(|effect| matches!(effect, Effect::ReadOwner { .. })));
    remote(&mut state, 4, "Account:c");
    assert_eq!(state.cached_routes(), 2);
    assert!(matches!(
        state.phase("Account:a"),
        Some(Phase::Remote { .. })
    ));
    assert!(matches!(
        state.phase("Account:c"),
        Some(Phase::Remote { .. })
    ));
    assert!(state.phase("Account:b").is_none());
    remote(&mut state, 5, "Account:b");
    assert!(state.phase("Account:a").is_none());
    assert_eq!(state.cached_routes(), 2);
}

/// A node whose cells two requests reach, on a clock that the test moves.
struct Peer {
    state: State,
    next: u64,
}

impl Peer {
    fn new() -> Self {
        Self {
            state: State::new("front", config()),
            next: 1,
        }
    }

    fn lease(expires_ms: u64, generation: &str) -> NodeLeaseRecord {
        NodeLeaseRecord {
            lineage: Some("disk".into()),
            node: "peer".into(),
            addr: "peer:8081".into(),
            expires_ms,
            peer_protocol: 1,
            generation: generation.into(),
            log_state: None,
            etag: "lease".into(),
        }
    }

    fn ask(&mut self, cell: &str, at_ms: u64) -> Vec<Effect> {
        self.next += 1;
        let effects = on_event(
            &mut self.state,
            Event::RequestAt {
                request: self.next,
                cell: cell.into(),
                now_mono_ms: at_ms,
            },
        );
        self.state.validate().unwrap();
        effects
    }

    /// Ask for a cell that needs the owner record. Returns whether it also
    /// needed the owner's lease, which then runs until `expires_ms`.
    fn resolve(&mut self, cell: &str, at_ms: u64, expires_ms: u64, generation: &str) -> bool {
        let op = self
            .ask(cell, at_ms)
            .iter()
            .find_map(|effect| match effect {
                Effect::ReadOwner { op, .. } => Some(*op),
                _ => None,
            })
            .expect("this route must be resolved");
        let mut effects = on_event(
            &mut self.state,
            Event::OwnerRead {
                op,
                now_ms: at_ms,
                result: Ok(Some(OwnerRecord {
                    lineage: Some("disk".into()),
                    node: Some("peer".into()),
                    epoch: 7,
                    etag: "owner".into(),
                })),
            },
        );
        let read = effects.iter().find_map(|effect| match effect {
            Effect::ReadNodeLease { op, .. } => Some(*op),
            _ => None,
        });
        if let Some(op) = read {
            effects = on_event(
                &mut self.state,
                Event::NodeLeaseRead {
                    op,
                    now_ms: at_ms,
                    result: Ok(Some(Self::lease(expires_ms, generation))),
                },
            );
        }
        assert!(routed(&effects));
        self.state.validate().unwrap();
        read.is_some()
    }

    /// Ask for a cell whose route still holds. Returns the lease refresh that
    /// the request set off, if it did.
    fn reuse(&mut self, cell: &str, at_ms: u64) -> Option<u64> {
        let effects = self.ask(cell, at_ms);
        assert!(routed(&effects), "{cell} at {at_ms}: {effects:?}");
        assert!(!effects
            .iter()
            .any(|effect| matches!(effect, Effect::ReadOwner { .. })));
        effects.iter().find_map(|effect| match effect {
            Effect::RefreshNodeLease {
                op, owner, addr, ..
            } => {
                assert_eq!((owner.as_str(), addr.as_str()), ("peer", "peer:8081"));
                Some(*op)
            }
            _ => None,
        })
    }

    fn refreshed(&mut self, op: u64, at_ms: u64, answer: Result<NodeLeaseRecord, Failure>) {
        let effects = on_event(
            &mut self.state,
            Event::NodeLeaseRefreshed {
                op,
                now_ms: at_ms,
                result: answer.map(Some),
            },
        );
        assert!(effects.is_empty());
        self.state.validate().unwrap();
    }
}

fn routed(effects: &[Effect]) -> bool {
    effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::Complete {
                result: Ok(Route::Remote { epoch: 7, .. }),
                ..
            }
        )
    })
}

#[test]
fn routes_last_as_long_as_the_newest_copy_of_their_owners_lease() {
    let mut peer = Peer::new();
    assert!(peer.resolve("Account:a", 0, 10_000, "first"));
    assert!(!peer.resolve("Account:b", 1_000, 0, "first"));

    // One request asks for a newer copy, halfway through the first.
    assert_eq!(peer.reuse("Account:a", 4_999), None);
    let refresh = peer.reuse("Account:a", 5_000).unwrap();
    assert_eq!(peer.reuse("Account:b", 5_001), None);
    peer.refreshed(refresh, 5_002, Ok(Peer::lease(15_000, "first")));

    // It serves the cells that nobody called meanwhile, too.
    assert_eq!(peer.reuse("Account:b", 9_998), None);
    let refresh = peer.reuse("Account:b", 14_000).unwrap();
    assert_eq!(peer.reuse("Account:a", 14_997), None);

    // The copy ran out before a newer one arrived.
    assert!(peer.resolve("Account:a", 15_000, 25_000, "first"));
    peer.refreshed(refresh, 15_001, Ok(Peer::lease(99_000, "first")));
    assert_eq!(peer.reuse("Account:b", 19_000), None);
    assert!(peer.resolve("Account:b", 25_000, 35_000, "first"));
}

#[test]
fn a_failed_refresh_leaves_the_copy_and_comes_back_later() {
    let mut peer = Peer::new();
    peer.resolve("Account:a", 0, 10_000, "first");
    let refresh = peer.reuse("Account:a", 6_000).unwrap();
    assert_eq!(peer.reuse("Account:a", 6_500), None);
    peer.refreshed(refresh, 6_500, Err(Failure::Definite));
    assert_eq!(peer.reuse("Account:a", 7_499), None);
    let refresh = peer.reuse("Account:a", 7_500).unwrap();
    assert_eq!(peer.reuse("Account:a", 9_998), None);
    peer.refreshed(refresh, 9_999, Ok(Peer::lease(19_000, "first")));
    assert_eq!(peer.reuse("Account:a", 11_000), None);
}

#[test]
fn another_process_of_the_owner_does_not_prolong_its_routes() {
    let mut peer = Peer::new();
    peer.resolve("Account:a", 0, 10_000, "first");
    peer.resolve("Account:b", 0, 0, "first");
    let refresh = peer.reuse("Account:a", 5_000).unwrap();
    peer.refreshed(refresh, 5_001, Ok(Peer::lease(15_000, "second")));
    assert_eq!(peer.reuse("Account:a", 5_002), None);
    // The new lease itself needs no second read.
    assert!(!peer.resolve("Account:a", 10_000, 0, "second"));
    assert!(!peer.resolve("Account:b", 10_002, 0, "second"));
}

#[test]
fn a_stale_route_does_not_end_the_others_of_that_owner() {
    let mut peer = Peer::new();
    peer.resolve("Account:a", 0, 10_000, "first");
    peer.resolve("Account:b", 0, 0, "first");
    let refresh = peer.reuse("Account:a", 9_000).unwrap();
    peer.refreshed(refresh, 9_001, Ok(Peer::lease(19_000, "first")));
    on_event(
        &mut peer.state,
        Event::InvalidateRemote {
            cell: "Account:a".into(),
            node: "peer".into(),
            epoch: 7,
            capacity_sample_ms: None,
        },
    );
    assert_eq!(peer.reuse("Account:b", 12_000), None);
    // The cell itself trusts neither record.
    assert!(peer.resolve("Account:a", 12_001, 19_000, "first"));
    assert_eq!(peer.reuse("Account:b", 12_002), None);
}

#[test]
fn a_doubted_route_outlives_no_more_than_its_first_lease_copy() {
    let mut peer = Peer::new();
    peer.resolve("Account:a", 0, 10_000, "first");
    peer.resolve("Account:b", 0, 0, "first");
    let refresh = peer.reuse("Account:a", 9_000).unwrap();
    peer.refreshed(refresh, 9_001, Ok(Peer::lease(19_000, "first")));
    let doubt = |peer: &mut Peer, epoch| {
        let event = Event::DoubtRemote {
            cell: "Account:a".into(),
            node: "peer".into(),
            epoch,
        };
        assert!(on_event(&mut peer.state, event).is_empty());
        peer.state.validate().unwrap();
    };
    // A peer in trouble refuses many calls. They need no lookup each.
    doubt(&mut peer, 7);
    assert_eq!(peer.reuse("Account:a", 9_002), None);
    assert_eq!(peer.reuse("Account:a", 10_000), None);
    doubt(&mut peer, 6);
    assert_eq!(peer.reuse("Account:a", 10_001), None);
    doubt(&mut peer, 7);
    assert!(!peer.resolve("Account:a", 10_002, 0, "first"));
    doubt(&mut peer, 7);
    assert_eq!(peer.reuse("Account:a", 10_003), None);
    assert_eq!(peer.reuse("Account:b", 10_004), None);
}

#[test]
fn a_placement_looks_past_a_route_that_still_holds() {
    let mut peer = Peer::new();
    peer.resolve("Account:a", 0, 10_000, "first");
    assert_eq!(peer.reuse("Account:a", 1_000), None);
    // The owner gave the cell up, and another node chose this one for it.
    let effects = on_event(
        &mut peer.state,
        Event::CapacityRequestAt {
            request: 100,
            cell: "Account:a".into(),
            now_mono_ms: 1_001,
        },
    );
    let lookup = effects.iter().find_map(|effect| match effect {
        Effect::ReadOwner { op, .. } => Some(*op),
        _ => None,
    });
    let effects = on_event(
        &mut peer.state,
        Event::OwnerRead {
            op: lookup.unwrap_or_else(|| panic!("no ownership lookup: {effects:?}")),
            now_ms: 1_001,
            result: Ok(Some(OwnerRecord {
                lineage: Some("disk".into()),
                node: None,
                epoch: 7,
                etag: "released".into(),
            })),
        },
    );
    let claims = |effect: &Effect| matches!(effect, Effect::CasOwner { epoch: 8, .. });
    assert!(effects.iter().any(claims), "{effects:?}");
    peer.state.validate().unwrap();
}

#[test]
fn disabling_routing_history_preserves_inflight_and_queued_requests() {
    let mut limits = config();
    limits.max_cached_routes = 0;
    let mut state = State::new("pending", limits);
    let mut reads = VecDeque::new();
    for id in 1..=24 {
        let effects = on_event(
            &mut state,
            Event::Request {
                request: id,
                cell: format!("Account:{id}"),
            },
        );
        for effect in effects {
            if let Effect::ReadOwner { op, cell } = effect {
                reads.push_back((op, cell));
            }
        }
    }
    assert_eq!(state.cached_routes(), 0);
    assert_eq!(
        state
            .phase_census()
            .into_iter()
            .map(|(_, n)| n)
            .sum::<usize>(),
        24
    );
    assert_eq!(reads.len(), limits.max_activations);
    let mut completed = 0;
    while let Some((op, cell)) = reads.pop_front() {
        let id = cell.strip_prefix("Account:").unwrap().parse().unwrap();
        let effects = fail(&mut state, id, op);
        completed += 1;
        for effect in effects {
            if let Effect::ReadOwner { op, cell } = effect {
                reads.push_back((op, cell));
            }
        }
        assert!(state.phase(&cell).is_none());
    }
    assert_eq!(completed, 24);
    assert_eq!(
        state
            .phase_census()
            .into_iter()
            .map(|(_, n)| n)
            .sum::<usize>(),
        0
    );
}

#[test]
fn failed_route_history_is_bounded_and_forgotten_operations_stay_stale() {
    let limits = config();
    let mut state = State::new("history", limits);
    let mut first_op = None;
    for id in 1..=2_000 {
        let cell = format!("Account:{id:06}");
        let op = request(&mut state, id, &cell);
        first_op.get_or_insert(op);
        fail(&mut state, id, op);
        assert!(!state.is_active(&cell));
    }
    let retained: usize = state
        .phase_census()
        .into_iter()
        .map(|(_, count)| count)
        .sum();
    assert_eq!(state.occupied(), 0);
    assert_eq!(state.owned_cells(), 0);
    assert!(
        retained <= limits.max_cached_routes,
        "settled failed routes retained {retained} idle cell records"
    );

    let cell = "Account:000001";
    let current = request(&mut state, 2_001, cell);
    assert_ne!(current, first_op.unwrap());
    assert!(on_event(
        &mut state,
        Event::OwnerRead {
            op: first_op.unwrap(),
            now_ms: 0,
            result: Err(Failure::Definite),
        }
    )
    .is_empty());
    assert_eq!(
        state.phase(cell),
        Some(&Phase::ReadingOwner {
            op: current,
            reconciles: 0
        })
    );
    fail(&mut state, 2_001, current);
}

#[test]
fn expired_queue_history_is_reclaimed_and_old_timers_cannot_expire_new_demand() {
    let mut limits = config();
    limits.max_cached_routes = 0;
    limits.max_activations = 1;
    let mut state = State::new("queue", limits);
    let held = request(&mut state, 1, "Account:held");
    let mut timers = Vec::new();
    for id in 2..=12 {
        for effect in on_event(
            &mut state,
            Event::Request {
                request: id,
                cell: format!("Account:{id}"),
            },
        ) {
            if let Effect::ScheduleTimer {
                timer: timer @ Timer::QueuedActivation { .. },
                ..
            } = effect
            {
                timers.push(timer);
            }
        }
    }
    assert_eq!(timers.len(), 11);
    let old = timers[0].clone();
    for timer in timers {
        on_event(
            &mut state,
            Event::TimerFired {
                timer,
                now_ms: 30_000,
                now_mono_ms: 30_000,
            },
        );
    }
    assert_eq!(
        state
            .phase_census()
            .into_iter()
            .map(|(_, n)| n)
            .sum::<usize>(),
        1,
        "expired waiters must not remain as idle history"
    );
    assert_eq!(
        state.phase("Account:held"),
        Some(&Phase::ReadingOwner {
            op: held,
            reconciles: 0
        })
    );
    let effects = on_event(
        &mut state,
        Event::Request {
            request: 13,
            cell: "Account:2".into(),
        },
    );
    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::ScheduleTimer {
            timer: Timer::QueuedActivation { .. },
            ..
        }
    )));
    let stale = on_event(
        &mut state,
        Event::TimerFired {
            timer: old,
            now_ms: 30_000,
            now_mono_ms: 30_000,
        },
    );
    assert!(!stale
        .iter()
        .any(|effect| matches!(effect, Effect::Complete { request: 13, .. })));
    assert_eq!(state.phase("Account:2"), Some(&Phase::WaitingActivation));
}

#[test]
fn cancelled_queued_requests_do_not_leave_idle_routing_history() {
    let mut limits = config();
    limits.max_cached_routes = 0;
    limits.max_activations = 1;
    let mut state = State::new("cancel", limits);
    let held = request(&mut state, 1, "Account:held");
    for id in 2..=12 {
        let cell = format!("Account:{id}");
        on_event(
            &mut state,
            Event::Request {
                request: id,
                cell: cell.clone(),
            },
        );
        assert_eq!(state.phase(&cell), Some(&Phase::WaitingActivation));
        on_event(&mut state, Event::Cancel { request: id });
        assert!(
            state.phase(&cell).is_none(),
            "cancelled waiter {cell} left an idle routing record"
        );
    }
    assert_eq!(state.cached_routes(), 0);
    assert_eq!(
        state.phase("Account:held"),
        Some(&Phase::ReadingOwner {
            op: held,
            reconciles: 0
        })
    );
}

fn sticky_owner() -> State {
    let mut limits = config();
    limits.max_cached_routes = 0;
    limits.ownership_on_evict = OwnershipOnEvict::Sticky;
    let mut state = State::new("owner", limits);
    let cell = "Account:owned";
    let op = request(&mut state, 1, cell);
    on_event(
        &mut state,
        Event::OwnerRead {
            op,
            now_ms: 0,
            result: Ok(Some(OwnerRecord {
                lineage: None,
                node: Some("owner".into()),
                epoch: 7,
                etag: "owner".into(),
            })),
        },
    );
    for _ in 0..4 {
        let event = match state.phase(cell).cloned().unwrap() {
            Phase::Acquiring { op, .. } => Event::OwnerCasCompleted {
                op,
                result: Ok(CasOutcome::Applied),
            },
            Phase::Restoring { op, .. } => Event::RestoreCompleted {
                op,
                result: Ok(RestoreOutcome {
                    restored: true,
                    alarm: None,
                }),
            },
            Phase::Starting { op, .. } => Event::RuntimeStarted {
                op,
                isolate: Some(cellule_logic::isolate::HeapId::new(1)),
                generation: 1,
                result: Ok(()),
            },
            Phase::Publishing { op, .. } => Event::Published { op, result: Ok(()) },
            phase => panic!("unexpected activation phase {phase:?}"),
        };
        on_event(&mut state, event);
        assert_eq!(state.cached_routes(), 0);
    }
    assert_eq!(state.phase(cell), Some(&Phase::Resident { epoch: 8 }));
    state
}

#[test]
fn a_zero_route_cache_retains_authority_for_resident_and_dormant_cells() {
    let mut state = sticky_owner();
    let cell = "Account:owned";
    let observed = state.owned_cell_page(None, 1);
    assert_eq!(observed.items.len(), 1);
    assert_eq!(observed.items[0].scope, cell);
    assert_eq!(observed.items[0].epoch, 8);
    assert_eq!(observed.items[0].phase, "resident");
    assert_eq!(state.owned_cell_page(Some(cell), 100).items.len(), 0);
    assert_eq!(state.owned_cells(), 1);
    on_event(&mut state, Event::ActivityFinished { request: 1 });
    let rejected = on_event(
        &mut state,
        Event::EvictRequestedAtEpoch {
            request: 900,
            cell: cell.into(),
            epoch: 7,
            now_mono_ms: 1,
        },
    );
    assert!(rejected.contains(&Effect::EvictionAdmission {
        request: 900,
        result: Err(cellule_logic::EvictError::Refused(
            cellule_logic::EvictRefusal::EpochChanged
        )),
    }));
    assert_eq!(state.phase(cell), Some(&Phase::Resident { epoch: 8 }));
    let admitted = on_event(
        &mut state,
        Event::EvictRequestedAtEpoch {
            request: 901,
            cell: cell.into(),
            epoch: 8,
            now_mono_ms: 2,
        },
    );
    assert!(admitted.contains(&Effect::EvictionAdmission {
        request: 901,
        result: Ok(cellule_logic::EvictionAdmission::Pending),
    }));
    let Phase::EnsuringDurability { op, .. } = state.phase(cell).cloned().unwrap() else {
        panic!("eviction must prove durability");
    };
    on_event(&mut state, Event::DurabilityChecked { op, result: Ok(()) });
    let Phase::Cleaning { op, .. } = state.phase(cell).cloned().unwrap() else {
        panic!("eviction must stop the runtime");
    };
    let finished = on_event(&mut state, Event::RuntimeStopped { op });
    assert!(finished.contains(&Effect::EvictionFinished {
        request: 901,
        result: Ok(cellule_logic::EvictSuccess::Evicted),
    }));
    assert_eq!(state.phase(cell), Some(&Phase::Dormant { epoch: 8 }));
    assert_eq!(state.movable_cells(), 1);
    for id in 2..=202 {
        let op = request(&mut state, id, &format!("Account:failed-{id}"));
        fail(&mut state, id, op);
    }
    assert_eq!(state.cached_routes(), 0);
    assert_eq!(
        state
            .phase_census()
            .into_iter()
            .map(|(_, n)| n)
            .sum::<usize>(),
        1
    );
    assert_eq!(state.owned_cells(), 1);
    assert_eq!(state.phase(cell), Some(&Phase::Dormant { epoch: 8 }));
}

/// A node with this many idle resident cells.
fn residents(limits: Config, count: u64) -> State {
    let mut state = State::new("owner", limits);
    for request_id in 1..=count {
        let cell = format!("Account:drain-{request_id}");
        let op = request(&mut state, request_id, &cell);
        on_event(
            &mut state,
            Event::OwnerRead {
                op,
                now_ms: 0,
                result: Ok(Some(OwnerRecord {
                    lineage: None,
                    node: Some("owner".into()),
                    epoch: 7,
                    etag: "owner".into(),
                })),
            },
        );
        for _ in 0..4 {
            let event = match state.phase(&cell).cloned().unwrap() {
                Phase::Acquiring { op, .. } => Event::OwnerCasCompleted {
                    op,
                    result: Ok(CasOutcome::Applied),
                },
                Phase::Restoring { op, .. } => Event::RestoreCompleted {
                    op,
                    result: Ok(RestoreOutcome {
                        restored: true,
                        alarm: None,
                    }),
                },
                Phase::Starting { op, .. } => Event::RuntimeStarted {
                    op,
                    isolate: Some(cellule_logic::isolate::HeapId::new(1)),
                    generation: 1,
                    result: Ok(()),
                },
                Phase::Publishing { op, .. } => Event::Published { op, result: Ok(()) },
                phase => panic!("unexpected activation phase {phase:?}"),
            };
            on_event(&mut state, event);
        }
        on_event(
            &mut state,
            Event::ActivityFinished {
                request: request_id,
            },
        );
    }
    state
}

#[test]
fn terminal_adoption_failures_advance_drain_progress_without_counting_stale_replies() {
    let mut limits = config();
    limits.max_releases = 1;
    limits.ownership_on_evict = OwnershipOnEvict::Sticky;
    let mut state = residents(limits, 3);
    let mut effects = on_event(&mut state, Event::ReleaseAll);
    for expected in 1..=3 {
        assert_eq!(state.settled_handoffs(), expected - 1);
        assert!(state.handoffs_in_flight() <= 1);
        loop {
            let next = effects.iter().find_map(|effect| match effect {
                Effect::EnsureDurable { op, .. } => Some(Event::DurabilityChecked {
                    op: *op,
                    result: Ok(()),
                }),
                Effect::StopRuntime { op, .. } => Some(Event::RuntimeStopped { op: *op }),
                Effect::ReleaseOwner { op, .. } => Some(Event::OwnerReleased {
                    op: *op,
                    result: Ok(CasOutcome::Applied),
                }),
                _ => None,
            });
            let Some(next) = next else {
                break;
            };
            effects = on_event(&mut state, next);
            assert_eq!(
                state.settled_handoffs(),
                expected - 1,
                "nonterminal release work was counted as settled"
            );
        }
        let op = effects
            .iter()
            .find_map(|effect| match effect {
                Effect::AdoptReleased { op, .. } => Some(*op),
                _ => None,
            })
            .expect("released cell must await successor adoption");
        assert_eq!(state.adopting(), 1);
        effects = on_event(
            &mut state,
            Event::SuccessorAdopted {
                op,
                result: Err(Failure::Definite),
            },
        );
        assert_eq!(state.settled_handoffs(), expected);
        assert_eq!(
            state.handed_off(),
            0,
            "a failed acknowledgement became a successful adoption"
        );
        on_event(
            &mut state,
            Event::SuccessorAdopted {
                op,
                result: Err(Failure::Definite),
            },
        );
        assert_eq!(
            state.settled_handoffs(),
            expected,
            "stale adoption reply counted twice"
        );
        state.validate().unwrap();
    }
    assert_eq!(state.owned_cells(), 0);
    assert_eq!(state.handoffs_in_flight(), 0);
}

/// What the host reports when this step of a handoff succeeds.
fn done(effect: &Effect) -> Option<Event> {
    Some(match *effect {
        Effect::EnsureDurable { op, .. } => Event::DurabilityChecked { op, result: Ok(()) },
        Effect::StopRuntime { op, .. } => Event::RuntimeStopped { op },
        Effect::ReleaseOwner { op, .. } => Event::OwnerReleased {
            op,
            result: Ok(CasOutcome::Applied),
        },
        Effect::AdoptReleased {
            op, released_epoch, ..
        } => Event::SuccessorAdopted {
            op,
            result: Ok(AdoptedCell {
                node: "peer".into(),
                addr: "peer".into(),
                epoch: released_epoch + 1,
                peer_protocol: 1,
            }),
        },
        _ => return None,
    })
}

/// Finish every handoff, and look at the number in flight after each step.
fn drain(state: &mut State, effects: Vec<Effect>, mut check: impl FnMut(usize)) {
    let mut steps: VecDeque<Event> = effects.iter().filter_map(done).collect();
    while let Some(step) = steps.pop_front() {
        steps.extend(on_event(state, step).iter().filter_map(done));
        check(state.handoffs_in_flight());
    }
    assert_eq!(state.owned_cells(), 0);
}

/// A drain counts a cell until its successor has it. The eviction gives its
/// permit back earlier, and no other cell may take it then.
#[test]
fn a_drain_at_its_ceiling_lets_no_other_cell_leave() {
    let mut limits = config();
    limits.max_releases = 2;
    limits.idle_evict_ms = Some(0);
    let mut state = residents(limits, 5);
    let mut effects = on_event(&mut state, Event::ReleaseAll);
    for _ in ["the final proof", "the stop"] {
        let step = effects.iter().find_map(done).unwrap();
        effects.retain(|effect| done(effect).is_some());
        effects.remove(0);
        effects.splice(0..0, on_event(&mut state, step));
    }
    assert_eq!((state.releasing(), state.evicting()), (1, 1));
    let resident = (1..=5)
        .map(|id| format!("Account:drain-{id}"))
        .find(|cell| matches!(state.phase(cell), Some(Phase::Resident { .. })))
        .unwrap();
    let asked = Event::EvictRequested {
        request: 900,
        cell: resident,
        now_mono_ms: 0,
    };
    let refused = Err(EvictError::Refused(EvictRefusal::ConcurrencyLimit));
    assert_eq!(
        on_event(&mut state, asked),
        [Effect::EvictionAdmission {
            request: 900,
            result: refused
        }]
    );
    drain(&mut state, effects, |handoffs| assert!(handoffs <= 2));
    assert_eq!(state.handed_off(), 5);
}

/// Idle evictions have a limit of their own, so a drain can begin with more
/// cells on their way than it may send at once.
#[test]
fn a_drain_adds_no_handoff_to_an_excess_that_it_inherits() {
    let mut limits = config();
    limits.max_releases = 1;
    limits.idle_evict_ms = Some(0);
    let mut state = residents(limits, 5);
    let load = cellule_logic::pressure::Load {
        resident_cells: 5,
        rss_bytes: 0,
        in_use_bytes: 0,
        cgroup_working_set_bytes: None,
        cgroup_current_bytes: None,
        container_reserved_bytes: 0,
    };
    let sampled = Event::LoadSampled {
        load,
        now_mono_ms: 1,
    };
    let mut effects = on_event(&mut state, sampled);
    assert_eq!(state.handoffs_in_flight(), 4);
    effects.extend(on_event(&mut state, Event::ReleaseAll));
    let mut before = state.handoffs_in_flight();
    assert_eq!(before, 4);
    drain(&mut state, effects, |handoffs| {
        assert!(handoffs <= before.max(1));
        before = handoffs;
    });
}

#[test]
fn missing_owner_lease_requires_recovery_before_claiming() {
    let mut limits = config();
    limits.owner_log_recovery_attempts = 1;
    let mut state = State::new("replacement", limits);
    let op = request(&mut state, 1, "Account:missing-proof");
    let effects = on_event(
        &mut state,
        Event::OwnerRead {
            op,
            now_ms: 0,
            result: Ok(Some(OwnerRecord {
                lineage: None,
                node: Some("missing-leader".into()),
                epoch: 7,
                etag: "original-owner".into(),
            })),
        },
    );
    let op = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::ReadNodeLease { op, .. } => Some(*op),
            _ => None,
        })
        .expect("a foreign owner must read its lease");
    let effects = on_event(
        &mut state,
        Event::NodeLeaseRead {
            op,
            now_ms: 0,
            result: Ok(None),
        },
    );
    let op = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::RecoverNodeLog { op, owner, .. } if owner == "missing-leader" => Some(*op),
            _ => None,
        })
        .expect("missing metadata must not bypass the recovery interlock");
    assert!(matches!(
        state.phase("Account:missing-proof"),
        Some(Phase::RecoveringOwnerLog { .. })
    ));
    state.validate().unwrap();
    let effects = on_event(
        &mut state,
        Event::NodeLogRecovered {
            op,
            result: Err(Failure::Ambiguous),
        },
    );
    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::Complete {
            request: 1,
            result: Err(_),
            ..
        }
    )));
    assert!(matches!(
        state.phase("Account:missing-proof"),
        Some(Phase::Inactive)
    ));
    state.validate().unwrap();
}

#[test]
fn ambiguous_takeover_preserves_the_acquire_reconciliation_bound() {
    for (log_state, transient_recovery_failure) in [
        (None, false),
        (Some(cellule_logic::log_tier::LogState::Sealed), false),
        (Some(cellule_logic::log_tier::LogState::Open), false),
        (Some(cellule_logic::log_tier::LogState::Open), true),
    ] {
        let mut state = State::new("replacement", config());
        let cell = "Account:ambiguous-takeover";
        let op = request(&mut state, 1, cell);
        let owner = OwnerRecord {
            lineage: None,
            node: Some("predecessor".into()),
            epoch: 7,
            etag: "unchanged-owner".into(),
        };
        let mut events = VecDeque::from([Event::OwnerRead {
            op,
            now_ms: 1,
            result: Ok(Some(owner.clone())),
        }]);
        let mut attempts = 0;
        let mut failed_recovery_attempt = None;
        let mut now = 1;
        let mut completed = false;
        while let Some(event) = events.pop_front() {
            for effect in on_event(&mut state, event) {
                match effect {
                    Effect::ReadOwner { op, .. } => events.push_back(Event::OwnerRead {
                        op,
                        now_ms: now,
                        result: Ok(Some(owner.clone())),
                    }),
                    Effect::ReadNodeLease { op, .. } => events.push_back(Event::NodeLeaseRead {
                        op,
                        now_ms: now,
                        result: Ok(Some(NodeLeaseRecord {
                            lineage: None,
                            node: "predecessor".into(),
                            addr: "predecessor:8081".into(),
                            expires_ms: 0,
                            peer_protocol: 1,
                            generation: "prior-generation".into(),
                            log_state,
                            etag: "expired-lease".into(),
                        })),
                    }),
                    Effect::CasOwner { op, .. } => {
                        attempts += 1;
                        assert!(
                            attempts <= cellule_logic::MAX_ACQUIRE_RECONCILES + 1,
                            "unchanged foreign ownership reset the reconciliation budget"
                        );
                        events.push_back(Event::OwnerCasCompleted {
                            op,
                            result: Err(Failure::Ambiguous),
                        });
                    }
                    Effect::RecoverNodeLog { op, .. } => {
                        let result = if transient_recovery_failure
                            && attempts > 0
                            && failed_recovery_attempt != Some(attempts)
                        {
                            failed_recovery_attempt = Some(attempts);
                            Err(Failure::Definite)
                        } else {
                            Ok(())
                        };
                        events.push_back(Event::NodeLogRecovered { op, result });
                    }
                    Effect::ScheduleTimer {
                        timer: timer @ Timer::OwnerLogRecoveryRetry { .. },
                        at_mono_ms,
                    } => {
                        now = at_mono_ms + 1;
                        events.push_back(Event::TimerFired {
                            timer,
                            now_ms: now,
                            now_mono_ms: at_mono_ms,
                        });
                    }
                    Effect::Complete {
                        request: 1, result, ..
                    } => {
                        assert_eq!(result, Err(cellule_logic::RequestError::AcquireFailed));
                        completed = true;
                    }
                    Effect::Restore { .. } => panic!("unproven ownership admitted a writer"),
                    _ => {}
                }
            }
            state.validate().unwrap();
        }
        assert!(completed, "unconfirmed takeover did not settle its request");
        assert_eq!(attempts, cellule_logic::MAX_ACQUIRE_RECONCILES + 1);
        assert_eq!(state.phase(cell), Some(&Phase::Inactive));
    }
}

#[test]
fn an_ambiguous_takeover_readback_retains_the_predecessor_restore() {
    let mut state = State::new("replacement", config());
    let cell = "Account:applied-takeover";
    let op = request(&mut state, 1, cell);
    let effects = on_event(
        &mut state,
        Event::OwnerRead {
            op,
            now_ms: 1,
            result: Ok(Some(OwnerRecord {
                lineage: None,
                node: Some("predecessor".into()),
                epoch: 7,
                etag: "prior-owner".into(),
            })),
        },
    );
    let op = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::ReadNodeLease { op, .. } => Some(*op),
            _ => None,
        })
        .unwrap();
    let effects = on_event(
        &mut state,
        Event::NodeLeaseRead {
            op,
            now_ms: 1,
            result: Ok(Some(NodeLeaseRecord {
                lineage: None,
                node: "predecessor".into(),
                addr: "predecessor:8081".into(),
                expires_ms: 0,
                peer_protocol: 1,
                generation: "prior-generation".into(),
                log_state: Some(cellule_logic::log_tier::LogState::Sealed),
                etag: "expired-lease".into(),
            })),
        },
    );
    let op = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::CasOwner { op, epoch: 8, .. } => Some(*op),
            _ => None,
        })
        .unwrap();
    let effects = on_event(
        &mut state,
        Event::OwnerCasCompleted {
            op,
            result: Err(Failure::Ambiguous),
        },
    );
    let op = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::ReadOwner { op, .. } => Some(*op),
            _ => None,
        })
        .unwrap();
    let effects = on_event(
        &mut state,
        Event::OwnerRead {
            op,
            now_ms: 1,
            result: Ok(Some(OwnerRecord {
                lineage: None,
                node: Some("replacement".into()),
                epoch: 8,
                etag: "applied-owner".into(),
            })),
        },
    );
    assert!(effects.iter().any(|effect|matches!(effect, Effect::Restore { spec, .. }
        if spec.epoch == 8 && !spec.fresh && spec.took_over && spec.prior.as_deref() == Some("predecessor"))));
    assert!(!effects
        .iter()
        .any(|effect| matches!(effect, Effect::CasOwner { .. } | Effect::Complete { .. })));
    state.validate().unwrap();
}

#[test]
fn a_reused_node_name_cannot_route_or_claim_another_lineage() {
    for expires_ms in [0, 100_000] {
        let mut state = State::new("replacement", config());
        let op = request(&mut state, 1, "Account:old-lineage");
        let effects = on_event(
            &mut state,
            Event::OwnerRead {
                op,
                now_ms: 1,
                result: Ok(Some(OwnerRecord {
                    node: Some("replacement".into()),
                    lineage: Some("old".into()),
                    epoch: 7,
                    etag: "owner".into(),
                })),
            },
        );
        let op = effects
            .iter()
            .find_map(|effect| match effect {
                Effect::ReadNodeLease { op, .. } => Some(*op),
                _ => None,
            })
            .expect("a reused name must check durable lineage before claiming");
        let effects = on_event(
            &mut state,
            Event::NodeLeaseRead {
                op,
                now_ms: 1,
                result: Ok(Some(NodeLeaseRecord {
                    node: "replacement".into(),
                    lineage: Some("fresh".into()),
                    addr: "replacement:8080".into(),
                    expires_ms,
                    peer_protocol: 1,
                    generation: "new-process".into(),
                    log_state: None,
                    etag: "lease".into(),
                })),
            },
        );
        assert!(effects.iter().any(|effect| matches!(
            effect,
            Effect::Complete {
                request: 1,
                result: Err(_),
                ..
            }
        )));
        assert!(!effects.iter().any(|effect| matches!(
            effect,
            Effect::CasOwner { .. } | Effect::Restore { .. } | Effect::RecoverNodeLog { .. }
        )));
        state.validate().unwrap();
        let op = request(&mut state, 2, "Account:old-lineage");
        let effects = on_event(
            &mut state,
            Event::OwnerRead {
                op,
                now_ms: 2,
                result: Ok(Some(OwnerRecord {
                    node: Some("replacement".into()),
                    lineage: Some("old".into()),
                    epoch: 8,
                    etag: "restored-owner".into(),
                })),
            },
        );
        assert!(
            effects
                .iter()
                .any(|effect| matches!(effect, Effect::ReadNodeLease { .. })),
            "a mismatched lineage stayed cached instead of rereading restored metadata"
        );
        state.validate().unwrap();
    }
}

#[test]
fn a_preserved_lineage_keeps_same_name_activation_available() {
    let mut state = State::new_with_lineage("replacement", config(), Some("retained".into()));
    let op = request(&mut state, 1, "Account:retained-lineage");
    let effects = on_event(
        &mut state,
        Event::OwnerRead {
            op,
            now_ms: 0,
            result: Ok(Some(OwnerRecord {
                node: Some("replacement".into()),
                lineage: Some("retained".into()),
                epoch: 7,
                etag: "owner".into(),
            })),
        },
    );
    assert!(effects
        .iter()
        .any(|effect| matches!(effect, Effect::CasOwner { epoch: 8, .. })));
    assert!(!effects.iter().any(|effect| matches!(
        effect,
        Effect::ReadNodeLease { .. } | Effect::RecoverNodeLog { .. }
    )));
    state.validate().unwrap();
}

fn native_lookup(state: &mut State, request: u64, cell: &str, handoff: bool) -> Vec<Effect> {
    let effects = on_event(
        state,
        Event::NativeSandboxRequestAt {
            request,
            cell: cell.into(),
            capacity_handoff: handoff,
            available: 0,
            now_mono_ms: 300,
        },
    );
    let op = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::ReadOwner { op, .. } => Some(*op),
            _ => None,
        })
        .expect("read ownership before placement");
    on_event(
        state,
        Event::OwnerRead {
            op,
            now_ms: 300,
            result: Ok(None),
        },
    )
}

fn service_request(has_engine: bool, capacity_handoff: bool) -> Event {
    Event::NativeSandboxServiceAt {
        request: 10,
        cell: "Sandbox:cleanup".into(),
        capacity_handoff,
        has_engine,
        now_mono_ms: 300,
    }
}

#[test]
fn native_cleanup_requires_an_engine_after_sealed_or_recovered_owner_loss() {
    for (missing, with_runner) in [(false, true), (true, true), (true, false)] {
        let mut state = capacity_fixture_slots(8, 4);
        let effects = on_event(&mut state, service_request(false, false));
        let [Effect::ReadOwner { op, .. }, ..] = effects.as_slice() else {
            panic!("expected ownership lookup: {effects:?}");
        };
        let effects = on_event(
            &mut state,
            Event::OwnerRead {
                op: *op,
                now_ms: 300,
                result: Ok(Some(OwnerRecord {
                    node: Some("lost".into()),
                    lineage: None,
                    epoch: 7,
                    etag: "owner".into(),
                })),
            },
        );
        let [Effect::ReadNodeLease { op, .. }, ..] = effects.as_slice() else {
            panic!("expected lease lookup: {effects:?}");
        };
        let mut effects = on_event(
            &mut state,
            Event::NodeLeaseRead {
                op: *op,
                now_ms: 300,
                result: Ok((!missing).then(|| NodeLeaseRecord {
                    node: "lost".into(),
                    lineage: None,
                    addr: "lost:8081".into(),
                    expires_ms: 100,
                    peer_protocol: 1,
                    generation: "generation".into(),
                    log_state: None,
                    etag: "lease".into(),
                })),
            },
        );
        if missing {
            let [Effect::RecoverNodeLog { op, .. }, ..] = effects.as_slice() else {
                panic!("must recover missing owner's log before placement: {effects:?}");
            };
            effects = on_event(
                &mut state,
                Event::NodeLogRecovered {
                    op: *op,
                    result: Ok(()),
                },
            );
        }
        let [Effect::ReadCapacityPeers { op, .. }, ..] = effects.as_slice() else {
            panic!("controller must not acquire the orphan: {effects:?}");
        };
        let mut full = capacity_peer(200);
        full.node = "runner".into();
        full.native_container_slots = Some([("Sandbox".into(), 0)].into());
        let mut controller = capacity_peer(200);
        controller.resident_cells = 0;
        controller.native_container_slots = Some(Default::default());
        let mut peers = vec![controller];
        if with_runner {
            peers.push(full);
        }
        let effects = on_event(
            &mut state,
            Event::CapacityPeersRead {
                op: *op,
                now_ms: 300,
                result: Ok(peers),
            },
        );
        let [Effect::Complete {
            request: 10,
            result,
        }, ..] = effects.as_slice()
        else {
            panic!("expected routing decision without local claim: {effects:?}");
        };
        if with_runner {
            assert!(matches!(result, Ok(Route::Remote { node, epoch: 0, .. }) if node == "runner"));
        } else {
            assert_eq!(result, &Err(cellule_logic::RequestError::CapacityExhausted));
            assert_eq!(state.phase("Sandbox:cleanup"), Some(&Phase::Inactive));
        }
        state.validate().unwrap();
    }
}

#[test]
fn native_cleanup_handoff_rechecks_engine_even_when_a_start_is_waiting() {
    for has_engine in [false, true] {
        let mut state = capacity_fixture_slots(8, 4);
        let effects = on_event(
            &mut state,
            Event::NativeSandboxRequestAt {
                request: 11,
                cell: "Sandbox:cleanup".into(),
                capacity_handoff: true,
                available: 0,
                now_mono_ms: 300,
            },
        );
        let [Effect::ReadOwner { op, .. }, ..] = effects.as_slice() else {
            panic!("expected ownership lookup: {effects:?}");
        };
        on_event(&mut state, service_request(has_engine, true));
        let effects = on_event(
            &mut state,
            Event::OwnerRead {
                op: *op,
                now_ms: 300,
                result: Ok(None),
            },
        );
        assert_eq!(
            effects.iter().any(|e| matches!(e, Effect::CasOwner { .. })),
            has_engine
        );
        if !has_engine {
            assert_eq!(
                effects
                    .iter()
                    .filter(|e| matches!(
                        e,
                        Effect::Complete {
                            result: Err(cellule_logic::RequestError::CapacityExhausted),
                            ..
                        }
                    ))
                    .count(),
                2
            );
        }
        state.validate().unwrap();
    }
}

/// The executor refuses to claim a permanently retired cell, except to accept
/// a handover, because that claim runs nothing here.
#[test]
fn only_a_handover_without_live_demand_claims_a_cell_to_leave_it_dormant() {
    let cell = "Account:released";
    let handover = Event::HandoffRequestAt {
        request: 1,
        cell: cell.into(),
        now_ms: 0,
        now_mono_ms: 0,
    };
    let demand = Event::Request {
        request: 2,
        cell: cell.into(),
    };
    for (events, expected) in [
        (vec![handover.clone()], true),
        (vec![demand.clone()], false),
        (vec![handover, demand], false),
    ] {
        let mut state = State::new("successor", config());
        let effects: Vec<_> = events
            .iter()
            .flat_map(|event| on_event(&mut state, event.clone()))
            .collect();
        let op = effects
            .iter()
            .find_map(|effect| match effect {
                Effect::ReadOwner { op, .. } => Some(*op),
                _ => None,
            })
            .expect("a released cell must read ownership");
        let effects = on_event(
            &mut state,
            Event::OwnerRead {
                op,
                now_ms: 0,
                result: Ok(Some(OwnerRecord {
                    lineage: None,
                    node: None,
                    epoch: 7,
                    etag: "released".into(),
                })),
            },
        );
        let dormant = effects.iter().find_map(|effect| match effect {
            Effect::CasOwner { dormant, .. } => Some(*dormant),
            _ => None,
        });
        assert_eq!(dormant, Some(expected), "{events:?}");
        state.validate().unwrap();
    }
}

#[test]
fn native_placement_uses_class_slots_and_reserves_each_advisory_sample() {
    let mut state = capacity_fixture_slots(8, 4);
    let mut room = capacity_peer(200);
    room.node = "room".into();
    room.native_container_slots = Some([("Sandbox".into(), 2)].into());
    let mut full = capacity_peer(200);
    full.node = "full".into();
    full.native_container_slots = Some([("Sandbox".into(), 0)].into());
    full.resident_cells = 0;
    let mut wrong_class = capacity_peer(200);
    wrong_class.native_container_slots = Some([("Other".into(), 10)].into());
    let mut draining = room.clone();
    draining.node = "draining".into();
    draining.draining = true;
    for index in 0..3 {
        let effects = native_lookup(&mut state, 10 + index, &format!("Sandbox:{index}"), false);
        let op = effects
            .iter()
            .find_map(|effect| match effect {
                Effect::ReadCapacityPeers { op, .. } => Some(*op),
                _ => None,
            })
            .expect("container exhaustion consults peers even with free cell slots");
        let effects = on_event(
            &mut state,
            Event::CapacityPeersRead {
                op,
                now_ms: 300,
                result: Ok(vec![
                    capacity_peer(200),
                    full.clone(),
                    wrong_class.clone(),
                    draining.clone(),
                    room.clone(),
                ]),
            },
        );
        if index < 2 {
            assert!(effects.iter().any(|effect|matches!(effect,Effect::Complete {result:Ok(Route::Remote {node,..}),..} if node=="room")));
        } else {
            assert!(effects.iter().any(|effect| matches!(
                effect,
                Effect::Complete {
                    result: Err(cellule_logic::RequestError::CapacityExhausted),
                    ..
                }
            )));
            assert!(!effects
                .iter()
                .any(|effect| matches!(effect, Effect::CasOwner { .. })));
        }
        state.validate().unwrap();
    }
    // Cleanup is ordinary demand, so it can acquire an execution identity on a
    // full Engine and prove resource absence without needing a creation slot.
    let op = request(&mut state, 20, "Sandbox:cleanup");
    let effects = on_event(
        &mut state,
        Event::OwnerRead {
            op,
            now_ms: 300,
            result: Ok(None),
        },
    );
    assert!(effects
        .iter()
        .any(|effect| matches!(effect, Effect::CasOwner { .. })));
}

#[test]
fn native_capacity_handoff_refuses_before_claim_and_cleanup_can_join_a_start() {
    let mut state = capacity_fixture_slots(8, 4);
    let effects = native_lookup(&mut state, 10, "Sandbox:full", true);
    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::Complete {
            request: 10,
            result: Err(cellule_logic::RequestError::CapacityExhausted)
        }
    )));
    assert!(!effects.iter().any(|effect| matches!(
        effect,
        Effect::CasOwner { .. } | Effect::ReadCapacityPeers { .. }
    )));
    let effects = on_event(
        &mut state,
        Event::NativeSandboxRequestAt {
            request: 11,
            cell: "Sandbox:joined".into(),
            capacity_handoff: false,
            available: 0,
            now_mono_ms: 300,
        },
    );
    let op = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::ReadOwner { op, .. } => Some(*op),
            _ => None,
        })
        .unwrap();
    on_event(
        &mut state,
        Event::RequestAt {
            request: 12,
            cell: "Sandbox:joined".into(),
            now_mono_ms: 300,
        },
    );
    let effects = on_event(
        &mut state,
        Event::OwnerRead {
            op,
            now_ms: 300,
            result: Ok(None),
        },
    );
    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::CasOwner { .. })),
        "creation capacity must not strand cleanup"
    );
    state.validate().unwrap();
}

#[test]
fn hot_owner_transfers_only_with_independent_headroom_and_respects_pins() {
    use cellule_logic::rebalance::{surplus, Decision::*, Observations, Planner, Pressure};
    let mut peers = [capacity_peer(1000), capacity_peer(1000)];
    peers[0].node = "hot".into();
    for p in &mut peers {
        p.owned_cells = Some(10);
        p.expires_ms = 200000;
    }
    let sample = Pressure {
        observed_ms: 1000,
        cpu: 9200,
        queue: 0,
        memory: 0,
        disk: 0,
        follower: 0,
        movable: 9,
        cooldown_until_ms: 0,
    };
    let mut load = Observations::from([
        ("hot".into(), sample),
        (
            "peer".into(),
            Pressure {
                cpu: 1200,
                ..sample
            },
        ),
    ]);
    let mut planner = Planner::default();
    let decide = |planner: &mut Planner,
                  peers: &[cellule_logic::CapacityPeer],
                  load: &Observations,
                  t| planner.plan(peers, load, "hot", t, 15000, 32);
    assert_eq!(surplus(&peers, "hot", 1000, 15000, 0, 32), None);
    for t in [1000, 6000, 11000] {
        assert_eq!(
            decide(&mut planner, &peers, &load, t),
            Recommend("peer".into(), 8000)
        );
    }
    peers[1].rebalance_paused = true;
    assert_eq!(decide(&mut planner, &peers, &load, 11000), Hold);
    peers[1].rebalance_paused = false;
    load.get_mut("hot").unwrap().movable = 0;
    assert_eq!(decide(&mut planner, &peers, &load, 11000), Pinned(8000));
    load.get_mut("hot").unwrap().movable = 9;
    load.get_mut("peer").unwrap().disk = 8300;
    assert_eq!(decide(&mut planner, &peers, &load, 11000), Hold);
    load.get_mut("peer").unwrap().disk = 0;
    for t in [20000, 25000, 30000, 35000] {
        for p in &mut peers {
            p.sampled_ms = t;
        }
        if t == 20000 {
            assert_eq!(decide(&mut planner, &peers, &load, t), Hold);
        }
        for p in load.values_mut() {
            p.observed_ms = t;
        }
        let expected = match t {
            30000 => Transfer("peer".into(), 8000),
            35000 => Hold,
            _ => Recommend("peer".into(), 8000),
        };
        assert_eq!(decide(&mut planner, &peers, &load, t), expected);
    }
    peers[0].owned_cells = Some(20);
    assert_eq!(
        decide(&mut Planner::default(), &peers, &Observations::new(), 35000),
        Weighted(4)
    );

    let mut state = sticky_owner();
    assert_eq!(state.movable_cells(), 0);
    assert!(on_event(&mut state, Event::Rebalance { cells: 1 }).is_empty());
    on_event(&mut state, Event::ActivityFinished { request: 1 });
    let cell = "Account:owned";
    on_event(
        &mut state,
        Event::EvictRequestedAtEpoch {
            request: 901,
            cell: cell.into(),
            epoch: 8,
            now_mono_ms: 2,
        },
    );
    let Phase::EnsuringDurability { op, .. } = state.phase(cell).cloned().unwrap() else {
        panic!()
    };
    on_event(&mut state, Event::DurabilityChecked { op, result: Ok(()) });
    let Phase::Cleaning { op, .. } = state.phase(cell).cloned().unwrap() else {
        panic!()
    };
    on_event(
        &mut state,
        Event::AlarmObserved {
            cell: cell.into(),
            alarm: cellule_logic::wake::AlarmSnapshot::without_wake(Some(900)),
            covered: true,
            now_ms: 10,
            now_mono_ms: 10,
        },
    );
    on_event(&mut state, Event::RuntimeStopped { op });
    assert_eq!(state.phase(cell), Some(&Phase::Dormant { epoch: 8 }));
    assert_eq!(state.movable_cells(), 0);
    assert!(on_event(&mut state, Event::Rebalance { cells: 1 }).is_empty());
}

#[test]
fn advisory_refresh_requires_a_due_cached_peer_and_preserves_the_lease_pin() {
    let mut peer = Peer::new();
    peer.resolve("Account:a", 0, 10_000, "first");
    let mut hint = |owner: &str, now_ms| {
        on_event(
            &mut peer.state,
            Event::PeerLeaseHint {
                owner: owner.into(),
                now_ms,
                now_mono_ms: now_ms,
            },
        )
    };
    assert!(hint("unknown", 4_000).is_empty());
    assert!(hint("peer", 4_999).is_empty());
    let due = hint("peer", 5_000);
    assert!(
        matches!(due.as_slice(), [Effect::RefreshNodeLease {owner, addr, generation, lineage, ..}]
        if owner == "peer" && addr == "peer:8081" && generation == "first" && lineage.as_deref() == Some("disk"))
    );
    assert!(hint("peer", 5_001).is_empty());
    assert!(hint("peer", 10_001).is_empty());
    peer.state.validate().unwrap();
}
