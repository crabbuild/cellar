// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Authenticate occupancy/boots and run the bounded pure required-repair choice.
use super::*;
use crate::application::consensus::RaftCells;
use crate::raft::fleet_catalog::deadline::Deadline;
use crate::raft::host::RaftPeerFleetMembershipObservation;
use crate::raft::hosting::RaftCellsOperator;
use crate::raft::member_state::{JoiningMember, RepairPlan};
use cellule_logic::consensus::ProposalId;
use cellule_logic::raft_fleet::{
    select_isolated_repair, IsolatedRepairView, LedgerPolicy, LedgerSnapshot, PhysicalSample,
    TopologyNode, TopologyPolicy,
};
use cellule_logic::raft_placement::PlacedMember;
use std::collections::BTreeSet;

pub(in super::super) struct Planning<'a, 'd> {
    pub catalog: &'a FleetCatalog,
    pub cut: &'a FleetSnapshot,
    pub context: &'a FleetIsolatedRepairContext,
    pub group: &'a Group,
    pub observer: &'a RaftCells,
    pub identity: FleetRequestIdentity,
    pub deadline: &'a Deadline<'d>,
    pub source: RaftPeerFleetMembershipObservation,
    pub source_started: u64,
    pub pass: u32,
}

impl Planning<'_, '_> {
    pub async fn plan(self, inputs: &FleetIsolatedRepairInputs) -> Result<Selected> {
        let Self {
            catalog,
            cut,
            context,
            group,
            observer,
            identity,
            deadline,
            source: sample,
            source_started,
            pass,
        } = self;
        catalog.require_resource_age(source_started)?;
        if inputs.nodes.is_empty()
            || inputs.nodes.len() >= cellule_logic::raft_fleet::MAX_FLEET_NODES
            || inputs.namespaces.len() > 64
        {
            return Err(FleetCatalogError::Limit);
        }
        if inputs.policy.revision == 0 || !(1..=50_000_000).contains(&inputs.policy.max_work) {
            return Err(FleetCatalogError::Invalid("isolated repair policy"));
        }
        let bounds = &inputs.history;
        if bounds.group != context.group
            || bounds.resident.engine_slots != 1
            || bounds.peak.engine_slots != 1
            || bounds.resident.memory_bytes == 0
            || bounds.resident.durable_bytes == 0
            || bounds.peak.high_water(bounds.resident) != bounds.peak
        {
            return Err(FleetCatalogError::Invalid("isolated repair history bounds"));
        }
        let rows = catalog
            .run(deadline.remaining()?, async {
                if catalog.inner.current().await?.token != cut.token {
                    return Err(FleetCatalogError::Conflict);
                }
                let book = catalog.resource_book(cut).await?;
                if book.rows.len() >= MAX_MOVES {
                    return Err(FleetCatalogError::Resource(
                        cellule_logic::raft_fleet::LedgerError::MovementLimit,
                    ));
                }
                let rows = catalog.resource_rows(cut, &book).await?;
                catalog.check_resource_permits(cut, &rows).await?;
                let key = group
                    .history
                    .binding()
                    .key()
                    .map_err(|_| FleetCatalogError::Corrupt("isolated repair binding"))?;
                if rows.iter().any(|r| r.request.group == key) {
                    return Err(FleetCatalogError::Topology(
                        cellule_logic::raft_fleet::TopologyError::UnsettledMovement,
                    ));
                }
                Ok(rows)
            })
            .await?;
        let failed = NodeId::new(context.failed_boot.node)
            .map_err(|_| FleetCatalogError::Invalid("isolated repair node"))?;
        // Managed startup binds the complete declared namespace/class/schema
        // set to this digest. Equality to a proven serving source is a
        // conservative capability witness; unknown supersets are ineligible.
        let source_capabilities = sample
            .node()
            .current_enrollment
            .as_ref()
            .ok_or(FleetCatalogError::Unconfirmed)?
            .capability_digest;
        let (failed_host, voters) = catalog
            .run(deadline.remaining()?, async {
                if catalog.inner.current().await?.token != cut.token {
                    return Err(FleetCatalogError::Conflict);
                }
                let old = catalog.host_from_record(cut, failed).await?;
                let proof = catalog.confirm_node_isolation(cut, &old.record).await?;
                if proof.boot != context.failed_boot {
                    return Err(FleetCatalogError::Conflict);
                }
                let mut voters = Vec::new();
                for (node, member) in &group.voters {
                    let host = catalog.host_from_record(cut, *node).await?;
                    voters.push(PlacedMember {
                        member: *member,
                        node: *node,
                        disk: host.disk(),
                    });
                }
                Ok((hex::encode(old.physical_host().bytes()), voters))
            })
            .await?;
        let placement = catalog
            .placement_topology_operation(cut, deadline.remaining()?)
            .await?;
        let mut ids = BTreeSet::new();
        let mut occupied = group.voters.keys().copied().collect::<BTreeSet<_>>();
        let mut nodes = Vec::new();
        for input in &inputs.nodes {
            input.attestation.validate()?;
            let node = NodeId::new(input.attestation.boot.node)
                .map_err(|_| FleetCatalogError::Invalid("isolated repair input node"))?;
            if node == failed || !ids.insert(node) {
                return Err(FleetCatalogError::Invalid(
                    "isolated repair duplicate or failed node",
                ));
            }
        }
        let rows = &rows;
        let placement = &placement;
        let mut candidates: Vec<_> = inputs
            .nodes
            .iter()
            .map(|input| {
                NodeId::new(input.attestation.boot.node)
                    .map(|id| (id, input))
                    .map_err(|_| FleetCatalogError::Invalid("isolated repair input node"))
            })
            .collect::<Result<_>>()?;
        if candidates.len() > 64 {
            let digest = crate::raft::physical_inventory::group_digest(&context.group);
            let seed = u16::from_be_bytes([digest[0], digest[1]]);
            window(&mut candidates, &occupied, seed, pass);
        }
        for batch in candidates.chunks(super::super::topology::probe_width(inputs.nodes.len())) {
            let responses = catalog
                .run(deadline.remaining()?, async {
                    if catalog.inner.current().await?.token != cut.token {
                        return Err(FleetCatalogError::Conflict);
                    }
                    let qualified = futures_util::future::try_join_all(batch.iter().copied().map(
                        |(node, input)| async move {
                            let host = catalog.host_from(cut, node).await?;
                            let capacity = catalog.capacity_from(cut, node).await?;
                            if capacity.attestation().boot != input.attestation.boot
                                || capacity.attestation().profile_revision
                                    != input.attestation.profile_revision
                            {
                                return Err(FleetCatalogError::Conflict);
                            }
                            Ok((input, node, host, capacity))
                        },
                    ))
                    .await?;
                    Ok(futures_util::future::join_all(qualified.into_iter().map(
                        |(input, node, host, capacity)| async move {
                            let physical = match RaftCellsOperator::new(observer)
                                .inspect_peer_physical_inventory(
                                    node,
                                    cut.revision(),
                                    deadline.remaining()?.min(Duration::from_millis(500)),
                                )
                                .await
                            {
                                Ok(p) => p,
                                Err(crate::raft::inspection::InspectionError::Overloaded) => {
                                    return Err(FleetCatalogError::Overloaded)
                                }
                                Err(error) if group.voters.contains_key(&node) => {
                                    return Err(FleetCatalogError::Observation(error))
                                }
                                Err(_) => return Ok(None),
                            };
                            super::super::super::capacity::check_observation(
                                &host,
                                capacity.attestation(),
                                &physical,
                            )?;
                            let inventory = physical
                                .inventory
                                .as_ref()
                                .ok_or(FleetCatalogError::InventoryIncomplete)?;
                            let present = inventory.group_history(&context.group).is_some();
                            let observed_ms = catalog
                                .resource_now()?
                                .checked_sub(physical.sample_age_ms)
                                .ok_or(FleetCatalogError::Unconfirmed)?;
                            catalog.require_resource_age(observed_ms)?;
                            let view = &physical.view;
                            let qualified = capacity.attestation();
                            let runtime = &view.startup_bounds;
                            if bounds.peak.durable_bytes < view.node.profile.bytes_per_group {
                                return Err(FleetCatalogError::Invalid(
                                    "isolated repair learner byte bound",
                                ));
                            }
                            let charged = catalog
                                .charged_resource_inputs(
                                    cut,
                                    &input.attestation,
                                    qualified,
                                    view,
                                    rows,
                                )
                                .await?;
                            if let Some(initializing) = inventory.initializing() {
                                let mut attributed = false;
                                for reservation in &charged.reservations {
                                    attributed |= crate::raft::physical_inventory::group_digest(
                                        &reservation.group,
                                    ) == initializing;
                                }
                                if !attributed {
                                    if group.voters.contains_key(&node) {
                                        return Err(FleetCatalogError::InventoryIncomplete);
                                    }
                                    return Ok(None);
                                }
                            }
                            let scope = charged.scope;
                            let pending = charged.reservations.len();
                            Ok(Some((
                                node,
                                present,
                                TopologyNode {
                                    ledger: LedgerSnapshot {
                                        scope,
                                        policy: LedgerPolicy {
                                            capacity: Resources {
                                                engine_slots: u64::from(
                                                    qualified
                                                        .engine_slots
                                                        .min(view.node.profile.group_capacity)
                                                        .min(runtime.host_groups)
                                                        .min(runtime.consensus_groups)
                                                        .min(runtime.engine_groups),
                                                ),
                                                durable_bytes: qualified
                                                    .durable_bytes
                                                    .min(view.node.profile.byte_capacity),
                                                memory_bytes: qualified.memory_bytes,
                                            },
                                            reserve: input.reserve.resources(),
                                            max_active_moves: MAX_MOVES as u32,
                                            max_sample_age_ms: MAX_SAMPLE_AGE_MS,
                                        },
                                        sample: PhysicalSample {
                                            scope,
                                            sequence: cut.revision(),
                                            observed_ms,
                                            physical: charged.admission_usage(),
                                        },
                                        reservations: charged.reservations,
                                        complete: true,
                                    },
                                    host: hex::encode(host.physical_host().bytes()),
                                    region: view.node.profile.region.clone(),
                                    zone: view.node.profile.zone.clone(),
                                    keep: placement.as_ref().is_none_or(|p| p.keep.contains(&node)),
                                    receives_replicas: host.capability_digest()
                                        == source_capabilities
                                        && host.eligibility().receive_replicas
                                        && capacity.receive_replicas()
                                        && inventory.initializing().is_none()
                                        && super::super::admission::registration_room(
                                            view, pending,
                                        )?
                                        && !view.node.profile.draining,
                                },
                            )))
                        },
                    ))
                    .await)
                })
                .await?;
            for response in responses {
                if let Some((node, present, model)) = response? {
                    if present {
                        occupied.insert(node);
                    }
                    nodes.push(model);
                }
            }
        }
        let policy = placement
            .as_ref()
            .map(|p| p.policy.clone())
            .unwrap_or_else(|| inputs.policy.clone());
        let view = IsolatedRepairView {
            scope: context.group,
            revision: sample.membership().membership_revision(),
            high_water: sample.membership().member_high_water(),
            voters: voters
                .try_into()
                .map_err(|_| FleetCatalogError::InventoryIncomplete)?,
            failed,
            failed_host,
            occupied: occupied.into_iter().collect(),
            peak: bounds.peak.resources(),
        };
        let plan = select_isolated_repair(
            &view,
            &nodes,
            TopologyPolicy {
                revision: policy.revision,
                distinct_hosts: cut.replica_separation() == FleetReplicaSeparation::PhysicalHosts,
                distinct_zones: policy.distinct_zones,
                distinct_regions: policy.distinct_regions,
                max_work: policy.max_work,
            },
            catalog.resource_now()?,
        )
        .map_err(FleetCatalogError::Topology)?;
        let attestation = inputs
            .nodes
            .iter()
            .find(|i| i.attestation.boot.node == plan.replacement.node.bytes())
            .ok_or(FleetCatalogError::InventoryIncomplete)?
            .attestation
            .clone();
        catalog.require_resource_age(source_started)?;
        let mut digest = sha2::Sha256::new();
        use sha2::Digest;
        digest.update(b"cellule-isolated-repair-plan-1");
        digest.update(identity.id);
        let id: [u8; 32] = digest.finalize().into();
        let reserve = inputs
            .nodes
            .iter()
            .find(|i| i.attestation.boot.node == plan.replacement.node.bytes())
            .ok_or(FleetCatalogError::InventoryIncomplete)?
            .reserve;
        Ok(Selected {
            reserve,
            request: FleetMovementRequest {
                resources: FleetResourceRequest {
                    identity,
                    group: context.group,
                    attestation,
                    peak: bounds.peak,
                },
                source: sample.membership().replica().node,
                plan: RepairPlan {
                    id: ProposalId::new(id[..16].try_into().map_err(|_| FleetCatalogError::Limit)?)
                        .map_err(|_| FleetCatalogError::Limit)?,
                    policy_revision: plan.policy_revision,
                    expected_revision: plan.expected_revision,
                    obsolete: plan.obsolete,
                    replacement: JoiningMember {
                        member: plan.replacement.member,
                        node: plan.replacement.node,
                        disk: plan.replacement.disk,
                    },
                },
            },
        })
    }
}

// Each unsuccessful complete pass advances a deterministic window. Survivors
// always participate. Unsampled spares can neither win nor supply capacity.
fn window<T>(rows: &mut Vec<(NodeId, T)>, voters: &BTreeSet<NodeId>, seed: u16, pass: u32) {
    const WIDTH: usize = 32;
    rows.sort_unstable_by_key(|(id, _)| (!voters.contains(id), *id));
    let fixed = rows.partition_point(|(id, _)| voters.contains(id));
    let spares = &mut rows[fixed..];
    if spares.len() > WIDTH {
        let start = (usize::from(seed) + (pass as usize % spares.len()) * WIDTH) % spares.len();
        spares.rotate_left(start);
        rows.truncate(fixed + WIDTH);
    }
}

#[test]
fn repair_windows_cover_a_thousand_nodes_and_preserve_survivors() {
    let roster: Vec<_> = (1..=999u128)
        .map(|n| (NodeId::new(n.to_be_bytes()).unwrap(), ()))
        .collect();
    let voters = BTreeSet::from([roster[7].0, roster[998].0]);
    let mut visited = BTreeSet::new();
    for pass in 0..32 {
        let mut rows = roster.clone();
        if pass % 2 == 0 {
            rows.reverse();
        }
        window(&mut rows, &voters, 177, pass);
        assert_eq!(rows.len(), 34);
        for id in &voters {
            assert!(rows.iter().any(|(n, _)| n == id));
        }
        visited.extend(rows.into_iter().map(|(n, _)| n));
    }
    assert_eq!(visited.len(), 999);
}
