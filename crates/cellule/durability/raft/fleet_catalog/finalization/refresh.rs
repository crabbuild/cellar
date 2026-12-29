// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Renew every live quorum proof after archive replay. Each bounded page
//! separates catalog turns from RPCs, which may need their own catalog turns.
use super::*;
use crate::raft::{
    fleet_inspection_wire::{History, RESPONSE_BYTES},
    fleet_quorum_batch::{FleetQuorumCheck, Target, MAX_CHECKS},
    host::RaftPeerFleetMembershipObservation,
    member_state::{FleetMembershipPermit, FleetMembershipStatus},
};
use cellule_logic::consensus::MemberId;
use futures_util::{future::try_join_all, stream, StreamExt, TryStreamExt};
use std::collections::{BTreeMap, BTreeSet};

const REPLICAS: usize = 3;
const MAX_IN_FLIGHT: usize = 64;

struct Live {
    fixed: receipts::Publication,
    voters: BTreeSet<MemberId>,
    survivors: [receipts::Survivor; REPLICAS],
    latest: Option<FleetMembershipPermit>,
    authorization: FleetGroupAuthorization,
}

async fn prepare_page(
    verification: &FleetEvacuationVerification,
    candidate: &Candidate,
    rows: &[FleetEntry],
) -> Result<Vec<Live>> {
    let catalog = &verification.catalog;
    let snapshot = &verification.snapshot;
    let entries = try_join_all(
        rows.iter()
            .map(|row| Box::pin(candidate.scanned_entry(catalog, &row.key, &row.value))),
    )
    .await?;
    let keys = rows.iter().map(|row| row.key.as_str()).collect::<Vec<_>>();
    let histories = catalog.pinned_histories(snapshot, &keys).await?;
    let live_keys = keys
        .iter()
        .zip(&entries)
        .filter_map(|(key, entry)| matches!(entry.evidence, Evidence::Live(_)).then_some(*key))
        .collect::<Vec<_>>();
    let permits = catalog
        .inner
        .lookup_many(
            snapshot.head.tables[FleetTable::Admissions.slot()],
            &live_keys,
        )
        .await?;
    if entries.len() != rows.len()
        || histories.len() != entries.len()
        || permits.len() != live_keys.len()
    {
        return Err(FleetCatalogError::InventoryIncomplete);
    }
    let mut permits = permits.into_iter();
    let mut live = Vec::with_capacity(live_keys.len());
    for (entry, history) in entries.into_iter().zip(histories) {
        if history.digest() != entry.record {
            return Err(FleetCatalogError::Conflict);
        }
        let expected = match entry.evidence {
            Evidence::Cancelled { operation } => FleetHistoryState::Cancelled { operation },
            Evidence::Retired {
                operation,
                retirement,
            } => FleetHistoryState::Retired {
                operation,
                retirement,
            },
            Evidence::Live(evidence) => {
                let binding = catalog.binding(&evidence.fixed.root.route().history)?;
                let authorization = history.authorize(binding)?;
                let permit = permits
                    .next()
                    .ok_or(FleetCatalogError::InventoryIncomplete)?;
                let latest = survivors::decode_permit(
                    authorization.authorized_history(),
                    permit.as_deref(),
                )?;
                let LiveEvidence {
                    fixed, survivors, ..
                } = *evidence;
                // Entry validation established three distinct members and nodes,
                // including physical separation when required by the pinned policy.
                let voters = survivors
                    .iter()
                    .map(|s| {
                        MemberId::new(s.member)
                            .map_err(|_| FleetCatalogError::Corrupt("terminal voter"))
                    })
                    .collect::<Result<BTreeSet<_>>>()?;
                if voters.len() != REPLICAS {
                    return Err(FleetCatalogError::Conflict);
                }
                live.push(Live {
                    fixed,
                    voters,
                    survivors,
                    latest,
                    authorization,
                });
                continue;
            }
        };
        if *history.history().state() != expected {
            return Err(FleetCatalogError::Conflict);
        }
    }
    Ok(live)
}

struct Probe {
    group: usize,
    slot: usize,
    node: NodeId,
}

// Serialize by physical host, even when several enrolled nodes share it.
// Keep each response in its original group and voter slot regardless of order.
type Targets = [([u8; 16], [u8; 16]); REPLICAS];

fn schedule(groups: impl Iterator<Item = Targets>) -> Result<BTreeMap<[u8; 16], Vec<Probe>>> {
    let mut hosts = BTreeMap::<_, Vec<_>>::new();
    for (group, live) in groups.enumerate() {
        for (slot, (id, host)) in live.into_iter().enumerate() {
            let node =
                NodeId::new(id).map_err(|_| FleetCatalogError::Corrupt("terminal survivor"))?;
            hosts
                .entry(host)
                .or_default()
                .push(Probe { group, slot, node });
        }
    }
    Ok(hosts)
}

fn batches(queue: &mut [Probe], limit: usize) -> impl Iterator<Item = &[Probe]> {
    queue.sort_by_key(|p| p.node);
    queue
        .chunk_by(|a, b| a.node == b.node)
        .flat_map(move |boot| boot.chunks(limit))
}

// A verified vote no longer needs its manifest or membership ledger.
// Retain the full status to compare all three replies without weakening the
// original cross-voter equality check.
fn verify_reply(
    verification: &FleetEvacuationVerification,
    live: &Live,
    slot: usize,
    observed: &RaftPeerFleetMembershipObservation,
) -> Result<FleetMembershipStatus> {
    let fixed = live.fixed.restore(observed.published_cut())?;
    let fresh = survivors::verify_voter(
        verification,
        live.authorization.authorized_history(),
        &live.voters,
        live.latest.as_ref(),
        observed,
        &fixed,
    )?;
    let expected = &live.survivors[slot];
    if fresh.node != expected.node
        || fresh.disk != expected.disk
        || fresh.engine != expected.engine
        || fresh.process != expected.process
        || fresh.physical_host != expected.physical_host
        || fresh.epoch != expected.epoch
        || fresh.member != expected.member
        || observed.membership().membership_revision() != live.fixed.configuration_revision()?
    {
        return Err(FleetCatalogError::Conflict);
    }
    Ok(observed.membership().status().clone())
}

async fn observe(
    verification: &FleetEvacuationVerification,
    groups: &[Live],
    candidate: [u8; 32],
    limits: Limits,
    deadline: &Deadline<'_>,
) -> Result<u64> {
    let observer = verification
        .observer
        .as_ref()
        .ok_or(FleetCatalogError::Unconfirmed)?;
    let domain = &verification.catalog.inner.domain;
    let mut sampled = domain.mono_ms().map_err(|_| FleetCatalogError::Closed)?;
    let mut slots: Vec<[Option<FleetMembershipStatus>; REPLICAS]> = (0..groups.len())
        .map(|_| std::array::from_fn(|_| None))
        .collect();
    let targets = groups
        .iter()
        .map(|row| row.survivors.each_ref().map(|s| (s.node, s.physical_host)));
    let queues = schedule(targets)?;
    let operation = ProposalId::new(verification.book.basis.operation)
        .map_err(|_| FleetCatalogError::Corrupt("terminal operation"))?;
    let mut responses = stream::iter(queues.into_values())
        .map(|mut queue| async move {
            let mut replies = Vec::with_capacity(queue.len());
            for probes in batches(&mut queue, limits.batch) {
                let node = probes[0].node;
                let checks = probes
                    .iter()
                    .map(|probe| {
                        let live = &groups[probe.group];
                        let voter = &live.survivors[probe.slot];
                        FleetQuorumCheck {
                            authorization: live.authorization.clone(),
                            target: Target {
                                history: History::new(&live.authorization),
                                node: voter.node,
                                disk: voter.disk,
                                engine: voter.engine,
                                process: voter.process,
                                member: voter.member,
                                configuration: live.fixed.configuration_digest,
                                fixed: live.fixed.root.clone(),
                            },
                        }
                    })
                    .collect();
                let observations = RaftCellsOperator::new(observer)
                    .recheck_fleet_memberships(
                        node,
                        operation,
                        candidate,
                        checks,
                        verification.book.basis.revision,
                        deadline.remaining()?,
                    )
                    .await
                    .map_err(FleetCatalogError::Observation)?;
                if observations.len() != probes.len() {
                    return Err(FleetCatalogError::InventoryIncomplete);
                }
                for (probe, observed) in probes.iter().zip(observations) {
                    if observed.membership().replica().node != probe.node {
                        return Err(FleetCatalogError::Unconfirmed);
                    }
                    let time = domain
                        .mono_ms()
                        .map_err(|_| FleetCatalogError::Closed)?
                        .checked_sub(observed.sample_age_ms())
                        .ok_or(FleetCatalogError::Unconfirmed)?;
                    let status =
                        verify_reply(verification, &groups[probe.group], probe.slot, &observed)?;
                    replies.push((probe.group, probe.slot, time, status));
                }
            }
            Ok(replies)
        })
        .buffer_unordered(limits.concurrency);
    while let Some(replies) = responses.try_next().await? {
        for (group, slot, time, status) in replies {
            sampled = sampled.min(time);
            if slots[group][slot].replace(status).is_some() {
                return Err(FleetCatalogError::Conflict);
            }
        }
    }
    for row in slots {
        match row {
            [Some(a), Some(b), Some(c)] if a == b && a == c => (),
            [Some(_), Some(_), Some(_)] => return Err(FleetCatalogError::Conflict),
            _ => return Err(FleetCatalogError::InventoryIncomplete),
        }
    }
    Ok(sampled)
}

const WINDOW_GROUPS: usize = 8192;
const PAGE_ROWS: usize = 16;

// History row (4 KiB), permit, survivors, work lists and three compact
// statuses. The variable-size fixed manifest is charged separately.
const ROW_BYTES: usize = 16 * 1024;
const MAX_ROW_BYTES: usize = ROW_BYTES + PAGE_LIMIT;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Limits {
    batch: usize,
    concurrency: usize,
}

fn limits(bytes: usize, items: usize) -> Limits {
    // A quarter of the envelope is available for prepared work. Reserve at
    // least another quarter for receiver authorization and unrelated control.
    let rows = (bytes / RESPONSE_BYTES / 2).max(1);
    let concurrency = rows
        .min(items / 2)
        .clamp(1, MAX_IN_FLIGHT)
        .min(crate::raft::transport::FLEET_INSPECTION_SLOTS);
    Limits {
        batch: (rows / concurrency).min(MAX_CHECKS),
        concurrency,
    }
}

pub(super) async fn refresh_terminal(
    verification: &FleetEvacuationVerification,
    published: &FleetEvacuationCandidate,
    deadline: &Deadline<'_>,
) -> Result<Option<u64>> {
    let catalog = &verification.catalog;
    let candidate = &published.candidate;
    let budget = verification
        .observer
        .as_ref()
        .map(|observer| observer.control_budget());
    let (bytes, items) = budget.map_or((0, 0), |budget| {
        let (bytes, items) = budget.capacity();
        let (used, active) = budget.usage();
        (bytes.saturating_sub(used), items.saturating_sub(active))
    });
    let limits = limits(bytes, items);
    let window = (bytes / 4)
        .max(MAX_ROW_BYTES)
        .min(MAX_ROW_BYTES * WINDOW_GROUPS.min(candidate.count as usize));
    let _memory = budget
        .map(|budget| budget.acquire(window).ok_or(FleetCatalogError::Overloaded))
        .transpose()?;
    let mut cursor = None;
    let mut seen = 0u64;
    let mut oldest = None;
    loop {
        let mut groups = Vec::new();
        let mut remaining = window;
        // Gather many small object-store pages before grouping by boot.
        // No response or live lease survives into a subsequent window.
        loop {
            let page_size = (remaining / MAX_ROW_BYTES)
                .min(PAGE_ROWS)
                .min(WINDOW_GROUPS - groups.len())
                .max(1);
            let (rows, next) = catalog
                .run(deadline.remaining()?, async {
                    verification.book.basis.check_current(catalog).await?;
                    let page = catalog
                        .inner
                        .scan(candidate.index, cursor.as_ref(), page_size)
                        .await?;
                    if page.entries.len() > page_size
                        || page.entries.is_empty() && page.next.is_some()
                    {
                        return Err(FleetCatalogError::Corrupt("terminal verification page"));
                    }
                    seen = seen
                        .checked_add(page.entries.len() as u64)
                        .filter(|seen| *seen <= candidate.count)
                        .ok_or(FleetCatalogError::Limit)?;
                    let rows = prepare_page(verification, candidate, &page.entries).await?;
                    verification.book.basis.check_current(catalog).await?;
                    Ok((rows, page.next))
                })
                .await?;
            for row in rows {
                let size = serde_json::to_vec(&row.fixed)
                    .map_err(|_| FleetCatalogError::Corrupt("terminal publication"))?
                    .len();
                remaining = remaining
                    .checked_sub(ROW_BYTES + size)
                    .ok_or(FleetCatalogError::Limit)?;
                groups.push(row);
            }
            cursor = next;
            if cursor.is_none() || groups.len() == WINDOW_GROUPS || remaining < MAX_ROW_BYTES {
                break;
            }
        }
        if !groups.is_empty() {
            let sampled =
                observe(verification, &groups, published.digest, limits, deadline).await?;
            catalog
                .run(
                    deadline.remaining()?,
                    verification.book.basis.check_current(catalog),
                )
                .await?;
            oldest = Some(oldest.map_or(sampled, |old: u64| old.min(sampled)));
        }
        if cursor.is_none() {
            break;
        }
    }
    if seen != candidate.count {
        return Err(FleetCatalogError::InventoryIncomplete);
    }
    deadline.remaining()?;
    Ok(oldest)
}

/// Recheck each process, including a surviving local voter. The receipt
/// basis must pin the very same validated enrollment table throughout.
pub(super) async fn reprobe_survivors(
    verification: &FleetEvacuationVerification,
    snapshot: &FleetSnapshot,
    deadline: &Deadline<'_>,
) -> Result<()> {
    let catalog = &verification.catalog;
    verification.book.basis.check(catalog, snapshot)?;
    let Some(observer) = &verification.observer else {
        return if verification.survivor_nodes.is_empty() {
            Ok(())
        } else {
            Err(FleetCatalogError::Unconfirmed)
        };
    };
    let local = RaftCellsOperator::new(observer)
        .observe_node(deadline.remaining()?)
        .await
        .map_err(|_| FleetCatalogError::Unconfirmed)?;
    let mut hosts = BTreeMap::<_, Vec<_>>::new();
    for node in &verification.survivor_nodes {
        let target = verification
            .hosts
            .get(node)
            .ok_or(FleetCatalogError::Conflict)?;
        if target.record.isolation.is_some() || target.state() != FleetNodeState::Active {
            return Err(FleetCatalogError::Conflict);
        }
        hosts.entry(target.physical_host()).or_default().push(*node);
    }
    let (bytes, items) = observer.control_budget().capacity();
    let concurrency = limits(bytes, items).concurrency;
    let local = &local;
    stream::iter(hosts.into_values())
        .map(|queue| async move {
            for node in queue {
                let target = verification
                    .hosts
                    .get(&node)
                    .ok_or(FleetCatalogError::Conflict)?;
                let view = if target.node() == local.node.identity.node {
                    local.clone()
                } else {
                    RaftCellsOperator::new(observer)
                        .inspect_peer_node(
                            target.node(),
                            snapshot.revision(),
                            deadline.remaining()?,
                        )
                        .await
                        .map_err(FleetCatalogError::Observation)?
                        .view
                };
                let current = view
                    .current_enrollment
                    .as_ref()
                    .ok_or(FleetCatalogError::Unconfirmed)?;
                if target.state() != FleetNodeState::Active
                    || view.fleet_boot.as_ref()
                        != Some(&target.record.boot_binding(catalog.birth_owner()?.catalog)?)
                    || view.node.identity.node != target.node()
                    || view.node.identity.disk != target.disk()
                    || Some(view.node.storage_instance) != target.storage_instance()
                    || current.fleet != target.fleet()
                    || current.epoch != target.epoch()
                    || current.state != FleetNodeState::Active
                    || current.physical_host != target.physical_host()
                    || current.capability_digest != target.capability_digest()
                    || current.revision < snapshot.revision()
                    || view
                        .fleet_trust_revision
                        .is_none_or(|cut| cut < snapshot.revision())
                {
                    return Err(FleetCatalogError::Unconfirmed);
                }
            }
            Ok(())
        })
        .buffer_unordered(concurrency)
        .try_collect::<Vec<_>>()
        .await?;
    deadline.remaining()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn terminal_pages_cover_every_voter_across_a_thousand_nodes() {
        assert_eq!(
            limits(RESPONSE_BYTES, 1),
            Limits {
                batch: 1,
                concurrency: 1
            }
        );
        assert_eq!(
            limits(usize::MAX, 12),
            Limits {
                batch: 32,
                concurrency: 6
            }
        );
        assert_eq!(
            limits(16 * RESPONSE_BYTES, 256),
            Limits {
                batch: 1,
                concurrency: 8
            }
        );
        let Limits { batch, concurrency } = limits(usize::MAX, usize::MAX);
        assert_eq!(concurrency, crate::raft::transport::FLEET_INSPECTION_SLOTS);
        assert_eq!(batch, 32);
        let page = WINDOW_GROUPS;
        let mut calls = 0;
        let mut seen = BTreeSet::new();
        let mut nodes = BTreeSet::new();
        let mut shared = false;
        let groups = 8192;
        for first in (0..groups).step_by(page) {
            let targets = (first..(first + page).min(groups)).map(|group| {
                std::array::from_fn(|slot| {
                    let id = ((group + slot * 333) % 1000 + 1) as u128;
                    (id.to_be_bytes(), id.div_ceil(2).to_be_bytes())
                })
            });
            let queues = schedule(targets).unwrap();
            assert!(queues.len() <= page * REPLICAS);
            for (host, mut queue) in queues {
                for request in batches(&mut queue, batch) {
                    assert!(request.len() <= batch);
                    assert!(request.iter().all(|p| p.node == request[0].node));
                    calls += 1;
                }
                shared |= queue.len() > 1;
                for probe in queue {
                    let id = u128::from_be_bytes(probe.node.bytes());
                    assert_eq!(host, id.div_ceil(2).to_be_bytes());
                    assert_eq!(
                        id,
                        ((first + probe.group + probe.slot * 333) % 1000 + 1) as u128
                    );
                    assert!(seen.insert((first + probe.group, probe.slot)));
                    nodes.insert(id);
                }
            }
        }
        assert!(shared);
        assert_eq!(calls, 1000);
        assert_eq!(nodes.len(), 1000);
        assert_eq!(seen.len(), 24576);
        assert!(schedule(std::iter::once([([0; 16], [1; 16]); 3])).is_err());
    }
}
