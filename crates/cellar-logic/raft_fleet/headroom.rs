// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Failure-headroom gate for a proposed final keep set.
//!
//! The default contract, `RebuildOneNode`, requires at least four nodes. Every
//! RF3 group must keep quorum after any one host fails, and a legal replacement
//! domain must remain for its lost voter. An operator may explicitly choose
//! `QuorumOnly` instead. That permits a three-node fleet: it still requires
//! quorum survival, but reports the host losses after which RF3 cannot be
//! rebuilt without new capacity. Neither contract is described as the other,
//! and fewer than three nodes is always refused.
//!
//! This gate checks counts and failure domains only. The topology previews
//! still supply the resource-fit and execution-path witnesses, so passing it
//! is necessary, not sufficient. It grants no placement or membership
//! authority.

use super::{TopologyPolicy, TopologyTarget, TopologyView};
use crate::cell_group::GroupHistory;
use crate::consensus::NodeId;
use std::collections::{BTreeMap, BTreeSet};

/// Matches the keep-set bound of topology admission.
pub const MAX_HEADROOM_NODES: usize = 64;
/// Matches the group bound of the bounded topology model.
pub const MAX_HEADROOM_GROUPS: usize = 10_000;

/// The availability contract a scale request must name explicitly.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailureHeadroom {
    /// Default. Quorum survives any one host loss and RF3 can be restored.
    RebuildOneNode,
    /// Operator-authorized. Quorum survives any one host loss; restoring RF3
    /// may need added capacity, which the report names.
    QuorumOnly,
}

impl FailureHeadroom {
    pub const fn minimum_nodes(self) -> usize {
        match self {
            Self::RebuildOneNode => 4,
            Self::QuorumOnly => 3,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeadroomNode {
    pub node: NodeId,
    /// The failure unit. Several nodes on one host fail together.
    pub host: String,
    pub region: String,
    pub zone: String,
    /// Current placement eligibility. A kept node that cannot receive
    /// replicas still hosts its voters but is not a replacement candidate.
    pub receives_replicas: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeadroomView {
    /// The adapter enumerated the whole final keep set and every live group.
    pub complete: bool,
    /// The final keep set. Departing nodes are not replacement candidates.
    pub nodes: Vec<HeadroomNode>,
    /// Final voters of every live group after the proposed change.
    pub groups: Vec<[NodeId; 3]>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeadroomReport {
    pub headroom: FailureHeadroom,
    pub nodes: usize,
    pub hosts: usize,
    /// Hosts whose loss leaves at least one group without a legal replacement
    /// node. Always empty under `RebuildOneNode`, which refuses instead.
    pub unrepairable: BTreeSet<String>,
}

impl HeadroomReport {
    /// Whether every single-host loss leaves a legal RF3 replacement domain.
    pub fn repair_spare(&self) -> bool {
        self.unrepairable.is_empty()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HeadroomError {
    Incomplete,
    Limit,
    /// Duplicate or unlabelled nodes, unknown voters or a repeated voter.
    InvalidInput,
    TooFewNodes {
        required: usize,
        actual: usize,
    },
    /// A final placement already violates the domain policy.
    FailureDomains,
    /// Losing this host removes two voters of some group.
    QuorumLost {
        host: String,
    },
    /// Losing this host leaves some group without a legal replacement node,
    /// even if total free capacity would suffice.
    InsufficientDomains {
        host: String,
    },
}

/// Assess a proposed final keep set against the named headroom contract.
/// Results are deterministic: hosts are examined in name order.
pub fn assess_headroom(
    view: &HeadroomView,
    policy: TopologyPolicy,
    headroom: FailureHeadroom,
) -> Result<HeadroomReport, HeadroomError> {
    if !view.complete {
        return Err(HeadroomError::Incomplete);
    }
    if view.nodes.len() > MAX_HEADROOM_NODES || view.groups.len() > MAX_HEADROOM_GROUPS {
        return Err(HeadroomError::Limit);
    }
    let mut index = BTreeMap::new();
    for (position, node) in view.nodes.iter().enumerate() {
        if node.host.is_empty()
            || node.region.is_empty()
            || node.zone.is_empty()
            || index.insert(node.node, position).is_some()
        {
            return Err(HeadroomError::InvalidInput);
        }
    }
    let mut groups = Vec::with_capacity(view.groups.len());
    for voters in &view.groups {
        let mut seats = [0; 3];
        for (seat, voter) in voters.iter().enumerate() {
            seats[seat] = *index.get(voter).ok_or(HeadroomError::InvalidInput)?;
        }
        if seats[0] == seats[1] || seats[0] == seats[2] || seats[1] == seats[2] {
            return Err(HeadroomError::InvalidInput);
        }
        groups.push(seats);
    }
    let required = headroom.minimum_nodes();
    if view.nodes.len() < required {
        return Err(HeadroomError::TooFewNodes {
            required,
            actual: view.nodes.len(),
        });
    }
    let nodes = view.nodes.as_slice();
    if !groups.iter().all(|&seats| legal(nodes, &policy, seats)) {
        return Err(HeadroomError::FailureDomains);
    }
    // Quorum survival is required by both contracts and checked first, so a
    // quorum loss is never reported as a missing repair domain.
    for &seats in &groups {
        let [a, b, c] = seats.map(|seat| nodes[seat].host.as_str());
        let shared = if a == b || a == c {
            Some(a)
        } else {
            (b == c).then_some(b)
        };
        if let Some(host) = shared {
            return Err(HeadroomError::QuorumLost {
                host: host.to_owned(),
            });
        }
    }
    let hosts: BTreeSet<&str> = nodes.iter().map(|node| node.host.as_str()).collect();
    let mut unrepairable = BTreeSet::new();
    for &host in &hosts {
        // Quorum survival leaves at most one lost seat per group.
        let lost = groups.iter().find_map(|&seats| {
            let seat = (0..3).find(|&seat| nodes[seats[seat]].host == host)?;
            (!replaceable(nodes, &policy, seats, seat, host)).then_some(())
        });
        if lost.is_none() {
            continue;
        }
        match headroom {
            FailureHeadroom::RebuildOneNode => {
                return Err(HeadroomError::InsufficientDomains {
                    host: host.to_owned(),
                })
            }
            FailureHeadroom::QuorumOnly => {
                unrepairable.insert(host.to_owned());
            }
        }
    }
    Ok(HeadroomReport {
        headroom,
        nodes: nodes.len(),
        hosts: hosts.len(),
        unrepairable,
    })
}

/// Assess the final keep set of a topology view under proposed assignments,
/// such as those of a scale-in preview. Every live group needs exactly one
/// assignment, and a voter on a departing node is refused as invalid input.
pub fn scale_in_headroom(
    view: &TopologyView,
    assignments: &[TopologyTarget],
    policy: TopologyPolicy,
    headroom: FailureHeadroom,
) -> Result<HeadroomReport, HeadroomError> {
    if !view.complete {
        return Err(HeadroomError::Incomplete);
    }
    if view.groups.len() > MAX_HEADROOM_GROUPS {
        return Err(HeadroomError::Limit);
    }
    let mut unassigned = BTreeSet::<GroupHistory>::new();
    for group in &view.groups {
        if !unassigned.insert(group.scope) {
            return Err(HeadroomError::InvalidInput);
        }
    }
    if assignments.len() != view.groups.len()
        || !assignments
            .iter()
            .all(|target| unassigned.remove(&target.group))
    {
        return Err(HeadroomError::InvalidInput);
    }
    let nodes = view
        .nodes
        .iter()
        .filter(|node| node.keep)
        .map(|node| HeadroomNode {
            node: node.ledger.scope.node.node,
            host: node.host.clone(),
            region: node.region.clone(),
            zone: node.zone.clone(),
            receives_replicas: node.receives_replicas,
        })
        .collect();
    let groups = assignments.iter().map(|target| target.voters).collect();
    assess_headroom(
        &HeadroomView {
            complete: true,
            nodes,
            groups,
        },
        policy,
        headroom,
    )
}

fn legal(nodes: &[HeadroomNode], policy: &TopologyPolicy, seats: [usize; 3]) -> bool {
    (0..3).all(|i| {
        (0..i).all(|j| {
            let (a, b) = (&nodes[seats[i]], &nodes[seats[j]]);
            !((policy.distinct_hosts && a.host == b.host)
                || (policy.distinct_zones && (&a.region, &a.zone) == (&b.region, &b.zone))
                || (policy.distinct_regions && a.region == b.region))
        })
    })
}

/// A surviving keep-set node outside the group can take the lost seat.
fn replaceable(
    nodes: &[HeadroomNode],
    policy: &TopologyPolicy,
    seats: [usize; 3],
    seat: usize,
    failed: &str,
) -> bool {
    (0..nodes.len()).any(|candidate| {
        if !nodes[candidate].receives_replicas
            || nodes[candidate].host == failed
            || seats.contains(&candidate)
        {
            return false;
        }
        let mut trial = seats;
        trial[seat] = candidate;
        legal(nodes, policy, trial)
    })
}
