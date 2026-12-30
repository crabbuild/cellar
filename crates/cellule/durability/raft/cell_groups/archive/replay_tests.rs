// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::raft::member_state::{JoiningMember, RepairPlan, RepairStep};
use cellule_logic::consensus::{DiskLineage, LogIndex, MemberId, NodeId, ProposalId};
use raft::prelude::ConfChangeV2;

fn candidate(member: u64, node: u8) -> InitialMember {
    InitialMember {
        member: MemberId::new(member).unwrap(),
        node: NodeId::new([node; 16]).unwrap(),
    }
}

#[test]
fn static_disaster_recovery_admits_terminal_repair_and_excludes_its_learner() -> anyhow::Result<()>
{
    let original = ConfState {
        voters: vec![1, 2, 3],
        ..Default::default()
    };
    let membership = GroupMembership::initial(&original);
    let learner = candidate(4, 4);
    let plan = RepairPlan {
        id: ProposalId::new([9; 16])?,
        policy_revision: 1,
        expected_revision: membership.revision(),
        obsolete: MemberId::new(3)?,
        replacement: JoiningMember {
            member: learner.member,
            node: learner.node,
            disk: DiskLineage::new([14; 16])?,
        },
    };
    let fresh = candidate(5, 5);
    check_disaster_membership(&original, &membership, [fresh])?;

    let mut change = ConfChangeV2::default();
    membership.bind_repair_start(&mut change, &original, &plan)?;
    let mut seeding = original.clone();
    seeding.learners.push(4);
    let started = membership.applied(&change, &original, &seeding, LogIndex::new(2))?;
    assert!(matches!(
        check_disaster_membership(&seeding, &started, [fresh]),
        Err(CellGroupArchiveError::Invalid(
            "recovery requires static unmanaged membership"
        ))
    ));

    started.bind_repair_step(&mut change, &seeding, plan.id, RepairStep::AbortLearner)?;
    let aborted = started.applied(&change, &seeding, &original, LogIndex::new(3))?;
    started.bind_repair_step(&mut change, &seeding, plan.id, RepairStep::PromoteAndRemove)?;
    let joint = ConfState {
        voters: vec![1, 2, 4],
        voters_outgoing: original.voters.clone(),
        ..Default::default()
    };
    let promoting = started.applied(&change, &seeding, &joint, LogIndex::new(3))?;
    assert!(matches!(
        check_disaster_membership(&joint, &promoting, [fresh]),
        Err(CellGroupArchiveError::Invalid(
            "recovery requires static unmanaged membership"
        ))
    ));
    promoting.bind_repair_step(&mut change, &joint, plan.id, RepairStep::FinishJoint)?;
    let mut stable = joint.clone();
    stable.voters_outgoing.clear();
    let completed = promoting.applied(&change, &joint, &stable, LogIndex::new(4))?;

    assert!(!aborted.has_node_binding(learner.node));
    for (configuration, membership) in [(&original, aborted), (&stable, completed)] {
        let restored: GroupMembership = serde_json::from_slice(&serde_json::to_vec(&membership)?)?;
        restored.validate(configuration, membership.revision().get())?;
        check_disaster_membership(configuration, &restored, [fresh])?;
        assert!(matches!(
            check_disaster_membership(configuration, &restored, [candidate(4, 5)]),
            Err(CellGroupArchiveError::Invalid(
                "reused recovery member or node"
            ))
        ));
        assert!(matches!(
            check_disaster_membership(configuration, &restored, [candidate(5, 4)]),
            Err(CellGroupArchiveError::Invalid(
                "reused recovery member or node"
            ))
        ));
    }
    Ok(())
}
