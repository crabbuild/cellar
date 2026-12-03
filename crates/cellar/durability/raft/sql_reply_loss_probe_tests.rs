// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::*;
use cellar_logic::{
    cell_group::CellId,
    consensus::{
        ClientId, ClusterId, DiskLineage, GroupId, IncarnationId, MemberId, NamespaceId, NodeId,
        ProcessGeneration,
    },
};

fn node(tag: u8) -> NodeIdentity {
    NodeIdentity {
        node: NodeId::new([tag; 16]).unwrap(),
        disk: DiskLineage::new([tag; 16]).unwrap(),
        process: ProcessGeneration::new([tag; 16]).unwrap(),
    }
}

fn plan(sequence: u64, input: &[u8]) -> Arm {
    let group = GroupHistory {
        cluster: ClusterId::new([1; 16]).unwrap(),
        namespace: NamespaceId::new([2; 16]).unwrap(),
        group: GroupId::new([3; 16]).unwrap(),
        incarnation: IncarnationId::new([4; 16]).unwrap(),
    };
    let target = node(6);
    Arm {
        command: CommandId::new(ClientId::new([8; 16]).unwrap(), sequence).unwrap(),
        source: node(5),
        target: ReplicaIdentity {
            scope: group,
            member: MemberId::new(2).unwrap(),
            node: target.node,
            disk: target.disk,
            process: target.process,
        },
        history: CellHistory {
            cluster: group.cluster,
            namespace: group.namespace,
            cell: CellId::new("StoragePeer:one").unwrap(),
            incarnation: IncarnationId::new([7; 16]).unwrap(),
        },
        input_digest: command_request_digest(input),
    }
}

fn contract(operation: &str) -> OperationContract {
    OperationContract {
        operation: operation.into(),
        kind: OperationKind::Command,
        digest: [1; 32],
    }
}

#[test]
fn named_modes_arm_once_and_match_only_their_exact_command() {
    let mut slots = Slots::new();
    let buffered = plan(1, b"buffered");
    let stream = plan(2, b"stream");
    assert!(slots.arm(Probe::NamedBuffered, buffered.clone()));
    assert!(!slots.arm(Probe::NamedBuffered, stream.clone()));
    assert!(!slots.arm(Probe::NamedStream, buffered.clone()));
    assert!(slots.arm(Probe::NamedStream, stream.clone()));
    assert!(slots.arm(Probe::Sql, buffered.clone()));
    assert_eq!(buffered.fingerprint(), buffered.fingerprint_for(Probe::Sql));
    assert_ne!(
        buffered.fingerprint_for(Probe::NamedBuffered),
        buffered.fingerprint_for(Probe::NamedStream)
    );

    let peer = (buffered.source, &buffered.target, &buffered.history);
    let sql = contract("__sqlQuery");
    let fetch = contract("__cellar_fetch");
    assert_eq!(
        slots.matching(
            peer,
            buffered.command,
            &sql,
            b"buffered",
            Durability::Quorum
        ),
        Some(Probe::Sql)
    );
    assert_eq!(
        slots.matching(
            peer,
            buffered.command,
            &fetch,
            b"buffered",
            Durability::Quorum
        ),
        Some(Probe::NamedBuffered)
    );
    assert_eq!(
        slots.matching(peer, stream.command, &fetch, b"stream", Durability::Quorum),
        Some(Probe::NamedStream)
    );
    assert_eq!(
        slots.matching(
            peer,
            stream.command,
            &fetch,
            b"buffered",
            Durability::Quorum
        ),
        None
    );
    assert_eq!(
        slots.matching(peer, stream.command, &fetch, b"stream", Durability::S3),
        None
    );
    assert_eq!(
        slots.matching(
            peer,
            stream.command,
            &contract("guest"),
            b"stream",
            Durability::Quorum
        ),
        None
    );
}

#[test]
fn writer_and_receipt_update_only_the_exact_probe_slot() {
    let mut slots = Slots::new();
    let buffered = plan(1, b"buffered");
    let stream = plan(2, b"stream");
    assert!(slots.arm(Probe::NamedBuffered, buffered));
    assert!(slots.arm(Probe::NamedStream, stream.clone()));

    let result = b"streamed response";
    let digest: [u8; 32] = Sha256::digest(result).into();
    let candidate = Candidate {
        probe: Probe::NamedStream,
        result_hash: digest,
    };
    assert!(slots.claim_drop(candidate));
    assert!(!slots.claim_drop(candidate));

    let request = CellReceiptRequest {
        id: stream.command,
        contract: contract("__cellar_fetch"),
        input: b"stream".to_vec(),
        durability: Durability::Quorum,
    };
    let endpoint = (stream.source, &stream.target, &stream.history);
    slots.observe_receipt(
        (node(9), &stream.target, &stream.history),
        &request,
        Durability::Quorum,
        b"other sender",
    );
    slots.observe_receipt(endpoint, &request, Durability::S3, b"other durability");
    slots.observe_receipt(endpoint, &request, Durability::Quorum, result);
    assert_eq!(
        slots.0[Probe::NamedBuffered.slot()]
            .as_ref()
            .unwrap()
            .snapshot,
        Snapshot::default()
    );
    assert_eq!(
        slots.0[Probe::NamedStream.slot()]
            .as_ref()
            .unwrap()
            .snapshot,
        Snapshot {
            dropped: Some(digest),
            reconciled: Some(digest),
            matching_committed_replies: 2,
            matching_positive_receipts: 1,
        }
    );
}
