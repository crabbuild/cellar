// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::*;
use cellar_logic::{
    cell_group::{CellId, CellRange, GroupRoute, RouteEpoch},
    consensus::{
        ClientId, ClusterId, DiskLineage, GroupId, IncarnationId, LogIndex, LogPosition, MemberId,
        NamespaceId, NodeId, ProcessGeneration, ProposalId, Term,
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
        durability: Durability::Quorum,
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
        archive: None,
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
    let positive = ReceivedReceipt {
        durability: Durability::Quorum,
        minimum: Some(Durability::Quorum),
        result,
        token: "quorum-token",
    };
    slots.observe_receipt(
        (node(9), &stream.target, &stream.history),
        &request,
        ReceivedReceipt {
            result: b"other sender",
            ..positive
        },
    );
    slots.observe_receipt(
        endpoint,
        &request,
        ReceivedReceipt {
            durability: Durability::S3,
            ..positive
        },
    );
    slots.observe_receipt(endpoint, &request, positive);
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
            ..Snapshot::default()
        }
    );
}

#[test]
fn s3_drop_and_retained_reply_require_held_archive_and_exact_minimum() {
    let mut slots = Slots::new();
    let probe = Probe::NamedBuffered;
    let mut s3 = plan(1, b"buffered");
    let quorum_fingerprint = s3.fingerprint_for(probe);
    s3.durability = Durability::S3;
    assert_ne!(s3.fingerprint_for(probe), quorum_fingerprint);
    assert!(slots.arm(probe, s3.clone()));

    let request = CellReceiptRequest {
        id: s3.command,
        contract: contract("__cellar_fetch"),
        input: b"buffered".to_vec(),
        durability: Durability::S3,
    };
    let endpoint = (s3.source, &s3.target, &s3.history);
    assert_eq!(
        slots.matching(
            endpoint,
            s3.command,
            &request.contract,
            &request.input,
            Durability::Quorum
        ),
        None
    );
    assert_eq!(
        slots.matching(
            endpoint,
            s3.command,
            &request.contract,
            &request.input,
            Durability::S3
        ),
        Some(probe)
    );

    let route = GroupRoute {
        history: s3.target.scope,
        range: CellRange::all(),
        epoch: RouteEpoch::new(1).unwrap(),
        birth_digest: [5; 32],
        schema_digest: [6; 32],
    };
    let marker = GroupManifest::genesis(route.clone()).unwrap();
    let wrong_group = GroupManifest::genesis(GroupRoute {
        history: GroupHistory {
            group: GroupId::new([9; 16]).unwrap(),
            ..route.history
        },
        ..route
    })
    .unwrap();
    let decision = CommitWitness {
        group: s3.target.scope,
        position: marker.position(),
        proposal: ProposalId::new([3; 16]).unwrap(),
    };
    let beyond_archive = CommitWitness {
        position: LogPosition {
            index: LogIndex::new(2),
            term: Term::new(1),
        },
        ..decision
    };
    let result = b"retained S3 child result";
    let hash = Sha256::digest(result).into();
    assert!(ArchiveWitness::new(&marker, &s3, beyond_archive, 1, hash, "command-token").is_none());
    assert!(ArchiveWitness::new(&wrong_group, &s3, decision, 1, hash, "command-token").is_none());
    let drop = ArchiveWitness::new(&marker, &s3, decision, 1, hash, "command-token").unwrap();
    assert!(!slots.claim_drop(Candidate {
        probe,
        result_hash: hash,
        archive: None
    }));
    assert!(slots.claim_drop(Candidate {
        probe,
        result_hash: hash,
        archive: Some(drop)
    }));

    let sent = ArchiveWitness::new(&marker, &s3, decision, 1, hash, "receipt-token").unwrap();
    let positive = ReceivedReceipt {
        durability: Durability::S3,
        minimum: Some(Durability::S3),
        result,
        token: "receipt-token",
    };
    slots.observe_receipt(
        endpoint,
        &request,
        ReceivedReceipt {
            minimum: None,
            ..positive
        },
    );
    slots.observe_receipt(
        endpoint,
        &request,
        ReceivedReceipt {
            minimum: Some(Durability::Quorum),
            ..positive
        },
    );
    slots.observe_receipt(endpoint, &request, positive);
    slots.observe_receipt_write(ReceiptWrite {
        probe,
        archive: ArchiveWitness {
            result_sha256: [9; 32],
            ..sent
        },
    });
    assert!(slots.0[probe.slot()]
        .as_ref()
        .unwrap()
        .snapshot
        .receipt_archive_writes
        .iter()
        .all(Option::is_none));
    let lost_token = ArchiveWitness {
        token_sha256: Sha256::digest(b"earlier-receipt-that-was-lost").into(),
        ..sent
    };
    for archive in [lost_token, sent, sent] {
        slots.observe_receipt_write(ReceiptWrite { probe, archive });
    }
    let mut writes = [None; 8];
    writes[..2].copy_from_slice(&[Some(lost_token), Some(sent)]);
    assert_eq!(
        slots.0[probe.slot()].as_ref().unwrap().snapshot,
        Snapshot {
            dropped: Some(hash),
            reconciled: Some(hash),
            matching_committed_replies: 1,
            matching_positive_receipts: 1,
            archive_at_drop: Some(drop),
            receipt_archive_writes: writes,
            received_receipt_token_sha256: Some(sent.token_sha256),
        }
    );
}
