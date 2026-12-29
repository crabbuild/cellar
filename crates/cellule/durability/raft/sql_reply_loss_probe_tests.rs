// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::{application::event_stream, engine_api::RpcData};
use cellule_logic::{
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
        input_digest: Some(command_request_digest(input)),
        durability: Durability::Quorum,
    }
}

/// An event append arms without a digest, which its slot learns.
fn event_plan(sequence: u64) -> Arm {
    Arm {
        input_digest: None,
        ..plan(sequence, b"")
    }
}

/// A private append request, as an outbox delivery encodes it.
fn append(records: &str) -> Vec<u8> {
    let binding = event_stream::Binding {
        environment: "EVENTS".into(),
        resource: event_stream::Resource {
            tenant: "tenant".into(),
            application: "shop".into(),
            id: "00000000000000000000000000000001".into(),
            name: "orders".into(),
            family: "orders".into(),
        },
        principal: "shop".into(),
        grant: "owner".into(),
        publish: true,
        read: true,
        subscriptions: vec![],
        administer: true,
    };
    native_event_rpc::encode(
        &event_stream::cell_scope(&binding.resource).unwrap(),
        Some(&event_stream::cell_name(&binding.resource).unwrap()),
        "__streamAppend",
        event_stream::Authority::producer(&binding, "StoragePeer:one")
            .unwrap()
            .into(),
        &RpcData::Json(records.into()),
        4096,
    )
    .unwrap()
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
    let fetch = contract("__cellule_fetch");
    assert_eq!(
        slots.matching(
            Some(CommandAdmission::Binding),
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
            Some(CommandAdmission::Binding),
            peer,
            buffered.command,
            &fetch,
            b"buffered",
            Durability::Quorum
        ),
        Some(Probe::NamedBuffered)
    );
    assert_eq!(
        slots.matching(
            Some(CommandAdmission::Binding),
            peer,
            stream.command,
            &fetch,
            b"stream",
            Durability::Quorum
        ),
        Some(Probe::NamedStream)
    );
    assert_eq!(
        slots.matching(
            Some(CommandAdmission::Binding),
            peer,
            stream.command,
            &fetch,
            b"buffered",
            Durability::Quorum
        ),
        None
    );
    assert_eq!(
        slots.matching(
            Some(CommandAdmission::Binding),
            peer,
            stream.command,
            &fetch,
            b"stream",
            Durability::S3
        ),
        None
    );
    assert_eq!(
        slots.matching(
            Some(CommandAdmission::Binding),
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
        contract: contract("__cellule_fetch"),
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
    let armed = State {
        plan: s3.clone(),
        snapshot: Snapshot::default(),
    };

    let request = CellReceiptRequest {
        id: s3.command,
        contract: contract("__cellule_fetch"),
        input: b"buffered".to_vec(),
        durability: Durability::S3,
    };
    let endpoint = (s3.source, &s3.target, &s3.history);
    assert_eq!(
        slots.matching(
            None,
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
            None,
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
    assert!(
        ArchiveWitness::new(&marker, &armed, beyond_archive, 1, hash, "command-token").is_none()
    );
    assert!(
        ArchiveWitness::new(&wrong_group, &armed, decision, 1, hash, "command-token").is_none()
    );
    let drop = ArchiveWitness::new(&marker, &armed, decision, 1, hash, "command-token").unwrap();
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

    let sent = ArchiveWitness::new(&marker, &armed, decision, 1, hash, "receipt-token").unwrap();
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
            ..Snapshot::default()
        }
    );
}

#[test]
fn binding_and_event_probes_never_match_each_others_admission() {
    let mut slots = Slots::new();
    let sql = plan(1, b"query");
    let event = event_plan(2);
    assert!(slots.arm(Probe::Sql, sql.clone()));
    assert!(slots.arm(Probe::EventAppend, event.clone()));
    let (query, input) = (contract("__sqlQuery"), append("[]"));
    let operation = contract(native_event_rpc::OPERATION);
    let sql_peer = (sql.source, &sql.target, &sql.history);
    let event_peer = (event.source, &event.target, &event.history);

    // An event command never reaches a binding probe, even with its exact
    // operation and identity, and a binding command never reaches the append.
    assert_eq!(
        slots.matching(
            Some(CommandAdmission::BindingEvent),
            sql_peer,
            sql.command,
            &query,
            b"query",
            Durability::Quorum
        ),
        None
    );
    assert_eq!(
        slots.matching(
            Some(CommandAdmission::Binding),
            event_peer,
            event.command,
            &operation,
            &input,
            Durability::Quorum
        ),
        None
    );
    for probe in [Probe::Sql, Probe::EventAppend] {
        assert_eq!(
            slots.0[probe.slot()].as_ref().unwrap().snapshot,
            Snapshot::default()
        );
    }
    assert_eq!(
        slots.matching(
            Some(CommandAdmission::Binding),
            sql_peer,
            sql.command,
            &query,
            b"query",
            Durability::Quorum
        ),
        Some(Probe::Sql)
    );
    assert_eq!(
        slots.matching(
            Some(CommandAdmission::BindingEvent),
            event_peer,
            event.command,
            &operation,
            &input,
            Durability::Quorum
        ),
        Some(Probe::EventAppend)
    );
}

#[test]
fn event_append_learns_its_digest_once_and_records_every_mismatch() {
    let mut slots = Slots::new();
    let event = event_plan(1);
    assert!(!slots.arm(Probe::EventAppend, plan(1, b"armed")));
    assert!(!slots.arm(Probe::Sql, event.clone()));
    assert!(slots.arm(Probe::EventAppend, event.clone()));
    let peer = (event.source, &event.target, &event.history);
    let operation = contract(native_event_rpc::OPERATION);
    let (first, changed, later) = (append("[1]"), append("[2]"), append("[3]"));
    let mut command = |input: &[u8]| {
        slots.matching(
            Some(CommandAdmission::BindingEvent),
            peer,
            event.command,
            &operation,
            input,
            Durability::Quorum,
        )
    };
    assert_eq!(command(&first), Some(Probe::EventAppend));
    assert_eq!(command(&changed), None);
    assert_eq!(command(&first), Some(Probe::EventAppend));
    assert_eq!(command(&later), None);

    // A receipt lookup carries the request too, and only the learned
    // digest reaches the slot.
    let result = b"appended";
    for input in [&changed, &first] {
        let request = CellReceiptRequest {
            id: event.command,
            contract: operation.clone(),
            input: input.clone(),
            durability: Durability::Quorum,
        };
        let reply = ReceivedReceipt {
            durability: Durability::Quorum,
            minimum: Some(Durability::Quorum),
            result,
            token: "quorum-token",
        };
        slots.observe_receipt(peer, &request, reply);
    }
    assert_eq!(
        slots.0[Probe::EventAppend.slot()]
            .as_ref()
            .unwrap()
            .snapshot,
        Snapshot {
            reconciled: Some(Sha256::digest(result).into()),
            matching_positive_receipts: 1,
            request_sha256: Some(command_request_digest(&first)),
            method_sha256: Some(Sha256::digest(b"__streamAppend").into()),
            mismatched_requests: 3,
            mismatched_sha256: Some(command_request_digest(&changed)),
            ..Snapshot::default()
        }
    );
}
