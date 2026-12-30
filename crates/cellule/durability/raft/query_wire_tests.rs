// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::raft::cell_groups::{
    CellDispatchError, CellEnrollmentError, CellQueryConsistency, DispatchFailure, DispatchFault,
};
use crate::raft::completion::RuntimeError;
use crate::raft::execution::ExecutionError;
use crate::raft::hosting::VersionSigningKey;
use cellule_logic::cell_group::{CellHistory, CellId, GroupHistory};
use cellule_logic::consensus::*;
use std::time::Duration;

fn identity(member: u64) -> ReplicaIdentity<GroupHistory> {
    ReplicaIdentity {
        scope: GroupHistory {
            cluster: ClusterId::new([1; 16]).unwrap(),
            namespace: NamespaceId::new([2; 16]).unwrap(),
            group: GroupId::new([3; 16]).unwrap(),
            incarnation: IncarnationId::new([4; 16]).unwrap(),
        },
        member: MemberId::new(member).unwrap(),
        node: NodeId::new([member as u8; 16]).unwrap(),
        disk: DiskLineage::new([member as u8 + 3; 16]).unwrap(),
        process: ProcessGeneration::new([7; 16]).unwrap(),
    }
}

fn cell_history() -> CellHistory {
    CellHistory {
        cluster: identity(1).scope.cluster,
        namespace: identity(1).scope.namespace,
        cell: CellId::new("Counter:one").unwrap(),
        incarnation: IncarnationId::new([5; 16]).unwrap(),
    }
}

fn route() -> Route {
    Route::new_shared(
        identity(1).node_identity(),
        "node-1",
        &identity(2),
        "node-2",
        &cell_history(),
        [9; 32],
    )
    .unwrap()
}

fn keys() -> VersionKeys {
    VersionKeys::new(
        VersionSigningKey::new([13; 32], 10000).unwrap(),
        vec![],
        Duration::from_millis(1000),
    )
    .unwrap()
}

fn result_bytes() -> Vec<u8> {
    let token = keys()
        .issue_cell(&cell_observation(), [9; 32], 1000)
        .unwrap();
    let mut bytes = b"CLGCQS01\0".to_vec();
    bytes.push(0);
    string(&mut bytes, token.as_str()).unwrap();
    bytes.extend_from_slice(&3u32.to_be_bytes());
    bytes.extend_from_slice(&[8, 7, 6]);
    bytes
}

// Canonical superseded values are test inputs, never production readers.
fn legacy_scope() -> GroupScope {
    let group = identity(1).scope;
    GroupScope {
        cluster: group.cluster,
        namespace: group.namespace,
        cell: "Counter:one".into(),
        group: group.group,
        incarnation: group.incarnation,
    }
}

fn legacy_route() -> serde_json::Value {
    let mut value = serde_json::to_value(route()).unwrap();
    value["scope"] = serde_json::json!({
        "kind": "Cell",
        "identity": crate::application::consensus::protocol::WireScope::from(&legacy_scope()),
    });
    value
}

fn legacy_request() -> Vec<u8> {
    let mut body = b"CLRQRQ01".to_vec();
    string(&mut body, "Get").unwrap();
    body.extend_from_slice(&[11; 32]);
    body.extend_from_slice(&[0, 0]); // Stale, RecentSource.
    body.extend_from_slice(&500u64.to_be_bytes());
    body.extend_from_slice(&3u32.to_be_bytes());
    body.extend_from_slice(&[1, 2, 3]);
    body
}

fn legacy_reply() -> Vec<u8> {
    let token = keys()
        .issue(
            &CommittedVersion {
                scope: legacy_scope(),
                position: LogPosition {
                    index: LogIndex::new(7),
                    term: Term::new(2),
                },
            },
            [9; 32],
            1000,
        )
        .unwrap();
    let mut body = b"CLRQRS01\0".to_vec();
    string(&mut body, token.as_str()).unwrap();
    body.extend_from_slice(&3u32.to_be_bytes());
    body.extend_from_slice(&[8, 7, 6]);
    body
}

#[test]
fn query_wire_preserves_explicit_constraints() {
    let token = keys()
        .issue_cell(&cell_observation(), [9; 32], 1000)
        .unwrap();
    for consistency in [
        CellQueryConsistency::Stale,
        CellQueryConsistency::RecentSource { max_age_ms: 5000 },
        CellQueryConsistency::AtLeast(token.clone()),
        CellQueryConsistency::LinearizableAfter(token),
        CellQueryConsistency::Linearizable,
    ] {
        let call = cell_call(consistency);
        let bytes = call.encode(4096).unwrap();
        let decoded = cell::CellQueryCall::decode(&bytes, 4096).unwrap();
        assert_eq!(decoded.encode(4096).unwrap(), bytes);
        assert_eq!(decoded.request.contract, call.request.contract);
        assert_eq!(decoded.request.input, call.request.input);
        assert_eq!(decoded.request.invocation, call.request.invocation);
        assert_eq!(decoded.timeout_ms, call.timeout_ms);
        assert_eq!(decoded.route_epoch, call.route_epoch);
        assert_eq!(decoded.birth_digest, call.birth_digest);
        let mut trailing = bytes;
        trailing.push(0);
        assert!(cell::CellQueryCall::decode(&trailing, 4096).is_err());
    }
}

#[test]
fn query_wire_binds_channel_request_route_and_payload() {
    let auth = PeerAuth::new([17; 32], "node-1").unwrap();
    let options = TransportOptions::default();
    let body = cell_call(CellQueryConsistency::Linearizable)
        .encode(4096)
        .unwrap();
    let request = RequestHead::new(route(), 7, &body);
    let head = request_head(&auth, &[3; 32], &request, &body, &options).unwrap();
    assert!(read_request(&head, &auth, &[3; 32], &options).is_ok());
    assert!(read_request(&head, &auth, &[4; 32], &options).is_err());
    for index in 0..body.len() {
        let mut modified = body.clone();
        modified[index] ^= 1;
        assert!(request.verify_body(&modified).is_err());
    }
    let reply = result_bytes();
    let response = response_head(&auth, &[3; 32], &request, &head.tag, &reply, &options).unwrap();
    let verified =
        read_response(&response, &auth, &[3; 32], &request, &head.tag, &options).unwrap();
    assert_eq!(verified.digest, <[u8; 32]>::from(Sha256::digest(&reply)));
    verified.verify(&reply).unwrap();
    assert!(read_response(&response, &auth, &[4; 32], &request, &head.tag, &options).is_err());
    assert!(read_response(&response, &auth, &[3; 32], &request, &[5; 32], &options).is_err());
    assert!(read_response(
        &response,
        &auth,
        &[3; 32],
        &RequestHead::new(route(), 8, &body),
        &head.tag,
        &options
    )
    .is_err());
    let other_route = Route::new_shared(
        identity(1).node_identity(),
        "node-1",
        &identity(3),
        "node-3",
        &cell_history(),
        [9; 32],
    )
    .unwrap();
    assert!(read_response(
        &response,
        &auth,
        &[3; 32],
        &RequestHead::new(other_route, 7, &body),
        &head.tag,
        &options
    )
    .is_err());
    let member = MemberId::new(2).unwrap();
    let cell = cell_history();
    let value = cell::decode_cell_result(&reply, &cell, [9; 32], &keys(), 1000, 4096, member)
        .unwrap()
        .unwrap();
    assert_eq!(value.version.observation(), &cell_observation());
    assert_eq!(
        value.token,
        keys()
            .issue_cell(&cell_observation(), [9; 32], 1000)
            .unwrap()
    );
    assert_eq!(value.result, [8, 7, 6]);
    assert_eq!(value.served_by, member);
    assert!(
        cell::decode_cell_result(&reply, &cell, [10; 32], &keys(), 1000, 4096, member).is_err()
    );
    let mut wrong = cell;
    wrong.incarnation = IncarnationId::new([99; 16]).unwrap();
    assert!(
        cell::decode_cell_result(&reply, &wrong, [9; 32], &keys(), 1000, 4096, member).is_err()
    );
}

#[test]
fn query_origin_binds_node_process_without_voting_identity() {
    let origin = NodeIdentity {
        node: NodeId::new([91; 16]).unwrap(),
        disk: DiskLineage::new([92; 16]).unwrap(),
        process: ProcessGeneration::new([93; 16]).unwrap(),
    };
    let target = identity(2);
    let route = Route::new_shared(
        origin,
        "ingress",
        &target,
        "node-2",
        &cell_history(),
        [9; 32],
    )
    .unwrap();
    assert_eq!(
        route.decode_shared().unwrap(),
        (origin, target.clone(), cell_history())
    );
    assert!(route.reversed().decode_shared().is_err());
    let encoded = serde_json::to_value(&route).unwrap();
    assert!(encoded["source"]["member"].is_null());
    assert_eq!(encoded["target"]["member"], "2");
    assert!(
        serde_json::from_value::<crate::raft::transport_frame::Route>(encoded.clone()).is_err()
    );
    for member in [
        serde_json::Value::Null,
        serde_json::json!("0"),
        serde_json::json!("02"),
        serde_json::json!("+2"),
    ] {
        let mut modified = encoded.clone();
        modified["target"]["member"] = member;
        assert!(serde_json::from_value::<Route>(modified)
            .unwrap()
            .decode_shared()
            .is_err());
    }
    let mut voting_origin = encoded.clone();
    voting_origin["source"]["member"] = serde_json::json!("1");
    assert!(serde_json::from_value::<Route>(voting_origin)
        .unwrap()
        .decode_shared()
        .is_err());
    for endpoint in ["source", "target"] {
        for field in ["node", "disk", "process"] {
            let mut modified = encoded.clone();
            modified[endpoint][field] = serde_json::to_value([0u8; 16]).unwrap();
            assert!(serde_json::from_value::<Route>(modified)
                .unwrap()
                .decode_shared()
                .is_err());
        }
    }
    let auth = PeerAuth::new([17; 32], "ingress").unwrap();
    let options = TransportOptions::default();
    let body = cell_call(CellQueryConsistency::Linearizable)
        .encode(4096)
        .unwrap();
    let request = RequestHead::new(route, 7, &body);
    let head = request_head(&auth, &[3; 32], &request, &body, &options).unwrap();
    let reply = result_bytes();
    let response = response_head(&auth, &[3; 32], &request, &head.tag, &reply, &options).unwrap();
    let mut changed_origins = Vec::new();
    for field in 0..3 {
        let mut changed = origin;
        match field {
            0 => changed.node = NodeId::new([94; 16]).unwrap(),
            1 => changed.disk = DiskLineage::new([94; 16]).unwrap(),
            _ => changed.process = ProcessGeneration::new([94; 16]).unwrap(),
        }
        changed_origins.push((changed, "ingress"));
    }
    changed_origins.push((origin, "other-ingress"));
    for (changed, label) in changed_origins {
        let other = RequestHead::new(
            Route::new_shared(changed, label, &target, "node-2", &cell_history(), [9; 32]).unwrap(),
            7,
            &body,
        );
        assert!(read_response(&response, &auth, &[3; 32], &other, &head.tag, &options).is_err());
    }
}

#[test]
fn query_wire_refuses_size_replay_and_consensus_domain_confusion() {
    let auth = PeerAuth::new([17; 32], "node-1").unwrap();
    let options = TransportOptions::default();
    let body = cell_call(CellQueryConsistency::Stale).encode(4096).unwrap();
    assert!(request_head(
        &auth,
        &[3; 32],
        &RequestHead::new(route(), 0, &body),
        &body,
        &options
    )
    .is_err());
    let head = request_head(
        &auth,
        &[3; 32],
        &RequestHead::new(route(), 1, &body),
        &body,
        &options,
    )
    .unwrap();
    assert!(crate::raft::transport_frame::parse_prefix(
        &head.prefix,
        &options,
        crate::raft::transport::Lane::Data,
        false
    )
    .is_err());
    assert!(read_request(
        &head,
        &PeerAuth::new([18; 32], "node-1").unwrap(),
        &[3; 32],
        &options
    )
    .is_err());
    let mut prefix = head.prefix;
    prefix[8..12].copy_from_slice(&u32::MAX.to_be_bytes());
    assert!(parse_prefix(&prefix, &options, false).is_err());
    prefix = head.prefix;
    prefix[12..].copy_from_slice(&u64::MAX.to_be_bytes());
    assert!(parse_prefix(&prefix, &options, false).is_err());
    let mut call = cell_call(CellQueryConsistency::Stale);
    call.timeout_ms = 0;
    assert!(call.encode(4096).is_err());
    call.timeout_ms = 500;
    call.request.contract.kind = OperationKind::Command;
    assert!(call.encode(4096).is_err());
    call.request.contract.kind = OperationKind::Query;
    call.request.input = vec![0; 4096];
    assert!(call.encode(4096).is_err());
}

#[test]
fn query_wire_failures_remain_typed() {
    for failure in [
        CommandFailure::VersionUnavailable,
        CommandFailure::WrongIncarnation,
        CommandFailure::UnsupportedCapability,
        CommandFailure::UnsupportedConsistency,
        CommandFailure::Overloaded,
        CommandFailure::CorruptState,
        CommandFailure::StorageFull,
        CommandFailure::Unavailable,
    ] {
        let bytes = cell::encode_cell_result(&Err(failure.clone()), None, 4096).unwrap();
        assert!(
            matches!(cell::decode_cell_result(&bytes, &cell_history(), [9; 32], &keys(), 1000, 4096, MemberId::new(2).unwrap()).unwrap(), Err(actual) if actual == failure)
        );
        assert!(cell::decode_cell_result(
            &bytes,
            &cell_history(),
            [9; 32],
            &keys(),
            1000,
            bytes.len() - 1,
            MemberId::new(2).unwrap()
        )
        .is_err());
    }
}

#[test]
fn query_hard_cutover_refuses_legacy_route_request_and_reply() {
    assert!(serde_json::from_value::<Route>(legacy_route()).is_err());
    assert!(cell::CellQueryCall::decode(&legacy_request(), 4096).is_err());
    assert!(cell::decode_cell_result(
        &legacy_reply(),
        &cell_history(),
        [9; 32],
        &keys(),
        1000,
        4096,
        MemberId::new(2).unwrap()
    )
    .is_err());
}

fn cell_observation() -> crate::raft::version::CellVersionObservation {
    use cellule_logic::cell_group::*;
    crate::raft::version::CellVersionObservation {
        version: CellVersion {
            history: cell_history(),
            sequence: MutationSequence::new(7).unwrap(),
            image: CellImage {
                epoch: 1,
                txid: 10,
                checksum: 17,
                commitment: CellImageCommitment::Materialized([8; 32]),
            },
        },
        witness: CommitWitness {
            group: identity(1).scope,
            position: LogPosition {
                index: LogIndex::new(100),
                term: Term::new(9),
            },
            proposal: ProposalId::new([6; 16]).unwrap(),
        },
    }
}

fn cell_call(consistency: crate::raft::cell_groups::CellQueryConsistency) -> cell::CellQueryCall {
    cell::CellQueryCall {
        sample_load: false,
        admission: crate::application::consensus::QueryAdmission::Public,
        source_proven: false,
        request: crate::raft::cell_groups::CellQueryRequest {
            invocation: ProposalId::new([91; 16]).unwrap(),
            contract: OperationContract {
                operation: "Get".into(),
                kind: OperationKind::Query,
                digest: [11; 32],
            },
            input: vec![1, 2, 3],
            consistency,
        },
        timeout_ms: 700,
        route_epoch: 3,
        birth_digest: [92; 32],
    }
}

#[test]
fn shared_query_wire_preserves_cell_constraints_and_refuses_other_payloads() {
    use crate::raft::cell_groups::CellQueryConsistency;
    let token = keys()
        .issue_cell(&cell_observation(), [9; 32], 1000)
        .unwrap();
    for consistency in [
        CellQueryConsistency::Stale,
        CellQueryConsistency::Linearizable,
        CellQueryConsistency::AtLeast(token.clone()),
        CellQueryConsistency::LinearizableAfter(token),
    ] {
        let call = cell_call(consistency);
        let bytes = call.encode(4096).unwrap();
        let decoded = cell::CellQueryCall::decode(&bytes, 4096).unwrap();
        assert_eq!(decoded.encode(4096).unwrap(), bytes);
        assert_eq!(decoded.request.invocation, call.request.invocation);
        assert_eq!(decoded.request.contract, call.request.contract);
        assert_eq!(decoded.request.input, call.request.input);
        assert_eq!(decoded.timeout_ms, 700);
        assert_eq!(decoded.route_epoch, 3);
        assert_eq!(decoded.birth_digest, [92; 32]);
        for end in 0..bytes.len() {
            assert!(cell::CellQueryCall::decode(&bytes[..end], 4096).is_err());
        }
        let mut trailing = bytes.clone();
        trailing.push(0);
        assert!(cell::CellQueryCall::decode(&trailing, 4096).is_err());
        assert!(cell::CellQueryCall::decode(&bytes, bytes.len() - 1).is_err());
    }
    assert!(cell::CellQueryCall::decode(&legacy_request(), 4096).is_err());
    let mut call = cell_call(CellQueryConsistency::Stale);
    call.request.contract.kind = OperationKind::Command;
    assert!(call.encode(4096).is_err());
    call.request.contract.kind = OperationKind::Query;
    call.timeout_ms = 0;
    assert!(call.encode(4096).is_err());
    call.timeout_ms = 700;
    call.route_epoch = 0;
    assert!(call.encode(4096).is_err());
    call.route_epoch = 3;
    call.birth_digest = [0; 32];
    assert!(call.encode(4096).is_err());
}

#[test]
fn shared_query_route_binds_physical_group_logical_cell_and_process() {
    use crate::raft::cell_groups::CellQueryConsistency;
    use cellule_logic::cell_group::CellId;
    let old = identity(2);
    let target = ReplicaIdentity {
        scope: old.scope,
        node: old.node,
        disk: old.disk,
        process: old.process,
        member: old.member,
    };
    let cell = cell_observation().version.history;
    let source = identity(1).node_identity();
    let route = Route::new_shared(source, "node-1", &target, "node-2", &cell, [9; 32]).unwrap();
    assert_eq!(
        route.decode_shared().unwrap(),
        (source, target.clone(), cell.clone())
    );
    assert!(route.reversed().decode_shared().is_err());
    assert!(serde_json::from_value::<Route>(legacy_route()).is_err());
    let value = serde_json::to_value(&route).unwrap();
    assert!(value["source"]["member"].is_null());
    assert!(serde_json::from_value::<crate::raft::transport_frame::Route>(value.clone()).is_err());
    for path in [
        ["source", "node"],
        ["source", "disk"],
        ["source", "process"],
        ["target", "node"],
        ["target", "disk"],
        ["target", "process"],
    ] {
        let mut changed = value.clone();
        changed[path[0]][path[1]] = serde_json::to_value([0u8; 16]).unwrap();
        assert!(serde_json::from_value::<Route>(changed)
            .unwrap()
            .decode_shared()
            .is_err());
    }
    let mut changed = value.clone();
    changed["source"]["member"] = serde_json::json!("1");
    assert!(serde_json::from_value::<Route>(changed)
        .unwrap()
        .decode_shared()
        .is_err());
    let mut changed = value.clone();
    changed["scope"]["identity"]["cell"] = serde_json::json!("bad\ncell");
    assert!(serde_json::from_value::<Route>(changed)
        .unwrap()
        .decode_shared()
        .is_err());
    let auth = PeerAuth::new([17; 32], "node-1").unwrap();
    let options = TransportOptions::default();
    let body = cell_call(CellQueryConsistency::Linearizable)
        .encode(4096)
        .unwrap();
    let request = RequestHead::new(route.clone(), 17, &body);
    let head = request_head(&auth, &[3; 32], &request, &body, &options).unwrap();
    assert!(read_request(&head, &auth, &[3; 32], &options).is_ok());
    assert!(read_request(&head, &auth, &[4; 32], &options).is_err());
    let reply = cell::encode_cell_result(&Err(CommandFailure::Overloaded), None, 4096).unwrap();
    let response = response_head(&auth, &[3; 32], &request, &head.tag, &reply, &options).unwrap();
    let mut other_cell = cell.clone();
    other_cell.cell = CellId::new("neighbor").unwrap();
    let mut other_group = target.clone();
    other_group.scope.group = GroupId::new([99; 16]).unwrap();
    let mut other_process = target.clone();
    other_process.process = ProcessGeneration::new([99; 16]).unwrap();
    for (target, cell) in [
        (&target, &other_cell),
        (&other_group, &cell),
        (&other_process, &cell),
    ] {
        let wrong = RequestHead::new(
            Route::new_shared(source, "node-1", target, "node-2", cell, [9; 32]).unwrap(),
            17,
            &body,
        );
        assert!(read_response(&response, &auth, &[3; 32], &wrong, &head.tag, &options).is_err());
    }
    for i in 0..body.len() {
        let mut altered = body.clone();
        altered[i] ^= 1;
        assert!(request.verify_body(&altered).is_err());
    }
    let mut wrong_namespace = cell;
    wrong_namespace.namespace = NamespaceId::new([99; 16]).unwrap();
    assert!(Route::new_shared(
        source,
        "node-1",
        &target,
        "node-2",
        &wrong_namespace,
        [9; 32]
    )
    .is_err());
}

#[test]
fn shared_query_result_authenticates_cell_progress_not_group_log_index() {
    let observation = cell_observation();
    let token = keys().issue_cell(&observation, [9; 32], 1000).unwrap();
    let mut bytes = b"CLGCQS01\0".to_vec();
    bytes.push(0);
    string(&mut bytes, token.as_str()).unwrap();
    bytes.extend_from_slice(&3u32.to_be_bytes());
    bytes.extend_from_slice(b"yes");
    let member = MemberId::new(2).unwrap();
    let decoded = cell::decode_cell_result(
        &bytes,
        &observation.version.history,
        [9; 32],
        &keys(),
        1000,
        4096,
        member,
    )
    .unwrap()
    .unwrap();
    assert_eq!(decoded.version.observation(), &observation);
    assert_eq!(decoded.version.observation().version.sequence.get(), 7);
    assert_eq!(
        decoded.version.observation().witness.position.index.get(),
        100
    );
    assert_eq!(decoded.result, b"yes");
    assert_eq!(decoded.served_by, member);
    let mut wrong = observation.version.history.clone();
    wrong.incarnation = IncarnationId::new([99; 16]).unwrap();
    assert!(
        cell::decode_cell_result(&bytes, &wrong, [9; 32], &keys(), 1000, 4096, member).is_err()
    );
    assert!(cell::decode_cell_result(
        &bytes,
        &observation.version.history,
        [8; 32],
        &keys(),
        1000,
        4096,
        member
    )
    .is_err());
    assert!(cell::decode_cell_result(
        &bytes,
        &observation.version.history,
        [9; 32],
        &keys(),
        3000,
        4096,
        member
    )
    .is_err());
    assert!(cell::decode_cell_result(
        &legacy_reply(),
        &observation.version.history,
        [9; 32],
        &keys(),
        1000,
        4096,
        member,
    )
    .is_err());
    for end in 0..bytes.len() {
        assert!(cell::decode_cell_result(
            &bytes[..end],
            &observation.version.history,
            [9; 32],
            &keys(),
            1000,
            4096,
            member
        )
        .is_err());
    }
    for error in [
        CommandFailure::WrongIncarnation,
        CommandFailure::Overloaded,
        CommandFailure::VersionUnavailable,
        CommandFailure::Unavailable,
        CommandFailure::StorageFull,
        CommandFailure::CorruptState,
        CommandFailure::UnsupportedCapability,
        CommandFailure::UnsupportedConsistency,
    ] {
        let bytes = cell::encode_cell_result(&Err(error.clone()), None, 4096).unwrap();
        assert!(
            matches!(cell::decode_cell_result(&bytes, &observation.version.history, [9; 32], &keys(), 1000, 4096, member).unwrap(), Err(actual) if actual == error)
        );
    }
}

#[test]
fn shared_query_reply_rechecks_signed_time_after_transport() {
    use crate::raft::version::VersionError;

    let body = result_bytes();
    let history = cell_history();
    let member = MemberId::new(2).unwrap();
    let keys = keys();
    let decode = |now| cell::decode_cell_result(&body, &history, [9; 32], &keys, now, 4096, member);
    let response = decode(1500).unwrap().unwrap();

    // Issued at 1000 for 1000 ms. A caller clock behind the signer by at most
    // the bounded issuer lead still authenticates; expiry is never extended.
    let lead = crate::raft::version::MAX_ISSUER_CLOCK_LEAD_MS;
    for now in [0, 1000 - lead - 1, 2000, u64::MAX] {
        assert!(matches!(decode(now), Err(TransportError::Authentication)));
        assert_eq!(response.version.check_time(now), Err(VersionError::Expired));
    }
    for now in [1000 - lead, 999, 1000, 1500, 1999] {
        assert!(decode(now).unwrap().is_ok());
        assert_eq!(response.version.check_time(now), Ok(()));
    }
}

#[test]
fn shared_command_result_tolerates_bounded_issuer_clock_lead() {
    // Constrained-node runs observed replies signed 81-102 ms ahead of the
    // ingress clock. A committed write's authenticated reply must not become
    // an ambiguous outcome under that skew; skew beyond the bound still refuses.
    let call = command_call();
    let observation = cell_observation();
    let cell = &observation.version.history;
    let token = keys().issue_cell(&observation, [9; 32], 1000).unwrap();
    let mut body = b"CLGCCS01".to_vec();
    body.extend_from_slice(&[0, 0]);
    body.push(0);
    body.push(1);
    body.extend_from_slice(&call.request.id.client.bytes());
    body.extend_from_slice(&call.request.id.sequence().to_be_bytes());
    body.extend_from_slice(&9000u64.to_be_bytes());
    string(&mut body, token.as_str()).unwrap();
    body.extend_from_slice(&2u32.to_be_bytes());
    body.extend_from_slice(b"ok");
    let decode = |now| {
        command::decode_result(
            &body,
            (call.request.id, cell, Durability::Quorum),
            [9; 32],
            &keys(),
            now,
            4096,
            MemberId::new(2).unwrap(),
        )
    };
    let lead = crate::raft::version::MAX_ISSUER_CLOCK_LEAD_MS;
    for now in [898, 1000 - lead] {
        let decoded = decode(now).unwrap().unwrap();
        assert_eq!(decoded.value.version.observation(), &observation);
        assert_eq!(decoded.value.result, b"ok");
    }
    for now in [1000 - lead - 1, 2000] {
        assert!(matches!(decode(now), Err(TransportError::Authentication)));
    }
}

fn command_call() -> command::CellCommandCall {
    command::CellCommandCall {
        binding_arm: None,
        request: crate::raft::cell_groups::CellCommandRequest {
            id: CommandId::new(ClientId::new([71; 16]).unwrap(), 3).unwrap(),
            contract: OperationContract {
                operation: "Add".into(),
                digest: [72; 32],
                kind: OperationKind::Command,
            },
            input: vec![1, 2, 3],
            durability: Durability::Quorum,
            retry_until_ms: 9000,
        },
        inputs: crate::storage::CommandInputs {
            now_unix_millis: 1000,
            random: [73; 32],
        },
        timeout_ms: 1000,
        route_epoch: 3,
        birth_digest: [74; 32],
    }
}

#[test]
fn private_event_commands_bind_purpose_and_refuse_public_command_bodies() {
    let call = command_call();
    let body = call.encode_event(4096).unwrap();
    let decoded = command::CellCommandCall::decode_event(&body, 4096).unwrap();
    assert_eq!(decoded.encode_event(4096).unwrap(), body);
    assert!(command::CellCommandCall::decode(&body, 4096).is_err());
    assert!(command::CellCommandCall::decode_event(&call.encode(4096).unwrap(), 4096).is_err());
    for end in 0..body.len() {
        assert!(command::CellCommandCall::decode_event(&body[..end], 4096).is_err());
    }
    let read = Route::new_shared(
        identity(1).node_identity(),
        "node-1",
        &identity(2),
        "node-2",
        &cell_observation().version.history,
        [9; 32],
    )
    .unwrap();
    let event = read.for_event_command().unwrap();
    assert!(event.is_event_command());
    assert!(event.requires_command_grant());
    assert!(!event.is_command());
    let auth = PeerAuth::new([17; 32], "node-1").unwrap();
    let options = TransportOptions::default();
    let request = RequestHead::new(event, 4, &body);
    let head = request_head(&auth, &[3; 32], &request, &body, &options).unwrap();
    for purpose in [
        "Query",
        "EventQuery",
        "QueueQuery",
        "QueueMetricsQuery",
        "Command",
        "BindingRetirement",
        "Enrollment",
        "Receipt",
        "Name",
    ] {
        let mut value = serde_json::to_value(&request).unwrap();
        value["route"]["purpose"] = serde_json::json!(purpose);
        let changed = FrameHead {
            prefix: head.prefix,
            header: serde_json::to_vec(&value).unwrap(),
            tag: head.tag,
            payload_len: head.payload_len,
        };
        assert!(read_request(&changed, &auth, &[3; 32], &options).is_err());
    }
}

#[test]
fn binding_commands_authenticate_distinct_peer_purposes_and_bodies() {
    use crate::application::consensus::CommandAdmission;
    use crate::raft::execution::binding_seal::ExpectedSourceDecision;
    let mut call = command_call();
    let mut client = [71; 16];
    client[..4].copy_from_slice(b"RCB1");
    call.request.id = CommandId::new(ClientId::new(client).unwrap(), 3).unwrap();
    assert!(call
        .encode_admitted(4096, CommandAdmission::Binding)
        .is_err());
    let mut source = binding_source_call(&cell_observation().version.history).source;
    source.request.expected = ExpectedSourceDecision::Armed([82; 32]);
    source.request.target.client = client;
    source.request.target.sequence = 3;
    source.request.target.contract = call.request.contract.digest;
    source.request.target.request_digest =
        crate::application::consensus::command_request_digest(&call.request.input);
    source.request.target.durability = 1;
    source.request.target.retry_until_ms = call.request.retry_until_ms;
    call.binding_arm = Some(source);
    assert!(call.encode(4096).is_err());
    assert!(call.encode_event(4096).is_err());
    let auth = PeerAuth::new([17; 32], "node-1").unwrap();
    let options = TransportOptions::default();
    let kinds = [
        (CommandAdmission::Public, "Command"),
        (CommandAdmission::Event, "EventCommand"),
        (CommandAdmission::Binding, "BindingCommand"),
        (CommandAdmission::BindingEvent, "BindingEventCommand"),
    ];
    for (admission, _) in [kinds[2], kinds[3]] {
        let binding_route = route().for_command_admission(admission).unwrap();
        assert!(binding_route.requires_command_grant());
        assert!(binding_route.command_admission() == Some(admission));
        let body = call.encode_admitted(4096, admission).unwrap();
        let decoded = command::CellCommandCall::decode_admitted(&body, 4096, admission).unwrap();
        assert_eq!(decoded.request.id, call.request.id);
        assert!(matches!(
            decoded.binding_arm.as_ref().unwrap().request.expected,
            ExpectedSourceDecision::Armed(arm) if arm == [82; 32]
        ));
        assert_eq!(decoded.timeout_ms, call.timeout_ms);
        assert_eq!(decoded.encode_admitted(4096, admission).unwrap(), body);
        let request = RequestHead::new(binding_route, 4, &body);
        let head = request_head(&auth, &[3; 32], &request, &body, &options).unwrap();
        assert!(read_request(&head, &auth, &[3; 32], &options).is_ok());
        for (other, purpose) in kinds {
            if other == admission {
                continue;
            }
            assert!(command::CellCommandCall::decode_admitted(&body, 4096, other).is_err());
            let mut value = serde_json::to_value(&request).unwrap();
            value["route"]["purpose"] = serde_json::json!(purpose);
            let changed = FrameHead {
                prefix: head.prefix,
                header: serde_json::to_vec(&value).unwrap(),
                tag: head.tag,
                payload_len: head.payload_len,
            };
            assert!(read_request(&changed, &auth, &[3; 32], &options).is_err());
        }
    }
}

#[test]
fn source_read_marker_survives_forwarding_and_never_marks_a_proof() {
    use crate::application::consensus::QueryAdmission;
    use crate::raft::cell_groups::CellQueryConsistency;

    type Decode = fn(&[u8], usize) -> Result<cell::CellQueryCall, TransportError>;
    let mut call = cell_call(CellQueryConsistency::Linearizable);
    for (admission, decode, marker) in [
        (
            QueryAdmission::Public,
            cell::CellQueryCall::decode as Decode,
            8,
        ),
        (
            QueryAdmission::Event(Durability::Quorum),
            cell::CellQueryCall::decode_event,
            9,
        ),
        (
            QueryAdmission::QueueOperator(Durability::S3),
            cell::CellQueryCall::decode_queue,
            9,
        ),
    ] {
        call.admission = admission;
        for source_proven in [false, true] {
            call.source_proven = source_proven;
            let bytes = call.encode(4096).unwrap();
            assert_eq!(bytes[marker], u8::from(source_proven));
            let decoded = decode(&bytes, 4096).unwrap();
            assert_eq!(decoded.source_proven, source_proven);
            assert_eq!(decoded.encode(4096).unwrap(), bytes);
            let mut malformed = bytes;
            malformed[marker] = 2;
            assert!(matches!(
                decode(&malformed, 4096),
                Err(TransportError::Protocol)
            ));
        }
    }
    // A binding source decision read keeps its own proof lane: neither side
    // accepts the source-read marker on it.
    call.admission = QueryAdmission::BindingPrepare(Durability::Quorum);
    call.request.contract = crate::raft::execution::binding_seal::prepare_query_contract();
    call.source_proven = true;
    assert!(matches!(call.encode(4096), Err(TransportError::Protocol)));
    call.source_proven = false;
    let mut bytes = call.encode(4096).unwrap();
    assert!(
        !cell::CellQueryCall::decode_binding_prepare(&bytes, 4096)
            .unwrap()
            .source_proven
    );
    bytes[9] = 1;
    assert!(matches!(
        cell::CellQueryCall::decode_binding_prepare(&bytes, 4096),
        Err(TransportError::Protocol)
    ));
}

#[test]
fn private_resource_queries_authenticate_purpose_and_minimum_without_public_admission() {
    use crate::application::consensus::QueryAdmission;
    use crate::raft::cell_groups::CellQueryConsistency;
    let auth = PeerAuth::new([17; 32], "node-1").unwrap();
    let options = TransportOptions::default();
    for admission in [
        QueryAdmission::Event(Durability::Quorum),
        QueryAdmission::Event(Durability::S3),
        QueryAdmission::QueueOperator(Durability::Quorum),
        QueryAdmission::QueueOperator(Durability::S3),
    ] {
        let token = keys()
            .issue_cell(&cell_observation(), [9; 32], 1000)
            .unwrap();
        for consistency in [
            CellQueryConsistency::Linearizable,
            CellQueryConsistency::LinearizableAfter(token),
        ] {
            let queue = matches!(admission, QueryAdmission::QueueOperator(_));
            let decode = if queue {
                cell::CellQueryCall::decode_queue
            } else {
                cell::CellQueryCall::decode_event
            };
            let other = if queue {
                cell::CellQueryCall::decode_event
            } else {
                cell::CellQueryCall::decode_queue
            };
            let mut call = cell_call(consistency);
            let public = call.encode(4096).unwrap();
            assert!(decode(&public, 4096).is_err());
            call.admission = admission;
            let bytes = call.encode(4096).unwrap();
            assert!(cell::CellQueryCall::decode(&bytes, 4096).is_err());
            assert!(other(&bytes, 4096).is_err());
            let decoded = decode(&bytes, 4096).unwrap();
            assert!(decoded.admission == call.admission);
            assert_eq!(decoded.encode(4096).unwrap(), bytes);
            for end in 0..bytes.len() {
                assert!(decode(&bytes[..end], 4096).is_err());
            }
            let route = Route::new_shared(
                identity(1).node_identity(),
                "node-1",
                &identity(2),
                "node-2",
                &cell_observation().version.history,
                [9; 32],
            )
            .unwrap();
            let route = if queue {
                route.for_queue_query()
            } else {
                route.for_event_query()
            }
            .unwrap();
            assert!(route.requires_command_grant());
            assert!(!route.is_event_command());
            let request = RequestHead::new(route, 4, &bytes);
            let head = request_head(&auth, &[3; 32], &request, &bytes, &options).unwrap();
            for purpose in [
                "Query",
                if queue { "EventQuery" } else { "QueueQuery" },
                "QueueMetricsQuery",
                "Command",
                "EventCommand",
                "Enrollment",
                "Receipt",
                "Name",
            ] {
                let mut value = serde_json::to_value(&request).unwrap();
                value["route"]["purpose"] = serde_json::json!(purpose);
                let changed = FrameHead {
                    prefix: head.prefix,
                    header: serde_json::to_vec(&value).unwrap(),
                    tag: head.tag,
                    payload_len: head.payload_len,
                };
                assert!(read_request(&changed, &auth, &[3; 32], &options).is_err());
            }
            let mut changed = bytes;
            changed[8] = 9;
            assert!(decode(&changed, 4096).is_err());
            call.request.consistency = CellQueryConsistency::Stale;
            assert!(call.encode(4096).is_err());
        }
    }
}

#[test]
fn queue_metrics_queries_keep_a_distinct_authenticated_purpose_and_minimum() {
    use crate::application::consensus::QueryAdmission;
    use crate::raft::cell_groups::CellQueryConsistency;
    let auth = PeerAuth::new([17; 32], "node-1").unwrap();
    let options = TransportOptions::default();
    for minimum in [Durability::Quorum, Durability::S3] {
        let mut call = cell_call(CellQueryConsistency::Linearizable);
        assert!(
            cell::CellQueryCall::decode_queue_metrics(&call.encode(4096).unwrap(), 4096).is_err()
        );
        call.admission = QueryAdmission::QueueMetrics(minimum);
        let bytes = call.encode(4096).unwrap();
        assert_eq!(
            cell::CellQueryCall::decode_queue_metrics(&bytes, 4096)
                .unwrap()
                .encode(4096)
                .unwrap(),
            bytes
        );
        assert!(cell::CellQueryCall::decode(&bytes, 4096).is_err());
        assert!(cell::CellQueryCall::decode_event(&bytes, 4096).is_err());
        assert!(cell::CellQueryCall::decode_queue(&bytes, 4096).is_err());
        assert!(cell::CellQueryCall::decode_queue_metrics(&bytes, bytes.len() - 1).is_err());
        for end in 0..bytes.len() {
            assert!(cell::CellQueryCall::decode_queue_metrics(&bytes[..end], 4096).is_err());
        }
        let route = Route::new_shared(
            identity(1).node_identity(),
            "node-1",
            &identity(2),
            "node-2",
            &cell_observation().version.history,
            [9; 32],
        )
        .unwrap()
        .for_queue_metrics_query()
        .unwrap();
        assert!(route.requires_command_grant());
        assert!(route.is_queue_metrics_query());
        assert!(!route.is_queue_query() && !route.is_event_query() && !route.is_command());
        let request = RequestHead::new(route, 4, &bytes);
        let head = request_head(&auth, &[3; 32], &request, &bytes, &options).unwrap();
        for purpose in [
            "Query",
            "QueueQuery",
            "EventQuery",
            "Command",
            "EventCommand",
            "Enrollment",
            "Receipt",
            "Name",
        ] {
            let mut value = serde_json::to_value(&request).unwrap();
            value["route"]["purpose"] = serde_json::json!(purpose);
            let changed = FrameHead {
                prefix: head.prefix,
                header: serde_json::to_vec(&value).unwrap(),
                tag: head.tag,
                payload_len: head.payload_len,
            };
            assert!(read_request(&changed, &auth, &[3; 32], &options).is_err());
        }
        let mut corrupt = bytes;
        corrupt[8] = 9;
        assert!(cell::CellQueryCall::decode_queue_metrics(&corrupt, 4096).is_err());
        call.request.consistency = CellQueryConsistency::Stale;
        assert!(call.encode(4096).is_err());
    }
}

#[test]
fn binding_prepare_read_requires_its_authenticated_purpose_and_quorum_grant() {
    use crate::application::consensus::QueryAdmission;
    use crate::raft::cell_groups::CellQueryConsistency;
    use crate::raft::execution::binding_seal::{
        prepare_query_contract, MAX_PREPARE_READ, MAX_PREPARE_WAIT_MS,
    };
    let auth = PeerAuth::new([17; 32], "node-1").unwrap();
    let options = TransportOptions::default();
    for minimum in [Durability::Quorum, Durability::S3] {
        let mut call = cell_call(CellQueryConsistency::Linearizable);
        let public = call.encode(4096).unwrap();
        assert!(cell::CellQueryCall::decode_binding_prepare(&public, 4096).is_err());
        call.admission = QueryAdmission::BindingPrepare(minimum);
        call.request.contract = prepare_query_contract();
        let bytes = call.encode(4096).unwrap();
        let decoded = cell::CellQueryCall::decode_binding_prepare(&bytes, 4096).unwrap();
        assert_eq!(decoded.admission.minimum(), Some(minimum));
        assert_eq!(decoded.encode(4096).unwrap(), bytes);
        assert!(cell::CellQueryCall::decode(&bytes, 4096).is_err());
        assert!(cell::CellQueryCall::decode_event(&bytes, 4096).is_err());
        assert!(cell::CellQueryCall::decode_queue_metrics(&bytes, 4096).is_err());

        let route = Route::new_shared(
            identity(1).node_identity(),
            "node-1",
            &identity(2),
            "node-2",
            &cell_observation().version.history,
            [9; 32],
        )
        .unwrap()
        .for_binding_prepare()
        .unwrap();
        assert!(route.requires_command_grant() && route.is_binding_prepare());
        let request = RequestHead::new(route, 4, &bytes);
        let head = request_head(&auth, &[3; 32], &request, &bytes, &options).unwrap();
        for purpose in ["Query", "BindingRetirement", "BindingCommand", "EventQuery"] {
            let mut value = serde_json::to_value(&request).unwrap();
            value["route"]["purpose"] = serde_json::json!(purpose);
            let changed = FrameHead {
                prefix: head.prefix,
                header: serde_json::to_vec(&value).unwrap(),
                tag: head.tag,
                payload_len: head.payload_len,
            };
            assert!(read_request(&changed, &auth, &[3; 32], &options).is_err());
        }
        call.request.input = vec![0; MAX_PREPARE_READ + 1];
        assert!(call.encode(4096).is_err());
        call.request.input.clear();
        call.timeout_ms = MAX_PREPARE_WAIT_MS + 1;
        assert!(call.encode(4096).is_err());
        call.timeout_ms = MAX_PREPARE_WAIT_MS;
        call.request.consistency = CellQueryConsistency::Stale;
        assert!(call.encode(4096).is_err());
    }
}

#[test]
fn authenticated_transport_refusal_binds_request_channel_and_purpose() {
    let auth = PeerAuth::new([17; 32], "node-1").unwrap();
    let options = TransportOptions::default();
    let body = cell_call(CellQueryConsistency::Linearizable)
        .encode(4096)
        .unwrap();
    let request = RequestHead::new(route(), 7, &body);
    let head = request_head(&auth, &[3; 32], &request, &body, &options).unwrap();
    let refusal = refusal_head(&auth, &[3; 32], &request, &head.tag, &options).unwrap();
    assert_eq!(
        read_response(&refusal, &auth, &[3; 32], &request, &head.tag, &options),
        Err(TransportError::Refused)
    );
    for exporter in [[4; 32], [0; 32]] {
        assert_eq!(
            read_response(&refusal, &auth, &exporter, &request, &head.tag, &options),
            Err(TransportError::Authentication)
        );
    }
    assert_eq!(
        read_response(&refusal, &auth, &[3; 32], &request, &[5; 32], &options),
        Err(TransportError::Authentication)
    );
    for changed in [
        RequestHead::new(route(), 8, &body),
        RequestHead::new(route().for_command().unwrap(), 7, &body),
        RequestHead::new(route().for_enrollment().unwrap(), 7, &body),
        RequestHead::new(
            Route::new_shared(
                identity(1).node_identity(),
                "node-1",
                &identity(3),
                "node-3",
                &cell_history(),
                [9; 32],
            )
            .unwrap(),
            7,
            &body,
        ),
    ] {
        assert_eq!(
            read_response(&refusal, &auth, &[3; 32], &changed, &head.tag, &options),
            Err(TransportError::Authentication)
        );
    }
    for index in 0..refusal.header.len() {
        let mut header = refusal.header.clone();
        header[index] ^= 1;
        let changed = FrameHead {
            prefix: refusal.prefix,
            header,
            tag: refusal.tag,
            payload_len: 0,
        };
        assert_eq!(
            read_response(&changed, &auth, &[3; 32], &request, &head.tag, &options),
            Err(TransportError::Authentication)
        );
    }
    let result = response_head(&auth, &[3; 32], &request, &head.tag, &[], &options).unwrap();
    assert_eq!(
        read_response(&result, &auth, &[3; 32], &request, &head.tag, &options)
            .unwrap()
            .digest,
        <[u8; 32]>::from(Sha256::digest([]))
    );
}

#[test]
fn authenticated_transport_refusal_rejects_payloads_and_unknown_kinds() {
    let auth = PeerAuth::new([17; 32], "node-1").unwrap();
    let options = TransportOptions::default();
    let request = RequestHead::new(route(), 7, &[]);
    let head = request_head(&auth, &[3; 32], &request, &[], &options).unwrap();
    for (digest, payload_len) in [(Sha256::digest(b"not empty"), 0), (Sha256::digest([]), 1)] {
        let header = ResponseHead {
            route: request.route.reversed(),
            sequence: request.sequence.clone(),
            request: head.tag,
            kind: ResponseKind::Refused,
            digest: digest.into(),
        };
        let malformed = make_head(
            &auth,
            &[3; 32],
            Some(&head.tag),
            b"CLQA",
            &serde_json::to_vec(&header).unwrap(),
            payload_len,
            &options,
        )
        .unwrap();
        assert_eq!(
            read_response(&malformed, &auth, &[3; 32], &request, &head.tag, &options),
            Err(TransportError::Protocol)
        );
    }
    let refusal = refusal_head(&auth, &[3; 32], &request, &head.tag, &options).unwrap();
    let mut unknown: serde_json::Value = serde_json::from_slice(&refusal.header).unwrap();
    unknown["kind"] = serde_json::json!("Unknown");
    let unknown = make_head(
        &auth,
        &[3; 32],
        Some(&head.tag),
        b"CLQA",
        &serde_json::to_vec(&unknown).unwrap(),
        0,
        &options,
    )
    .unwrap();
    assert_eq!(
        read_response(&unknown, &auth, &[3; 32], &request, &head.tag, &options),
        Err(TransportError::Protocol)
    );
}

#[test]
fn read_transport_unavailability_preserves_security_and_mutation_failures() {
    assert_eq!(
        TransportError::Io("offline".into()).for_read(),
        TransportError::Query(CommandFailure::Unavailable)
    );
    for error in [
        TransportError::Authentication,
        TransportError::Tls("certificate rejected".into()),
        TransportError::Identity,
        TransportError::Protocol,
        TransportError::Refused,
        TransportError::CommandRejected(CommandFailure::Unavailable),
        TransportError::Timeout,
    ] {
        assert_eq!(error.clone().for_read(), error);
    }
}

#[test]
fn authenticated_read_refusal_is_bound_to_body_request_and_channel() {
    let auth = PeerAuth::new([17; 32], "node-1").unwrap();
    let options = TransportOptions::default();
    let body = cell_call(CellQueryConsistency::Linearizable)
        .encode(4096)
        .unwrap();
    let request = RequestHead::new(route(), 7, &body);
    let head = request_head(&auth, &[3; 32], &request, &body, &options).unwrap();
    let denied = read_refusal_body(&request).unwrap();
    let response = response_head(&auth, &[3; 32], &request, &head.tag, denied, &options).unwrap();
    let verified =
        read_response(&response, &auth, &[3; 32], &request, &head.tag, &options).unwrap();
    assert_eq!(verified.verify(denied), Err(TransportError::Refused));
    assert_eq!(TransportError::Refused.for_read(), TransportError::Refused);
    for n in 0..denied.len() {
        let mut altered = denied.to_vec();
        altered[n] ^= 1;
        assert_eq!(
            verified.verify(&altered),
            Err(TransportError::Authentication)
        );
    }
    assert!(matches!(
        read_response(&response, &auth, &[4; 32], &request, &head.tag, &options),
        Err(TransportError::Authentication)
    ));
    let other = RequestHead::new(route(), 8, &body);
    let other_head = request_head(&auth, &[3; 32], &other, &body, &options).unwrap();
    assert!(matches!(
        read_response(
            &response,
            &auth,
            &[3; 32],
            &other,
            &other_head.tag,
            &options
        ),
        Err(TransportError::Authentication)
    ));
}

#[test]
fn read_refusal_cannot_prove_command_or_event_non_admission() {
    let auth = PeerAuth::new([17; 32], "node-1").unwrap();
    let options = TransportOptions::default();
    let body = b"request";
    for route in [
        route().for_command().unwrap(),
        route().for_event_command().unwrap(),
        route().for_command_probe().unwrap(),
        route().for_binding_retirement().unwrap(),
        route().for_event_query().unwrap(),
        route().for_enrollment().unwrap(),
        route().for_receipt().unwrap(),
        route().for_name().unwrap(),
    ] {
        let request = RequestHead::new(route, 7, body);
        assert!(matches!(
            read_refusal_body(&request),
            Err(TransportError::Protocol)
        ));
        let head = request_head(&auth, &[3; 32], &request, body, &options).unwrap();
        // Even a correctly authenticated peer cannot use the plain-read marker
        // to establish that this different operation entered no producer.
        let response =
            response_head(&auth, &[3; 32], &request, &head.tag, READ_REFUSED, &options).unwrap();
        let verified =
            read_response(&response, &auth, &[3; 32], &request, &head.tag, &options).unwrap();
        assert_eq!(verified.verify(READ_REFUSED), Err(TransportError::Protocol));
    }
}

#[test]
fn shared_command_wire_preserves_inputs_and_refuses_query_payloads() {
    let call = command_call();
    let bytes = call.encode(4096).unwrap();
    let decoded = command::CellCommandCall::decode(&bytes, 4096).unwrap();
    assert_eq!(decoded.encode(4096).unwrap(), bytes);
    assert_eq!(decoded.inputs.random, call.inputs.random);
    assert_eq!(decoded.inputs.now_unix_millis, call.inputs.now_unix_millis);
    assert_eq!(decoded.request.id, call.request.id);
    assert!(cell::CellQueryCall::decode(&bytes, 4096).is_err());
    assert!(command::CellCommandCall::decode(
        &cell_call(crate::raft::cell_groups::CellQueryConsistency::Stale)
            .encode(4096)
            .unwrap(),
        4096
    )
    .is_err());
    for end in 0..bytes.len() {
        assert!(command::CellCommandCall::decode(&bytes[..end], 4096).is_err());
    }
    let mut trailing = bytes.clone();
    trailing.push(0);
    assert!(command::CellCommandCall::decode(&trailing, 4096).is_err());
    assert!(command::CellCommandCall::decode(&bytes, bytes.len() - 1).is_err());
    let mut call = call;
    call.request.durability = Durability::S3;
    let bytes = call.encode(4096).unwrap();
    assert_eq!(
        command::CellCommandCall::decode(&bytes, 4096)
            .unwrap()
            .request
            .durability,
        Durability::S3
    );
}

#[test]
fn shared_command_purpose_is_authenticated_and_cannot_reuse_read_reply() {
    let old = identity(2);
    let target = ReplicaIdentity {
        scope: old.scope,
        member: old.member,
        node: old.node,
        disk: old.disk,
        process: old.process,
    };
    let cell = cell_observation().version.history;
    let read = Route::new_shared(
        identity(1).node_identity(),
        "node-1",
        &target,
        "node-2",
        &cell,
        [9; 32],
    )
    .unwrap();
    let write = read.clone().for_command().unwrap();
    assert!(write.is_command());
    assert!(!read.is_command());
    let auth = PeerAuth::new([17; 32], "node-1").unwrap();
    let options = TransportOptions::default();
    let body = command_call().encode(4096).unwrap();
    let request = RequestHead::new(write.clone(), 3, &body);
    let head = request_head(&auth, &[3; 32], &request, &body, &options).unwrap();
    let mut value = serde_json::to_value(&request).unwrap();
    value["route"]["purpose"] = serde_json::json!("Query");
    let changed = FrameHead {
        prefix: head.prefix,
        header: serde_json::to_vec(&value).unwrap(),
        tag: head.tag,
        payload_len: head.payload_len,
    };
    assert!(read_request(&changed, &auth, &[3; 32], &options).is_err());
    let response_body =
        command::encode_result(&Err(CommandFailure::CommandConflict), 4096).unwrap();
    let response = response_head(
        &auth,
        &[3; 32],
        &request,
        &head.tag,
        &response_body,
        &options,
    )
    .unwrap();
    let read_request = RequestHead::new(read, 3, &body);
    assert!(read_response(
        &response,
        &auth,
        &[3; 32],
        &read_request,
        &head.tag,
        &options
    )
    .is_err());
    let mut missing = serde_json::to_value(write).unwrap();
    missing.as_object_mut().unwrap().remove("purpose");
    assert!(serde_json::from_value::<Route>(missing).is_err());
}

#[test]
fn shared_command_results_bind_identity_history_and_typed_refusals() {
    let call = command_call();
    let observation = cell_observation();
    let cell = &observation.version.history;
    let token = keys().issue_cell(&observation, [9; 32], 1000).unwrap();
    let mut body = b"CLGCCS01".to_vec();
    body.extend_from_slice(&[0, 0]);
    body.push(0);
    body.push(1);
    body.extend_from_slice(&call.request.id.client.bytes());
    body.extend_from_slice(&call.request.id.sequence().to_be_bytes());
    body.extend_from_slice(&9000u64.to_be_bytes());
    string(&mut body, token.as_str()).unwrap();
    body.extend_from_slice(&2u32.to_be_bytes());
    body.extend_from_slice(b"ok");
    let decoded = command::decode_result(
        &body,
        (call.request.id, cell, Durability::Quorum),
        [9; 32],
        &keys(),
        1001,
        4096,
        MemberId::new(2).unwrap(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(decoded.value.version.observation(), &observation);
    assert_eq!(decoded.value.result, b"ok");
    let wrong = CommandId::new(call.request.id.client, 4).unwrap();
    assert!(command::decode_result(
        &body,
        (wrong, cell, Durability::Quorum),
        [9; 32],
        &keys(),
        1001,
        4096,
        MemberId::new(2).unwrap()
    )
    .is_err());
    let mut other = cell.clone();
    other.incarnation = IncarnationId::new([78; 16]).unwrap();
    assert!(command::decode_result(
        &body,
        (call.request.id, &other, Durability::Quorum),
        [9; 32],
        &keys(),
        1001,
        4096,
        MemberId::new(2).unwrap()
    )
    .is_err());
    for failure in [
        CommandFailure::CommandConflict,
        CommandFailure::CommandExpired,
        CommandFailure::SequenceGap { next: 9 },
        CommandFailure::NotLeader {
            leader: Some(MemberId::new(2).unwrap()),
        },
    ] {
        let body = command::encode_result(&Err(failure.clone()), 4096).unwrap();
        let decoded = command::decode_result(
            &body,
            (call.request.id, cell, Durability::Quorum),
            [9; 32],
            &keys(),
            1001,
            4096,
            MemberId::new(2).unwrap(),
        )
        .unwrap();
        assert_eq!(decoded.err(), Some(failure));
    }
}

#[test]
fn shared_s3_results_refuse_durability_downgrades() {
    let call = command_call();
    let observation = cell_observation();
    let cell = &observation.version.history;
    let token = keys().issue_cell(&observation, [9; 32], 1000).unwrap();
    let creation = enrollment_call().request.creation;
    let record = crate::raft::cell_groups::EnrollmentRecord::new(
        cell.clone(),
        creation,
        [9; 32],
        observation.version.image,
    )
    .unwrap();
    for achieved in [Durability::Quorum, Durability::S3] {
        let mut command = b"CLGCCS01".to_vec();
        command.extend_from_slice(&[0, 0]);
        command.extend_from_slice(&[0, durability_code(achieved)]);
        command.extend_from_slice(&call.request.id.client.bytes());
        command.extend_from_slice(&call.request.id.sequence().to_be_bytes());
        command.extend_from_slice(&9000_u64.to_be_bytes());
        string(&mut command, token.as_str()).unwrap();
        command.extend_from_slice(&0_u32.to_be_bytes());
        let mut receipt = b"CLGCRS01".to_vec();
        receipt.extend_from_slice(&[13, durability_code(achieved)]);
        receipt.extend_from_slice(&call.request.id.client.bytes());
        receipt.extend_from_slice(&call.request.id.sequence().to_be_bytes());
        string(&mut receipt, token.as_str()).unwrap();
        let enrollment = enrollment::encode_result(&Ok((&record, achieved)), 4096).unwrap();
        for required in [Durability::Quorum, Durability::S3] {
            let a = command::decode_result(
                &command,
                (call.request.id, cell, required),
                [9; 32],
                &keys(),
                1001,
                4096,
                MemberId::new(2).unwrap(),
            );
            let b = receipt::decode_result(
                &receipt,
                (call.request.id, cell, required),
                [9; 32],
                &keys(),
                1001,
                4096,
                MemberId::new(2).unwrap(),
            );
            let c =
                enrollment::decode_result(&enrollment, (creation, required), cell, [9; 32], 4096);
            if achieved < required {
                assert!(matches!(a, Err(TransportError::Authentication)));
                assert!(matches!(b, Err(TransportError::Authentication)));
                assert!(matches!(c, Err(TransportError::Authentication)));
            } else {
                assert_eq!(a.unwrap().unwrap().durability, achieved);
                assert_eq!(b.unwrap().unwrap().value.durability, achieved);
                let value = c.unwrap().unwrap();
                assert_eq!(value.record, record);
                assert_eq!(value.durability, achieved);
            }
        }
        // Unknown durability codes must not become either successful contract.
        for invalid in [0, 3, 255] {
            command[11] = invalid;
            receipt[9] = invalid;
            let mut enrollment = enrollment.clone();
            enrollment[9] = invalid;
            assert!(command::decode_result(
                &command,
                (call.request.id, cell, Durability::Quorum),
                [9; 32],
                &keys(),
                1001,
                4096,
                MemberId::new(2).unwrap()
            )
            .is_err());
            assert!(receipt::decode_result(
                &receipt,
                (call.request.id, cell, Durability::Quorum),
                [9; 32],
                &keys(),
                1001,
                4096,
                MemberId::new(2).unwrap()
            )
            .is_err());
            assert!(enrollment::decode_result(
                &enrollment,
                (creation, Durability::Quorum),
                cell,
                [9; 32],
                4096
            )
            .is_err());
        }
    }
}

fn enrollment_call() -> enrollment::CellEnrollmentCall {
    enrollment::CellEnrollmentCall {
        request: crate::raft::cell_groups::CellEnrollmentRequest {
            creation: cellule_logic::consensus::ProposalId::new([81; 16]).unwrap(),
            durability: Durability::Quorum,
        },
        inputs: crate::storage::CommandInputs {
            now_unix_millis: 1234,
            random: [82; 32],
        },
        preview: cellule_ltx::generation::ImageId::new([83; 16]).unwrap(),
        timeout_ms: 1000,
        route_epoch: 3,
        birth_digest: [84; 32],
    }
}

#[test]
fn shared_name_lookup_wire_rejects_wrong_purpose_and_unbounded_frames() {
    let call = name::CellNameCall {
        timeout_ms: 1000,
        route_epoch: 3,
        birth_digest: [84; 32],
    };
    let bytes = call.encode(4096).unwrap();
    assert_eq!(
        name::CellNameCall::decode(&bytes, 4096)
            .unwrap()
            .encode(4096)
            .unwrap(),
        bytes
    );
    for end in 0..bytes.len() {
        assert!(name::CellNameCall::decode(&bytes[..end], 4096).is_err());
    }
    let mut extra = bytes.clone();
    extra.push(0);
    assert!(name::CellNameCall::decode(&extra, 4096).is_err());
    assert!(name::CellNameCall::decode(&bytes, bytes.len() - 1).is_err());
    assert!(name::CellNameCall::decode(&enrollment_call().encode(4096).unwrap(), 4096).is_err());
    assert!(enrollment::CellEnrollmentCall::decode(&bytes, 4096).is_err());
    assert!(command::CellCommandCall::decode(&bytes, 4096).is_err());
    assert!(cell::CellQueryCall::decode(&bytes, 4096).is_err());
    for call in [
        name::CellNameCall {
            timeout_ms: 0,
            ..call
        },
        name::CellNameCall {
            timeout_ms: 60_001,
            route_epoch: 3,
            birth_digest: [84; 32],
        },
        name::CellNameCall {
            timeout_ms: 1000,
            route_epoch: 0,
            birth_digest: [84; 32],
        },
        name::CellNameCall {
            timeout_ms: 1000,
            route_epoch: 3,
            birth_digest: [0; 32],
        },
    ] {
        assert!(call.encode(4096).is_err());
    }
}

#[test]
fn shared_name_lookup_returns_current_incarnation_only_for_the_bound_name() {
    let actual = cell_observation().version.history;
    let record = crate::raft::cell_groups::EnrollmentRecord::new(
        actual.clone(),
        enrollment_call().request.creation,
        [9; 32],
        cell_observation().version.image,
    )
    .unwrap();
    let mut candidate = actual.clone();
    candidate.incarnation = cellule_logic::consensus::IncarnationId::new([85; 16]).unwrap();
    let bytes = name::encode_result(&Ok(Some(record.clone())), 4096).unwrap();
    assert_eq!(
        name::decode_result(&bytes, &candidate, [9; 32], 4096)
            .unwrap()
            .unwrap(),
        Some(record)
    );
    let mut foreign = candidate.clone();
    foreign.cell = cellule_logic::cell_group::CellId::new("Counter:foreign").unwrap();
    assert!(name::decode_result(&bytes, &foreign, [9; 32], 4096).is_err());
    foreign = candidate.clone();
    foreign.namespace = cellule_logic::consensus::NamespaceId::new([86; 16]).unwrap();
    assert!(name::decode_result(&bytes, &foreign, [9; 32], 4096).is_err());
    assert!(name::decode_result(&bytes, &candidate, [8; 32], 4096).is_err());
    for end in 0..bytes.len() {
        assert!(name::decode_result(&bytes[..end], &candidate, [9; 32], 4096).is_err());
    }
    let mut extra = bytes.clone();
    extra.push(0);
    assert!(name::decode_result(&extra, &candidate, [9; 32], 4096).is_err());
    assert!(name::decode_result(&bytes, &candidate, [9; 32], bytes.len() - 1).is_err());
    let absent = name::encode_result(&Ok(None), 4096).unwrap();
    assert_eq!(
        name::decode_result(&absent, &candidate, [9; 32], 4096)
            .unwrap()
            .unwrap(),
        None
    );
    let refused = name::encode_result(&Err(CommandFailure::Unavailable), 4096).unwrap();
    assert_eq!(
        name::decode_result(&refused, &candidate, [9; 32], 4096).unwrap(),
        Err(CommandFailure::Unavailable)
    );
}

#[test]
fn shared_name_lookup_purpose_is_read_only_and_authenticated() {
    let read = Route::new_shared(
        identity(1).node_identity(),
        "node-1",
        &identity(2),
        "node-2",
        &cell_observation().version.history,
        [9; 32],
    )
    .unwrap();
    let route = read.clone().for_name().unwrap();
    assert!(route.is_name());
    assert!(!route.requires_command_grant());
    assert!(!read.is_name());
    assert!(!route.is_command());
    assert!(!route.is_enrollment());
    let auth = PeerAuth::new([17; 32], "node-1").unwrap();
    let options = TransportOptions::default();
    let body = name::CellNameCall {
        timeout_ms: 1000,
        route_epoch: 3,
        birth_digest: [84; 32],
    }
    .encode(4096)
    .unwrap();
    let request = RequestHead::new(route, 4, &body);
    let head = request_head(&auth, &[3; 32], &request, &body, &options).unwrap();
    for purpose in ["Query", "Command", "CommandProbe", "Enrollment", "Receipt"] {
        let mut value = serde_json::to_value(&request).unwrap();
        value["route"]["purpose"] = serde_json::json!(purpose);
        let changed = FrameHead {
            prefix: head.prefix,
            header: serde_json::to_vec(&value).unwrap(),
            tag: head.tag,
            payload_len: head.payload_len,
        };
        assert!(read_request(&changed, &auth, &[3; 32], &options).is_err());
    }
    let bytes = name::encode_result(&Ok(None), 4096).unwrap();
    let response = response_head(&auth, &[3; 32], &request, &head.tag, &bytes, &options).unwrap();
    for other in [
        read.clone(),
        read.clone().for_command().unwrap(),
        read.for_enrollment().unwrap(),
    ] {
        let other = RequestHead::new(other, 4, &body);
        assert!(read_response(&response, &auth, &[3; 32], &other, &head.tag, &options).is_err());
    }
}

fn binding_source_call(history: &CellHistory) -> binding::SourceCall {
    use crate::raft::execution::binding_seal::{
        ExpectedSourceDecision, PrepareRead, PrepareSource, Request,
    };

    let mut client = [19; 16];
    client[..4].copy_from_slice(b"RCB1");
    let parent = [19_u8; 16];
    let fingerprint = [20_u8; 32];
    let intent_digest = [21_u8; 32];
    let intent = serde_json::from_value(serde_json::json!({
        "key": {"client": parent, "sequence": 3, "ordinal": 1, "fingerprint": fingerprint},
        "digest": intent_digest,
    }))
    .unwrap();
    binding::SourceCall {
        source: PrepareSource {
            cluster: history.cluster.bytes(),
            namespace: history.namespace.bytes(),
            cell: "Counter:source".into(),
            incarnation: [22; 16],
            schema: [23; 32],
            minimum: 2,
            request: PrepareRead {
                expected: ExpectedSourceDecision::Prepared,
                intent,
                target: Request {
                    format: 1,
                    target_history: crate::raft::cell_groups::cell_image_history_digest(history),
                    source_claim: [24; 32],
                    client,
                    sequence: 1,
                    operation: "Add".into(),
                    contract: [25; 32],
                    request_digest: [26; 32],
                    durability: 2,
                    retry_until_ms: 60_000,
                },
                target_schema: [9; 32],
                deadline_unix_ms: 5000,
            },
        },
        timeout_ms: 500,
        route_epoch: 3,
        birth_digest: [84; 32],
    }
}

#[test]
fn binding_reservation_uses_its_own_bounded_authenticated_request() {
    use crate::raft::execution::binding_seal::{
        ExpectedSourceDecision, TargetOperation, TargetRead,
    };
    use crate::storage::raft_binding_recovery::{ClaimOutcome, ReceiptReference};

    let history = cell_observation().version.history;
    let call = binding_source_call(&history);
    let bytes = call.encode(8192, TargetRead::Reservation).unwrap();
    assert!(binding::SourceCall::decode(&bytes, bytes.len() - 1, TargetRead::Reservation).is_err());
    assert!(binding::Call::decode(&bytes, 8192).is_err());
    let decoded = binding::SourceCall::decode(&bytes, 8192, TargetRead::Reservation).unwrap();
    assert!(decoded.source.request.target == call.source.request.target);
    assert_eq!(decoded.source.request.deadline_unix_ms, 5000);
    let mut aborted = decoded;
    aborted.source.request.expected = ExpectedSourceDecision::Aborted(ReceiptReference {
        client: [32; 16],
        sequence: 2,
        retry_until_ms: 60_000,
        durability: 2,
        candidate_lost: false,
        outcome: ClaimOutcome::AbortReservation,
    });
    assert!(aborted.encode(8192, TargetRead::Reservation).is_err());
    let mut invalid_reserve = bytes[..8].to_vec();
    invalid_reserve.extend(serde_json::to_vec(&aborted).unwrap());
    assert!(binding::SourceCall::decode(&invalid_reserve, 8192, TargetRead::Reservation).is_err());
    let mut routed = binding::TargetCall::decode(&bytes, 8192, TargetRead::Reservation).unwrap();
    assert!(matches!(&routed.operation, TargetOperation::Reserve(_)));
    assert_eq!(routed.encode(8192).unwrap(), bytes);
    routed.timeout_ms = 250;
    let retry =
        binding::SourceCall::decode(&routed.encode(8192).unwrap(), 8192, TargetRead::Reservation)
            .unwrap();
    assert_eq!(retry.timeout_ms, 250);
    assert_eq!(
        serde_json::to_vec(&retry.source).unwrap(),
        serde_json::to_vec(&call.source).unwrap()
    );

    let route = Route::new_shared(
        identity(1).node_identity(),
        "node-1",
        &identity(2),
        "node-2",
        &history,
        [9; 32],
    )
    .unwrap()
    .for_binding_reservation()
    .unwrap();
    assert!(route.is_binding_reservation() && route.requires_command_grant());
    let auth = PeerAuth::new([17; 32], "node-1").unwrap();
    let options = TransportOptions::default();
    let request = RequestHead::new(route, 4, &bytes);
    let head = request_head(&auth, &[3; 32], &request, &bytes, &options).unwrap();
    for purpose in ["Query", "BindingRetirement", "BindingPrepare"] {
        let mut value = serde_json::to_value(&request).unwrap();
        value["route"]["purpose"] = serde_json::json!(purpose);
        let changed = FrameHead {
            prefix: head.prefix,
            header: serde_json::to_vec(&value).unwrap(),
            tag: head.tag,
            payload_len: head.payload_len,
        };
        assert!(read_request(&changed, &auth, &[3; 32], &options).is_err());
    }

    let observation = cell_observation();
    let keys = keys();
    let token = keys.issue_cell(&observation, [9; 32], 1000).unwrap();
    let operation = routed.operation;
    let reply =
        binding::encode_observation(&token, Durability::S3, &[1], &operation, 8192).unwrap();
    let decode = |reply: &[u8], operation: &TargetOperation| {
        binding::decode_reply(
            reply,
            operation,
            (
                &history,
                [9; 32],
                &keys,
                1000,
                8192,
                MemberId::new(2).unwrap(),
            ),
        )
    };
    let verified = decode(&reply, &operation).unwrap();
    assert_eq!(verified.durability, Durability::S3);
    assert_eq!(verified.operation_digest, operation.proof_digest().unwrap());
    assert_eq!(verified.observation, observation);
    assert!(decode(
        &reply,
        &TargetOperation::Retire(call.source.request.target.clone())
    )
    .is_err());
    assert!(binding::encode_observation(&token, Durability::S3, &[2], &operation, 8192).is_err());
    let mut new_deadline = call.source.clone();
    new_deadline.request.deadline_unix_ms += 1;
    let mut new_schema = call.source.clone();
    new_schema.schema[0] ^= 1;
    let mut new_history = call.source.clone();
    new_history.incarnation[0] ^= 1;
    let mut weaker_source = call.source.clone();
    weaker_source.minimum = 1;
    for changed in [new_deadline, new_schema, new_history, weaker_source] {
        assert!(matches!(
            decode(&reply, &TargetOperation::Reserve(Box::new(changed))),
            Err(TransportError::Authentication)
        ));
    }
}

#[test]
fn binding_abort_requires_its_purpose_and_exact_pre_arm_claim() {
    use crate::raft::execution::binding_seal::{
        ExpectedSourceDecision, TargetOperation, TargetRead,
    };
    use crate::storage::raft_binding_recovery::{ClaimOutcome, ReceiptReference};

    let observation = cell_observation();
    let history = &observation.version.history;
    let mut call = binding_source_call(history);
    call.source.request.deadline_unix_ms = 1;
    call.source.request.target.retry_until_ms = 2;
    assert!(call.encode(8192, TargetRead::Abort).is_err());
    let claim = ReceiptReference {
        client: [32; 16],
        sequence: 2,
        retry_until_ms: 60_000,
        durability: 2,
        candidate_lost: false,
        outcome: ClaimOutcome::AbortReservation,
    };
    call.source.request.expected = ExpectedSourceDecision::Aborted(claim.clone());
    let bytes = call.encode(8192, TargetRead::Abort).unwrap();
    let routed = binding::TargetCall::decode(&bytes, 8192, TargetRead::Abort).unwrap();
    assert_eq!(routed.timeout_ms, 500);
    assert_eq!(routed.encode(8192).unwrap(), bytes);
    assert!(binding::TargetCall::decode(&bytes, bytes.len() - 1, TargetRead::Abort).is_err());
    assert!(binding::TargetCall::decode(&bytes, 8192, TargetRead::Retirement).is_err());
    assert!(binding::TargetCall::decode(&bytes, 8192, TargetRead::Reservation).is_err());
    let mut wrong_claim = claim.clone();
    wrong_claim.outcome = ClaimOutcome::RetireChild;
    let mut candidate_lost = claim.clone();
    candidate_lost.candidate_lost = true;
    for invalid in [wrong_claim, candidate_lost] {
        call.source.request.expected = ExpectedSourceDecision::Aborted(invalid);
        assert!(call.encode(8192, TargetRead::Abort).is_err());
        let mut malformed = bytes[..8].to_vec();
        malformed.extend(serde_json::to_vec(&call).unwrap());
        assert!(binding::TargetCall::decode(&malformed, 8192, TargetRead::Abort).is_err());
    }

    let route = route().for_binding_abort().unwrap();
    assert!(route.is_binding_abort() && route.requires_command_grant());
    let auth = PeerAuth::new([17; 32], "node-1").unwrap();
    let options = TransportOptions::default();
    let request = RequestHead::new(route, 4, &bytes);
    let head = request_head(&auth, &[3; 32], &request, &bytes, &options).unwrap();
    assert!(read_request(&head, &auth, &[3; 32], &options).is_ok());
    for purpose in [
        "Query",
        "BindingRetirement",
        "BindingReservation",
        "BindingPrepare",
    ] {
        let mut value = serde_json::to_value(&request).unwrap();
        value["route"]["purpose"] = serde_json::json!(purpose);
        let changed = FrameHead {
            prefix: head.prefix,
            header: serde_json::to_vec(&value).unwrap(),
            tag: head.tag,
            payload_len: head.payload_len,
        };
        assert!(read_request(&changed, &auth, &[3; 32], &options).is_err());
    }

    let keys = keys();
    let token = keys.issue_cell(&observation, [9; 32], 1000).unwrap();
    let operation = routed.operation;
    assert!(matches!(&operation, TargetOperation::Abort(_)));
    let reply =
        binding::encode_observation(&token, Durability::S3, &[3], &operation, 8192).unwrap();
    let decode = |bytes: &[u8], operation: &TargetOperation| {
        binding::decode_reply(
            bytes,
            operation,
            (
                history,
                [9; 32],
                &keys,
                1000,
                8192,
                MemberId::new(2).unwrap(),
            ),
        )
    };
    let verified = decode(&reply, &operation).unwrap();
    assert!(verified.kind == TargetRead::Abort);
    assert_eq!(verified.observation, observation);
    assert_eq!(verified.operation_digest, operation.proof_digest().unwrap());
    assert_eq!(verified.durability, Durability::S3);
    for state in [0, 1, 2] {
        assert!(
            binding::encode_observation(&token, Durability::S3, &[state], &operation, 8192)
                .is_err()
        );
        let mut wrong_outcome = reply.clone();
        wrong_outcome[8 + 32 + 1] = state;
        assert!(matches!(
            decode(&wrong_outcome, &operation),
            Err(TransportError::Protocol)
        ));
    }
    let weaker =
        binding::encode_observation(&token, Durability::Quorum, &[3], &operation, 8192).unwrap();
    assert!(matches!(
        decode(&weaker, &operation),
        Err(TransportError::Authentication)
    ));
    let mut changed_claim = claim;
    changed_claim.sequence += 1;
    call.source.request.expected = ExpectedSourceDecision::Aborted(changed_claim);
    let changed = TargetOperation::Abort(Box::new(call.source.clone()));
    assert!(matches!(
        decode(&reply, &changed),
        Err(TransportError::Authentication)
    ));
    let reserve = TargetOperation::Reserve(Box::new(call.source));
    assert!(matches!(
        decode(&reply, &reserve),
        Err(TransportError::Authentication)
    ));
    let error = binding::encode_reply(&Err(CommandFailure::Unavailable), &operation, 8192).unwrap();
    assert!(matches!(
        decode(&error, &operation),
        Err(TransportError::Command(CommandFailure::Unavailable))
    ));
}

#[test]
fn armed_reservation_retirement_requires_exact_arm_and_settlement_outcome() {
    use crate::raft::execution::binding_seal::{
        ExpectedSourceDecision, TargetOperation, TargetRead,
    };
    use crate::raft::receipts::BindingSettlementOutcome;
    use crate::storage::raft_binding_recovery::{ClaimOutcome, ReceiptReference};

    let observation = cell_observation();
    let history = &observation.version.history;
    let mut call = binding_source_call(history);
    call.source.request.deadline_unix_ms = 1;
    call.source.request.target.retry_until_ms = 2;
    let arm = [31; 32];
    let claim = ReceiptReference {
        client: [32; 16],
        sequence: 2,
        retry_until_ms: 60_000,
        durability: 2,
        candidate_lost: false,
        outcome: ClaimOutcome::RetireReservation,
    };
    let kind = TargetRead::RetireReservation;
    let retiring = |arm, claim| ExpectedSourceDecision::Retiring { arm, claim };
    call.source.request.expected = retiring(arm, claim.clone());
    let bytes = call.encode(8192, kind).unwrap();
    let decoded = binding::TargetCall::decode(&bytes, 8192, kind).unwrap();
    assert!(matches!(
        &decoded.operation,
        TargetOperation::RetireReservation(_)
    ));
    assert_eq!(decoded.timeout_ms, 500);
    assert_eq!(decoded.encode(8192).unwrap(), bytes);
    assert!(binding::TargetCall::decode(&bytes, bytes.len() - 1, kind).is_err());
    for other in [
        TargetRead::Retirement,
        TargetRead::Reservation,
        TargetRead::Abort,
    ] {
        assert!(binding::TargetCall::decode(&bytes, 8192, other).is_err());
    }
    let mut wrong_claim = claim.clone();
    wrong_claim.outcome = ClaimOutcome::AbortReservation;
    for wrong in [
        ExpectedSourceDecision::Armed(arm),
        retiring([0; 32], claim.clone()),
        retiring(arm, wrong_claim),
    ] {
        call.source.request.expected = wrong;
        assert!(call.encode(8192, kind).is_err());
        let mut malformed = bytes[..8].to_vec();
        malformed.extend(serde_json::to_vec(&call).unwrap());
        assert!(binding::TargetCall::decode(&malformed, 8192, kind).is_err());
    }

    let route = route().for_binding_retire_reservation().unwrap();
    assert!(route.is_binding_retire_reservation() && route.requires_command_grant());
    let auth = PeerAuth::new([17; 32], "node-1").unwrap();
    let options = TransportOptions::default();
    let request = RequestHead::new(route, 4, &bytes);
    let head = request_head(&auth, &[3; 32], &request, &bytes, &options).unwrap();
    assert!(read_request(&head, &auth, &[3; 32], &options).is_ok());
    for purpose in [
        "Query",
        "BindingRetirement",
        "BindingReservation",
        "BindingAbort",
    ] {
        let mut value = serde_json::to_value(&request).unwrap();
        value["route"]["purpose"] = serde_json::json!(purpose);
        let changed = FrameHead {
            prefix: head.prefix,
            header: serde_json::to_vec(&value).unwrap(),
            tag: head.tag,
            payload_len: head.payload_len,
        };
        assert!(read_request(&changed, &auth, &[3; 32], &options).is_err());
    }

    let keys = keys();
    let token = keys.issue_cell(&observation, [9; 32], 1000).unwrap();
    let operation = decoded.operation;
    let served_by = MemberId::new(2).unwrap();
    let decode = |bytes: &[u8], operation: &TargetOperation| {
        binding::decode_reply(
            bytes,
            operation,
            (history, [9; 32], &keys, 1000, 8192, served_by),
        )
    };
    for outcome in [
        BindingSettlementOutcome::Sealed,
        BindingSettlementOutcome::OriginalReceipt,
        BindingSettlementOutcome::Expired,
        BindingSettlementOutcome::Interrupted,
    ] {
        let reply =
            binding::encode_observation(&token, Durability::S3, &[outcome as u8], &operation, 8192)
                .unwrap();
        let verified = decode(&reply, &operation).unwrap();
        assert!(verified.kind == kind);
        assert_eq!(verified.observation, observation);
        assert_eq!(verified.operation_digest, operation.proof_digest().unwrap());

        let mut wrong_outcome = reply.clone();
        wrong_outcome[8 + 32 + 1] = BindingSettlementOutcome::AbortedBeforeArm as u8;
        assert!(matches!(
            decode(&wrong_outcome, &operation),
            Err(TransportError::Protocol)
        ));
        let mut different_claim = claim.clone();
        different_claim.sequence += 1;
        for expected in [
            retiring([30; 32], claim.clone()),
            retiring(arm, different_claim),
        ] {
            call.source.request.expected = expected;
            let changed = TargetOperation::RetireReservation(Box::new(call.source.clone()));
            assert!(matches!(
                decode(&reply, &changed),
                Err(TransportError::Authentication)
            ));
        }
    }

    let failure =
        binding::encode_reply(&Err(CommandFailure::Unavailable), &operation, 8192).unwrap();
    assert!(matches!(
        decode(&failure, &operation),
        Err(TransportError::Command(CommandFailure::Unavailable))
    ));
    let id = CommandId::new(crate::raft::effects::system_client(history).unwrap(), 1).unwrap();
    let mut command_reply = b"CLGCCS01".to_vec();
    command_reply.extend_from_slice(&[0, 0, 0, durability_code(Durability::S3)]);
    command::put_command_id(&mut command_reply, id);
    command_reply.extend_from_slice(&60_000_u64.to_be_bytes());
    string(&mut command_reply, token.as_str()).unwrap();
    command_reply.extend_from_slice(&1_u32.to_be_bytes());
    command_reply.push(BindingSettlementOutcome::Sealed as u8);
    assert!(command::decode_reply(
        &command_reply,
        (id, history, Durability::S3),
        [9; 32],
        &keys,
        1000,
        8192,
        served_by
    )
    .unwrap()
    .result
    .is_ok());
    let mut generic_success = failure[..8 + 32].to_vec();
    command::put_command_id(&mut generic_success, id);
    generic_success.extend(command_reply);
    assert!(decode(&generic_success, &operation).is_err());
}

#[test]
fn binding_retirement_is_bounded_and_has_an_authenticated_command_purpose() {
    use crate::raft::execution::binding_seal::{Request, TargetOperation};

    let mut client = [19; 16];
    client[..4].copy_from_slice(b"RCB1");
    let observation = cell_observation();
    let call = binding::Call {
        request: crate::raft::execution::binding_seal::Request {
            format: 1,
            target_history: crate::raft::cell_groups::cell_image_history_digest(
                &observation.version.history,
            ),
            source_claim: [20; 32],
            client,
            sequence: 1,
            operation: "Add".into(),
            contract: [21; 32],
            request_digest: [22; 32],
            durability: 2,
            retry_until_ms: 60_000,
        },
        timeout_ms: 5000,
        route_epoch: 3,
        birth_digest: [84; 32],
    };
    let body = call.encode(8192).unwrap();
    assert_eq!(
        binding::Call::decode(&body, 8192)
            .unwrap()
            .encode(8192)
            .unwrap(),
        body
    );
    for end in 0..body.len() {
        assert!(binding::Call::decode(&body[..end], 8192).is_err());
    }
    assert!(binding::Call::decode(&body, body.len() - 1).is_err());
    assert!(command::CellCommandCall::decode(&body, 8192).is_err());
    let mut invalid = binding::Call::decode(&body, 8192).unwrap();
    invalid.request.client = [19; 16];
    assert!(invalid.encode(8192).is_err());
    let keys = keys();
    let token = keys.issue_cell(&observation, [9; 32], 1000).unwrap();
    let decode = |reply: &[u8], request: &Request| {
        binding::decode_reply(
            reply,
            &TargetOperation::Retire(request.clone()),
            (
                &observation.version.history,
                [9; 32],
                &keys,
                1000,
                8192,
                MemberId::new(2).unwrap(),
            ),
        )
    };
    let encode = |durability, outcome: &[u8], request: &Request, limit| {
        binding::encode_observation(
            &token,
            durability,
            outcome,
            &TargetOperation::Retire(request.clone()),
            limit,
        )
    };
    let proof = encode(Durability::S3, &[1], &call.request, 8192).unwrap();
    decode(&proof, &call.request).unwrap();
    let mut other_intent = call.request.clone();
    other_intent.source_claim = [23; 32];
    assert!(decode(&proof, &other_intent).is_err());
    let mut other_target = call.request.clone();
    other_target.target_history = [24; 32];
    let other_proof = encode(Durability::S3, &[1], &other_target, 8192).unwrap();
    assert!(decode(&other_proof, &other_target).is_err());
    let floor = encode(Durability::S3, &[2], &call.request, 8192).unwrap();
    decode(&floor, &call.request).unwrap();
    let mut vacant = floor;
    vacant[8 + 32 + 1] = 0;
    assert!(decode(&vacant, &call.request).is_err());
    assert!(encode(Durability::S3, &[0], &call.request, 8192).is_err());
    assert!(decode(&proof, &invalid.request).is_err());
    assert!(decode(&proof[..proof.len() - 1], &call.request).is_err());
    assert!(encode(Durability::S3, &[1], &call.request, proof.len() - 1).is_err());
    let weak = encode(Durability::Quorum, &[2], &call.request, 8192).unwrap();
    assert!(decode(&weak, &call.request).is_err());
    let read = Route::new_shared(
        identity(1).node_identity(),
        "node-1",
        &identity(2),
        "node-2",
        &cell_observation().version.history,
        [9; 32],
    )
    .unwrap();
    let retirement = read.clone().for_binding_retirement().unwrap();
    assert!(retirement.requires_command_grant());
    assert!(retirement.is_binding_retirement());
    assert!(!read.requires_command_grant());
    let auth = PeerAuth::new([17; 32], "node-1").unwrap();
    let options = TransportOptions::default();
    let request = RequestHead::new(retirement, 4, &body);
    let head = request_head(&auth, &[3; 32], &request, &body, &options).unwrap();
    for purpose in ["Query", "Command", "Enrollment", "Receipt", "Name"] {
        let mut value = serde_json::to_value(&request).unwrap();
        value["route"]["purpose"] = serde_json::json!(purpose);
        let changed = FrameHead {
            prefix: head.prefix,
            header: serde_json::to_vec(&value).unwrap(),
            tag: head.tag,
            payload_len: head.payload_len,
        };
        assert!(read_request(&changed, &auth, &[3; 32], &options).is_err());
    }
}

#[test]
fn shared_enrollment_wire_preserves_captured_identity_and_inputs() {
    let call = enrollment_call();
    let bytes = call.encode(4096).unwrap();
    let decoded = enrollment::CellEnrollmentCall::decode(&bytes, 4096).unwrap();
    assert_eq!(decoded.encode(4096).unwrap(), bytes);
    assert_eq!(decoded.request.creation, call.request.creation);
    assert_eq!(decoded.preview, call.preview);
    assert_eq!(decoded.inputs.random, call.inputs.random);
    assert_eq!(decoded.inputs.now_unix_millis, call.inputs.now_unix_millis);
    for end in 0..bytes.len() {
        assert!(enrollment::CellEnrollmentCall::decode(&bytes[..end], 4096).is_err());
    }
    let mut extra = bytes.clone();
    extra.push(0);
    assert!(enrollment::CellEnrollmentCall::decode(&extra, 4096).is_err());
    assert!(enrollment::CellEnrollmentCall::decode(&bytes, bytes.len() - 1).is_err());
    assert!(
        enrollment::CellEnrollmentCall::decode(&command_call().encode(4096).unwrap(), 4096)
            .is_err()
    );
    assert!(command::CellCommandCall::decode(&bytes, 4096).is_err());
    assert!(cell::CellQueryCall::decode(&bytes, 4096).is_err());
    let mut call = call;
    call.request.durability = Durability::S3;
    let bytes = call.encode(4096).unwrap();
    assert_eq!(
        enrollment::CellEnrollmentCall::decode(&bytes, 4096)
            .unwrap()
            .request
            .durability,
        Durability::S3
    );
    call.request.durability = Durability::Quorum;
    call.timeout_ms = 0;
    assert!(call.encode(4096).is_err());
}

#[test]
fn shared_enrollment_purpose_cannot_be_reinterpreted_as_command_or_read() {
    let old = identity(2);
    let target = ReplicaIdentity {
        scope: old.scope,
        member: old.member,
        node: old.node,
        disk: old.disk,
        process: old.process,
    };
    let read = Route::new_shared(
        identity(1).node_identity(),
        "node-1",
        &target,
        "node-2",
        &cell_observation().version.history,
        [9; 32],
    )
    .unwrap();
    let enrollment = read.clone().for_enrollment().unwrap();
    assert!(enrollment.requires_command_grant());
    assert!(enrollment.is_enrollment());
    assert!(!enrollment.is_command());
    let auth = PeerAuth::new([17; 32], "node-1").unwrap();
    let options = TransportOptions::default();
    let body = enrollment_call().encode(4096).unwrap();
    let request = RequestHead::new(enrollment, 4, &body);
    let head = request_head(&auth, &[3; 32], &request, &body, &options).unwrap();
    for purpose in ["Query", "Command"] {
        let mut value = serde_json::to_value(&request).unwrap();
        value["route"]["purpose"] = serde_json::json!(purpose);
        let changed = FrameHead {
            prefix: head.prefix,
            header: serde_json::to_vec(&value).unwrap(),
            tag: head.tag,
            payload_len: head.payload_len,
        };
        assert!(read_request(&changed, &auth, &[3; 32], &options).is_err());
    }
    let failure = enrollment_refusal(CommandFailure::CommandConflict, false);
    let bytes = enrollment::encode_result(&Err(&failure), 4096).unwrap();
    let response = response_head(&auth, &[3; 32], &request, &head.tag, &bytes, &options).unwrap();
    for route in [read.clone(), read.for_command().unwrap()] {
        let other = RequestHead::new(route, 4, &body);
        assert!(read_response(&response, &auth, &[3; 32], &other, &head.tag, &options).is_err());
    }
}

#[test]
fn shared_enrollment_reply_binds_creation_cell_schema_and_initial_image() {
    let call = enrollment_call();
    let cell = cell_observation().version.history;
    let image = cell_observation().version.image;
    let record = crate::raft::cell_groups::EnrollmentRecord::new(
        cell.clone(),
        call.request.creation,
        [9; 32],
        image,
    )
    .unwrap();
    let bytes = enrollment::encode_result(&Ok((&record, Durability::Quorum)), 4096).unwrap();
    assert_eq!(
        enrollment::decode_result(
            &bytes,
            (call.request.creation, Durability::Quorum),
            &cell,
            [9; 32],
            4096
        )
        .unwrap()
        .unwrap()
        .record,
        record
    );
    let mut other = cell.clone();
    other.incarnation = cellule_logic::consensus::IncarnationId::new([85; 16]).unwrap();
    assert!(enrollment::decode_result(
        &bytes,
        (call.request.creation, Durability::Quorum),
        &other,
        [9; 32],
        4096
    )
    .is_err());
    assert!(enrollment::decode_result(
        &bytes,
        (call.request.creation, Durability::Quorum),
        &cell,
        [8; 32],
        4096
    )
    .is_err());
    assert!(enrollment::decode_result(
        &bytes,
        (
            cellule_logic::consensus::ProposalId::new([86; 16]).unwrap(),
            Durability::Quorum
        ),
        &cell,
        [9; 32],
        4096
    )
    .is_err());
    for end in 0..bytes.len() {
        assert!(enrollment::decode_result(
            &bytes[..end],
            (call.request.creation, Durability::Quorum),
            &cell,
            [9; 32],
            4096
        )
        .is_err());
    }
    let mut extra = bytes.clone();
    extra.push(0);
    assert!(enrollment::decode_result(
        &extra,
        (call.request.creation, Durability::Quorum),
        &cell,
        [9; 32],
        4096
    )
    .is_err());
    for failure in [
        CommandFailure::CommandConflict,
        CommandFailure::NotLeader {
            leader: Some(MemberId::new(2).unwrap()),
        },
        CommandFailure::Overloaded,
    ] {
        let original = enrollment_refusal(failure.clone(), false);
        let bytes = enrollment::encode_result(&Err(&original), 4096).unwrap();
        let decoded = enrollment::decode_result(
            &bytes,
            (call.request.creation, Durability::Quorum),
            &cell,
            [9; 32],
            4096,
        )
        .unwrap()
        .unwrap_err();
        assert_eq!(decoded.creation, original.creation);
        assert!(!decoded.ambiguous);
        assert!(matches!(decoded.cause.as_ref(),
            CellDispatchError::Failed(DispatchFailure(DispatchFault::Execution(ExecutionError::Refused(actual)))) if actual == &failure));
    }
}

fn enrollment_refusal(failure: CommandFailure, ambiguous: bool) -> CellEnrollmentError {
    CellEnrollmentError {
        creation: enrollment_call().request.creation,
        ambiguous,
        cause: Box::new(CellDispatchError::execution(ExecutionError::Refused(
            failure,
        ))),
    }
}

#[test]
fn enrollment_reply_preserves_typed_runtime_cause_and_entry_disposition() {
    let call = enrollment_call();
    let cell = cell_observation().version.history;
    for ambiguous in [false, true] {
        for reason in [
            RuntimeError::NotReady,
            RuntimeError::NotFound,
            RuntimeError::NotLeader,
            RuntimeError::Overloaded,
            RuntimeError::DeadlineExceeded,
            RuntimeError::Closed,
            RuntimeError::StaleCompletion,
        ] {
            let expected = std::mem::discriminant(&reason);
            let original = CellEnrollmentError {
                creation: call.request.creation,
                ambiguous,
                cause: Box::new(CellDispatchError::runtime(reason)),
            };
            let bytes = enrollment::encode_result(&Err(&original), 4096).unwrap();
            let decoded = enrollment::decode_result(
                &bytes,
                (call.request.creation, Durability::S3),
                &cell,
                [9; 32],
                4096,
            )
            .unwrap()
            .unwrap_err();
            assert_eq!(decoded.creation, original.creation);
            assert_eq!(decoded.ambiguous, ambiguous);
            let CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(actual))) =
                decoded.cause.as_ref()
            else {
                panic!("runtime enrollment failure changed its domain");
            };
            assert_eq!(std::mem::discriminant(actual), expected);
        }
    }
}

#[test]
fn enrollment_non_entry_reply_rejects_foreign_creation_and_malformed_disposition() {
    let call = enrollment_call();
    let cell = cell_observation().version.history;
    let failure = CellEnrollmentError {
        creation: call.request.creation,
        ambiguous: false,
        cause: Box::new(CellDispatchError::runtime(RuntimeError::NotReady)),
    };
    let bytes = enrollment::encode_result(&Err(&failure), 4096).unwrap();
    let decode = |body: &[u8]| {
        enrollment::decode_result(
            body,
            (call.request.creation, Durability::S3),
            &cell,
            [9; 32],
            4096,
        )
    };
    assert!(matches!(
        enrollment::decode_result(
            &bytes,
            (ProposalId::new([231; 16]).unwrap(), Durability::S3),
            &cell,
            [9; 32],
            4096
        ),
        Err(TransportError::Authentication)
    ));
    for end in 0..bytes.len() {
        assert!(decode(&bytes[..end]).is_err());
    }
    let mut extra = bytes.clone();
    extra.push(0);
    assert!(matches!(decode(&extra), Err(TransportError::Protocol)));
    // Every field that could claim non-entry must reject unknown encodings.
    for offset in [25, 26, 27] {
        let mut changed = bytes.clone();
        changed[offset] = 255;
        assert!(matches!(decode(&changed), Err(TransportError::Protocol)));
    }
    assert!(enrollment::decode_result(
        &bytes,
        (call.request.creation, Durability::S3),
        &cell,
        [9; 32],
        bytes.len() - 1
    )
    .is_err());
    assert!(enrollment::encode_result(&Err(&failure), bytes.len() - 1).is_err());
}

fn receipt_call() -> receipt::CellReceiptCall {
    let command = command_call();
    receipt::CellReceiptCall {
        request: crate::raft::cell_groups::CellReceiptRequest {
            id: command.request.id,
            contract: command.request.contract,
            input: command.request.input,
            durability: command.request.durability,
        },
        timeout_ms: command.timeout_ms,
        route_epoch: command.route_epoch,
        birth_digest: command.birth_digest,
    }
}

#[test]
fn shared_receipt_wire_refuses_command_payloads_and_preserves_identity() {
    let call = receipt_call();
    let bytes = call.encode(4096).unwrap();
    let decoded = receipt::CellReceiptCall::decode(&bytes, 4096).unwrap();
    assert_eq!(decoded.encode(4096).unwrap(), bytes);
    assert_eq!(decoded.request.id, call.request.id);
    for end in 0..bytes.len() {
        assert!(receipt::CellReceiptCall::decode(&bytes[..end], 4096).is_err());
    }
    let mut extra = bytes.clone();
    extra.push(0);
    assert!(receipt::CellReceiptCall::decode(&extra, 4096).is_err());
    assert!(receipt::CellReceiptCall::decode(&bytes, bytes.len() - 1).is_err());
    assert!(command::CellCommandCall::decode(&bytes, 4096).is_err());
    assert!(enrollment::CellEnrollmentCall::decode(&bytes, 4096).is_err());
    assert!(cell::CellQueryCall::decode(&bytes, 4096).is_err());
    assert!(receipt::CellReceiptCall::decode(&command_call().encode(4096).unwrap(), 4096).is_err());
    let mut call = call;
    call.request.durability = Durability::S3;
    let bytes = call.encode(4096).unwrap();
    assert_eq!(
        receipt::CellReceiptCall::decode(&bytes, 4096)
            .unwrap()
            .request
            .durability,
        Durability::S3
    );
}

#[test]
fn shared_receipt_reply_distinguishes_unknown_from_empty_committed_result() {
    let call = receipt_call();
    let observation = cell_observation();
    let cell = &observation.version.history;
    let token = keys().issue_cell(&observation, [9; 32], 1000).unwrap();
    let member = MemberId::new(2).unwrap();
    for retained in [false, true] {
        let mut body = b"CLGCRS01".to_vec();
        body.push(if retained { 0 } else { 13 });
        body.push(1);
        body.extend_from_slice(&call.request.id.client.bytes());
        body.extend_from_slice(&call.request.id.sequence().to_be_bytes());
        string(&mut body, token.as_str()).unwrap();
        if retained {
            body.push(durability_code(Durability::Quorum));
            body.extend_from_slice(&9000_u64.to_be_bytes());
            body.extend_from_slice(&0_u32.to_be_bytes());
        }
        let value = receipt::decode_result(
            &body,
            (call.request.id, cell, Durability::Quorum),
            [9; 32],
            &keys(),
            1000,
            4096,
            member,
        )
        .unwrap()
        .unwrap();
        assert_eq!(value.retained, retained);
        assert_eq!(
            value.minimum_durability,
            retained.then_some(Durability::Quorum)
        );
        assert!(value.value.value.result.is_empty());
        assert_eq!(value.value.value.version.observation(), &observation);
        assert_eq!(value.value.retry_until_ms, if retained { 9000 } else { 0 });
        for end in 0..body.len() {
            assert!(receipt::decode_result(
                &body[..end],
                (call.request.id, cell, Durability::Quorum),
                [9; 32],
                &keys(),
                1000,
                4096,
                member
            )
            .is_err());
        }
        let other_id = CommandId::new(call.request.id.client, 99).unwrap();
        assert!(receipt::decode_result(
            &body,
            (other_id, cell, Durability::Quorum),
            [9; 32],
            &keys(),
            1000,
            4096,
            member
        )
        .is_err());
        assert!(receipt::decode_result(
            &body,
            (call.request.id, cell, Durability::Quorum),
            [8; 32],
            &keys(),
            1000,
            4096,
            member
        )
        .is_err());
        let mut other = cell.clone();
        other.incarnation = IncarnationId::new([99; 16]).unwrap();
        assert!(receipt::decode_result(
            &body,
            (call.request.id, &other, Durability::Quorum),
            [9; 32],
            &keys(),
            1000,
            4096,
            member
        )
        .is_err());
        assert!(command::decode_result(
            &body,
            (call.request.id, cell, Durability::Quorum),
            [9; 32],
            &keys(),
            1000,
            4096,
            member
        )
        .is_err());
        body.push(0);
        assert!(receipt::decode_result(
            &body,
            (call.request.id, cell, Durability::Quorum),
            [9; 32],
            &keys(),
            1000,
            4096,
            member
        )
        .is_err());
    }
    for error in [
        CommandFailure::CommandExpired,
        CommandFailure::CommandConflict,
        CommandFailure::SequenceGap { next: 4 },
    ] {
        let body = receipt::encode_result(&Err(error.clone()), 4096).unwrap();
        assert_eq!(
            receipt::decode_result(
                &body,
                (call.request.id, cell, Durability::Quorum),
                [9; 32],
                &keys(),
                1000,
                4096,
                member
            )
            .unwrap()
            .err(),
            Some(error)
        );
    }
}

#[test]
fn shared_receipt_reply_preserves_stored_minimum() {
    let call = receipt_call();
    let observation = cell_observation();
    let cell = &observation.version.history;
    let token = keys().issue_cell(&observation, [9; 32], 1000).unwrap();
    for achieved in [Durability::Quorum, Durability::S3] {
        for minimum in [0, 1, 2, 3, 255] {
            let mut body = b"CLGCRS01".to_vec();
            body.extend_from_slice(&[0, durability_code(achieved)]);
            body.extend_from_slice(&call.request.id.client.bytes());
            body.extend_from_slice(&call.request.id.sequence().to_be_bytes());
            string(&mut body, token.as_str()).unwrap();
            let minimum_offset = body.len();
            body.push(minimum);
            body.extend_from_slice(&9000_u64.to_be_bytes());
            body.extend_from_slice(&0_u32.to_be_bytes());
            let decode = |bytes: &[u8]| {
                receipt::decode_result(
                    bytes,
                    (call.request.id, cell, Durability::Quorum),
                    [9; 32],
                    &keys(),
                    1000,
                    4096,
                    MemberId::new(2).unwrap(),
                )
            };
            let expected = match minimum {
                1 => Some(Durability::Quorum),
                2 if achieved == Durability::S3 => Some(Durability::S3),
                _ => None,
            };
            if let Some(expected) = expected {
                let value = decode(&body).unwrap().unwrap();
                assert_eq!(value.minimum_durability, Some(expected));
                assert_eq!(value.value.durability, achieved);
                body.remove(minimum_offset);
                assert!(decode(&body).is_err(), "missing stored minimum must refuse");
            } else {
                assert!(decode(&body).is_err());
            }
        }
    }
}

#[test]
fn shared_receipt_purpose_cannot_authorize_mutation() {
    let old = identity(2);
    let target = ReplicaIdentity {
        scope: old.scope,
        member: old.member,
        node: old.node,
        disk: old.disk,
        process: old.process,
    };
    let base = Route::new_shared(
        identity(1).node_identity(),
        "node-1",
        &target,
        "node-2",
        &cell_observation().version.history,
        [9; 32],
    )
    .unwrap();
    let lookup = base.clone().for_receipt().unwrap();
    assert!(lookup.requires_command_grant());
    assert!(!lookup.is_command());
    assert!(!lookup.is_enrollment());
    let auth = PeerAuth::new([17; 32], "node-1").unwrap();
    let options = TransportOptions::default();
    let body = receipt_call().encode(4096).unwrap();
    let request = RequestHead::new(lookup, 8, &body);
    let head = request_head(&auth, &[3; 32], &request, &body, &options).unwrap();
    for purpose in ["Query", "Command", "Enrollment"] {
        let mut value = serde_json::to_value(&request).unwrap();
        value["route"]["purpose"] = serde_json::json!(purpose);
        let changed = FrameHead {
            prefix: head.prefix,
            header: serde_json::to_vec(&value).unwrap(),
            tag: head.tag,
            payload_len: head.payload_len,
        };
        assert!(read_request(&changed, &auth, &[3; 32], &options).is_err());
    }
}

#[test]
fn shared_query_leader_hint_is_advice_inside_authenticated_payload() {
    for hint in [
        None,
        Some(crate::raft::leader_advice::LeaderAdvice {
            history: cellule_logic::cell_group::GroupHistory {
                cluster: cell_history().cluster,
                namespace: cell_history().namespace,
                group: GroupId::new([3; 16]).unwrap(),
                incarnation: cell_history().incarnation,
            },
            membership_revision: 7,
            configuration_digest: [8; 32],
            term: 9,
            leader: MemberId::new(3).unwrap(),
        }),
    ] {
        let bytes = cell::encode_cell_result(
            &Err(CommandFailure::VersionUnavailable),
            hint.as_ref(),
            4096,
        )
        .unwrap();
        let (result, decoded) = cell::decode_cell_reply(
            &bytes,
            &cell_history(),
            [9; 32],
            &keys(),
            1000,
            4096,
            MemberId::new(2).unwrap(),
        )
        .unwrap();
        assert!(matches!(result, Err(CommandFailure::VersionUnavailable)));
        assert_eq!(decoded, hint);
        for length in 0..bytes.len() {
            assert!(cell::decode_cell_reply(
                &bytes[..length],
                &cell_history(),
                [9; 32],
                &keys(),
                1000,
                4096,
                MemberId::new(2).unwrap()
            )
            .is_err());
        }
        let mut extra = bytes.clone();
        extra.push(0);
        assert!(cell::decode_cell_reply(
            &extra,
            &cell_history(),
            [9; 32],
            &keys(),
            1000,
            4096,
            MemberId::new(2).unwrap()
        )
        .is_err());
    }
}

#[test]
fn command_origin_refusal_is_bound_to_body_request_and_channel() {
    let auth = PeerAuth::new([17; 32], "node-1").unwrap();
    let options = TransportOptions::default();
    let body = b"request";
    for route in [
        route().for_command().unwrap(),
        route().for_command_probe().unwrap(),
        route().for_receipt().unwrap(),
        route().for_enrollment().unwrap(),
    ] {
        let enrollment = route.is_enrollment();
        let request = RequestHead::new(route.clone(), 7, body);
        let head = request_head(&auth, &[3; 32], &request, body, &options).unwrap();
        let denied = command_origin_refusal_body(&request).unwrap();
        let response =
            response_head(&auth, &[3; 32], &request, &head.tag, denied, &options).unwrap();
        let verified =
            read_response(&response, &auth, &[3; 32], &request, &head.tag, &options).unwrap();
        assert_eq!(
            verified.verify(denied),
            Err(TransportError::CommandOriginRefused)
        );
        if enrollment {
            // A signed read denial still cannot turn an uncertain creation
            // into non-admission under the enrollment request tag.
            let read = response_head(&auth, &[3; 32], &request, &head.tag, READ_REFUSED, &options)
                .unwrap();
            let read =
                read_response(&read, &auth, &[3; 32], &request, &head.tag, &options).unwrap();
            assert_eq!(read.verify(READ_REFUSED), Err(TransportError::Protocol));
        }
        assert_eq!(
            TransportError::CommandOriginRefused.for_read(),
            TransportError::CommandOriginRefused
        );
        for n in 0..denied.len() {
            let mut changed = denied.to_vec();
            changed[n] ^= 1;
            assert_eq!(
                verified.verify(&changed),
                Err(TransportError::Authentication)
            );
        }
        assert!(matches!(
            read_response(&response, &auth, &[4; 32], &request, &head.tag, &options),
            Err(TransportError::Authentication)
        ));
        let other = RequestHead::new(route, 8, body);
        let other_head = request_head(&auth, &[3; 32], &other, body, &options).unwrap();
        assert!(matches!(
            read_response(
                &response,
                &auth,
                &[3; 32],
                &other,
                &other_head.tag,
                &options
            ),
            Err(TransportError::Authentication)
        ));
    }
}

#[test]
fn command_origin_refusal_cannot_change_other_purposes() {
    let auth = PeerAuth::new([17; 32], "node-1").unwrap();
    let options = TransportOptions::default();
    let body = b"request";
    for route in [
        route(),
        route().for_event_command().unwrap(),
        route().for_event_query().unwrap(),
        route().for_binding_retirement().unwrap(),
        route().for_name().unwrap(),
    ] {
        let request = RequestHead::new(route, 7, body);
        assert_eq!(
            command_origin_refusal_body(&request),
            Err(TransportError::Protocol)
        );
        let head = request_head(&auth, &[3; 32], &request, body, &options).unwrap();
        let response = response_head(
            &auth,
            &[3; 32],
            &request,
            &head.tag,
            COMMAND_ORIGIN_REFUSED,
            &options,
        )
        .unwrap();
        let verified =
            read_response(&response, &auth, &[3; 32], &request, &head.tag, &options).unwrap();
        assert_eq!(
            verified.verify(COMMAND_ORIGIN_REFUSED),
            Err(TransportError::Protocol)
        );
    }
}

/// A denied namespace grant supplies no result or mutation disposition. The
/// denial still binds the authenticated channel and exact request, so a caller
/// can distinguish it from an opaque disconnect without trusting the socket.
fn refusal_head(
    auth: &PeerAuth,
    exporter: &[u8; 32],
    request: &RequestHead,
    request_tag: &[u8; 32],
    options: &TransportOptions,
) -> Result<FrameHead, TransportError> {
    reply_head(auth, exporter, request, request_tag, None, options)
}

#[test]
fn authenticated_empty_refusal_cannot_settle_a_mutation() {
    let auth = PeerAuth::new([17; 32], "node-1").unwrap();
    let options = TransportOptions::default();
    let body = b"original mutation input";
    for route in [
        route().for_command().unwrap(),
        route().for_enrollment().unwrap(),
    ] {
        let request = RequestHead::new(route, 7, body);
        let head = request_head(&auth, &[3; 32], &request, body, &options).unwrap();
        let denied = refusal_head(&auth, &[3; 32], &request, &head.tag, &options).unwrap();
        assert_eq!(
            read_response(&denied, &auth, &[3; 32], &request, &head.tag, &options),
            Err(TransportError::Protocol)
        );
    }
}

#[test]
fn routing_load_is_optional_bounded_and_preserves_the_signed_observation() {
    use crate::raft::leader_advice::ReadLoad;
    let mut call = cell_call(CellQueryConsistency::Linearizable);
    call.sample_load = true;
    let encoded = call.encode(4096).unwrap();
    assert!(
        cell::CellQueryCall::decode(&encoded, 4096)
            .unwrap()
            .sample_load
    );
    assert!(cell::CellQueryCall::decode_event(&encoded, 4096).is_err());
    let sample = ReadLoad {
        sql: 255,
        writes: 2,
        apply_lag: 299,
        zone: 123,
    };
    let mut bytes = result_bytes();
    let original = bytes.clone();
    let limit = bytes.len() + 12;
    cell::append_load(&mut bytes, sample, limit - 1);
    assert_eq!(bytes, original);
    cell::append_load(&mut bytes, sample, limit);
    let decode = |bytes: &[u8]| {
        cell::decode_cell_result(
            bytes,
            &cell_history(),
            [9; 32],
            &keys(),
            1000,
            4096,
            MemberId::new(2).unwrap(),
        )
    };
    assert_eq!(decode(&original).unwrap().unwrap().load, None);
    for n in original.len()..limit {
        assert!(decode(&bytes[..n]).is_err());
    }
    let value = decode(&bytes).unwrap().unwrap();
    assert_eq!(value.load, Some(sample));
    assert_eq!(value.result, [8, 7, 6]);
    assert_eq!(value.version.observation(), &cell_observation());
    bytes.push(0);
    assert!(decode(&bytes).is_err());
}
