use super::*;

fn request() -> RequestHead {
    let endpoint = |id: u8| serde_json::json!({ "node":vec![id;16], "disk":vec![id+10;16], "process":vec![id+20;16], "storage_instance":vec![id+30;16], "label":format!("node-{id}") });
    let route:NodeRoute = serde_json::from_value(serde_json::json!({
        "fleet":vec![80;16], "catalog":vec![81;32], "cluster":vec![1;16], "protocol":crate::application::consensus::protocol::protocol_identity(),
        "minimum_revision":"3", "source":endpoint(4), "target":endpoint(5),
    })).unwrap();
    route.identities().unwrap();
    let binding = crate::raft::member_state::FleetGroupBinding::new(
        cellule_logic::consensus::IncarnationId::new([80; 16]).unwrap(),
        &cellule_logic::cell_group::GroupHistory {
            cluster: cellule_logic::consensus::ClusterId::new([1; 16]).unwrap(),
            namespace: cellule_logic::consensus::NamespaceId::new([2; 16]).unwrap(),
            group: cellule_logic::consensus::GroupId::new([3; 16]).unwrap(),
            incarnation: cellule_logic::consensus::IncarnationId::new([4; 16]).unwrap(),
        },
        [81; 32],
    )
    .unwrap();
    let history: History = serde_json::from_value(serde_json::json!({
        "binding":binding, "birth":vec![6;32], "schema":vec![5;32], "partition":false,
    }))
    .unwrap();
    RequestHead {
        route,
        history,
        nonce: "12".into(),
        timeout_ms: 1000,
        batch_digest: None,
    }
}

#[test]
fn fleet_quorum_mac_is_bound_to_purpose_channel_and_request() {
    let auth = PeerAuth::new([8; 32], "node-4").unwrap();
    let options = TransportOptions::default();
    let wire = Wire {
        auth: &auth,
        exporter: &[7; 32],
        options: &options,
        max_body: body::MAX_BODY,
    };
    let request = request();
    let head = wire
        .encode(REQUEST_MAGIC, REQUEST_PURPOSE, &[], &request, &[])
        .unwrap();
    assert!(wire
        .decode::<RequestHead>(REQUEST_MAGIC, REQUEST_PURPOSE, &head, None)
        .is_ok());
    for purpose in [
        b"cellule-inspection-request-1".as_slice(),
        b"cellule-query-request-1",
        b"cellule-node-inspection-request-1",
        RESPONSE_PURPOSE,
    ] {
        assert!(matches!(
            wire.decode::<RequestHead>(REQUEST_MAGIC, purpose, &head, None),
            Err(TransportError::Authentication)
        ));
    }
    let wrong_channel = Wire {
        exporter: &[9; 32],
        ..wire
    };
    assert!(matches!(
        wrong_channel.decode::<RequestHead>(REQUEST_MAGIC, REQUEST_PURPOSE, &head, None),
        Err(TransportError::Authentication)
    ));
    let reply = ReplyHead {
        route: request.route,
        history: request.history,
        nonce: request.nonce,
        status: 2,
        digest: Sha256::digest([]).into(),
    };
    let response = wire
        .encode(RESPONSE_MAGIC, RESPONSE_PURPOSE, &head.tag, &reply, &[])
        .unwrap();
    assert!(wire
        .decode::<ReplyHead>(RESPONSE_MAGIC, RESPONSE_PURPOSE, &response, Some(&head.tag))
        .is_ok());
    assert!(matches!(
        wire.decode::<ReplyHead>(RESPONSE_MAGIC, RESPONSE_PURPOSE, &response, Some(&[0; 32])),
        Err(TransportError::Authentication)
    ));
    let mut tampered = response;
    tampered.header[0] ^= 1;
    assert!(matches!(
        wire.decode::<ReplyHead>(RESPONSE_MAGIC, RESPONSE_PURPOSE, &tampered, Some(&head.tag)),
        Err(TransportError::Authentication)
    ));
}

#[test]
fn fleet_quorum_request_refuses_foreign_history_catalog_and_scope() {
    let req = request();
    validate_history_route(&req.route, &req.history).unwrap();
    let original = serde_json::to_value(&req.history).unwrap();
    for field in ["fleet", "catalog", "cluster"] {
        let mut changed = original.clone();
        changed["binding"][field] = if field == "catalog" {
            serde_json::json!(vec![92; 32])
        } else {
            serde_json::json!(vec![92; 16])
        };
        let history: History = serde_json::from_value(changed).unwrap();
        assert!(validate_history_route(&req.route, &history).is_err());
    }
    for field in ["birth", "schema"] {
        let mut changed = original.clone();
        changed[field] = serde_json::json!(vec![0; 32]);
        let history: History = serde_json::from_value(changed).unwrap();
        assert!(validate_history_route(&req.route, &history).is_err());
    }
}

fn target(id: u8) -> Target {
    use crate::raft::cell_groups::GroupManifest;
    use cellule_logic::cell_group::{CellRange, GroupRoute, RouteEpoch};
    let mut data = serde_json::to_value(request().history).unwrap();
    data["binding"]["group"] = serde_json::json!(vec![id; 16]);
    let history: History = serde_json::from_value(data).unwrap();
    let fixed = GroupManifest::genesis(GroupRoute {
        history: history.scope().unwrap(),
        range: CellRange::all(),
        epoch: RouteEpoch::new(1).unwrap(),
        birth_digest: [6; 32],
        schema_digest: [5; 32],
    })
    .unwrap();
    Target {
        history,
        fixed,
        node: [5; 16],
        disk: [15; 16],
        engine: [35; 16],
        process: [25; 16],
        member: 1,
        configuration: [19; 32],
    }
}

#[test]
fn fleet_batch_binds_every_target_and_its_order_to_the_request() {
    let mut req = request();
    let mut batch = Batch {
        operation: [17; 16],
        basis: [18; 32],
        targets: vec![target(3), target(4), target(5)],
    };
    let bytes = serde_json::to_vec(&batch).unwrap();
    req.batch_digest = Some(Sha256::digest(&bytes).into());
    let plan = Plan::decode(&req, &bytes).unwrap();
    assert_eq!(plan.rows().len(), 3);
    assert!(Plan::decode(&req, &[]).is_err());
    assert!(Plan::decode(&req, &bytes[..bytes.len() - 1]).is_err());
    batch.targets.swap(1, 2);
    assert!(Plan::decode(&req, &serde_json::to_vec(&batch).unwrap()).is_err());
    batch.targets.swap(1, 2);
    batch.basis[0] ^= 1;
    assert!(Plan::decode(&req, &serde_json::to_vec(&batch).unwrap()).is_err());
    let refuse = |batch: &Batch| {
        let mut req = request();
        let bytes = serde_json::to_vec(batch).unwrap();
        req.batch_digest = Some(Sha256::digest(&bytes).into());
        assert!(Plan::decode(&req, &bytes).is_err());
    };
    batch.targets[1].process[0] ^= 1;
    refuse(&batch);
    batch.targets[1] = target(3);
    refuse(&batch);
    batch.targets[1] = target(4);
    batch.targets[1].fixed = target(5).fixed;
    refuse(&batch);
    batch.targets.clear();
    refuse(&batch);
    batch.targets = (3..=34).map(target).collect();
    let node = NodeId::new([5; 16]).unwrap();
    batch.validate(node).unwrap();
    batch.targets.push(target(35));
    refuse(&batch);
}

#[tokio::test]
async fn fleet_batch_discards_partial_reordered_and_conflicting_streams() {
    let auth = PeerAuth::new([8; 32], "node-4").unwrap();
    let options = TransportOptions::default();
    let wire = Wire {
        auth: &auth,
        exporter: &[7; 32],
        options: &options,
        max_body: MAX_REQUEST,
    };
    let mut req = request();
    let mut targets = Vec::new();
    let mut bodies = Vec::new();
    for id in [3, 4] {
        let view = body::tests::observation_for(id, true);
        let mut check = target(id);
        check.fixed = view.snapshot.root.clone();
        check.configuration = crate::raft::host::group_membership_digest(
            &view.snapshot.membership,
            &view.snapshot.configuration,
        )
        .unwrap();
        targets.push(check);
        bodies.push(body::encode(&view).unwrap());
    }
    let plan = Plan::Batch(Batch {
        operation: [23; 16],
        basis: [42; 32],
        targets,
    });
    let payload = plan.payload().unwrap();
    req.batch_digest = Some(Sha256::digest(&payload).into());
    let head = wire
        .encode(REQUEST_MAGIC, REQUEST_PURPOSE, &[], &req, &payload)
        .unwrap();
    let plan = Plan::decode(&req, &payload).unwrap();
    let response = |index: usize, status: u8, bytes: &[u8]| {
        let mut frame = Vec::new();
        let reply = ReplyHead {
            route: req.route.clone(),
            history: plan.rows()[index].0.clone(),
            nonce: req.nonce.clone(),
            status,
            digest: Sha256::digest(bytes).into(),
        };
        let h = wire
            .encode(RESPONSE_MAGIC, RESPONSE_PURPOSE, &head.tag, &reply, bytes)
            .unwrap();
        push_frame(&mut frame, &h, bytes);
        frame
    };
    let first = response(0, 0, &bodies[0]);
    let second = response(1, 0, &bodies[1]);
    let complete = [first.as_slice(), second.as_slice()].concat();
    let result = read_replies(&mut complete.as_slice(), &wire, &head.tag, &req, &plan)
        .await
        .unwrap();
    assert_eq!(result.len(), 2);
    for (row, id) in result.iter().zip([3u8, 4]) {
        assert_eq!(row.snapshot.replica.scope.group.bytes(), [id; 16]);
    }
    for invalid in [
        first.clone(),
        complete[..complete.len() - 1].to_vec(),
        [second.clone(), first.clone()].concat(),
        [first.clone(), first.clone()].concat(),
        [first.clone(), response(1, 1, &[])].concat(),
        [first.clone(), response(1, 0, &bodies[0])].concat(),
    ] {
        assert!(
            read_replies(&mut invalid.as_slice(), &wire, &head.tag, &req, &plan)
                .await
                .is_err()
        );
    }
}
