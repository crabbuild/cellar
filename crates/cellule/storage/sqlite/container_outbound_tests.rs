// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::application::containers::{BindingCheckpoint, BindingRecord};
use cellule_logic::{
    cell_group::{CellHistory, CellId},
    consensus::{ClusterId, IncarnationId, NamespaceId},
};
use serde_json::json;
use sha2::{Digest, Sha256};

fn execution(
    connection: &Connection,
    checkpoint: &BindingCheckpoint,
    owner: char,
) -> Result<ExecutionClaim> {
    let binding = "sandbox";
    let claim = super::super::container_execution::reserve(
        connection,
        binding,
        checkpoint,
        &owner.to_string().repeat(64),
    )?;
    let history = CellHistory {
        cluster: ClusterId::new([1; 16])?,
        namespace: NamespaceId::new([2; 16])?,
        cell: CellId::new("Sandbox:outbound")?,
        incarnation: IncarnationId::new([3; 16])?,
    };
    let key: [u8; 32] = Sha256::new()
        .chain_update(b"cellule-provider-execution-resource-1")
        .chain_update(crate::raft::cell_groups::cell_image_history_digest(
            &history,
        ))
        .chain_update((binding.len() as u16).to_be_bytes())
        .chain_update(binding.as_bytes())
        .finalize()
        .into();
    Ok(serde_json::from_value(json!({
        "format": 1,
        "cluster": history.cluster.bytes(),
        "namespace": history.namespace.bytes(),
        "cell": history.cell.as_str(),
        "incarnation": history.incarnation.bytes(),
        "binding": binding,
        "key": key,
        "sequence": claim.sequence,
        "owner": claim.owner,
        "checkpoint": {
            "revision": checkpoint.revision,
            "activation_epoch": checkpoint.activation_epoch,
            "record": checkpoint.record,
        }
    }))?)
}

fn database() -> Result<(Connection, BindingCheckpoint, ExecutionClaim)> {
    let connection = Connection::open_in_memory()?;
    connection.authorizer(Some(authorize_sql))?;
    as_storage_transaction(|| connection.execute_batch("BEGIN"))?;
    let mut record = BindingRecord {
        provider: "docker".into(),
        configuration_digest: "a".repeat(64),
        parameters_digest: "b".repeat(64),
        generation: 1,
        request_id: "c".repeat(32),
        resource_id: None,
        intent: BindingIntent::Running,
        observation: BindingObservation::Pending,
    };
    let pending = super::super::container_bindings::transaction(
        &connection,
        "sandbox",
        None,
        1,
        record.clone(),
    )?;
    record.resource_id = Some("original-resource".into());
    record.observation = BindingObservation::Confirmed;
    let checkpoint = super::super::container_bindings::transaction(
        &connection,
        "sandbox",
        Some(pending.revision),
        1,
        record,
    )?;
    let claim = execution(&connection, &checkpoint, 'a')?;
    as_storage_transaction(|| connection.execute_batch("COMMIT; BEGIN"))?;
    Ok((connection, checkpoint, claim))
}

fn route() -> LoaderEnvRoute {
    LoaderEnvRoute {
        script: "gateway".into(),
        entrypoint: Some("egress".into()),
        props: vec![1, 2, 3],
    }
}

#[test]
fn route_staging_shares_invocation_rollback_and_refuses_guest_sql() -> Result<()> {
    let (mut connection, _, claim) = database()?;
    let target = HttpTarget::https("*.example.test")?;
    stage_in(
        &mut connection,
        [1; 16],
        &target,
        &claim,
        u64::MAX,
        &route(),
    )?;
    check_schema(&connection)?;
    for sql in [
        "SELECT script FROM __sys_container_outbound_routes",
        "DELETE FROM __sys_container_outbound_routes",
        "DROP TABLE __sys_container_outbound_routes",
    ] {
        assert!(
            as_user_sql(|| connection.execute_batch(sql)).is_err(),
            "{sql}"
        );
    }
    as_storage_transaction(|| connection.execute_batch("ROLLBACK"))?;
    assert!(!SCHEMA.check(&connection)?);
    Ok(())
}

#[test]
fn rule_budget_replaces_targets_and_a_new_claim_prunes_old_routes() -> Result<()> {
    let (mut connection, checkpoint, first) = database()?;
    for index in 1..=(MAX_INTERCEPT_ENTRIES / 2) as u8 {
        let target = HttpTarget::parse(&format!("host{index}.example.test"))?;
        stage_in(&mut connection, [index; 16], &target, &first, 1, &route())?;
    }
    let existing = HttpTarget::parse("host1.example.test")?;
    stage_in(&mut connection, [90; 16], &existing, &first, 1, &route())?;
    assert!(read_route(&connection, "sandbox", [1; 16]).is_err());
    assert!(read_route(&connection, "different", [90; 16]).is_err());
    let retained = read_route(&connection, "sandbox", [90; 16])?;
    assert_eq!(retained.claim.sequence(), first.sequence());
    assert_eq!(retained.target, existing);
    assert_eq!(retained.deployment, 1);
    assert_eq!(retained.service.script, "gateway");
    assert_eq!(retained.service.entrypoint.as_deref(), Some("egress"));
    assert_eq!(retained.service.props, [1, 2, 3]);
    let next = HttpTarget::all();
    let refused = stage_in(&mut connection, [91; 16], &next, &first, 1, &route()).unwrap_err();
    assert_eq!(refused.downcast_ref(), Some(&CommandFailure::Overloaded));
    let second = execution(&connection, &checkpoint, 'd')?;
    assert!(read_route(&connection, "sandbox", [90; 16]).is_err());
    let refused = stage_in(&mut connection, [91; 16], &next, &first, 1, &route()).unwrap_err();
    assert_eq!(
        refused.downcast_ref(),
        Some(&ExecutionControllerFailure::StaleClaim)
    );
    stage_in(&mut connection, [92; 16], &next, &second, 1, &route())?;
    check_schema(&connection)?;
    let (count, sequence): (usize, u64) = connection.query_row(
        "SELECT count(*),min(claim_sequence) FROM __sys_container_outbound_routes",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    assert_eq!((count, sequence), (1, second.sequence()));
    connection.execute("UPDATE __sys_container_outbound_routes SET entries=1", [])?;
    assert!(check_schema(&connection).is_err());
    Ok(())
}
