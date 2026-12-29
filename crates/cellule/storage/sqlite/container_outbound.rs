// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Replicated provider interception routes. Transports and CA keys stay with the provider.

use super::*;
use crate::{
    application::{
        consensus::CommandFailure,
        containers::{
            BindingIntent, BindingObservation, ExecutionClaim, ExecutionControllerFailure,
            MAX_BINDINGS, MAX_BINDING_BYTES,
        },
        service::MAX_DEPLOYED_ROUTE_BYTES,
    },
    worker_config::LoaderEnvRoute,
};
use anyhow::{ensure, Result};
use cellule_egress::{HttpTarget, MAX_INTERCEPT_ENTRIES};

const SCHEMA: event_schema::Schema = event_schema::Schema {
    marker: "__sys_container_outbound_schema",
    ddl: include_str!("container_outbound.sql"),
    required: &[(
        "__sys_container_outbound_routes",
        "binding,target,id,claim_sequence,claim,deployment,script,entrypoint,props,entries",
    )],
};
const MAX_CLAIM_BYTES: usize = MAX_BINDING_BYTES * 2;

pub(crate) struct Route {
    pub claim: ExecutionClaim,
    pub target: HttpTarget,
    pub deployment: u64,
    pub service: LoaderEnvRoute,
}

pub(crate) fn load(binding: &str, id: [u8; 16]) -> Result<Route> {
    super::container_bindings::validate_name(binding)?;
    require_sql_healthy(RAFT_STORAGE_SCOPE).map_err(anyhow::Error::msg)?;
    with(RAFT_STORAGE_SCOPE, |connection| {
        as_framework_sql(|| read_route(connection, binding, id))
    })
    .ok_or(ExecutionControllerFailure::StaleClaim)?
}

pub(super) fn remove_binding(connection: &Connection, binding: &str) -> Result<()> {
    if event_schema::check_version(connection, SCHEMA.marker)? {
        connection.execute(
            "DELETE FROM __sys_container_outbound_routes WHERE binding=?1",
            [binding],
        )?;
    }
    Ok(())
}

fn read_route(connection: &Connection, binding: &str, id: [u8; 16]) -> Result<Route> {
    ensure!(
        event_schema::check_version(connection, SCHEMA.marker)?,
        ExecutionControllerFailure::StaleClaim
    );
    let mut statement = connection.prepare(
        "SELECT target,claim,deployment,script,entrypoint,props FROM __sys_container_outbound_routes
         WHERE binding=?1 AND id=?2",
    )?;
    let mut rows = statement.query(rusqlite::params![binding, id.as_slice()])?;
    let row = rows.next()?.ok_or(ExecutionControllerFailure::StaleClaim)?;
    let claim_bytes = row.get_ref(1)?.as_blob()?;
    ensure!(
        claim_bytes.len() <= MAX_CLAIM_BYTES,
        CommandFailure::CorruptState
    );
    let claim: ExecutionClaim = serde_json::from_slice(claim_bytes)?;
    ensure!(claim.binding() == binding, CommandFailure::CorruptState);
    let deployment = u64::from_be_bytes(row.get_ref(2)?.as_blob()?.try_into()?);
    Ok(Route {
        claim,
        target: HttpTarget::try_from(row.get::<_, String>(0)?)?,
        deployment,
        service: LoaderEnvRoute {
            script: row.get(3)?,
            entrypoint: row.get(4)?,
            props: row.get(5)?,
        },
    })
}

pub(super) fn check_schema(connection: &Connection) -> Result<()> {
    if !SCHEMA.check(connection)? {
        return Ok(());
    }
    let invalid: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM __sys_container_outbound_routes GROUP BY binding HAVING SUM(entries)>?1)
         OR (SELECT count(DISTINCT binding) FROM __sys_container_outbound_routes)>?2
         OR EXISTS(SELECT 1 FROM __sys_container_outbound_routes WHERE
            typeof(binding)!='text' OR length(CAST(binding AS BLOB)) NOT BETWEEN 1 AND 128
            OR typeof(target)!='text' OR length(CAST(target AS BLOB)) NOT BETWEEN 1 AND 262
            OR typeof(id)!='blob' OR length(id)!=16 OR id=zeroblob(16)
            OR typeof(claim)!='blob' OR length(claim)>?3
            OR typeof(deployment)!='blob' OR length(deployment)!=8 OR deployment=zeroblob(8)
            OR typeof(script)!='text' OR length(script)=0
            OR (entrypoint IS NOT NULL AND (typeof(entrypoint)!='text' OR length(entrypoint)=0))
            OR typeof(props)!='blob' OR (entrypoint IS NULL AND length(props)!=0)
            OR length(CAST(script AS BLOB))+COALESCE(length(CAST(entrypoint AS BLOB)),0)+length(props)>?4)",
        rusqlite::params![MAX_INTERCEPT_ENTRIES, MAX_BINDINGS, MAX_CLAIM_BYTES, MAX_DEPLOYED_ROUTE_BYTES],
        |row| row.get(0),
    )?;
    ensure!(
        !invalid,
        "retained container interception routes exceed their bounds"
    );
    let mut statement = connection.prepare(
        "SELECT binding,target,claim_sequence,claim,entries FROM __sys_container_outbound_routes ORDER BY binding,target",
    )?;
    let mut rows = statement.query([])?;
    let mut lineage = None;
    while let Some(row) = rows.next()? {
        let binding: String = row.get(0)?;
        let target: String = row.get(1)?;
        let parsed = HttpTarget::try_from(target.clone())?;
        let sequence: u64 = row.get(2)?;
        let claim: ExecutionClaim = serde_json::from_slice(row.get_ref(3)?.as_blob()?)?;
        let entries: usize = row.get(4)?;
        ensure!(
            claim.binding() == binding
                && claim.sequence() == sequence
                && parsed.as_str() == target
                && parsed.entries() == entries,
            "invalid retained container interception route"
        );
        if lineage
            .as_ref()
            .is_none_or(|(name, _, _): &(String, _, _)| name != &binding)
        {
            let retained = super::container_bindings::read(connection, &binding)?;
            let high = super::container_execution::read(connection, &binding)?;
            lineage = Some((binding, retained, high));
        }
        let (_, retained, high) = lineage.as_ref().expect("route lineage loaded");
        ensure!(
            retained
                .as_ref()
                .is_some_and(|retained| retained.revision >= claim.checkpoint().revision
                    && retained.record.generation >= claim.checkpoint().record.generation)
                && high.as_ref().is_some_and(|high| high.sequence > sequence
                    || (high.sequence == sequence
                        && high.owner == claim.owner_digest()
                        && high.binding_revision == claim.checkpoint().revision
                        && high.generation == claim.checkpoint().record.generation)),
            "retained interception route has no matching binding lineage"
        );
    }
    Ok(())
}

pub(crate) fn stage(
    scope: &str,
    id: [u8; 16],
    target: &HttpTarget,
    claim: &ExecutionClaim,
    deployment: u64,
    route: &LoaderEnvRoute,
) -> Result<()> {
    ensure!(
        scope == RAFT_STORAGE_SCOPE,
        CommandFailure::UnsupportedCapability
    );
    with_application_storage_write(scope, |connection| {
        stage_in(connection, id, target, claim, deployment, route)
    })
}

fn stage_in(
    connection: &mut Connection,
    id: [u8; 16],
    target: &HttpTarget,
    claim: &ExecutionClaim,
    deployment: u64,
    route: &LoaderEnvRoute,
) -> Result<()> {
    ensure!(
        !connection.is_autocommit(),
        "interception requires the invocation transaction"
    );
    as_framework_sql(|| {
        as_storage_transaction(|| {
            let transaction = connection.savepoint()?;
            stage_route(&transaction, id, target, claim, deployment, route)?;
            transaction.commit()?;
            Ok(())
        })
    })
}

fn stage_route(
    connection: &Connection,
    id: [u8; 16],
    target: &HttpTarget,
    claim: &ExecutionClaim,
    deployment: u64,
    route: &LoaderEnvRoute,
) -> Result<()> {
    let binding = claim.binding();
    let checkpoint = claim.checkpoint();
    ensure!(
        checkpoint.record.intent == BindingIntent::Running
            && checkpoint.record.observation == BindingObservation::Confirmed
            && checkpoint.record.resource_id.is_some()
            && super::container_bindings::read(connection, binding)?.as_ref() == Some(checkpoint)
            && super::container_execution::read(connection, binding)?.is_some_and(|current| {
                current.sequence == claim.sequence()
                    && current.owner == claim.owner_digest()
                    && current.binding_revision == checkpoint.revision
                    && current.generation == checkpoint.record.generation
            }),
        ExecutionControllerFailure::StaleClaim
    );
    ensure!(
        id != [0; 16]
            && deployment != 0
            && !route.script.is_empty()
            && route
                .entrypoint
                .as_ref()
                .is_none_or(|entry| !entry.is_empty())
            && (route.entrypoint.is_some() || route.props.is_empty()),
        "invalid container interception route"
    );
    let claim_bytes = serde_json::to_vec(claim)?;
    ensure!(
        claim_bytes.len() <= MAX_CLAIM_BYTES
            && route
                .script
                .len()
                .saturating_add(route.entrypoint.as_ref().map_or(0, String::len))
                .saturating_add(route.props.len())
                <= MAX_DEPLOYED_ROUTE_BYTES,
        CommandFailure::Overloaded
    );
    SCHEMA.open(connection)?;
    let entries: usize = connection.query_row(
        "SELECT COALESCE(SUM(entries),0) FROM __sys_container_outbound_routes
         WHERE binding=?1 AND claim_sequence=?2 AND target<>?3",
        rusqlite::params![binding, claim.sequence(), target.as_str()],
        |row| row.get(0),
    )?;
    ensure!(
        entries.saturating_add(target.entries()) <= MAX_INTERCEPT_ENTRIES,
        CommandFailure::Overloaded
    );
    connection.execute(
        "DELETE FROM __sys_container_outbound_routes WHERE binding=?1 AND claim_sequence<>?2",
        rusqlite::params![binding, claim.sequence()],
    )?;
    connection.execute(
        "INSERT INTO __sys_container_outbound_routes
             (binding,target,id,claim_sequence,claim,deployment,script,entrypoint,props,entries)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
         ON CONFLICT(binding,target) DO UPDATE SET
             id=excluded.id,claim_sequence=excluded.claim_sequence,claim=excluded.claim,
             deployment=excluded.deployment,script=excluded.script,entrypoint=excluded.entrypoint,
             props=excluded.props,entries=excluded.entries",
        rusqlite::params![
            binding,
            target.as_str(),
            id.as_slice(),
            claim.sequence(),
            claim_bytes,
            deployment.to_be_bytes().as_slice(),
            route.script,
            route.entrypoint,
            route.props,
            target.entries()
        ],
    )?;
    Ok(())
}

#[cfg(test)]
#[path = "container_outbound_tests.rs"]
mod tests;
