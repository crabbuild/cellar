// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Runtime-owned contracts for shared primitive cells.

use super::{AdmittedCellConfiguration, NativeCellConfiguration, RaftClass, RegistrationError};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::Arc;

pub(in crate::application) fn kv_service() -> Result<RaftClass, RegistrationError> {
    let mut class = RaftClass::kv_service()?
        .initializer(
            // Readers must honor the retained cutoff committed by expiry sweeps.
            Sha256::digest(b"cellule-raft-kv-initializer-expiry-cutoff-1").into(),
            |_, _| Ok(()),
        )?
        .durable_callbacks()?;
    for method in [
        "__kvGet",
        "__kvPut",
        crate::application::kv::PUT_IDENTIFIED,
        "__kvDelete",
        "__kvList",
        "__kvMetrics",
        "__kvSweep",
        crate::application::kv::OPERATOR,
        crate::application::kv::raft_wire::PREPARE,
        crate::application::kv::raft_wire::EXTERNAL,
    ] {
        let mut hash = Sha256::new();
        hash.update(b"cellule-raft-kv-operation-1");
        hash.update(method);
        class = class.cell_rpc(method, hash.finalize().into())?;
    }
    class = class.query(
        super::sql_ingress_identity::OPERATION,
        Sha256::digest(b"cellule-kv-ingress-sequence-1").into(),
        |query, input| query.sql_ingress_sequence(input),
    )?;
    use crate::application::kv::read::{self, InlineQuery};
    for (name, digest, operation) in [
        (
            read::OPERATION,
            b"cellule-kv-inline-pinned-read-1",
            InlineQuery::Get,
        ),
        (
            read::LIST_OPERATION,
            b"cellule-kv-inline-pinned-list-1",
            InlineQuery::List,
        ),
    ] {
        class = class.query(name, Sha256::digest(digest).into(), move |query, input| {
            let request = super::native_rpc::decode_request(input)?;
            super::native_rpc::validate_identity(
                "cellule-kv-service",
                crate::deploy::KV_CLASS,
                query.identity().cell.as_str(),
                request.name.as_deref(),
            )?;
            read::query(
                &query.storage(),
                query.identity(),
                request.args,
                query.result_limit(),
                operation,
            )
        })?;
    }
    class = class.with_kv_factory()?;
    let options = NativeCellConfiguration {
        do_classes: vec![crate::deploy::KV_CLASS.into()],
        ..Default::default()
    }
    .options("cellule-kv-service");
    Ok(class.configured_cell(&AdmittedCellConfiguration::from_options(&options)?))
}

pub(in crate::application) fn sql_service() -> Result<RaftClass, RegistrationError> {
    // Enrollment commits an empty business database. Framework storage and
    // receipt tables belong to the command owner; SQL creates user tables on
    // the first exec or migration, exactly as the ordinary service does.
    let mut class = RaftClass::sql_service()?.initializer(
        Sha256::digest(b"cellule-raft-sql-initializer-1").into(),
        |_, _| Ok(()),
    )?;
    for method in [
        "__sqlQuery",
        crate::application::sql::READ_METHOD,
        "__sqlBatch",
        "__sqlExec",
        "__sqlMigrations",
        "__sqlMigrate",
        crate::application::sql::operator::METHOD,
    ] {
        let mut digest = Sha256::new();
        digest.update(b"cellule-raft-sql-operation-1");
        digest.update(method);
        class = class.cell_rpc(method, digest.finalize().into())?;
    }
    class = class.query(
        crate::application::sql::READ_OPERATION,
        Sha256::digest(b"cellule-raft-sql-pinned-read-1").into(),
        |query, input| {
            let request = super::native_rpc::decode_request(input)?;
            super::native_rpc::validate_identity(
                "cellule-sql-service",
                crate::deploy::SQL_CLASS,
                query.identity().cell.as_str(),
                request.name.as_deref(),
            )?;
            let value = crate::application::sql::read_query(query.storage(), request.args)?;
            super::native_rpc::encode_response(&value)
        },
    )?;
    class = class.query(
        super::sql_ingress_identity::OPERATION,
        Sha256::digest(b"cellule-sql-ingress-sequence-1").into(),
        |query, input| query.sql_ingress_sequence(input),
    )?;
    class = class.with_cell_factory(Arc::new(|context, _| {
        crate::application::sql::create_cell(&context)
    }))?;
    // Database identity and schema are independent of the calling script's
    // variables, aliases and compatibility switches. Exporting the service
    // installs its private child-call retirement contract, not an outgoing
    // grant to arbitrary databases.
    let options = NativeCellConfiguration {
        do_classes: vec![crate::deploy::SQL_CLASS.into()],
        ..Default::default()
    }
    .options("cellule-sql-service");
    Ok(class.configured_cell(&AdmittedCellConfiguration::from_options(&options)?))
}

/// Queue leases and callbacks share the broker's quorum-proven private image.
/// The consumer remains the deployment's ordinary native Queue handler.
pub(in crate::application) fn queue_service(
    configuration: &AdmittedCellConfiguration,
    handler: crate::application::Handler,
) -> Result<RaftClass, RegistrationError> {
    let mut initializer = Sha256::new();
    initializer.update(b"cellule-raft-queue-initializer-with-schema-1");
    initializer.update(include_str!("../queue/schema.sql").as_bytes());
    let mut class = RaftClass::queue_service()?
        .initializer(initializer.finalize().into(), |_, tx| {
            crate::application::queue::provision_storage(&tx.storage()?)
        })?
        .durable_callbacks()?;
    for method in [
        "__queueSend",
        "__queueMetrics",
        crate::application::queue::ACCEPT_TRANSFER,
        crate::application::queue::OPERATOR,
    ] {
        let mut hash = Sha256::new();
        hash.update(b"cellule-raft-queue-operation-1");
        if method == "__queueDlqAcceptBatch" {
            hash.update(b"payload-fingerprint-refusal-1");
        }
        hash.update(method);
        class = class.cell_rpc(method, hash.finalize().into())?;
    }
    class = class.query(
        super::sql_ingress_identity::OPERATION,
        Sha256::digest(b"cellule-queue-ingress-sequence-1").into(),
        |query, input| query.sql_ingress_sequence(input),
    )?;
    class = class.query(
        crate::application::queue::read::OPERATION,
        Sha256::digest(b"cellule-queue-operator-pinned-read-1").into(),
        |query, input| {
            let request = super::native_rpc::decode_request(input)?;
            super::native_rpc::validate_identity(
                "cellule-queue-service",
                crate::deploy::QUEUE_CLASS,
                query.identity().cell.as_str(),
                request.name.as_deref(),
            )?;
            let value = crate::application::queue::read::operator(query.storage(), request.args)?
                .unwrap_or_else(|| crate::engine_api::RpcData::Json("null".into()));
            super::native_rpc::encode_response(&value)
        },
    )?;
    class = class.with_cell_factory(Arc::new(move |context, _| {
        crate::application::queue::create_raft_cell(&context, handler.clone())
    }))?;
    Ok(class.configured_cell(configuration))
}

/// Resource definitions are trusted compiled ownership; RPC arguments cannot
/// create a resource by proposing their own administration grant.
pub(in crate::application) fn event_service(
    configuration: &AdmittedCellConfiguration,
    definitions: &[crate::application::event_stream::Definition],
    successors: &BTreeMap<String, crate::application::event_stream::Successor>,
    catalog: bool,
) -> Result<RaftClass, RegistrationError> {
    use crate::application::event_stream as events;
    let mut identity = Sha256::new();
    if catalog {
        identity.update(b"cellule-raft-event-catalog-enrollment-1");
    } else {
        identity.update(b"cellule-raft-event-broker-enrollment-1");
        identity.update(events::BROKER_SCHEMA.as_bytes());
    }
    identity.update(
        serde_json::to_vec(definitions)
            .map_err(|_| RegistrationError::Invalid("stream definitions"))?,
    );
    if !successors.is_empty() {
        identity.update(b"cellule-raft-event-successors-1");
        identity.update(
            serde_json::to_vec(successors)
                .map_err(|_| RegistrationError::Invalid("stream successors"))?,
        );
    }
    let initial_definitions = definitions.to_vec();
    let initial_principal = configuration.script.clone();
    let mut class = RaftClass::event_service(catalog)?
        .initializer(identity.finalize().into(), move |cell, tx| {
            events::raft::provision_storage(
                &tx.storage()?,
                cell.cell.as_str(),
                &initial_definitions,
                catalog,
                &initial_principal,
                i64::try_from(tx.inputs().now_unix_millis)?,
            )
        })?
        .durable_callbacks()?;
    class = class.query(
        super::sql_ingress_identity::OPERATION,
        super::sql_ingress_identity::native_digest(),
        |query, input| query.sql_ingress_sequence(input),
    )?;
    let mut enrollments = BTreeMap::new();
    for (definition, initial) in definitions
        .iter()
        .map(|entry| (entry, true))
        .chain(successors.values().map(|entry| (&entry.definition, false)))
    {
        let intent = super::native_event_enrollment::CatalogEnrollment::new(
            &configuration.script,
            definition,
        )
        .map_err(|_| RegistrationError::Invalid("stream enrollment configuration"))?;
        class.event_configuration_bytes = class.event_configuration_bytes.max(intent.wire_bytes());
        if catalog && initial {
            class.event_enrollment_bytes = class
                .event_enrollment_bytes
                .checked_add(
                    intent
                        .retained_bytes()
                        .ok_or(RegistrationError::Invalid("stream enrollment bounds"))?,
                )
                .ok_or(RegistrationError::Invalid("stream enrollment bounds"))?;
            if enrollments.insert(intent.key(), intent).is_some() {
                return Err(RegistrationError::Invalid("duplicate catalog enrollment"));
            }
        }
    }
    if catalog {
        class.event_enrollments = Some(Arc::new(enrollments));
    }
    let definitions: Arc<[events::Definition]> = definitions.to_vec().into();
    let principal = configuration.script.clone();
    let mut bindings = Vec::new();
    for definition in definitions
        .iter()
        .chain(successors.values().map(|entry| &entry.definition))
    {
        events::Authority::deployment(&principal, definition)
            .map_err(|_| RegistrationError::Invalid("stream owner administration grant"))?;
        let grant = definition
            .grants
            .iter()
            .find(|g| g.principal == principal && g.administer)
            .ok_or(RegistrationError::Invalid("stream owner grant"))?;
        bindings.push(
            events::Binding {
                environment: definition.resource.id.clone(),
                resource: definition.resource.clone(),
                principal: principal.clone(),
                grant: grant.id.clone(),
                publish: grant.publish,
                read: grant.read,
                subscriptions: grant.subscriptions.clone(),
                administer: true,
            }
            .into(),
        );
    }
    let successors = Arc::new(successors.clone());
    class = class.with_cell_factory(Arc::new(move |context, _| {
        let cell = if catalog {
            events::catalog::create_cell_with_successors(&context, successors.clone())?
        } else {
            events::broker::create_cell(&context)?
        };
        events::raft::provision(&context, &definitions, catalog, &principal)?;
        Ok(cell)
    }))?;
    let options = NativeCellConfiguration {
        stream_bindings: bindings,
        ..Default::default()
    }
    .options(&configuration.script);
    Ok(class.configured_cell(&AdmittedCellConfiguration::from_options(&options)?))
}

/// Enrollment installs the first calendar wake in the same durable creation
/// record. Retained startup discovers existing work without rearming it.
pub(in crate::application) fn cron_service(
    configuration: &AdmittedCellConfiguration,
    handler: crate::application::Handler,
    expressions: Vec<String>,
    history: crate::application::cron::HistoryConfiguration,
) -> Result<RaftClass, RegistrationError> {
    crate::deployment_cron::validate(&expressions)
        .map_err(|_| RegistrationError::Invalid("Raft cron schedule"))?;
    let mut hash = Sha256::new();
    hash.update(b"cellule-raft-cron-service-1");
    hash.update(
        serde_json::to_vec(&(&expressions, &history))
            .map_err(|_| RegistrationError::Invalid("Raft cron configuration"))?,
    );
    let scope = cellule_logic::cron::reserved_cell(&configuration.script);
    // Match the constructor's stable binding order. Workflow-only deployments
    // must arm their first occurrence without an ordinary scheduled handler or
    // any client traffic. The admitted configuration binds these expressions.
    let initial = expressions
        .iter()
        .cloned()
        .chain(
            configuration
                .workflow_bindings
                .values()
                .flat_map(|binding| binding.settings.schedules.iter().cloned()),
        )
        .collect::<Vec<_>>();
    let class = RaftClass::cron_service(hash.finalize().into())?
        .initializer(
            Sha256::digest(b"cellule-raft-cron-initializer-1").into(),
            move |cell, tx| {
                anyhow::ensure!(
                    cell.cell.as_str() == scope,
                    super::CommandFailure::UnsupportedCapability
                );
                let parsed = initial
                    .iter()
                    .map(|expression| {
                        cellule_logic::cron::parse(expression)
                            .map_err(|error| anyhow::anyhow!("{error}"))
                    })
                    .collect::<anyhow::Result<Vec<_>>>()?;
                let now = i64::try_from(tx.inputs().now_unix_millis)?;
                if let Some(at) = cellule_logic::cron::plan(&parsed, None, now, 0, false).arm_at {
                    super::native_work::arm(&*tx.framework()?, "alarm", at)?;
                }
                Ok(())
            },
        )?
        .durable_callbacks()?
        .query(
            "__cronHistory",
            Sha256::digest(b"cellule-raft-cron-history-1").into(),
            |query, input| {
                anyhow::ensure!(input.len() <= 4096, super::CommandFailure::Overloaded);
                let request = serde_json::from_slice(input)?;
                let page = crate::application::cron::history_page(&query.storage(), request)?;
                Ok(serde_json::to_vec(&page)?)
            },
        )?
        .with_cell_factory(Arc::new(move |context, _| {
            crate::application::cron::create_raft_cell(
                &context,
                handler.clone(),
                expressions.clone(),
                history.clone(),
            )
        }))?;
    Ok(class.configured_cell(configuration))
}
