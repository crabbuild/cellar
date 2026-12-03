// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::raft::execution::binding_seal;
use cellar_logic::consensus::{ClientId, CommandFailure, CommandId, Durability};

pub(crate) enum BindingTargetProof {
    Command(CellCommandResponse),
    Observation {
        response: Box<CellQueryResponse>,
        durability: Durability,
    },
}

impl CellGroupDispatcher {
    pub(crate) async fn observe_binding_target(
        &self,
        runtime: &CellGroupRuntime,
        sql: &CellGroupSqlPool,
        options: CellSqlOptions,
        cell: &CellHistory,
        (route, deadline): (&GroupRoute, u64),
        (request, kind): (&binding_seal::Request, binding_seal::TargetRead),
    ) -> Result<Option<BindingTargetProof>, CellDispatchError> {
        let (namespace, class, _) = self.host_binding()?;
        if !class.has_binding_maintenance() || class.schema_digest() != route.schema_digest {
            return Err(CellDispatchError::Registration(
                RegistrationError::ContractMismatch,
            ));
        }
        if !runtime.uses_domain(&self.domain) || !sql.uses_domain(&self.domain) {
            return Err(CellDispatchError::Invalid(
                "binding observation execution domain",
            ));
        }
        let original = request.original(&class, cell).map_err(|error| {
            if let Some(failure) = error.downcast_ref::<CommandFailure>() {
                CellDispatchError::Execution(ExecutionError::Refused(failure.clone()))
            } else if let Some(error) = error.downcast_ref::<RegistrationError>() {
                CellDispatchError::Registration(error.clone())
            } else {
                CellDispatchError::Invalid("binding target identity")
            }
        })?;
        let minimum = original.durability.max(namespace.minimum_durability);
        let authority = || async {
            let authority = runtime
                .read_authority(
                    route.history,
                    cell.clone(),
                    CellReadConsistency::Linearizable,
                    deadline,
                )
                .await
                .map_err(CellDispatchError::Runtime)?;
            if authority.route() != route || authority.cell().version.history != *cell {
                return Err(CellDispatchError::Invalid(
                    "binding observation route/history",
                ));
            }
            Ok(authority)
        };
        let inspect = |read| {
            sql.observe_binding_target(
                options.clone(),
                read,
                original.clone(),
                request.source_claim,
                kind,
            )
        };
        let mut selected = inspect(authority().await?)
            .await
            .map_err(CellDispatchError::Execution)?;
        if selected.result().is_empty() {
            return Ok(None);
        }
        let mut final_authority = None;
        if minimum == Durability::S3 {
            let owner =
                self.s3
                    .as_ref()
                    .ok_or(CellDispatchError::Execution(ExecutionError::Refused(
                        CommandFailure::UnsupportedCapability,
                    )))?;
            let settled = owner
                .query(runtime, route.clone(), Box::new(selected), deadline)
                .await?;
            settled
                .proof
                .require_current(&self.domain, deadline)
                .await?;
            let current = authority().await?;
            let observed = settled.selected.observation();
            if !current
                .cell()
                .version
                .covers(&observed.version)
                .map_err(|_| CellDispatchError::Invalid("binding observation version lineage"))?
                || (current.cell().version.sequence == observed.version.sequence
                    && current.cell().witness != observed.witness)
            {
                return Err(CellDispatchError::Runtime(RuntimeError::NotReady));
            }
            if kind == binding_seal::TargetRead::Reservation {
                // A tentative row can be removed. The archived image alone
                // can prove storage of an earlier reservation, not a live one.
                let fresh = inspect(current)
                    .await
                    .map_err(CellDispatchError::Execution)?;
                if fresh.result() != [1] {
                    return Err(CellDispatchError::Runtime(RuntimeError::NotReady));
                }
            } else {
                final_authority = Some(current);
            }
            selected = *settled.selected;
            selected.retain_archive(settled.proof);
        }
        let now = self
            .domain
            .run(async { crate::asyncrt::wall_ms().max(0) as u64 })
            .await
            .map_err(|_| closed())?;
        let token = self
            .keys
            .issue_cell(selected.observation(), route.schema_digest, now)
            .map_err(CellDispatchError::Version)?;
        let finished = self.domain.mono_ms().map_err(|_| closed())?;
        if finished >= deadline {
            return Err(CellDispatchError::Runtime(RuntimeError::DeadlineExceeded));
        }
        if let Some(authority) = final_authority {
            authority
                .check(finished)
                .map_err(CellDispatchError::Runtime)?;
        }
        Ok(Some(BindingTargetProof::Observation {
            response: Box::new(CellQueryResponse {
                selected: QuerySelection::Local(selected),
                token,
            }),
            durability: minimum,
        }))
    }

    pub(crate) fn binding_retirement_session(
        &self,
        cell: CellHistory,
        request: &binding_seal::Request,
        schema: [u8; 32],
        limits: CellRoutingLimits,
    ) -> Result<(CellRoutingSession, Permit, VersionKeys), CellDispatchError> {
        if !self.class.has_binding_maintenance() || self.class.schema_digest() != schema {
            return Err(CellDispatchError::Registration(
                RegistrationError::ContractMismatch,
            ));
        }
        request
            .check_target(&cell)
            .map_err(|failure| CellDispatchError::Execution(ExecutionError::Refused(failure)))?;
        let started = self.domain.mono_ms().map_err(|_| closed())?;
        let id = CommandId::new(
            ClientId::new(request.client)
                .map_err(|_| CellDispatchError::Invalid("binding client"))?,
            request.sequence,
        )
        .map_err(|_| CellDispatchError::Invalid("binding sequence"))?;
        let bytes = serde_json::to_vec(request)
            .map_err(|_| CellDispatchError::Invalid("binding retirement encoding"))?;
        if bytes.len() > 4096 {
            return Err(CellDispatchError::Invalid("binding retirement bounds"));
        }
        let admission = self
            .budget
            .acquire(40 * 1024)
            .ok_or(CellDispatchError::Runtime(RuntimeError::Overloaded))?;
        let session = self
            .directory
            .routing_session_in(
                self.domain.clone(),
                CellRouteRequest {
                    cell,
                    operation: CellRouteOperation::BindingRetirement(id),
                    fingerprint: Sha256::digest(&bytes).into(),
                },
                limits,
                None,
                started,
            )
            .map_err(CellDispatchError::Routing)?
            .using_cache(self.routes.clone());
        Ok((session, admission, self.keys.clone()))
    }
}
