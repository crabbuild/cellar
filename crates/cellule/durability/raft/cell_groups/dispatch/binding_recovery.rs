// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::raft::execution::binding_seal;
use cellule_logic::consensus::{ClientId, CommandFailure, CommandId, Durability};

pub(crate) enum BindingTargetProof {
    Command(CellCommandResponse),
    Observation {
        response: Box<CellQueryResponse>,
        durability: Durability,
    },
}

impl BindingTargetProof {
    pub(crate) fn into_receipt(
        self,
        kind: binding_seal::TargetRead,
        operation_digest: [u8; 32],
    ) -> binding_seal::TargetReceipt {
        match self {
            Self::Command(response) => binding_seal::TargetReceipt {
                observation: response.observation(),
                durability: response.durability(),
                kind,
                operation_digest,
            },
            Self::Observation {
                response,
                durability,
            } => binding_seal::TargetReceipt {
                observation: response.observation().clone(),
                durability,
                kind,
                operation_digest,
            },
        }
    }
}

impl CellGroupDispatcher {
    pub(in crate::raft::cell_groups) async fn require_binding_source(
        &self,
        source: &binding_seal::PrepareSource,
        timeout: std::time::Duration,
    ) -> Result<(), CellDispatchError> {
        use binding_seal::ExpectedSourceDecision;

        let host = self
            .bindings
            .get()
            .ok_or(CellDispatchError::Invalid("binding source host"))?;
        let decision = match &source.request.expected {
            ExpectedSourceDecision::Prepared => "prepared",
            ExpectedSourceDecision::Aborted(_) => "aborted",
            ExpectedSourceDecision::Armed(_) => "armed",
            ExpectedSourceDecision::Retiring { .. } => "retiring",
        };
        tracing::debug!(target: "cellule::raft::binding", decision, minimum = source.minimum, "checking source decision");
        match host.prove_binding_source(source.clone(), timeout).await {
            Ok(true) => {
                tracing::debug!(target: "cellule::raft::binding", decision, minimum = source.minimum, "proved source decision");
                Ok(())
            }
            Ok(false) => {
                tracing::debug!(target: "cellule::raft::binding", decision, minimum = source.minimum, "source decision absent");
                Err(CellDispatchError::execution(ExecutionError::Refused(
                    CommandFailure::Unavailable,
                )))
            }
            Err(error) => {
                tracing::debug!(target: "cellule::raft::binding", decision, minimum = source.minimum, error = ?error, "source decision proof failed");
                Err(source_proof_error(error))
            }
        }
    }

    pub(crate) async fn prove_invocation_expiry(
        &self,
        runtime: &CellGroupRuntime,
        sql: &CellGroupSqlPool,
        options: CellSqlOptions,
        cell: &CellHistory,
        (route, deadline): (&GroupRoute, u64),
        staged: crate::raft::receipts::StagedInvocationExpiry,
    ) -> Result<(), CellDispatchError> {
        use crate::raft::receipts::BindingSettlementOutcome;
        let namespace = self.host_binding()?.0;
        if namespace.schema_digest != route.schema_digest
            || !runtime.uses_domain(&self.domain)
            || !sql.uses_domain(&self.domain)
        {
            return Err(CellDispatchError::Invalid("invocation expiry proof route"));
        }
        let minimum = staged
            .original()
            .durability
            .max(namespace.minimum_durability);
        let authority = || async {
            let read = runtime
                .read_authority(
                    route.history,
                    cell.clone(),
                    CellReadConsistency::Linearizable,
                    deadline,
                )
                .await
                .map_err(CellDispatchError::runtime)?;
            if read.route() != route
                || read.cell().version.history != *cell
                || !read.is_local_leader_read()
            {
                return Err(CellDispatchError::runtime(RuntimeError::NotReady));
            }
            Ok(read)
        };
        let selected = sql
            .observe_invocation_expiry(options.clone(), authority().await?, staged.clone())
            .await
            .map_err(CellDispatchError::execution)?;
        if !BindingSettlementOutcome::accepts_invocation(selected.result()) {
            return Err(CellDispatchError::runtime(RuntimeError::NotReady));
        }
        if minimum != Durability::S3 {
            return Ok(());
        }
        let archive =
            self.s3
                .as_ref()
                .ok_or(CellDispatchError::execution(ExecutionError::Refused(
                    CommandFailure::UnsupportedCapability,
                )))?;
        let covered = archive
            .query(runtime, route.clone(), Box::new(selected), deadline)
            .await?;
        covered
            .proof
            .require_current(&self.domain, deadline)
            .await?;
        let current = authority().await?;
        let observation = covered.selected.observation();
        if !current
            .cell()
            .version
            .covers(&observation.version)
            .map_err(|_| CellDispatchError::Invalid("invocation expiry proof lineage"))?
            || (current.cell().version.sequence == observation.version.sequence
                && current.cell().witness != observation.witness)
        {
            return Err(CellDispatchError::runtime(RuntimeError::NotReady));
        }
        let fresh = sql
            .observe_invocation_expiry(options, current, staged)
            .await
            .map_err(CellDispatchError::execution)?;
        if fresh.result() != covered.selected.result() {
            return Err(CellDispatchError::runtime(RuntimeError::NotReady));
        }
        covered
            .proof
            .require_current(&self.domain, deadline)
            .await?;
        Ok(())
    }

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
                CellDispatchError::execution(ExecutionError::Refused(failure.clone()))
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
                .map_err(CellDispatchError::runtime)?;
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
            .map_err(CellDispatchError::execution)?;
        if selected.result().is_empty() {
            return Ok(None);
        }
        if !kind.accepts_observation(selected.result()) {
            return Err(CellDispatchError::Invalid(
                "binding target observation state",
            ));
        }
        let mut final_authority = None;
        if minimum == Durability::S3 {
            let owner =
                self.s3
                    .as_ref()
                    .ok_or(CellDispatchError::execution(ExecutionError::Refused(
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
                return Err(CellDispatchError::runtime(RuntimeError::NotReady));
            }
            if kind != binding_seal::TargetRead::Retirement {
                // A tentative row can be removed. Verify the exact reservation
                // state again after the archive owner proves the selected image.
                let fresh = inspect(current)
                    .await
                    .map_err(CellDispatchError::execution)?;
                if !kind.accepts_observation(fresh.result()) {
                    return Err(CellDispatchError::runtime(RuntimeError::NotReady));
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
            return Err(CellDispatchError::runtime(RuntimeError::DeadlineExceeded));
        }
        if let Some(authority) = final_authority {
            authority
                .check(finished)
                .map_err(CellDispatchError::runtime)?;
        }
        Ok(Some(BindingTargetProof::Observation {
            response: Box::new(CellQueryResponse {
                selected: QuerySelection::Local(selected),
                token,
            }),
            durability: minimum,
        }))
    }

    pub(crate) fn binding_target_session(
        &self,
        cell: CellHistory,
        operation: &binding_seal::TargetOperation,
        schema: [u8; 32],
        limits: CellRoutingLimits,
    ) -> Result<(CellRoutingSession, Permit, VersionKeys), CellDispatchError> {
        if !self.class.has_binding_maintenance() || self.class.schema_digest() != schema {
            return Err(CellDispatchError::Registration(
                RegistrationError::ContractMismatch,
            ));
        }
        let request = operation.request();
        request
            .check_target(&cell)
            .map_err(|failure| CellDispatchError::execution(ExecutionError::Refused(failure)))?;
        let started = self.domain.mono_ms().map_err(|_| closed())?;
        let id = CommandId::new(
            ClientId::new(request.client)
                .map_err(|_| CellDispatchError::Invalid("binding client"))?,
            request.sequence,
        )
        .map_err(|_| CellDispatchError::Invalid("binding sequence"))?;
        let (route_operation, encoded, bound) = match operation {
            binding_seal::TargetOperation::Retire(request) => (
                CellRouteOperation::BindingRetirement(id),
                serde_json::to_vec(request),
                4096,
            ),
            binding_seal::TargetOperation::Reserve(source)
            | binding_seal::TargetOperation::Abort(source)
            | binding_seal::TargetOperation::RetireReservation(source) => {
                if source.request.target_schema != schema {
                    return Err(CellDispatchError::Registration(
                        RegistrationError::ContractMismatch,
                    ));
                }
                (
                    CellRouteOperation::BindingReservation(id),
                    serde_json::to_vec(source),
                    8192,
                )
            }
        };
        let bytes = encoded.map_err(|_| CellDispatchError::Invalid("binding target encoding"))?;
        if bytes.len() > bound {
            return Err(CellDispatchError::Invalid("binding target bounds"));
        }
        // Retain the route through retry without taking the slot needed by
        // the system command that settles the reservation.
        let admission = self
            .binding_budgets
            .acquire_target_route()
            .ok_or(CellDispatchError::runtime(RuntimeError::Overloaded))?;
        let session = self
            .directory
            .routing_session_in(
                self.domain.clone(),
                CellRouteRequest {
                    cell,
                    operation: route_operation,
                    fingerprint: Sha256::digest(&bytes).into(),
                },
                limits,
                None,
                started,
            )
            .map_err(CellDispatchError::routing)?
            .using_cache(self.routes.clone());
        Ok((session, admission, self.keys.clone()))
    }
}

// Query admission returns its error directly. An admitted query returns a
// shared dispatch error, whose refusal and retry category still belong to the
// source proof even though the target is the caller.
fn source_proof_error(error: anyhow::Error) -> CellDispatchError {
    let dispatch = error.downcast_ref::<CellDispatchError>().or_else(|| {
        error
            .downcast_ref::<Arc<CellDispatchError>>()
            .map(Arc::as_ref)
    });
    match dispatch {
        Some(CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(error)))) => {
            CellDispatchError::runtime(error.clone())
        }
        Some(CellDispatchError::Failed(DispatchFailure(DispatchFault::Transport(error)))) => {
            CellDispatchError::transport(error.clone())
        }
        Some(CellDispatchError::Failed(DispatchFailure(DispatchFault::Archive(error)))) => {
            CellDispatchError::archive(error.clone())
        }
        Some(CellDispatchError::Invalid(reason)) => CellDispatchError::Invalid(reason),
        _ => {
            if let Some(error) = error.downcast_ref::<RuntimeError>() {
                return CellDispatchError::runtime(error.clone());
            }
            dispatch
                .and_then(CellDispatchError::refusal)
                .or_else(|| error.downcast_ref::<CommandFailure>())
                .cloned()
                .map_or(
                    CellDispatchError::runtime(RuntimeError::NotReady),
                    |failure| CellDispatchError::execution(ExecutionError::Refused(failure)),
                )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::transport::TransportError;

    #[test]
    fn binding_source_proof_keeps_query_failures() {
        let deadline = CellDispatchError::runtime(RuntimeError::DeadlineExceeded);
        assert!(matches!(
            source_proof_error(deadline.into()),
            CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(
                RuntimeError::DeadlineExceeded
            )))
        ));
        let refused = Arc::new(CellDispatchError::transport(TransportError::Query(
            CommandFailure::UnsupportedCapability,
        )));
        assert_eq!(
            source_proof_error(anyhow::Error::from(refused.clone()).context("source query"))
                .refusal(),
            Some(&CommandFailure::UnsupportedCapability),
        );
        assert!(matches!(
            source_proof_error(RuntimeError::Closed.into()),
            CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(
                RuntimeError::Closed
            )))
        ));
    }
}
