// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! One remote attempt consumes the original route budget; loss stays ambiguous.
use super::*;
use crate::raft::query_wire::command::CellCommandCall;
use crate::raft::transport::{CellRemoteCommandResponse, RaftTransport, TransportError};
use cellar_logic::consensus::MemberId;

impl CellCommandInvocation {
    pub(crate) fn bind_remote_route(
        &mut self,
        route: super::super::RemoteMutationRoute,
        deadline: u64,
    ) -> Result<(), CellCommandError> {
        self.session
            .constrain_deadline(deadline)
            .map_err(|error| self.error(CellDispatchError::Routing(error)))?;
        self.remote_route = Some(route);
        Ok(())
    }

    /// Execute this catalog attempt on an explicitly selected remote member.
    /// Failure after possible transmission stays ambiguous unless an authenticated
    /// response proves rejection before admission, or the local sender proves
    /// that no exchange began. Either proof settles only this
    /// attempt; uncertainty from preceding attempts remains. Retry the same
    /// invocation and identity within their original deadline and attempt bank.
    pub async fn execute_remote(
        &mut self,
        transport: &RaftTransport,
        member: MemberId,
    ) -> Result<CellRemoteCommandResponse, CellCommandError> {
        if self.admission_kind.is_system() {
            return Err(self.error(CellDispatchError::Invalid(
                "private commands require local ownership",
            )));
        }
        let attempt = self.current()?.clone();
        self.session
            .validate_attempt(&attempt)
            .map_err(|e| self.error(CellDispatchError::Routing(e)))?;
        if self.dispatched
            || self.origin.is_some()
            || self.output.is_some()
            || self.remote_route.is_some()
        {
            return Err(self.error(CellDispatchError::Invalid(
                "consumed or local command attempt",
            )));
        }
        if !transport.uses_command_domain(&self.dispatcher.domain) {
            return Err(self.error(CellDispatchError::Invalid("command transport domain")));
        }
        let now = self
            .dispatcher
            .domain
            .mono_ms()
            .map_err(|_| self.error(closed()))?;
        let timeout_ms = self
            .session
            .deadline_ms()
            .checked_sub(now)
            .filter(|n| *n > 0)
            .ok_or_else(|| {
                self.error(CellDispatchError::Runtime(RuntimeError::DeadlineExceeded))
            })?;
        let call = CellCommandCall {
            request: self.request.clone(),
            inputs: self.inputs,
            timeout_ms,
            route_epoch: attempt.route().epoch.get(),
            birth_digest: attempt.route().birth_digest,
        };
        let previous_ambiguity = self.ambiguous;
        let submission = self
            .session
            .mark_remote_submitted(&attempt)
            .map_err(|e| self.error(CellDispatchError::Routing(e)))?;
        self.dispatched = true;
        self.ambiguous = true;
        let event = self.admission_kind == CommandAdmission::Event;
        let cell = self.cell.clone();
        let keys = self.dispatcher.keys.clone();
        let deadline = self.session.deadline_ms();
        let route = attempt.route();
        let dispatched = async move {
            if event {
                transport
                    .event_cell(route, &cell, member, call, keys, deadline)
                    .await
            } else {
                transport
                    .command_cell(route, &cell, member, call, keys, deadline)
                    .await
            }
        };
        let result = self
            .dispatcher
            .domain
            .run(dispatched)
            .await
            .map_err(|_| self.error(closed()))?;
        let response = result.map_err(|error| {
            if matches!(
                error,
                TransportError::CommandRejected(_) | TransportError::CommandNotSent(_)
            ) {
                // A rejection settles only this attempt. Never erase
                // uncertainty retained from a preceding attempt.
                if let Err(error) = self.session.reject_remote_submission(submission) {
                    return self.error(CellDispatchError::Routing(error));
                }
                self.ambiguous = previous_ambiguity;
            }
            self.error(match error {
                TransportError::Command(CommandFailure::Ambiguous { .. }) => {
                    CellDispatchError::Execution(ExecutionError::Uncertain)
                }
                TransportError::Command(failure) | TransportError::CommandRejected(failure) => {
                    CellDispatchError::Execution(ExecutionError::Refused(failure))
                }
                other => CellDispatchError::Transport(other),
            })
        })?;
        self.session
            .validate_attempt(&attempt)
            .map_err(|e| self.error(CellDispatchError::Routing(e)))?;
        Ok(response)
    }
}
