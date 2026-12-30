// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Fleet-authenticated catalog and stream operator RPCs on shared groups.
//! The node entrance verifies the peer signature and mints the authority;
//! metadata reads stay queries and every other method is an ordered command.

use super::super::{native_event_query, native_event_rpc::Authority, CommandFailure};
use super::*;
use crate::application::HandlerFuture;
use crate::engine_api::RpcData;
use crate::raft::completion::RuntimeError;

impl RaftCells {
    /// Called only by the node's peer-authenticated operator entrances.
    pub(crate) fn event_operator(
        &self,
        authority: Authority,
        scope: String,
        name: Option<String>,
        method: &str,
        args: RpcData,
        deadline: u64,
    ) -> HandlerFuture<RpcData> {
        let prepared = (|| -> anyhow::Result<_> {
            self.check_open()?;
            anyhow::ensure!(
                self.handle.domain.mono_ms()? < deadline,
                RuntimeError::DeadlineExceeded
            );
            authority.validate_target(&scope, name.as_deref(), method)?;
            let services = crate::asyncrt::services();
            let admitted = services
                .admit_outbound_rpc(&scope, name.as_deref(), method, &args)
                .ok_or_else(|| {
                    if services.accepts_work() {
                        CommandFailure::Overloaded
                    } else {
                        CommandFailure::Unavailable
                    }
                })?;
            let call_scope = crate::host_rpc::CallScope::default().with_deadline(deadline);
            Ok(if native_event_query::is_metadata(method) {
                self.event_read(admitted, call_scope, deadline, authority)
            } else {
                self.event_ingress(admitted, call_scope, deadline, authority)
            })
        })();
        Box::pin(async move { prepared?.await })
    }
}
