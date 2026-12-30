// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Authenticated operator inspection reads an existing cell history without a
//! command. An absent cell is not found; inspection never enrolls one.

use super::super::{native_operator_query, CommandFailure};
use super::*;
use crate::application::{decode_rpc_result, HandlerFuture};
use crate::engine_api::RpcData;
use crate::raft::completion::RuntimeError;
use native_operator_query::OperatorQuery;

impl RaftCells {
    /// Called only by the node's peer-authenticated operator entrances.
    pub(crate) fn operator_query(
        &self,
        scope: String,
        request: OperatorQuery,
        deadline: u64,
    ) -> HandlerFuture<serde_json::Value> {
        let prepared = (|| -> anyhow::Result<_> {
            self.check_open()?;
            let route = self
                .handle
                .core
                .host
                .operator_route(&scope, &self.handle.core.log)?;
            let input = native_operator_query::encode(&request, route.max_input_bytes)?;
            let bytes = super::queue_read::retained_bytes(&route)?;
            Ok((route, input, bytes))
        })();
        let owner = self.internal_observer();
        Box::pin(async move {
            let (route, input, bytes) = prepared?;
            let _memory = owner.metadata_admission_waiting(deadline, bytes).await?;
            owner.check_open()?;
            anyhow::ensure!(
                deadline > owner.handle.domain.mono_ms()?,
                RuntimeError::DeadlineExceeded
            );
            let (reply, _) = owner
                .query_resource_after(route, input, deadline, false, None)
                .await?;
            let RpcData::Structured(_) = &reply else {
                anyhow::bail!(CommandFailure::CorruptState);
            };
            decode_rpc_result(&reply)?.to_json()
        })
    }
}
