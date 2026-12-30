// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Replicated WebSocket sessions of a shared-group cell, read from its Raft
//! group. Event token digests and attachment bytes never leave the image.
use super::*;

impl FleetClient {
    /// One page of a cell's live and lost hibernatable sessions in id order.
    /// Pass the previous page's `next` as `after` to continue.
    pub async fn websocket_sessions(
        &self,
        scope: &str,
        after: Option<String>,
        limit: usize,
    ) -> Result<Value> {
        ensure!(
            cellule_logic::cell::valid_cell_scope(scope) && scope.contains(':'),
            "invalid WebSocket inventory scope"
        );
        ensure!(
            (1..=100).contains(&limit),
            "session page limit must be 1–100"
        );
        Reachable::from_entrances_route(
            &self.bucket,
            Subject {
                noun: "cell WebSocket sessions",
                source: "dashboard",
                timeout: Duration::from_secs(30),
            },
            scope.into(),
            None,
            self.routing_entrances(scope).await?,
            "websockets",
        )
        .await?
        .call(json!({"after": after, "limit": limit}))
        .await
    }
}
