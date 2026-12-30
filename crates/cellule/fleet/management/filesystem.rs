// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Filesystem metrics and read-only browsing use signed RPCs to the cell's
//! owner, or to its Raft group for a class hosted by cell groups.
use super::*;
pub use crate::filesystem_state::{
    FilesystemEntry, FilesystemEntryKind, FilesystemQuotas, FilesystemReply, FilesystemRequest,
    FilesystemState, FilesystemUsage,
};

/// One page of cells of a class whose filesystem an operator may browse.
#[derive(Clone, Debug, Serialize)]
pub struct FilesystemCellPage {
    pub scopes: Vec<String>,
    pub next_cursor: Option<String>,
    pub warnings: Vec<String>,
}

impl FleetClient {
    pub async fn filesystem(&self, scope: &str) -> Result<FilesystemState> {
        ensure!(
            cellule_logic::cell::valid_cell_scope(scope) && scope.contains(':'),
            "invalid filesystem observation scope"
        );
        let result = Reachable::from_entrances_route(
            &self.bucket,
            Subject {
                noun: "cell filesystem",
                source: "dashboard",
                timeout: Duration::from_secs(30),
            },
            scope.into(),
            None,
            self.routing_entrances(scope).await?,
            "filesystem-state",
        )
        .await?
        .call(json!({}))
        .await?;
        let sample: FilesystemState = serde_json::from_value(result)?;
        sample.validate(scope)?;
        Ok(sample)
    }

    /// Reads one bounded view of a cell's filesystem without changing it.
    /// Filesystem errors such as a missing path return [`FilesystemReply::Refused`].
    pub async fn filesystem_browse(
        &self,
        scope: &str,
        request: &FilesystemRequest,
    ) -> Result<FilesystemReply> {
        ensure!(
            cellule_logic::cell::valid_cell_scope(scope) && scope.contains(':'),
            "invalid filesystem browsing scope"
        );
        request.validate()?;
        let result = Reachable::from_entrances_route(
            &self.bucket,
            Subject {
                noun: "cell filesystem",
                source: "dashboard",
                timeout: Duration::from_secs(30),
            },
            scope.into(),
            None,
            self.routing_entrances(scope).await?,
            "filesystem",
        )
        .await?
        .call(serde_json::to_value(request)?)
        .await?;
        Ok(serde_json::from_value(result)?)
    }

    /// Cells of `class`, from Raft group replicas or bucket ownership records.
    pub async fn filesystem_cells(
        &self,
        class: &str,
        cursor: Option<String>,
        limit: usize,
    ) -> Result<FilesystemCellPage> {
        ensure!(
            cellule_logic::cell::valid_cell_scope(&format!("{class}:x")) && !class.contains(':'),
            "invalid cell class"
        );
        let page = self
            .class_scopes(class, cursor, limit.clamp(1, 200))
            .await?;
        Ok(FilesystemCellPage {
            scopes: page.scopes,
            next_cursor: page.next,
            warnings: page.warnings,
        })
    }
}
