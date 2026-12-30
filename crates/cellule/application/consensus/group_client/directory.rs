// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Demand-driven metadata refresh retains node budgets and original deadlines.
use super::*;
use crate::raft::{
    budget::{Budget, Permit},
    completion::RuntimeError,
    fleet_catalog::{FleetTrustReader, FleetTrustSnapshot},
    group_host::RouterRefreshRequest,
    inspection::InspectionError,
};
use cellule_logic::consensus::CommandFailure;
use tokio::sync::mpsc;

/// Inspections that may use or await the demand reader. Each keeps its response
/// reservation and, when it came from a peer, one of the node's inspection
/// slots meanwhile. A short line leaves the other slots to fleet actions.
const INSPECTION_LINE: usize = 4;

/// The private catalog reader for inspections that this node starts or answers.
pub(super) struct InspectionReader {
    reader: FleetTrustReader,
    line: Arc<Budget>,
    turn: Arc<Budget>,
}

impl InspectionReader {
    pub(super) fn new(reader: FleetTrustReader) -> Self {
        Self {
            reader,
            line: Budget::new(INSPECTION_LINE, INSPECTION_LINE),
            turn: Budget::new(1, 1),
        }
    }
}

/// The demand reader, held by one inspection until this is dropped.
pub(super) struct InspectionTurn<'a> {
    pub(super) reader: &'a FleetTrustReader,
    _turn: Permit,
    _line: Permit,
}

impl RaftCells {
    /// Wait for the demand reader within the caller's own deadline. Routers and
    /// operators inspect the same voter while its group changes, so overlapping
    /// inspections take turns instead of refusing each other. The caller
    /// reserves the read's memory once it has the turn, never while it waits. A
    /// full line and expiry are still a definite `Overloaded` before any read.
    pub(super) async fn inspection_turn(
        &self,
        deadline: u64,
    ) -> Result<InspectionTurn<'_>, CommandFailure> {
        let demand = self
            .handle
            .core
            .fleet_inspection
            .as_ref()
            .ok_or(CommandFailure::UnsupportedCapability)?;
        let line = demand.line.acquire(1).ok_or(CommandFailure::Overloaded)?;
        let mut timer = std::pin::pin!(self
            .handle
            .domain
            .sleep_until(deadline)
            .map_err(|_| CommandFailure::Unavailable)?);
        let mut turn = std::pin::pin!(demand.turn.acquire_fifo(1));
        let turn = crate::asyncrt::select! {
            turn = turn.as_mut() => turn.ok_or(CommandFailure::Overloaded)?,
            _ = timer.as_mut() => return Err(CommandFailure::Overloaded),
        };
        // This service may have closed, or the deadline passed, while waiting.
        self.metadata_live(deadline)?;
        Ok(InspectionTurn {
            reader: &demand.reader,
            _turn: turn,
            _line: line,
        })
    }

    pub(super) fn inspection_remaining(&self, deadline: u64) -> Result<Duration, CommandFailure> {
        deadline
            .checked_sub(
                self.handle
                    .domain
                    .mono_ms()
                    .map_err(|_| CommandFailure::Unavailable)?,
            )
            .filter(|ms| *ms > 0)
            .map(Duration::from_millis)
            .ok_or(CommandFailure::VersionUnavailable)
    }

    /// The installed trust cut, only while it is behind the requested floor.
    pub(super) fn lagging_inspection_trust(
        &self,
        minimum_revision: u64,
    ) -> Result<Option<FleetTrustSnapshot>, CommandFailure> {
        self.handle
            .core
            .transport
            .lagging_inspection_trust(minimum_revision)
            .map_err(|error| match error {
                InspectionError::Overloaded => CommandFailure::Overloaded,
                _ => CommandFailure::Unavailable,
            })
    }

    /// Catch up installed inspection trust within the original request deadline.
    /// This grants no group or application authority.
    pub(crate) async fn refresh_inspection_trust(
        &self,
        previous: FleetTrustSnapshot,
        minimum_revision: u64,
        deadline: u64,
    ) -> Result<(), CommandFailure> {
        self.metadata_live(deadline)?;
        let turn = self.inspection_turn(deadline).await?;
        // The inspection ahead in line may have installed the requested cut.
        if self.lagging_inspection_trust(minimum_revision)?.is_none() {
            return Ok(());
        }
        self.refresh_trust_in_turn(&turn, previous, minimum_revision, deadline)
            .await
    }

    /// The same catch-up for an inspection that already has the reader's turn.
    pub(super) async fn refresh_trust_in_turn(
        &self,
        turn: &InspectionTurn<'_>,
        previous: FleetTrustSnapshot,
        minimum_revision: u64,
        deadline: u64,
    ) -> Result<(), CommandFailure> {
        use crate::raft::fleet_catalog::FleetCatalogError;

        let remaining = self.inspection_remaining(deadline)?;
        let (_, _memory) =
            self.metadata_admission(remaining, FleetTrustReader::RESERVATION_BYTES)?;
        let trust = self
            .handle
            .domain
            .run(crate::asyncrt::timeout_at(
                deadline,
                turn.reader.refresh(Some(&previous), remaining),
            ))
            .await
            .map_err(|_| CommandFailure::Unavailable)?
            .map_err(|_| CommandFailure::VersionUnavailable)?
            .map_err(|error| match error {
                FleetCatalogError::Overloaded | FleetCatalogError::Limit => {
                    CommandFailure::Overloaded
                }
                _ => CommandFailure::Unavailable,
            })?;
        self.metadata_live(deadline)?;
        if trust.revision() < minimum_revision {
            return Err(CommandFailure::Unavailable);
        }
        crate::raft::group_host::require_local_fleet_boot(&trust, &self.handle.core.log)
            .map_err(|_| CommandFailure::Unavailable)?;
        let trust = self
            .handle
            .core
            .transport
            .install_refreshed_fleet_trust(trust)
            .map_err(|_| CommandFailure::Unavailable)?;
        crate::raft::group_host::require_local_fleet_boot(&trust, &self.handle.core.log)
            .map_err(|_| CommandFailure::Unavailable)
    }

    pub(super) async fn refresh_local_namespace_routes(
        &self,
        history: GroupHistory,
        deadline: u64,
    ) -> Result<(), RuntimeError> {
        self.metadata_live(deadline)
            .map_err(|_| RuntimeError::Closed)?;
        self.handle
            .domain
            .run(crate::asyncrt::timeout_at(
                deadline,
                self.handle.core.host.refresh_namespace_routes(history),
            ))
            .await
            .map_err(|_| RuntimeError::Closed)?
            .map_err(|_| RuntimeError::DeadlineExceeded)?
            .map_err(|_| RuntimeError::NotReady)?;
        self.metadata_live(deadline)
            .map_err(|_| RuntimeError::DeadlineExceeded)?;
        Ok(())
    }

    pub(crate) fn bind_router_refresh(
        &self,
    ) -> Result<mpsc::Receiver<RouterRefreshRequest>, RuntimeError> {
        self.handle
            .core
            .transport
            .bind_router_refresh(self.control_budget().clone())
    }

    pub(crate) fn refresh_managed_router(
        &self,
        history: GroupHistory,
        timeout: Duration,
    ) -> impl Future<Output = Result<(), RuntimeError>> + Send + 'static {
        let admitted = self
            .metadata_admission(timeout, 4096)
            .map_err(|error| match error {
                cellule_logic::consensus::CommandFailure::Overloaded => RuntimeError::Overloaded,
                _ => RuntimeError::Closed,
            });
        let owner = self.internal_observer();
        async move {
            let (deadline, _memory) = admitted?;
            owner
                .handle
                .core
                .transport
                .refresh_managed_router(history, deadline)
                .await?;
            owner
                .refresh_local_namespace_routes(history, deadline)
                .await
        }
    }
}
