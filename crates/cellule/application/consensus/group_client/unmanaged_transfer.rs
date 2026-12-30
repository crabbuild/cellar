// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Unmanaged controls never accept a caller's log, runtime, permit or local
//! store. All permissions come from the selected directory and this boot.
use super::startup::{admission_error, catalog_error};
use super::*;
use crate::raft::{catalog::CatalogError, completion::RuntimeError};
use futures_util::future::BoxFuture;

type Result<T> = std::result::Result<T, CellGroupControllerError>;

impl RaftGroupHandle {
    async fn transfer_step<T: Send>(
        &self,
        plan: &DirectoryMutation,
        timeout: Duration,
        step: impl for<'d> FnOnce(
                &'d RaftCells,
                RangeDirectory,
                &'d DirectoryMutation,
                GroupHistory,
            ) -> BoxFuture<'d, Result<T>>
            + Send,
    ) -> Result<T> {
        let owner = &self.owner;
        let (deadline, _memory) = owner
            .metadata_admission(timeout, 4 * 1024 * 1024)
            .map_err(admission_error)?;
        let core = &owner.handle.core;
        if core.managed.is_some() {
            return Err(catalog_error(CatalogError::Fenced));
        }
        let history = self.history;
        let directory = core
            .host
            .namespace_directory(history.cluster, history.namespace)
            .map_err(|_| CellGroupControllerError::Invalid("unmanaged transfer namespace"))?;
        owner.metadata_live(deadline).map_err(admission_error)?;
        let result = owner
            .handle
            .domain
            .run(crate::asyncrt::timeout_at(
                deadline,
                step(owner, directory, plan, history),
            ))
            .await
            .map_err(|_| CellGroupControllerError::Closed)?
            .map_err(|_| RuntimeError::DeadlineExceeded)??;
        owner.metadata_live(deadline).map_err(admission_error)?;
        Ok(result)
    }

    /// Submit or observe an authorized seal on the exact local source.
    pub async fn seal_unmanaged_source(
        &self,
        plan: &DirectoryMutation,
        timeout: Duration,
    ) -> Result<CellGroupSealOutcome> {
        self.transfer_step(plan, timeout, |owner, directory, plan, history| {
            Box::pin(async move {
                let core = &owner.handle.core;
                let permit = directory
                    .prepare_source_seal(plan, history, &core.log)
                    .await
                    .map_err(catalog_error)?;
                Ok(core.runtime.seal_source(permit).await?)
            })
        })
        .await
    }

    /// Record a fresh-term quorum proof on the current child leader. Each
    /// child may have a different leader. No routing authority is implied.
    pub async fn record_unmanaged_child_quorum(
        &self,
        plan: &DirectoryMutation,
        timeout: Duration,
    ) -> Result<TransitionJournal> {
        self.transfer_step(plan, timeout, |owner, directory, plan, history| {
            Box::pin(async move {
                let proof = owner
                    .handle
                    .core
                    .runtime
                    .pending_transfer_quorum(history)
                    .await?;
                directory
                    .record_unmanaged_child_quorum(plan, history, proof)
                    .await
                    .map_err(catalog_error)
            })
        })
        .await
    }

    /// Only a published child with the original install proof may activate.
    pub async fn activate_unmanaged_transfer_child(
        &self,
        plan: &DirectoryMutation,
        timeout: Duration,
    ) -> Result<CellGroupTransferActivation> {
        self.transfer_step(plan, timeout, |owner, directory, plan, history| {
            Box::pin(async move {
                let core = &owner.handle.core;
                let permit = directory
                    .prepare_transfer_activation(plan, history, &core.log)
                    .await
                    .map_err(catalog_error)?;
                Ok(core.runtime.activate_transfer(permit).await?)
            })
        })
        .await
    }

    /// Retire a sealed source once the journal selects all child activations.
    pub async fn retire_unmanaged_source(
        &self,
        plan: &DirectoryMutation,
        timeout: Duration,
    ) -> Result<CellGroupSourceRetirement> {
        self.transfer_step(plan, timeout, |owner, directory, plan, history| {
            Box::pin(async move {
                let core = &owner.handle.core;
                let permit = directory
                    .prepare_source_retirement(plan, history, &core.log)
                    .await
                    .map_err(catalog_error)?;
                Ok(core.runtime.retire_source(permit).await?)
            })
        })
        .await
    }
}

impl RaftCellsOperator<'_> {
    /// Refresh this unmanaged ingress node's namespace cache after publication.
    /// The history only identifies a namespace. The directory selects the
    /// routes, and each request still needs its own serving authority.
    pub async fn refresh_unmanaged_routes(
        &self,
        history: GroupHistory,
        timeout: Duration,
    ) -> Result<()> {
        let owner = self.cells;
        if owner.handle.core.managed.is_some() {
            return Err(catalog_error(CatalogError::Fenced));
        }
        let (deadline, _memory) = owner
            .metadata_admission(timeout, 4096)
            .map_err(admission_error)?;
        owner
            .refresh_local_namespace_routes(history, deadline)
            .await?;
        Ok(())
    }

    /// Install a reserved child from the exact sealed sources into this node.
    /// The voter may neither serve nor vote until later authorization.
    pub async fn install_unmanaged_transfer_child(
        &self,
        plan: Arc<DirectoryMutation>,
        sources: VerifiedCellGroupTransitionSources,
        child: GroupHistory,
        recovery: CellGroupRecoveryPool,
        timeout: Duration,
    ) -> Result<()> {
        if sources.transition_plan() != (plan.operation(), plan.digest()) {
            return Err(catalog_error(CatalogError::Fenced));
        }
        self.local_transfer(plan, child, Some((sources, recovery)), timeout)
            .await
    }

    /// Attach a pending voter after durable installation by a quorum.
    pub async fn attach_unmanaged_transfer_child(
        &self,
        plan: Arc<DirectoryMutation>,
        child: GroupHistory,
        timeout: Duration,
    ) -> Result<()> {
        self.local_transfer(plan, child, None, timeout).await
    }

    async fn local_transfer(
        &self,
        plan: Arc<DirectoryMutation>,
        child: GroupHistory,
        install: Option<(VerifiedCellGroupTransitionSources, CellGroupRecoveryPool)>,
        timeout: Duration,
    ) -> Result<()> {
        let owner = self.cells;
        let (deadline, _memory) = owner
            .metadata_admission(timeout, 4096)
            .map_err(admission_error)?;
        let core = &owner.handle.core;
        if core.managed.is_some() {
            return Err(catalog_error(CatalogError::Fenced));
        }
        let directory = core
            .host
            .namespace_directory(child.cluster, child.namespace)
            .map_err(|_| CellGroupControllerError::Invalid("transfer child namespace"))?;
        let (_, children) = directory.transition_routes(&plan).map_err(catalog_error)?;
        let route = children
            .into_iter()
            .find(|r| r.history == child)
            .ok_or_else(|| catalog_error(CatalogError::Fenced))?;
        let lease = owner
            .register_control_service(ControlServiceKind::Transfer, 4096)
            .map_err(CatalogError::from)
            .map_err(catalog_error)?;
        let controller = core.controller.clone();
        let transport = core.transport.clone();
        let (reply, result) = tokio::sync::oneshot::channel();
        let domain = &owner.handle.domain;
        owner.metadata_live(deadline).map_err(admission_error)?;
        domain
            .spawn_cleanup(async move {
                let stop = lease.stop_receiver();
                let outcome = if let Some((sources, recovery)) = install {
                    Box::pin(controller.install_unmanaged_transfer_child(
                        &directory, &plan, &sources, &route, &recovery, &stop,
                    ))
                    .await
                } else {
                    Box::pin(controller.attach_unmanaged_transfer_child(
                        &directory, &plan, &route, &transport, &stop,
                    ))
                    .await
                };
                drop(lease);
                let _ = reply.send(outcome);
            })
            .map_err(|_| CellGroupControllerError::Closed)?
            .detach();
        domain
            .run(crate::asyncrt::timeout_at(deadline, result))
            .await
            .map_err(|_| CellGroupControllerError::Closed)?
            .map_err(|_| RuntimeError::DeadlineExceeded)?
            .map_err(|_| CellGroupControllerError::Closed)?
    }
}
