// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Startup opens preprovisioned archive identities. An activated transfer may
//! still rely on its source archive closure while its own archive is pending.
use super::*;

pub(super) struct Pools {
    io: CellGroupArchivePool,
    owners: CellGroupArchiveUploadPool,
    tails: CellGroupArchiveTailPool,
    checkpoints: CellGroupCheckpointPool,
}

impl Pools {
    pub fn new(
        options: Option<CellGroupNodeArchiveOptions>,
        blocking_jobs: usize,
        checkpoint: Option<CellGroupCheckpointPool>,
        payloads: Option<CellGroupPayloadPool>,
    ) -> anyhow::Result<Option<Self>> {
        options
            .map(|o| {
                Ok(Self {
                    io: match payloads {
                        Some(payloads) => CellGroupArchivePool::new(o.io)?.with_payloads(payloads),
                        None => CellGroupArchivePool::new(o.io)?,
                    }
                    .with_blocking_limit(blocking_jobs)?,
                    owners: CellGroupArchiveUploadPool::new(o.uploads)?,
                    tails: CellGroupArchiveTailPool::new(o.tails)?,
                    checkpoints: checkpoint.ok_or_else(|| {
                        anyhow::anyhow!("archive requires complete group checkpoints")
                    })?,
                })
            })
            .transpose()
    }

    /// Opening only reads a group's binding and registry. Groups registered
    /// earlier in this startup may already hold every node-wide archive slot
    /// for background publication, so a busy pool delays this group instead of
    /// failing the node. The wait ends at released credit, bounded by three
    /// complete archive I/O deadlines; every other refusal still fails at once.
    async fn open_group_archive(
        &self,
        log: &super::super::storage::ReplicaLog,
        directory: &RangeDirectory,
        birth: &crate::raft::catalog::CellGroupBirth,
    ) -> anyhow::Result<()> {
        let domain = log.domain();
        let busy = || {
            crate::raft::catalog::CellGroupArchiveBindingError::Archive(CellGroupArchiveError::Busy)
        };
        let mut deadline = None;
        loop {
            let released = self.io.released();
            tokio::pin!(released);
            released.as_mut().enable();
            match directory.open_group_archive(&domain, &self.io, birth).await {
                Err(crate::raft::catalog::CellGroupArchiveBindingError::Archive(
                    CellGroupArchiveError::Busy,
                )) => (),
                result => return result.map(drop).map_err(Into::into),
            }
            let now = domain.mono_ms()?;
            let until = *deadline.get_or_insert_with(|| {
                now.saturating_add(self.io.io_timeout_ms().saturating_mul(3))
            });
            if now >= until {
                return Err(busy().into());
            }
            tracing::debug!(
                target: "cellule::raft::archive_startup",
                group = ?birth.route().history,
                "group archive open waits for released archive credit"
            );
            let timer = domain.sleep_until(until)?;
            crate::asyncrt::select! {
                _ = released => (),
                _ = timer => return Err(busy().into()),
            }
        }
    }

    pub async fn register(
        &self,
        prepared: &Prepared,
        controller: &CellGroupController,
        log: &super::super::storage::ReplicaLog,
        directory: &std::path::Path,
        limits: CellGroupNodeLimits,
        options: &super::super::host::RaftHostOptions,
    ) -> anyhow::Result<(
        crate::application::consensus::group_client::resources::Images,
        Option<resources::CollectibleExtents>,
        CellGroupArchiveProvisioning,
    )> {
        // All verifier groups share separate node-wide physical inventories.
        // Serving pins or voter images cannot satisfy independent archive replay.
        // The checkpoint receiver creates anonymous image spools in this
        // node-owned directory. Its receive API expects an existing parent;
        // initialize and sync it before any archive job can publish admission.
        let scratch_directory = directory.join("archive-spools");
        let scratch = scratch_directory.clone();
        let filesystem = crate::asyncrt::fs();
        log.domain()
            .blocking(move || {
                cellule_ltx::host::create_dir_all_durable(filesystem.as_ref(), &scratch)
            })?
            .await??;
        let base = directory.join("archive-verifier");
        let images =
            resources::Images::open_verifier(log, base.clone(), options, &prepared.namespaces)
                .await?;
        let collectible = images.adopt_verifier(log).await?;
        for assignment in prepared
            .groups
            .iter()
            .filter(|a| a.placement == RaftGroupPlacement::Replica)
        {
            // The replacement closure owns the sealed source archive. A
            // historical voter participates in Raft only for retirement.
            if assignment.sealed_transfer_source {
                continue;
            }
            let namespace = &prepared.namespaces[assignment.namespace];
            if assignment.pending_transfer_archive
                && !namespace
                    .directory
                    .has_group_archive_binding(&assignment.birth)
                    .await?
            {
                // The verified transfer closure still owns recovery. Leave
                // archive publication and explicit S3 coverage unavailable
                // until the operator creates this child's archive binding.
                continue;
            }
            self.open_group_archive(log, &namespace.directory, &assignment.birth)
                .await?;
            let route = assignment.birth.route().clone();
            let path = ManifestPageStore::group_pages_path(&base, route.history);
            let backend = images.apply(namespace.directory.namespace_config(), options)?;
            let store = log
                .domain()
                .blocking(move || {
                    Ok::<_, anyhow::Error>(CellGroupArchiveStore::new(
                        route,
                        resources::pages(&path, limits)?,
                        backend,
                        limits.manifest,
                        limits.entries,
                        limits.max_effect_rows,
                    )?)
                })?
                .await??;
            controller
                .archive(CellGroupArchiveRegistration {
                    publisher: CellGroupArchivePublisher::GroupLeader {
                        retry_interval_ms: self.io.background_interval_ms(),
                    },
                    directory: namespace.directory.clone(),
                    birth: assignment.birth.clone(),
                    io: self.io.clone(),
                    owners: self.owners.clone(),
                    tails: self.tails.clone(),
                    checkpoints: self.checkpoints.clone(),
                    store,
                    scratch: log.snapshot_scratch(),
                    scratch_directory: scratch_directory.clone(),
                })?
                .response()
                .await?;
        }
        let namespaces = prepared
            .namespaces
            .iter()
            .map(|namespace| {
                Ok(CellGroupProvisionNamespace {
                    directory: namespace.directory.clone(),
                    images: images.apply(namespace.directory.namespace_config(), options)?,
                })
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        Ok((
            images.observer(),
            collectible,
            CellGroupArchiveProvisioning {
                namespaces,
                io: self.io.clone(),
                owners: self.owners.clone(),
                tails: self.tails.clone(),
                checkpoints: self.checkpoints.clone(),
            },
        ))
    }
}
