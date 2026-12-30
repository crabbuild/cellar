// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A provisioned process may disappear at any await, including while its
//! conditional publication is in flight. Recovery never starts the old boot.
use super::*;
use crate::asyncrt;
use anyhow::{ensure, Context};
use cellule_logic::consensus::{NodeId, ProposalId};
use cellule_ltx::{FileSystem, HostFileLock};
use serde::Deserialize;
use std::{io::ErrorKind, path::PathBuf};

const IDENTITY: u8 = 254;
const STATE: u8 = 255;
const LIMIT: usize = 32 * 1024;
const TURN: Duration = Duration::from_secs(4);

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Scope {
    catalog: [u8; 32],
    node: [u8; 16],
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    scope: Scope,
    pending: Option<FleetMutation>,
}

/// Exclusive local ownership of one reserved service's registration lifecycle.
/// Keep the same trusted, durable directory across restarts. Never share the
/// node or its publication IDs with another writer or restore stale copies.
pub struct FleetServiceJournal {
    catalog: FleetCatalog,
    node: NodeId,
    disk: Arc<Disk>,
}

impl FleetServiceJournal {
    /// Lock the directory and retire any interrupted publication before
    /// preparing a fresh request. Recovery can advance the catalog revision
    /// even if the old boot never became visible. A failed open must be
    /// resolved before proceeding. No prior TLS private key is required.
    pub async fn open(
        catalog: &FleetCatalog,
        node: NodeId,
        directory: PathBuf,
    ) -> anyhow::Result<Self> {
        ensure!(
            directory.is_absolute(),
            "absolute service journal directory required"
        );
        let domain = catalog.service_domain();
        let scope = Scope {
            catalog: catalog.catalog_id()?,
            node: node.bytes(),
        };
        let catalog = catalog.owned_client(domain.clone());
        domain
            .run(async move {
                let fs = asyncrt::fs();
                let (disk, pending) =
                    asyncrt::try_blocking(move || Disk::open(fs, directory, scope))?.await??;
                let owner = Self {
                    catalog,
                    node,
                    disk: Arc::new(disk),
                };
                if let Some(publication) = pending {
                    owner
                        .retire(&publication)
                        .await
                        .context("recover interrupted service publication")?;
                    owner.store(None).await?;
                }
                Ok(owner)
            })
            .await?
    }

    pub(crate) fn catalog(&self, node: NodeId) -> anyhow::Result<&FleetCatalog> {
        ensure!(node == self.node, "service journal node mismatch");
        Ok(&self.catalog)
    }

    pub(crate) async fn store(&self, pending: Option<FleetMutation>) -> anyhow::Result<()> {
        if let Some(mutation) = &pending {
            discovery_services::checked_publication(self.node, mutation)?;
        }
        // A cancelled caller must not release the file lock while a blocking
        // write is still running on the execution domain.
        let disk = self.disk.clone();
        self.catalog
            .service_domain()
            .blocking(move || disk.store(pending))?
            .await?
    }

    async fn retire(&self, publication: &FleetMutation) -> anyhow::Result<()> {
        let request = discovery_services::checked_publication(self.node, publication)?;
        let boot = ProposalId::new(request.id)?;
        let digest = hash(&encode(REQUEST_KIND, publication, REQUEST_LIMIT)?);
        let catalog = &self.catalog;
        let mut cut = catalog.read(TURN).await?;
        if cut.revision() == request.expected_revision {
            // Absence at this revision proves nothing. Race the old CAS,
            // then check the original receipt regardless of who won.
            let result = catalog
                .fence_service_publication(&cut, &request, digest, TURN)
                .await;
            cut = catalog.read(TURN).await?;
            if cut.revision() == request.expected_revision {
                result?;
                return Err(FleetCatalogError::Unconfirmed.into());
            }
        }
        ensure!(
            cut.revision() > request.expected_revision,
            "service journal catalog rollback"
        );
        let committed = catalog
            .run(TURN, async {
                let receipt = catalog
                    .inner
                    .committed(&cut.head, &hex::encode(request.id), digest)
                    .await?;
                match receipt {
                    Some(at) if request.expected_revision.checked_add(1) == Some(at) => Ok(true),
                    Some(_) => Err(FleetCatalogError::Corrupt("service receipt revision")),
                    None if catalog
                        .service_at(&cut, self.node)
                        .await?
                        .is_some_and(|r| r.boot == request.id) =>
                    {
                        Err(FleetCatalogError::Corrupt(
                            "service binding without receipt",
                        ))
                    }
                    None => Ok(false),
                }
            })
            .await?;
        if committed {
            catalog.withdraw_listener(&request, self.node, boot).await?;
        }
        Ok(())
    }
}

struct Disk {
    fs: Arc<dyn FileSystem>,
    directory: PathBuf,
    scope: Scope,
    _lock: HostFileLock,
}

impl Disk {
    fn open(
        fs: Arc<dyn FileSystem>,
        directory: PathBuf,
        scope: Scope,
    ) -> anyhow::Result<(Self, Option<FleetMutation>)> {
        cellule_ltx::host::create_dir_all_durable(fs.as_ref(), &directory)?;
        ensure!(
            fs.symlink_metadata(&directory)?.is_dir,
            "invalid service journal directory"
        );
        let path = directory.join("owner.lock");
        let fresh = match fs.symlink_metadata(&path) {
            Ok(metadata) if metadata.is_file => false,
            Ok(_) => anyhow::bail!("invalid service journal lock"),
            Err(error) if error.kind() == ErrorKind::NotFound => true,
            Err(error) => return Err(error.into()),
        };
        let lock = fs.lock_file(&path).context("lock service journal")?;
        let disk = Self {
            fs,
            directory,
            scope,
            _lock: lock,
        };
        let identity = encode(IDENTITY, &scope, LIMIT)?;
        let pending = match (disk.read("identity")?, disk.read("state")?) {
            (None, None) if fresh => {
                let mut file = disk.fs.create_new(&disk.directory.join("identity"))?;
                file.write_all(&identity)?;
                file.sync_all()?;
                disk.fs.sync_all(&disk.directory)?;
                disk.store(None)?;
                None
            }
            (Some(bytes), Some(state)) if !fresh && bytes == identity => {
                let record: Record = decode(STATE, &state, LIMIT)?;
                ensure!(record.scope == scope, "service journal state binding");
                record.pending
            }
            _ => anyhow::bail!("service journal identity or state missing or changed"),
        };
        Ok((disk, pending))
    }

    fn read(&self, name: &str) -> anyhow::Result<Option<Vec<u8>>> {
        let path = self.directory.join(name);
        let metadata = match self.fs.symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        ensure!(metadata.is_file, "invalid service journal file");
        let mut file = self.fs.open(&path)?;
        let len = file.file_len()?;
        ensure!(
            (1..=LIMIT as u64).contains(&len),
            "invalid service journal size"
        );
        Ok(Some(file.read_exact_at(0, len as usize)?))
    }

    fn store(&self, pending: Option<FleetMutation>) -> anyhow::Result<()> {
        let bytes = encode(
            STATE,
            &Record {
                scope: self.scope,
                pending,
            },
            LIMIT,
        )?;
        let temporary = self.directory.join("next");
        match self.fs.remove_file(&temporary) {
            Ok(()) => (),
            Err(error) if error.kind() == ErrorKind::NotFound => (),
            Err(error) => return Err(error.into()),
        }
        let mut file = self.fs.create_new(&temporary)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        self.fs.rename(&temporary, &self.directory.join("state"))?;
        self.fs.sync_all(&self.directory)?;
        ensure!(
            self.read("state")?.as_ref() == Some(&bytes),
            "service journal readback"
        );
        Ok(())
    }
}
