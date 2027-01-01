// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Node-admitted upload owners. Persistent reservations, rather than local
//! handles or clocks, protect upload generations and inherited dependencies.
use super::{
    graph::{Graph, Kind},
    ownership::*,
    *,
};
use std::{collections::BTreeMap, ops::Deref, sync::Mutex};

#[derive(Clone, Copy, Debug)]
pub struct CellGroupArchiveUploadLimits {
    /// Counts upload maps, captured source witnesses and collector marks.
    /// At least two owners are needed for a map and its publication witness.
    pub max_owners: usize,
    pub max_retained_bytes: usize,
    pub max_objects: usize,
}

impl Default for CellGroupArchiveUploadLimits {
    fn default() -> Self {
        Self {
            max_owners: 8,
            max_retained_bytes: 64 * 1024 * 1024,
            max_objects: 16_384,
        }
    }
}

/// Share this admission across every group on the node. Upload clones retain
/// their map and permit; dropping a clone never aborts its persistent reservation.
#[derive(Clone)]
pub struct CellGroupArchiveUploadPool {
    pub(super) limits: CellGroupArchiveUploadLimits,
    budget: Arc<Budget>,
    workspace: usize,
}

impl CellGroupArchiveUploadPool {
    pub fn new(limits: CellGroupArchiveUploadLimits) -> Result<Self> {
        if !(2..=64).contains(&limits.max_owners) || !(1..=65_536).contains(&limits.max_objects) {
            return Err(CellGroupArchiveError::Limit);
        }
        // Compact object marks plus the content lookup index, allocation/tree
        // overhead and bounded control metadata. Archive I/O has its own pool.
        let workspace = limits
            .max_objects
            .checked_mul(512)
            .and_then(|n| n.checked_add(128 * 1024))
            .ok_or(CellGroupArchiveError::Limit)?;
        if workspace > limits.max_retained_bytes {
            return Err(CellGroupArchiveError::Limit);
        }
        Ok(Self {
            limits,
            budget: Budget::new(limits.max_retained_bytes, limits.max_owners),
            workspace,
        })
    }

    pub fn usage(&self) -> CellGroupArchiveUsage {
        let (retained_bytes, operations) = self.budget.usage();
        CellGroupArchiveUsage {
            operations,
            retained_bytes,
        }
    }

    pub(super) fn admit(&self) -> Result<Arc<Permit>> {
        self.budget
            .acquire(self.workspace)
            .map(Arc::new)
            .ok_or(CellGroupArchiveError::Busy)
    }
}

type ContentKey = (Kind, [u8; 32], u64);

struct Owner {
    registry: CellGroupArchiveRegistry,
    ticket: CellGroupArchiveUploadTicket,
    inherited: Graph,
    reuse: Mutex<BTreeMap<ContentKey, super::objects::Object>>,
    _reservation: Arc<Permit>,
    source_budget: Arc<Budget>,
}

/// The only producer of immutable group archive objects. All new keys include a
/// never-reused reservation generation. Reuse is restricted to its protected
/// parent closure and confirmed objects of this pending owner; an arbitrary old
/// content address cannot be resurrected. No object is read back here: the
/// verification before publication reads every object of the new closure.
#[derive(Clone)]
pub struct CellGroupArchiveUpload(Arc<Owner>);

impl Deref for CellGroupArchiveUpload {
    type Target = CellGroupArchive;

    fn deref(&self) -> &Self::Target {
        self.0.registry.archive()
    }
}

impl CellGroupArchiveRegistry {
    /// Resume only the exact still-pending persisted ticket. A replacement
    /// process must fence its predecessor before sharing/retiring that owner.
    pub async fn open_upload(
        &self,
        domain: &impl CellGroupArchiveExecution,
        pool: &CellGroupArchiveUploadPool,
        ticket: &CellGroupArchiveUploadTicket,
        tails: &CellGroupArchiveTailPool,
    ) -> Result<CellGroupArchiveUpload> {
        domain
            .run(async {
                let reservation = pool.admit()?;
                let io = self.archive.admit()?;
                let pending = self.pending(ticket).await?;
                let inherited = match pending.parent {
                    Some(root) => {
                        let graph = Graph::load(
                            &self.archive,
                            domain,
                            &root,
                            tails.limits,
                            io.clone(),
                            reservation.clone(),
                            pool.limits.max_objects,
                        )
                        .await?;
                        // Recheck after inherited metadata I/O; an abort cannot
                        // produce a new owner.
                        self.pending(ticket).await?;
                        graph
                    }
                    None => Graph::new(pool.limits.max_objects),
                };
                let reuse = inherited
                    .objects
                    .iter()
                    .map(|key| {
                        (
                            (key.kind, key.object.digest, key.object.length),
                            key.object.clone(),
                        )
                    })
                    .collect();
                Ok(CellGroupArchiveUpload(Arc::new(Owner {
                    registry: self.clone(),
                    ticket: *ticket,
                    inherited,
                    reuse: Mutex::new(reuse),
                    _reservation: reservation,
                    source_budget: pool.budget.clone(),
                })))
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }
}

impl CellGroupArchiveUpload {
    pub(crate) async fn require_pending(
        &self,
        domain: &impl CellGroupArchiveExecution,
    ) -> Result<()> {
        domain
            .run(async { self.registry().pending(&self.ticket()).await.map(|_| ()) })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    pub fn registry(&self) -> &CellGroupArchiveRegistry {
        &self.0.registry
    }

    pub fn ticket(&self) -> CellGroupArchiveUploadTicket {
        self.0.ticket
    }

    pub(super) fn max_objects(&self) -> usize {
        self.0.inherited.limit()
    }

    pub(super) fn source_budget(&self) -> Arc<Budget> {
        self.0.source_budget.clone()
    }

    pub(super) fn inherited_tail(
        &self,
        descriptor: &Descriptor,
    ) -> Option<&CellGroupArchiveTailReference> {
        let inherited = &self.0.inherited;
        if !inherited.objects.contains(&super::graph::Key {
            kind: Kind::Roots,
            object: descriptor.object.clone(),
        }) {
            return None;
        }
        inherited.parent_tail.as_ref()
    }

    pub(super) fn allows(&self, graph: &Graph) -> Result<()> {
        if graph.objects.iter().any(|key| {
            key.object.generation != self.0.ticket.generation()
                && !self.0.inherited.objects.contains(key)
        }) {
            return Err(CellGroupArchiveError::Invalid(
                "unprotected inherited archive object",
            ));
        }
        Ok(())
    }

    pub(super) fn allows_object(&self, kind: Kind, object: &super::objects::Object) -> Result<()> {
        if object.registry != self.registry().id()
            || object.generation > self.ticket().generation()
            || (object.generation != self.ticket().generation()
                && !self.0.inherited.objects.contains(&super::graph::Key {
                    kind,
                    object: object.clone(),
                }))
        {
            return Err(CellGroupArchiveError::Invalid(
                "unprotected seed checkpoint object",
            ));
        }
        Ok(())
    }

    pub(super) async fn put(
        &self,
        kind: &str,
        bytes: Vec<u8>,
        limit: usize,
    ) -> Result<super::objects::Object> {
        let kind =
            Kind::parse(kind).ok_or(CellGroupArchiveError::Invalid("archive object kind"))?;
        self.plan_put(kind, bytes, limit)?.confirm().await
    }

    // Fix the precise inherited or new generation before encoding a dependent
    // object. The plan is private to this upload and grants no confirmation.
    pub(super) fn plan_put(
        &self,
        kind: Kind,
        bytes: Vec<u8>,
        limit: usize,
    ) -> Result<PlannedPut<'_>> {
        if bytes.is_empty() || bytes.len() > limit {
            return Err(CellGroupArchiveError::Limit);
        }
        let own =
            super::objects::Object::of(self.registry().id(), self.ticket().generation(), &bytes);
        let key = (kind, own.digest, own.length);
        let prior = self
            .0
            .reuse
            .lock()
            .map_err(|_| CellGroupArchiveError::Invalid("upload object cache"))?
            .get(&key)
            .cloned();
        Ok(PlannedPut {
            upload: self,
            kind,
            limit,
            bytes: prior.is_none().then_some(bytes),
            object: prior.unwrap_or(own),
        })
    }
}

pub(super) struct PlannedPut<'a> {
    upload: &'a CellGroupArchiveUpload,
    kind: Kind,
    limit: usize,
    bytes: Option<Vec<u8>>,
    object: super::objects::Object,
}

impl PlannedPut<'_> {
    pub(super) fn object(&self) -> &super::objects::Object {
        &self.object
    }

    pub(super) async fn confirm(self) -> Result<super::objects::Object> {
        let Some(bytes) = self.bytes else {
            return Ok(self.object);
        };
        let confirmed = self
            .upload
            .put_generation(
                self.upload.registry().id(),
                self.upload.ticket().generation(),
                self.kind.name(),
                bytes,
                self.limit,
            )
            .await?;
        if confirmed != self.object {
            return Err(CellGroupArchiveError::Invalid(
                "archive upload plan binding",
            ));
        }
        let key = (self.kind, confirmed.digest, confirmed.length);
        // The upload pool already reserves a bounded content lookup map. Do
        // not grow it with every attempted cut of a long-lived ticket. A full
        // cache only loses this optimization; it grants no publication proof.
        let mut reuse = self
            .upload
            .0
            .reuse
            .lock()
            .map_err(|_| CellGroupArchiveError::Invalid("upload object cache"))?;
        if reuse.len() < self.upload.max_objects() {
            reuse.insert(key, confirmed.clone());
        }
        Ok(confirmed)
    }
}
