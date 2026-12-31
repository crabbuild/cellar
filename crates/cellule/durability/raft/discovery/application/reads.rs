// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A queue, never a cache. Each resolver or bound server owns its own
//! queue. A read leaves the queue before its first authority operation.
use super::*;
use crate::bucket::CatalogPurpose;
use crate::raft::fleet_catalog::{FleetCatalogError, FleetServiceStatus};
use cellule_logic::consensus::NodeId;
use futures_util::{
    future::{BoxFuture, Shared, WeakShared},
    FutureExt,
};
use parking_lot::Mutex;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Phase {
    Resolve,
    Confirm,
    Admit([u8; 32]),
}

impl Phase {
    fn purpose(self) -> CatalogPurpose {
        match self {
            Self::Resolve => CatalogPurpose::ClientResolve,
            Self::Confirm => CatalogPurpose::ClientConfirm,
            Self::Admit(_) => CatalogPurpose::ServerAdmit,
        }
    }
}

type Answer = Result<Option<FleetServiceStatus>, Arc<FleetCatalogError>>;
type Read = BoxFuture<'static, Answer>;

struct Pending {
    phase: Phase,
    future: WeakShared<Read>,
    admitted: usize,
}

#[derive(Default)]
struct Queue {
    pending: Vec<Pending>,
    revision: u64,
    epoch: u64,
}

#[derive(Clone, Default)]
pub(super) struct Reads(Arc<Mutex<Queue>>);

impl Reads {
    fn enqueue(
        &self,
        phase: Phase,
        catalog: &FleetCatalog,
        node: NodeId,
    ) -> Result<(u64, Shared<Read>), FleetServiceDialError> {
        let mut queue = self.0.lock();
        let epoch = queue.epoch;
        queue.pending.retain(|p| p.future.upgrade().is_some());
        if let Some(entry) = queue.pending.iter_mut().find(|p| p.phase == phase) {
            if let Some(future) = entry.future.upgrade() {
                if entry.admitted >= 64 {
                    return Err(FleetServiceDialError::Overloaded);
                }
                entry.admitted += 1;
                return Ok((epoch, future));
            }
        }
        if queue.pending.len() >= 32 {
            return Err(FleetServiceDialError::Overloaded);
        }
        let reader = catalog.owned_client(catalog.service_domain());
        let state = self.clone();
        let read = async move {
            asyncrt::sleep(Duration::from_millis(1)).await;
            {
                let mut q = state.0.lock();
                if epoch != q.epoch {
                    return Err(Arc::new(FleetCatalogError::Conflict));
                }
                q.pending.retain(|p| p.phase != phase);
            }
            let result = phase
                .purpose()
                .during(reader.service_status(node, LIMIT))
                .await
                .map_err(Arc::new);
            let mut q = state.0.lock();
            if epoch != q.epoch {
                return Err(Arc::new(FleetCatalogError::Conflict));
            }
            match &result {
                Ok(Some(status)) if status.endpoint.revision >= q.revision => {
                    q.revision = status.endpoint.revision;
                }
                Ok(Some(_)) => return Err(Arc::new(FleetCatalogError::Conflict)),
                Ok(None) | Err(_) => {
                    q.epoch = q.epoch.wrapping_add(1);
                    q.pending.clear();
                }
            }
            result
        }
        .boxed()
        .shared();
        // A weak reference cannot keep a cancelled read or its timer alive.
        queue.pending.push(Pending {
            phase,
            admitted: 1,
            future: read.downgrade().ok_or(FleetServiceDialError::Overloaded)?,
        });
        Ok((epoch, read))
    }
}

pub(super) async fn status(
    reads: Option<&Reads>,
    phase: Phase,
    catalog: &FleetCatalog,
    node: NodeId,
    timeout: Duration,
) -> Result<Option<FleetServiceStatus>, FleetServiceDialError> {
    let Some(reads) = reads else {
        return Ok(phase
            .purpose()
            .during(catalog.service_status(node, timeout))
            .await?);
    };
    // Each waiter is already inside its own absolute handshake deadline.
    let (epoch, read) = reads.enqueue(phase, catalog, node)?;
    let result = read.await.map_err(|error| match *error {
        FleetCatalogError::Conflict => FleetServiceDialError::Unauthorized,
        FleetCatalogError::Overloaded => FleetServiceDialError::Overloaded,
        _ => FleetServiceDialError::SharedAuthority(error),
    })?;
    if let Some(status) = &result {
        if status.deadline.is_some_and(|end| end <= asyncrt::mono_ms()) {
            return Err(FleetServiceDialError::Expired);
        }
        let current = reads.0.lock();
        if epoch != current.epoch || status.endpoint.revision < current.revision {
            return Err(FleetServiceDialError::Superseded);
        }
    }
    Ok(result)
}
