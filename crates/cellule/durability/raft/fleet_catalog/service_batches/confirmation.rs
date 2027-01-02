// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A publisher can join the writer's future versioned GET only by enrolling
//! before the RPC. The shared catalog owns the rendezvous, never a receipt
//! cache. Independent processes always take the ordinary confirmation path.
use super::*;
use parking_lot::Mutex;

pub(super) struct Proof {
    pub(super) committed: Committed,
    pub(super) head: Head,
}

pub(super) type Sender = oneshot::Sender<Arc<Proof>>;

struct Entry {
    owner: DomainToken,
    pin: [u8; 32],
    generation: u64,
    sender: Option<Sender>,
}

#[derive(Default)]
pub(super) struct Confirmations(Mutex<BTreeMap<[u8; 32], Entry>>);

pub(super) struct Enrollment<'a> {
    pending: &'a Confirmations,
    key: [u8; 32],
    generation: u64,
    receiver: oneshot::Receiver<Arc<Proof>>,
}

impl Confirmations {
    // The canonical frame binds catalog, boot, signed operation, grant,
    // predecessor and provisioned writer epoch. Also bind the TLS leaf.
    pub(super) fn enroll(
        &self,
        owner: &DomainToken,
        frame: &[u8],
        pin: [u8; 32],
        generation: u64,
    ) -> Option<Enrollment<'_>> {
        let key = hash(frame);
        let mut pending = self.0.lock();
        if pending.len() >= SHARDS * ROWS || pending.contains_key(&key) {
            return None;
        }
        let (sender, receiver) = oneshot::channel();
        pending.insert(
            key,
            Entry {
                owner: owner.clone(),
                pin,
                generation,
                sender: Some(sender),
            },
        );
        Some(Enrollment {
            pending: self,
            key,
            generation,
            receiver,
        })
    }

    // Take the sender before writer admission. Cancellation cannot redirect
    // a delayed readback to a later submission of the same operation.
    pub(super) fn claim(
        &self,
        owner: &DomainToken,
        frame: &[u8],
        pin: [u8; 32],
        generation: u64,
    ) -> Option<Sender> {
        let key = hash(frame);
        let mut pending = self.0.lock();
        let entry = pending.get_mut(&key)?;
        if entry.pin != pin || entry.generation != generation || !entry.owner.same_owner(owner) {
            return None;
        }
        entry.sender.take()
    }
}

impl Enrollment<'_> {
    pub(super) fn finish(mut self, acknowledged_generation: Option<u64>) -> Option<Arc<Proof>> {
        if acknowledged_generation != Some(self.generation) {
            return None;
        }
        // Delivery must precede the authenticated success response.
        self.receiver.try_recv().ok()
    }
}

impl Drop for Enrollment<'_> {
    fn drop(&mut self) {
        self.pending.0.lock().remove(&self.key);
    }
}

impl FleetCatalog {
    pub(super) async fn confirm_readback(
        &self,
        proof: &Proof,
        pulse: &Pulse,
        node: NodeId,
        grant: Grant,
    ) -> Result<(FleetServiceEndpoint, Option<Receipt>)> {
        // The writer verified publication on both sides of the GET. Check
        // current publication and denials again after the RPC, independently.
        let cut = self.writer_cut(true).await?;
        if cut.head.revision < proof.head.revision
            || (cut.head.revision == proof.head.revision && cut.head != proof.head)
        {
            return Err(FleetCatalogError::Conflict);
        }
        let endpoint = self
            .heartbeat_endpoint(&cut, node)
            .await?
            .filter(|endpoint| endpoint.batch == Some(grant))
            .ok_or(FleetCatalogError::Conflict)?;
        let current = &proof.committed;
        if !current
            .batch
            .row(node)
            .is_some_and(|row| row.origin.is_none() && row.pulse == *pulse)
        {
            return Err(FleetCatalogError::Conflict);
        }
        let receipt = self
            .receipt(current, OriginRead::Direct, &endpoint, grant)
            .await?;
        Ok((endpoint, receipt))
    }
}
