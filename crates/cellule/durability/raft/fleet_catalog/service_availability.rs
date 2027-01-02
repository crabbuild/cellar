// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Individual or explicitly batched heartbeats outside the fleet head. Each body
//! is also the receipt for the current heartbeat. Only the exact publication
//! can use it. No heartbeat can publish, withdraw or grant storage authority.
use super::*;
use crate::asyncrt;
use anyhow::Context;
use cellule_logic::{
    consensus::{NodeId, ProcessGeneration, ProposalId},
    service_availability::{Sample, Window, LIFETIME_MS, OFFSET_MS},
};
use rand::Rng;
use serde::Deserialize;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::{Semaphore, SemaphorePermit};

const KIND: u8 = 196;
const MAX_BYTES: usize = 2048;
const TURN: Duration = Duration::from_secs(3);
const CONFIRM_MS: u64 = 5_000;

/// One queue for the entire local catalog family. A backlog is a scheduling
/// signal only. It cannot change the clock window or any receipt check.
pub(super) struct WriteSlots {
    slots: Semaphore,
    pressure_until: AtomicU64,
    waits: AtomicU64,
    peak_wait: AtomicU64,
    peak_authority: AtomicU64,
    peak_put: AtomicU64,
    peak_confirm: AtomicU64,
}

impl Default for WriteSlots {
    fn default() -> Self {
        Self {
            slots: Semaphore::new(16),
            pressure_until: AtomicU64::new(0),
            waits: AtomicU64::new(0),
            peak_wait: AtomicU64::new(0),
            peak_authority: AtomicU64::new(0),
            peak_put: AtomicU64::new(0),
            peak_confirm: AtomicU64::new(0),
        }
    }
}

impl WriteSlots {
    async fn acquire(&self) -> Result<SemaphorePermit<'_>> {
        if let Ok(slot) = self.slots.try_acquire() {
            return Ok(slot);
        }
        let start = asyncrt::mono_ms();
        self.waits.fetch_add(1, Ordering::Relaxed);
        self.pressure_until
            .fetch_max(start.saturating_add(4 * LIFETIME_MS), Ordering::Relaxed);
        let slot = self
            .slots
            .acquire()
            .await
            .map_err(|_| FleetCatalogError::Closed)?;
        self.peak_wait
            .fetch_max(asyncrt::mono_ms().saturating_sub(start), Ordering::Relaxed);
        Ok(slot)
    }

    // Waiting consumes the PREVIOUS receipt's remaining budget. Issue the
    // successor only once admitted. Dating it at enqueue time would make
    // backlogged publishers rejoin the queue as soon as they finish.
    async fn admit_renewal(&self, deadline: u64) -> Result<(Sample, SemaphorePermit<'_>)> {
        let slot = asyncrt::timeout_at(deadline, self.acquire())
            .await
            .map_err(|_| FleetCatalogError::Unconfirmed)??;
        let issued = sample();
        if issued.mono >= deadline {
            return Err(FleetCatalogError::Unconfirmed);
        }
        Ok((issued, slot))
    }

    async fn timed<T>(peak: &AtomicU64, operation: impl Future<Output = T>) -> T {
        let start = asyncrt::mono_ms();
        let result = operation.await;
        peak.fetch_max(asyncrt::mono_ms().saturating_sub(start), Ordering::Relaxed);
        result
    }

    fn delay(&self, issued: u64, deadline: u64, jitter: u64) -> u64 {
        // A saturated publisher cannot catch up by queuing even more writes.
        // Stagger work over 7.5–8.5 s while retaining at least the original
        // confirmation budget. A short window always schedules earlier.
        let target = if issued < self.pressure_until.load(Ordering::Relaxed) {
            LIFETIME_MS / 2 + jitter / 2
        } else {
            4000 + jitter
        };
        target.min(deadline.saturating_sub(issued).saturating_sub(CONFIRM_MS))
    }
}

/// Local write pressure. Counters span clients opened from this catalog.
#[derive(Clone, Copy, Debug, serde::Serialize)]
pub struct FleetHeartbeatPressure {
    pub queued_attempts: u64,
    pub peak_admitted_wait_ms: u64,
    /// Longest completed publication authority check, including failures.
    pub peak_authority_ms: u64,
    /// Longest completed conditional write, excluding queue and read-back.
    pub peak_put_ms: u64,
    /// Longest completed read-back, including ambiguous write reconciliation.
    pub peak_confirm_ms: u64,
    pub available_slots: usize,
    pub pacing: bool,
}

impl FleetCatalog {
    pub fn individual_heartbeat_pressure(&self) -> Result<FleetHeartbeatPressure> {
        let queue = &self.inner.heartbeat_io.individual;
        let now = self
            .inner
            .domain
            .mono_ms()
            .map_err(|_| FleetCatalogError::Closed)?;
        Ok(FleetHeartbeatPressure {
            queued_attempts: queue.waits.load(Ordering::Relaxed),
            peak_admitted_wait_ms: queue.peak_wait.load(Ordering::Relaxed),
            peak_authority_ms: queue.peak_authority.load(Ordering::Relaxed),
            peak_put_ms: queue.peak_put.load(Ordering::Relaxed),
            peak_confirm_ms: queue.peak_confirm.load(Ordering::Relaxed),
            available_slots: queue.slots.available_permits(),
            pacing: now < queue.pressure_until.load(Ordering::Relaxed),
        })
    }
}

/// Availability of the listener, independent of application readiness.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FleetServiceAvailability {
    /// No confirmed heartbeat for this publication. Includes services whose
    /// provisioner owns liveness externally.
    Unconfirmed,
    /// A current exact-process heartbeat. The expiry is for diagnostics only.
    Live { sequence: u64, expires_at_ms: u64 },
    /// Too old or outside the allowed clock and commit bounds.
    Expired,
}

/// Immutable roots from the final cut that verified a service binding.
/// Keep the name index and caller denials tied to the same observation.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct ServiceAuthority {
    pub(super) denials: Option<[u8; 32]>,
    pub(super) names: Option<[u8; 32]>,
}

impl From<&Head> for ServiceAuthority {
    fn from(head: &Head) -> Self {
        Self {
            denials: head.discovery_denials,
            names: head.service_names,
        }
    }
}

/// A targeted observation. It never authorizes a connection by itself.
#[derive(Clone, Debug)]
pub struct FleetServiceStatus {
    pub endpoint: FleetServiceEndpoint,
    pub availability: FleetServiceAvailability,
    pub(super) authority: ServiceAuthority,
    pub(crate) deadline: Option<u64>,
    pub(crate) wall_end: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Heartbeat {
    pub(super) catalog: [u8; 32],
    pub(super) node: [u8; 16],
    pub(super) boot: [u8; 16],
    pub(super) process: [u8; 16],
    pub(super) sequence: u64,
    pub(super) issued: u64,
    pub(super) predecessor_expiry: u64,
}

impl FleetServiceStatus {
    pub(crate) fn verifies_name_index(&self, expected: [u8; 32]) -> bool {
        self.authority.names == Some(expected)
    }

    pub(crate) fn live_deadline(&self) -> Option<u64> {
        self.deadline
            .filter(|&end| asyncrt::mono_ms() < end && (asyncrt::wall_ms() as u64) < self.wall_end)
    }

    pub(super) fn from_receipt(
        endpoint: FleetServiceEndpoint,
        receipt: Option<Receipt>,
        start: Sample,
        authority: ServiceAuthority,
    ) -> Result<Self> {
        let mut status = FleetServiceStatus {
            endpoint,
            authority,
            availability: FleetServiceAvailability::Unconfirmed,
            deadline: None,
            wall_end: u64::MAX,
        };
        if let Some(r) = receipt.filter(|r| r.body.matches(&status.endpoint)) {
            let window = r.body.window();
            status.deadline = window.deadline(r.modified, start, sample());
            status.availability = if status.deadline.is_some() {
                // Monotonic time can pause during suspension. Keep the same
                // clock margin as Window::deadline through final dispatch.
                let expires_at_ms = window.expiry().ok_or(FleetCatalogError::Limit)?;
                status.wall_end = expires_at_ms.saturating_sub(OFFSET_MS);
                FleetServiceAvailability::Live {
                    sequence: window.sequence,
                    expires_at_ms,
                }
            } else {
                FleetServiceAvailability::Expired
            };
        }
        Ok(status)
    }
}

impl Heartbeat {
    pub(super) fn window(&self) -> Window {
        Window {
            sequence: self.sequence,
            issued: self.issued,
            predecessor_expiry: self.predecessor_expiry,
        }
    }

    pub(super) fn matches(&self, endpoint: &FleetServiceEndpoint) -> bool {
        self.catalog == endpoint.catalog
            && self.node == endpoint.node.bytes()
            && self.boot == endpoint.boot.bytes()
            && self.process == endpoint.process.bytes()
    }
}

pub(super) struct Receipt {
    pub(super) body: Heartbeat,
    pub(super) token: String,
    pub(super) modified: u64,
    pub(super) writer: Option<std::num::NonZeroU64>,
}

#[derive(Clone, Copy)]
pub(super) enum ReadPurpose {
    Observe,
    // Already grouped at one application instance. No more collection delays.
    Grouped,
    Shared(service_observations::Group),
    // Only acknowledged renewals in a configured generation can share
    // pending reads. Check the mutable authority again after the shard GET.
    Confirm(Option<u64>),
}

pub(super) fn sample() -> Sample {
    Sample {
        mono: asyncrt::mono_ms(),
        wall: asyncrt::wall_ms() as u64,
    }
}

impl FleetCatalog {
    fn heartbeat_key(&self, node: NodeId) -> String {
        self.inner.key(&format!(
            "availability/{}/{}",
            hex::encode(self.inner.incarnation),
            hex::encode(node.bytes())
        ))
    }

    pub(super) async fn heartbeat(&self, id: NodeId) -> Result<Option<Receipt>> {
        let Some((bytes, token, modified)) = self
            .inner
            .bucket
            .get_bounded_with_time(&self.heartbeat_key(id), MAX_BYTES)
            .await
            .map_err(FleetCatalogError::Storage)?
        else {
            return Ok(None);
        };
        let body: Heartbeat = decode(KIND, &bytes, MAX_BYTES)?;
        if body.catalog != self.catalog_id()?
            || body.node != id.bytes()
            || ProposalId::new(body.boot).is_err()
            || ProcessGeneration::new(body.process).is_err()
            || !body.window().valid()
            || modified <= 0
        {
            return Err(FleetCatalogError::Corrupt("service heartbeat"));
        }
        Ok(Some(Receipt {
            body,
            token,
            modified: modified as u64,
            writer: None,
        }))
    }

    async fn service_cut(
        &self,
        purpose: ReadPurpose,
        queue: &service_observations::Queue<(Head, String)>,
    ) -> Result<FleetSnapshot> {
        if matches!(purpose, ReadPurpose::Confirm(Some(_))) {
            return self
                .maintenance_cut(crate::bucket::CatalogPurpose::Heartbeat)
                .await;
        }
        let ReadPurpose::Shared(group) = purpose else {
            return self.inner.current().await;
        };
        let inner = self.inner.clone();
        // Share the verified data, never another reader's snapshot capability.
        let (head, token) = queue
            .enqueue(&self.inner.domain, group, None, async move {
                let cut = inner.current().await?;
                Ok((cut.head, cut.token))
            })?
            .await
            .map_err(service_observations::failure)?;
        self.inner.snapshot(head, token)
    }

    async fn published_endpoint(
        &self,
        cut: &FleetSnapshot,
        id: NodeId,
        purpose: ReadPurpose,
    ) -> Result<Option<FleetServiceEndpoint>> {
        match purpose {
            ReadPurpose::Confirm(Some(_)) | ReadPurpose::Shared(_) | ReadPurpose::Grouped => {
                self.heartbeat_endpoint(cut, id).await
            }
            _ => self.endpoint_at(cut, id).await,
        }
    }

    // A publication selects exactly one availability source. A configured
    // batch reader checks the grant around the shard read. A default reader
    // keeps the original one-cut individual path for unbatched services.
    pub(super) async fn read_service_state(
        &self,
        id: NodeId,
        purpose: ReadPurpose,
    ) -> Result<Option<(FleetServiceEndpoint, Option<Receipt>, ServiceAuthority)>> {
        let individual = self.inner.service_batches.is_none();
        let initial = if individual {
            self.heartbeat(id).await?
        } else {
            None
        };
        let mut cut = self
            .service_cut(purpose, &self.inner.heartbeat_io.before)
            .await?;
        let Some(mut endpoint) = self.published_endpoint(&cut, id, purpose).await? else {
            return Ok(None);
        };
        if individual && endpoint.batch.is_none() {
            return Ok(Some((endpoint, initial, (&cut.head).into())));
        }
        loop {
            let receipt = match endpoint.batch {
                Some(grant) => self.batch_receipt(&endpoint, grant, purpose).await?,
                None => self.heartbeat(id).await?,
            };
            // Always recheck the mutable pin and head. Only reuse the
            // already verified immutable pages under an identical head.
            let next = self
                .service_cut(purpose, &self.inner.heartbeat_io.after)
                .await?;
            if next.head == cut.head {
                return Ok(Some((endpoint, receipt, (&next.head).into())));
            }
            if next.revision() <= cut.revision() {
                return Err(FleetCatalogError::Conflict);
            }
            let Some(latest) = self.published_endpoint(&next, id, purpose).await? else {
                return Ok(None);
            };
            if latest.boot == endpoint.boot && latest.batch == endpoint.batch {
                return Ok(Some((latest, receipt, (&next.head).into())));
            }
            endpoint = latest;
            cut = next;
        }
    }

    /// Read availability before checking current publication and denials.
    /// A replacement can only match a heartbeat for its own boot and process.
    pub async fn service_status(
        &self,
        id: NodeId,
        timeout: Duration,
    ) -> Result<Option<FleetServiceStatus>> {
        self.observe_service(id, timeout, ReadPurpose::Observe)
            .await
    }

    pub(crate) async fn grouped_service_status(
        &self,
        id: NodeId,
        timeout: Duration,
    ) -> Result<Option<FleetServiceStatus>> {
        self.observe_service(id, timeout, ReadPurpose::Grouped)
            .await
    }

    pub(crate) async fn shared_service_status(
        &self,
        id: NodeId,
        timeout: Duration,
        phase: crate::bucket::CatalogPurpose,
        generation: u64,
    ) -> Result<Option<FleetServiceStatus>> {
        let group = service_observations::Group { phase, generation };
        self.observe_service(id, timeout, ReadPurpose::Shared(group))
            .await
    }

    // Prove Send here so callers spawning a dial don't have to traverse
    // the entire catalog, storage and execution-domain graph again.
    fn observe_service(
        &self,
        id: NodeId,
        timeout: Duration,
        purpose: ReadPurpose,
    ) -> impl Future<Output = Result<Option<FleetServiceStatus>>> + Send + '_ {
        let read = self.run(timeout, async move {
            let start = sample();
            let Some((endpoint, receipt, authority)) = self.read_service_state(id, purpose).await?
            else {
                return Ok(None);
            };
            FleetServiceStatus::from_receipt(endpoint, receipt, start, authority).map(Some)
        });
        async move {
            self.inner
                .domain
                .run(read)
                .await
                .map_err(|_| FleetCatalogError::Closed)?
        }
    }

    pub(crate) async fn start_heartbeat(
        &self,
        node: NodeId,
        boot: ProposalId,
        process: ProcessGeneration,
        signer: Option<ed25519_dalek::SigningKey>,
        share_confirmations: bool,
    ) -> anyhow::Result<ServiceHeartbeat> {
        let catalog = self.owned_client(self.service_domain());
        // Capture the previous token BEFORE checking our boot. A delayed
        // publisher cannot acquire the successor's token after verification.
        let prior = if signer.is_none() {
            catalog
                .run(TURN, catalog.heartbeat(node))
                .await
                .context("read predecessor heartbeat")?
        } else {
            None
        };
        if prior.as_ref().is_some_and(|r| r.body.boot == boot.bytes()) {
            return Err(FleetCatalogError::Conflict.into());
        }
        let now = sample();
        let mut lease = ServiceHeartbeat {
            catalog,
            node,
            share_confirmations,
            token: prior.map(|r| r.token),
            signer,
            body: Heartbeat {
                catalog: self.catalog_id()?,
                node: node.bytes(),
                boot: boot.bytes(),
                process: process.bytes(),
                sequence: 1,
                issued: now.wall,
                predecessor_expiry: 0,
            },
            deadline: now.mono.saturating_add(CONFIRM_MS),
            renew_at: now.mono,
        };
        crate::bucket::CatalogPurpose::Heartbeat
            .during(lease.publish(now, None))
            .await
            .context("commit and verify first heartbeat")?;
        Ok(lease)
    }
}

pub(crate) struct ServiceHeartbeat {
    catalog: FleetCatalog,
    node: NodeId,
    share_confirmations: bool,
    body: Heartbeat,
    token: Option<String>,
    signer: Option<ed25519_dalek::SigningKey>,
    deadline: u64,
    renew_at: u64,
}

#[derive(Default)]
struct PublishAttempts {
    individual_sent: bool,
    writer: Option<service_batches::WriterRetry>,
}

impl ServiceHeartbeat {
    pub(crate) async fn maintain(mut self) -> anyhow::Result<()> {
        let io = self.catalog.inner.heartbeat_io.clone();
        loop {
            asyncrt::sleep_until(self.renew_at).await;
            let (now, slot) = if self.signer.is_none() {
                let (issued, slot) = io.individual.admit_renewal(self.deadline).await?;
                (issued, Some(slot))
            } else {
                (sample(), None)
            };
            let next = self
                .body
                .window()
                .successor(now.wall)
                .ok_or(FleetCatalogError::Refused("service availability clock"))?;
            self.body.sequence = next.sequence;
            self.body.issued = next.issued;
            self.body.predecessor_expiry = next.predecessor_expiry;
            crate::bucket::CatalogPurpose::Heartbeat
                .during(self.publish(now, slot))
                .await?;
        }
    }

    async fn publish(
        &mut self,
        issued: Sample,
        mut reserved: Option<SemaphorePermit<'_>>,
    ) -> Result<()> {
        let bytes = encode(KIND, &self.body, MAX_BYTES)?;
        // Retain the same body and predecessor token across ambiguous writes.
        // The read-back must prove this sequence, even after a successful PUT.
        let mut attempts = PublishAttempts::default();
        let (receipt, deadline) = asyncrt::timeout_at(self.deadline, async {
            loop {
                let start = sample();
                if start.mono >= self.deadline {
                    return Err(FleetCatalogError::Unconfirmed);
                }
                // Do not cancel a slow individual CAS at the batch RPC
                // timeout and immediately compete with it. The original
                // absolute startup or renewal deadline still bounds all I/O.
                let turn = if self.signer.is_some() {
                    TURN
                } else {
                    Duration::from_millis(self.deadline - start.mono)
                };
                match self
                    .catalog
                    .run(turn, self.attempt(&bytes, &mut attempts, reserved.take()))
                    .await
                {
                    Ok(r) => {
                        let end = sample();
                        let deadline = self
                            .body
                            .window()
                            .deadline(r.modified, issued, end)
                            .filter(|_| end.mono < self.deadline)
                            .ok_or(FleetCatalogError::Refused("expired service heartbeat"))?;
                        return Ok((r, deadline));
                    }
                    Err(
                        FleetCatalogError::Unconfirmed
                        | FleetCatalogError::Storage(_)
                        | FleetCatalogError::Overloaded,
                    ) => {
                        let delay = asyncrt::rng("service-heartbeat-retry").gen_range(150..=350);
                        asyncrt::sleep(Duration::from_millis(delay)).await;
                    }
                    Err(error) => return Err(error),
                }
            }
        })
        .await
        .map_err(|_| FleetCatalogError::Unconfirmed)??;
        self.token = Some(receipt.token);
        self.deadline = deadline;
        let interval = LIFETIME_MS / 3;
        let delay = if self.signer.is_some() {
            service_batches::renewal_delay(self.node, issued.wall, interval)
        } else {
            let jitter = asyncrt::rng("service-heartbeat").gen_range(0..=2000);
            self.catalog
                .inner
                .heartbeat_io
                .individual
                .delay(issued.mono, deadline, jitter)
        };
        self.renew_at = issued.mono.saturating_add(delay);
        Ok(())
    }

    async fn attempt(
        &self,
        bytes: &[u8],
        attempts: &mut PublishAttempts,
        reserved: Option<SemaphorePermit<'_>>,
    ) -> Result<Receipt> {
        let catalog = &self.catalog;
        if let Some(key) = &self.signer {
            return catalog
                .submit_heartbeat(
                    &self.body,
                    self.token.as_deref(),
                    key,
                    self.deadline,
                    &mut attempts.writer,
                    self.share_confirmations,
                )
                .await;
        }
        // One FIFO per catalog, including all owned clients. Queueing uses the
        // original deadline. Release on cancellation or before retry backoff.
        // Readers and batch writers never wait for an individual write slot.
        let queue = &catalog.inner.heartbeat_io.individual;
        let _permit = match reserved {
            Some(slot) => slot,
            // Startup and retries retain the original issue time and bytes.
            None => queue.acquire().await?,
        };
        if asyncrt::mono_ms() >= self.deadline {
            return Err(FleetCatalogError::Unconfirmed);
        }
        // A cancelled PUT or failed read-back can hide a committed sequence.
        // Reconcile before spending another conditional write. Recheck current
        // authority even when we already have the exact receipt.
        let recovered = if attempts.individual_sent {
            WriteSlots::timed(&queue.peak_confirm, self.confirm()).await?
        } else {
            None
        };
        let Some(endpoint) =
            WriteSlots::timed(&queue.peak_authority, catalog.service_endpoint(self.node)).await?
        else {
            return Err(FleetCatalogError::Conflict);
        };
        if endpoint.batch.is_some()
            || !self.body.matches(&endpoint)
            || asyncrt::mono_ms() >= self.deadline
        {
            return Err(FleetCatalogError::Conflict);
        }
        if let Some(receipt) = recovered {
            return Ok(receipt);
        }
        attempts.individual_sent = true;
        let put = WriteSlots::timed(
            &queue.peak_put,
            catalog.inner.bucket.put_cas(
                &catalog.heartbeat_key(self.node),
                bytes.to_vec(),
                self.token.as_deref(),
            ),
        )
        .await;
        if let Some(receipt) = WriteSlots::timed(&queue.peak_confirm, self.confirm()).await? {
            return Ok(receipt);
        }
        match put {
            Err(e) => Err(FleetCatalogError::Storage(e)),
            Ok(_) => Err(FleetCatalogError::Conflict),
        }
    }

    // None means the original CAS precondition still holds. Never adopt
    // another sequence's token to make a retry succeed.
    async fn confirm(&self) -> Result<Option<Receipt>> {
        match self.catalog.heartbeat(self.node).await? {
            Some(r) if r.body == self.body => Ok(Some(r)),
            Some(r) if self.token.as_deref() == Some(r.token.as_str()) => Ok(None),
            Some(_) => Err(FleetCatalogError::Conflict),
            None if self.token.is_some() => {
                Err(FleetCatalogError::Corrupt("missing service heartbeat"))
            }
            None => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn queued_renewal_issues_once_admitted_within_predecessor_budget() -> anyhow::Result<()> {
        let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        domain
            .run(async {
                let queue = WriteSlots::default();
                let all = queue.slots.acquire_many(16).await.unwrap();
                let prior = sample();
                let mut waiting = Box::pin(queue.admit_renewal(prior.mono + 5000));
                assert!(futures_util::poll!(&mut waiting).is_pending());
                asyncrt::sleep(Duration::from_millis(20)).await;
                let release = sample();
                drop(all);
                let (issued, slot) = waiting.await.unwrap();
                assert!(issued.mono >= release.mono && issued.wall > prior.wall);
                let first = Window::first(prior.wall).unwrap();
                let next = first.successor(issued.wall).unwrap();
                assert_eq!(Some(next.predecessor_expiry), first.expiry());
                assert_eq!(queue.slots.available_permits(), 15);
                drop(slot);

                let all = queue.slots.acquire_many(16).await.unwrap();
                let cutoff = asyncrt::mono_ms() + 10;
                assert!(matches!(
                    queue.admit_renewal(cutoff).await,
                    Err(FleetCatalogError::Unconfirmed)
                ));
                drop(all);
                // A ready semaphore can win the first poll of an expired timeout.
                assert!(matches!(
                    queue.admit_renewal(cutoff).await,
                    Err(FleetCatalogError::Unconfirmed)
                ));
                assert_eq!(queue.slots.available_permits(), 16);
            })
            .await?;
        domain.shutdown().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn saturated_renewals_keep_the_original_confirmation_budget() -> anyhow::Result<()> {
        let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        domain
            .run(async {
                let queue = WriteSlots::default();
                let now = asyncrt::mono_ms();
                assert_eq!(queue.delay(now, now + 14_500, 0), 4_000);
                let all = queue.slots.acquire_many(16).await.unwrap();
                assert!(asyncrt::timeout(Duration::from_millis(10), queue.acquire())
                    .await
                    .is_err());
                assert_eq!(queue.waits.load(Ordering::Relaxed), 1);
                drop(all);
                assert_eq!(queue.slots.available_permits(), 16);
                for jitter in [0, 1, 999, 2000] {
                    let delay = queue.delay(now, now + 14_500, jitter);
                    assert!((7500..=8500).contains(&delay));
                    assert_eq!(queue.delay(now, now + 5400, jitter), 400);
                    assert_eq!(queue.delay(now, now + CONFIRM_MS, jitter), 0);
                }
                let end = queue.pressure_until.load(Ordering::Relaxed);
                assert_eq!(queue.delay(end, end + 14_500, 2000), 6_000);
            })
            .await?;
        domain.shutdown().await;
        Ok(())
    }
}
