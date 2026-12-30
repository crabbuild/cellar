// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Exact infrastructure receipts for a managed recovery: an interrupted
//! transition or an admitted stable selection.
use super::{histories::catalog_error, managed_transitions::transfer_archive_error, *};
use crate::raft::{
    catalog::RangeDirectory,
    cell_groups::{
        CellGroupArchiveCoverage, CellGroupArchiveHold, CellGroupArchivePool,
        CellGroupArchiveRegistry,
    },
};
use cellule_logic::consensus::ProposalId;
use serde::Deserialize;
use std::collections::BTreeSet;

const KIND: u8 = 223;
const CUTS_KIND: u8 = 233;
const CUTS_LIMIT: usize = super::managed_recovery_intent::LIMIT;
const LIMIT: usize = 20 * 1024;
const MAX_EVIDENCE: usize = 4096;

/// Bind the infrastructure fence to a durable intent, barrier, and frozen cuts.
/// The authority must also consult its complete inventory of possible old writers.
pub struct FleetTransitionRecoveryFenceRequest {
    intent: FleetTransitionRecoveryIntent,
    barrier: FleetTransitionRecoveryBarrier,
    cuts: [u8; 32],
    digest: [u8; 32],
}

impl FleetTransitionRecoveryFenceRequest {
    pub fn intent(&self) -> &FleetTransitionRecoveryIntent {
        &self.intent
    }

    pub fn barrier(&self) -> FleetTransitionRecoveryBarrier {
        self.barrier
    }

    pub fn digest(&self) -> [u8; 32] {
        self.digest
    }

    /// Export the exact intent and directory barrier to an authenticated
    /// infrastructure controller. The format-1 JSON contains hexadecimal
    /// `request_digest`, `directory_digest`, `cuts_digest` and `intent` fields.
    /// `intent` is the complete canonical catalog record with framing and checksum.
    /// Its hash, the directory digest and the frozen cuts digest bind the request.
    ///
    /// Controllers must derive the minimum voter lineages from that record,
    /// consult their complete historical launch inventory and durably revoke
    /// every possible old writer. The challenge is not itself a fence proof or
    /// caller authorization. Authenticate the expected request digest separately;
    /// neither a caller-supplied roster nor a valid checksum grants authority.
    ///
    /// The output is bounded by twice the existing 4-MiB intent limit plus
    /// 1 KiB of envelope space. This export does not change host/RPC quotas or
    /// the separate bound on signed fence receipts.
    pub fn encode_challenge(&self) -> Result<Vec<u8>> {
        #[derive(Serialize)]
        struct Challenge {
            format: u8,
            request_digest: String,
            directory_digest: String,
            cuts_digest: String,
            intent: String,
        }
        let intent = self.intent.fence_encoding()?;
        if managed_fence_digest(hash(&intent), self.barrier.directory_digest(), self.cuts)
            != self.digest
        {
            return Err(FleetCatalogError::PayloadConflict);
        }
        let encoded = serde_json::to_vec(&Challenge {
            format: 1,
            request_digest: hex::encode(self.digest),
            directory_digest: hex::encode(self.barrier.directory_digest()),
            cuts_digest: hex::encode(self.cuts),
            intent: hex::encode(intent),
        })
        .map_err(|_| FleetCatalogError::Corrupt("fence challenge encoding"))?;
        if encoded.len() > 2 * 4 * 1024 * 1024 + 1024 {
            return Err(FleetCatalogError::Limit);
        }
        Ok(encoded)
    }
}

/// Read-back proof of a verified permanent infrastructure fence. Retains the
/// independently replayed source images for a subsequent recovery stage.
pub struct FleetFencedTransitionRecovery {
    request: FleetTransitionRecoveryFenceRequest,
    receipt_digest: [u8; 32],
    archives: Vec<CellGroupArchiveCoverage>,
}

impl FleetFencedTransitionRecovery {
    pub fn request(&self) -> &FleetTransitionRecoveryFenceRequest {
        &self.request
    }

    pub fn receipt_digest(&self) -> [u8; 32] {
        self.receipt_digest
    }

    pub fn archives(&self) -> &[CellGroupArchiveCoverage] {
        &self.archives
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    request: [u8; 32],
    evidence: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FrozenCuts {
    intent: [u8; 32],
    barrier: [u8; 32],
    holds: Vec<CellGroupArchiveHold>,
}

impl FrozenCuts {
    fn digest(&self) -> Result<[u8; 32]> {
        Ok(hash(&encode(CUTS_KIND, self, CUTS_LIMIT)?))
    }

    fn validate(&self, intent: &FleetTransitionRecoveryIntent, barrier: [u8; 32]) -> Result<()> {
        for hold in &self.holds {
            hold.check_reference()?;
        }
        if self.intent != intent.digest()
            || self.barrier != barrier
            || self.holds.len() != intent.archive_holds().len()
            || self
                .holds
                .iter()
                .zip(intent.archive_holds())
                .any(|(hold, original)| {
                    hold.marker().route() != original.marker().route()
                        || hold.marker().position().index < original.marker().position().index
                        || hold.marker().position().term < original.marker().position().term
                        || (hold.marker().position().index == original.marker().position().index
                            && hold.marker() != original.marker())
                })
        {
            return Err(FleetCatalogError::PayloadConflict);
        }
        Ok(())
    }
}

pub(crate) struct PreparedManagedRecoveryFence {
    request: FleetTransitionRecoveryFenceRequest,
    cuts: Vec<(CellGroupArchiveRegistry, CellGroupArchiveCoverage)>,
    receipt: Option<Receipt>,
}

impl PreparedManagedRecoveryFence {
    pub(crate) fn request(&self) -> &FleetTransitionRecoveryFenceRequest {
        &self.request
    }

    pub(crate) fn evidence(&self) -> Option<&[u8]> {
        self.receipt
            .as_ref()
            .map(|receipt| receipt.evidence.as_slice())
    }

    pub(crate) fn check_evidence(evidence: &[u8]) -> Result<()> {
        if evidence.is_empty() || evidence.len() > MAX_EVIDENCE {
            return Err(FleetCatalogError::Invalid(
                "transition fence evidence length",
            ));
        }
        Ok(())
    }
}

impl FleetCatalog {
    pub(crate) async fn prepare_managed_recovery_fence(
        &self,
        directory: &RangeDirectory,
        operation: ProposalId,
        principal: &str,
        selection: (FleetTransitionRecoveryBarrier, Option<[u8; 32]>),
        verifier: &FleetGroupArchiveVerifier,
        timeout: Duration,
    ) -> Result<PreparedManagedRecoveryFence> {
        self.run(timeout, async {
            let (barrier, expected_fence) = selection;
            let intent = self
                .read_managed_recovery_intent(directory, operation, principal)
                .await?
                .ok_or(FleetCatalogError::Conflict)?;
            if intent.digest() != barrier.intent_digest() {
                return Err(FleetCatalogError::PayloadConflict);
            }
            let barrier_digest = barrier.directory_digest();
            self.require_managed_fence_barrier(directory, &intent, barrier)
                .await?;
            let owner = ProposalId::new(intent.owner_operation())
                .map_err(|_| FleetCatalogError::Corrupt("recovery owner operation"))?;
            let domain = &self.inner.domain;
            let storage = directory.namespace_config().image_storage;
            let key = cuts_key(intent.operation());
            let stored = self
                .inner
                .read::<FrozenCuts>(&key, CUTS_KIND, CUTS_LIMIT)
                .await?;
            if let Some((stored, _)) = &stored {
                stored.validate(&intent, barrier_digest)?;
            }
            if let Some(expected) = expected_fence {
                let (record, _) = stored.as_ref().ok_or(FleetCatalogError::Unconfirmed)?;
                if managed_fence_digest(intent.digest(), barrier_digest, record.digest()?)
                    != expected
                {
                    return Err(FleetCatalogError::PayloadConflict);
                }
            }
            let mut frozen = FrozenCuts {
                intent: intent.digest(),
                barrier: barrier_digest,
                holds: Vec::with_capacity(intent.archive_holds().len()),
            };
            let freeze = recovery_freeze_owner(frozen.intent, frozen.barrier);
            let mut registries = Vec::with_capacity(intent.archive_holds().len());
            for (index, original) in intent.archive_holds().iter().enumerate() {
                let route = original.marker().route();
                let registry = domain
                    .run(Box::pin(directory.open_managed_recovery_archive(
                        domain,
                        verifier.archives(),
                        route,
                        owner,
                        barrier_digest,
                    )))
                    .await
                    .map_err(|_| FleetCatalogError::Closed)?
                    .map_err(transfer_archive_error)?;
                let hold = match &stored {
                    Some((record, _)) => {
                        let hold = &record.holds[index];
                        registry.require_recovery_hold(domain, freeze, hold).await?;
                        hold.clone()
                    }
                    None => registry.freeze_recovery(domain, freeze).await?,
                };
                frozen.holds.push(hold);
                registries.push(registry);
            }
            frozen.validate(&intent, barrier_digest)?;
            let snapshot = self.inner.current().await?;
            let permit = self
                .managed_recovery_permit_at(&snapshot, directory, intent.basis())
                .await?;
            domain
                .run(Box::pin(directory.check_frozen_managed_recovery_holds(
                    intent.digest(),
                    barrier_digest,
                    intent.basis(),
                    (intent.archive_holds(), &frozen.holds),
                    &permit,
                )))
                .await
                .map_err(|_| FleetCatalogError::Closed)?
                .map_err(catalog_error)?;

            let mut cuts = Vec::with_capacity(frozen.holds.len());
            let lineages: BTreeSet<_> = intent
                .required_voter_lineages()
                .iter()
                .map(|lineage| (lineage.group, lineage.member, lineage.node, lineage.disk))
                .collect();
            for (registry, hold) in registries.into_iter().zip(&frozen.holds) {
                let receiver = verifier
                    .receiver(domain, hold.marker().route(), storage)
                    .await?;
                let coverage =
                    Box::pin(registry.verify_hold(domain, hold, verifier.tails(), receiver))
                        .await?;
                let history = coverage.marker().route().history;
                for member in coverage.recovery().membership().retained_lineages() {
                    let member = member
                        .map_err(|_| FleetCatalogError::Corrupt("recovery archive membership"))?;
                    if !lineages.contains(&(history, member.member, member.node, member.disk)) {
                        return Err(FleetCatalogError::InventoryIncomplete);
                    }
                }
                cuts.push((registry, coverage));
            }
            self.require_managed_fence_cuts(freeze, &cuts).await?;
            self.require_managed_fence_barrier(directory, &intent, barrier)
                .await?;
            if stored.is_none() {
                self.inner
                    .create_exact(&key, &encode(CUTS_KIND, &frozen, CUTS_LIMIT)?, CUTS_LIMIT)
                    .await?;
            }
            let cuts_digest = frozen.digest()?;
            let digest = managed_fence_digest(intent.digest(), barrier_digest, cuts_digest);
            let request = FleetTransitionRecoveryFenceRequest {
                intent,
                barrier,
                cuts: cuts_digest,
                digest,
            };
            let receipt = self
                .inner
                .read::<Receipt>(&receipt_key(operation.bytes(), digest), KIND, LIMIT)
                .await?
                .map(|(receipt, _)| receipt);
            if let Some(receipt) = &receipt {
                if receipt.request != request.digest {
                    return Err(FleetCatalogError::PayloadConflict);
                }
                PreparedManagedRecoveryFence::check_evidence(&receipt.evidence)?;
            }
            Ok(PreparedManagedRecoveryFence {
                request,
                cuts,
                receipt,
            })
        })
        .await
    }

    /// Persist the independent permanent fence receipt for the already
    /// frozen cuts. A restarted controller can replay both durable decisions.
    pub(crate) async fn confirm_managed_recovery_fence(
        &self,
        directory: &RangeDirectory,
        prepared: PreparedManagedRecoveryFence,
        evidence: Vec<u8>,
        timeout: Duration,
    ) -> Result<FleetFencedTransitionRecovery> {
        self.run(timeout, async {
            let PreparedManagedRecoveryFence {
                request,
                cuts,
                receipt,
            } = prepared;
            let record = Receipt {
                request: request.digest,
                evidence,
            };
            let bytes = encode(KIND, &record, LIMIT)?;
            if receipt.is_none() {
                self.inner
                    .create_exact(
                        &receipt_key(request.intent.operation(), request.digest),
                        &bytes,
                        LIMIT,
                    )
                    .await?;
            }
            self.require_managed_fence_cuts(
                recovery_freeze_owner(request.intent.digest(), request.barrier.directory_digest()),
                &cuts,
            )
            .await?;
            self.require_managed_fence_barrier(directory, &request.intent, request.barrier)
                .await?;
            Ok(FleetFencedTransitionRecovery {
                request,
                receipt_digest: hash(&bytes),
                archives: cuts.into_iter().map(|(_, coverage)| coverage).collect(),
            })
        })
        .await
    }

    pub(super) async fn require_confirmed_managed_fence(
        &self,
        directory: &RangeDirectory,
        fenced: &FleetFencedTransitionRecovery,
        archives: &CellGroupArchivePool,
    ) -> Result<()> {
        let request = fenced.request();
        self.require_managed_fence_barrier(directory, &request.intent, request.barrier)
            .await?;
        let frozen = self
            .read_frozen_recovery_cuts(&request.intent, request.barrier.directory_digest())
            .await?;
        if frozen.digest()? != request.cuts
            || !frozen
                .holds
                .iter()
                .eq(fenced.archives.iter().map(|coverage| coverage.hold()))
        {
            return Err(FleetCatalogError::PayloadConflict);
        }
        self.require_durable_managed_fence(
            request.intent.operation(),
            request.digest,
            fenced.receipt_digest(),
        )
        .await?;
        let owner = ProposalId::new(request.intent.owner_operation())
            .map_err(|_| FleetCatalogError::Corrupt("recovery owner operation"))?;
        let domain = &self.inner.domain;
        let freeze = recovery_freeze_owner(frozen.intent, frozen.barrier);
        for hold in &frozen.holds {
            let registry = domain
                .run(Box::pin(directory.open_managed_recovery_archive(
                    domain,
                    archives,
                    hold.marker().route(),
                    owner,
                    request.barrier.directory_digest(),
                )))
                .await
                .map_err(|_| FleetCatalogError::Closed)?
                .map_err(transfer_archive_error)?;
            registry.require_recovery_hold(domain, freeze, hold).await?;
        }
        Ok(())
    }

    // Reconstruct the signed challenge after the directory has released its
    // live fence. No archive, placement or mutation authority is returned.
    pub(super) async fn read_recovery_retirement_fence(
        &self,
        intent: FleetTransitionRecoveryIntent,
        plan: &FleetTransitionRecoveryReplacement,
    ) -> Result<(FleetTransitionRecoveryFenceRequest, Vec<u8>)> {
        let barrier = plan
            .mutation()
            .expected_directory_digest()
            .ok_or(FleetCatalogError::Conflict)?;
        let cuts = self
            .read_frozen_recovery_cuts(&intent, barrier)
            .await?
            .digest()?;
        let digest = managed_fence_digest(intent.digest(), barrier, cuts);
        let (receipt, _) = self
            .inner
            .read::<Receipt>(&receipt_key(intent.operation(), digest), KIND, LIMIT)
            .await?
            .ok_or(FleetCatalogError::Unconfirmed)?;
        if receipt.request != digest
            || hash(&encode(KIND, &receipt, LIMIT)?) != plan.receipt_digest()
        {
            return Err(FleetCatalogError::PayloadConflict);
        }
        PreparedManagedRecoveryFence::check_evidence(&receipt.evidence)?;
        let barrier = FleetTransitionRecoveryBarrier::from_selection(intent.digest(), barrier);
        Ok((
            FleetTransitionRecoveryFenceRequest {
                intent,
                barrier,
                cuts,
                digest,
            },
            receipt.evidence,
        ))
    }

    pub(super) async fn require_durable_managed_fence(
        &self,
        operation: [u8; 16],
        request: [u8; 32],
        expected: [u8; 32],
    ) -> Result<()> {
        let (receipt, _) = self
            .inner
            .read::<Receipt>(&receipt_key(operation, request), KIND, LIMIT)
            .await?
            .ok_or(FleetCatalogError::Unconfirmed)?;
        if receipt.request != request || hash(&encode(KIND, &receipt, LIMIT)?) != expected {
            return Err(FleetCatalogError::PayloadConflict);
        }
        Ok(())
    }

    async fn require_managed_fence_barrier(
        &self,
        directory: &RangeDirectory,
        intent: &FleetTransitionRecoveryIntent,
        barrier: FleetTransitionRecoveryBarrier,
    ) -> Result<()> {
        let snapshot = self.inner.current().await?;
        let permit = self
            .managed_recovery_permit_at(&snapshot, directory, intent.basis())
            .await?;
        let selected = self
            .inner
            .domain
            .run(Box::pin(directory.observe_managed_recovery_barrier(
                intent.digest(),
                intent.basis(),
                intent.archive_holds(),
                &permit,
            )))
            .await
            .map_err(|_| FleetCatalogError::Closed)?
            .map_err(catalog_error)?;
        if selected != Some(barrier.directory_digest()) {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(())
    }

    async fn require_managed_fence_cuts(
        &self,
        freeze: [u8; 32],
        cuts: &[(CellGroupArchiveRegistry, CellGroupArchiveCoverage)],
    ) -> Result<()> {
        for (registry, coverage) in cuts {
            registry
                .require_recovery_hold(&self.inner.domain, freeze, coverage.hold())
                .await?;
        }
        Ok(())
    }

    async fn read_frozen_recovery_cuts(
        &self,
        intent: &FleetTransitionRecoveryIntent,
        barrier: [u8; 32],
    ) -> Result<FrozenCuts> {
        let (cuts, _) = self
            .inner
            .read::<FrozenCuts>(&cuts_key(intent.operation()), CUTS_KIND, CUTS_LIMIT)
            .await?
            .ok_or(FleetCatalogError::Unconfirmed)?;
        cuts.validate(intent, barrier)?;
        Ok(cuts)
    }

    pub(super) async fn managed_recovery_fence_digest(
        &self,
        intent: &FleetTransitionRecoveryIntent,
        barrier: [u8; 32],
    ) -> Result<[u8; 32]> {
        let cuts = self.read_frozen_recovery_cuts(intent, barrier).await?;
        Ok(managed_fence_digest(
            intent.digest(),
            barrier,
            cuts.digest()?,
        ))
    }
}

fn recovery_freeze_owner(intent: [u8; 32], barrier: [u8; 32]) -> [u8; 32] {
    let mut binding = Vec::from(&b"cellule-managed-recovery-freeze-1\0"[..]);
    binding.extend_from_slice(&intent);
    binding.extend_from_slice(&barrier);
    hash(&binding)
}

fn managed_fence_digest(intent: [u8; 32], barrier: [u8; 32], cuts: [u8; 32]) -> [u8; 32] {
    let mut binding = Vec::from(&b"cellule-managed-transition-fence-1\0"[..]);
    binding.extend_from_slice(&intent);
    binding.extend_from_slice(&barrier);
    binding.extend_from_slice(&cuts);
    hash(&binding)
}

fn cuts_key(operation: [u8; 16]) -> String {
    format!(
        "managed-transition-recovery-cuts/{}",
        hex::encode(operation)
    )
}

fn receipt_key(operation: [u8; 16], request: [u8; 32]) -> String {
    // A fence receipt from before the freeze cannot attest these selected cuts.
    // Keep it durable while the same directory owner seeks a new attestation.
    format!(
        "managed-transition-recovery-fences/{}/{}",
        hex::encode(operation),
        hex::encode(request)
    )
}
