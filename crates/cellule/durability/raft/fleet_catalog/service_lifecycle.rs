// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Registration for a provisioned foreground listener. Publication keeps the
//! caller's original predecessor and request, even across a lost response.
//! Withdrawal may follow other commits, but only for that exact service boot.
use super::{deadline::Deadline, *};
use crate::{asyncrt, raft::discovery::RaftFocaOptions};
use cellule_logic::consensus::{NodeId, ProposalId};
use rand::Rng;

const BUDGET: Duration = Duration::from_secs(8);
const TURN: Duration = Duration::from_secs(4);

fn retryable(error: &FleetCatalogError) -> bool {
    matches!(
        error,
        FleetCatalogError::Unconfirmed
            | FleetCatalogError::Storage(_)
            | FleetCatalogError::Overloaded
    )
}

async fn pause(deadline: &Deadline<'_>, attempt: u32) -> Result<()> {
    let ceiling = 50u64 << attempt.min(4);
    let millis = asyncrt::rng("service-registration").gen_range(ceiling / 2..=ceiling);
    asyncrt::sleep(Duration::from_millis(millis).min(deadline.remaining()?)).await;
    Ok(())
}

impl FleetCatalog {
    /// Prepare a fresh request after an initial registration lost a catalog
    /// revision race. This reads authority but does not publish anything.
    /// Persist the returned request and the same registration before use.
    ///
    /// An advanced head must exclude the prior request from its journal,
    /// retain the exact reservation and have no published boot. Replacements
    /// and committed requests require explicit reconciliation instead.
    pub async fn reissue_service_registration(
        &self,
        original: &FleetRequestIdentity,
        registration: &FleetServiceRegistration,
        next_id: [u8; 16],
        timeout: Duration,
    ) -> Result<FleetRequestIdentity> {
        histories::validate_request(original)?;
        if next_id == [0; 16] || next_id == original.id || registration.replaces.is_some() {
            return Err(FleetCatalogError::Invalid("service registration retry"));
        }
        self.run(timeout, async {
            let cut = self.inner.current().await?;
            let node = registration.reservation.spec.node;
            if cut.revision() <= original.expected_revision {
                return Err(FleetCatalogError::Conflict);
            }
            // A later head fences an outstanding write against the old
            // revision. Even a since-withdrawn success must not be reissued.
            for key in [original.id, next_id] {
                if self
                    .inner
                    .lookup(cut.head.journal, &hex::encode(key))
                    .await?
                    .is_some()
                {
                    return Err(FleetCatalogError::Conflict);
                }
            }
            if self.reservation_at(&cut, node).await?.as_ref() != Some(&registration.reservation)
                || self.service_at(&cut, node).await?.is_some()
            {
                return Err(FleetCatalogError::Conflict);
            }
            Ok(FleetRequestIdentity {
                id: next_id,
                expected_revision: cut.revision(),
                ..original.clone()
            })
        })
        .await
    }

    pub(crate) async fn publish_listener(
        &self,
        request: &FleetRequestIdentity,
        registration: &FleetServiceRegistration,
        options: &RaftFocaOptions,
        journal: Option<&FleetServiceJournal>,
        credentials: (Option<[u8; 32]>, Option<&ed25519_dalek::SigningKey>),
        stopped: impl Fn() -> bool,
    ) -> anyhow::Result<bool> {
        let deadline = Deadline::new(self, BUDGET)?;
        let mut attempt = 0;
        let mutation = Self::service_publication(
            request,
            registration,
            options,
            credentials.0,
            self.batch_grant(registration.reservation.spec.node, credentials.1)?,
        )?;
        let mut entered = false;
        loop {
            let result = match self.read(deadline.remaining()?.min(TURN)).await {
                Ok(cut) => {
                    if !entered {
                        if stopped() {
                            return Ok(false);
                        }
                        // A fresh listener must never adopt a prior invocation's
                        // live boot (and then withdraw it on exit). Only our own
                        // entered write can require a journal replay.
                        if cut.revision() != request.expected_revision {
                            return Err(FleetCatalogError::Conflict.into());
                        }
                        if let Some(journal) = journal {
                            journal.store(Some(mutation.clone())).await?;
                        }
                        entered = true;
                    }
                    self.submit_service(
                        &cut,
                        mutation.clone(),
                        Some((options, registration.reservation.spec.server_name.clone())),
                        deadline.remaining()?.min(TURN),
                    )
                    .await
                }
                Err(error) => Err(error),
            };
            match result {
                Ok(_) => return Ok(true),
                Err(e) if retryable(&e) => (),
                Err(e) => return Err(e.into()),
            }
            pause(&deadline, attempt).await?;
            attempt += 1;
        }
    }

    pub(crate) async fn withdraw_listener(
        &self,
        publication: &FleetRequestIdentity,
        node: NodeId,
        boot: ProposalId,
    ) -> Result<()> {
        let deadline = Deadline::new(self, BUDGET)?;
        let mut attempt = 0;
        loop {
            let result = async {
                let cut = self.read(deadline.remaining()?.min(TURN)).await?;
                // Never use resolve_service here. A denied certificate must
                // still allow its provisioner to remove the publication.
                let current = self
                    .run(deadline.remaining()?.min(TURN), self.service_at(&cut, node))
                    .await?;
                if !current.is_some_and(|row| row.boot == boot.bytes()) {
                    // Shutdown promises absence of our boot. A concurrent
                    // replacement can satisfy that without our CAS winning.
                    return Ok(());
                }
                // Each distinct CAS payload needs its own journal key. An
                // unchanged cut always derives the same ID after a lost reply.
                let digest = hash(
                    &[
                        b"service-withdraw-1".as_slice(),
                        &self.catalog_id()?,
                        &node.bytes(),
                        &boot.bytes(),
                        &cut.revision().to_be_bytes(),
                    ]
                    .concat(),
                );
                let request = FleetRequestIdentity {
                    id: digest[..16]
                        .try_into()
                        .map_err(|_| FleetCatalogError::Limit)?,
                    expected_revision: cut.revision(),
                    ..publication.clone()
                };
                self.withdraw_discovery_service(
                    &cut,
                    &request,
                    node,
                    boot,
                    deadline.remaining()?.min(TURN),
                )
                .await?;
                Ok(())
            }
            .await;
            match result {
                Err(FleetCatalogError::Conflict) => (),
                Err(e) if retryable(&e) => (),
                other => return other,
            }
            pause(&deadline, attempt).await?;
            attempt += 1;
        }
    }
}
