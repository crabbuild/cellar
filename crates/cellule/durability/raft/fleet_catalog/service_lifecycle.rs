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
    pub(crate) async fn publish_listener(
        &self,
        request: &FleetRequestIdentity,
        registration: &FleetServiceRegistration,
        options: &RaftFocaOptions,
        stopped: impl Fn() -> bool,
    ) -> Result<bool> {
        let deadline = Deadline::new(self, BUDGET)?;
        let mut attempt = 0;
        let mut entered = false;
        loop {
            let result = async {
                let cut = self.read(deadline.remaining()?.min(TURN)).await?;
                if !entered {
                    if stopped() {
                        return Ok(false);
                    }
                    // A fresh listener must never adopt a prior invocation's
                    // live boot (and then withdraw it on exit). Only our own
                    // entered write can require a journal replay.
                    if cut.revision() != request.expected_revision {
                        return Err(FleetCatalogError::Conflict);
                    }
                    entered = true;
                }
                self.publish_discovery_service(
                    &cut,
                    request,
                    registration,
                    options,
                    deadline.remaining()?.min(TURN),
                )
                .await?;
                Ok(true)
            }
            .await;
            match result {
                Ok(published) => return Ok(published),
                Err(e) if retryable(&e) => (),
                Err(e) => return Err(e),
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
