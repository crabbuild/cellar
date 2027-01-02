// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Only the physical owner consumes generations. The targeted directory and
//! its safety poll keep running while gossip is retired or waiting for a CAS.
use super::observation::Renewal;
use super::*;
use crate::{
    asyncrt,
    raft::fleet_catalog::{FleetCatalogError, FleetTrustReader, FleetTrustSnapshot},
};
use rand::Rng;
use std::{collections::VecDeque, time::Duration};
use tokio::sync::watch;

pub(super) const WINDOW_MS: u64 = 600_000;
pub(super) const MAX_RENEWALS: usize = 3;
const MAX_RESUME_REBASES: usize = 4;
const MAX_BACKOFF_MS: u64 = 60_000;

/// Loss of trust can retire every owner at once. Spread automatic writers
/// by the number of advertised participants, including after a shared outage.
/// This is local load shedding, never an extension of the trust deadline.
pub(super) fn renewal_spread_ms(cause: Renewal, participants: usize) -> u64 {
    let per_host = match cause {
        Renewal::Resume | Renewal::Rotation | Renewal::Rollout => return 0,
        Renewal::TrustExpired => 60,
        Renewal::Defunct
        | Renewal::ServiceFailure
        | Renewal::TimerCapacity
        | Renewal::MembershipCapacity => 45,
    };
    (participants as u64)
        .saturating_mul(per_host)
        .clamp(5000, MAX_BACKOFF_MS)
}

// Rank is only a scheduling hint. Spread a burst across an entire cycle
// even if everyone observes the outage in the same millisecond. Wall time
// aligns the slots, while all waits and trust deadlines stay monotonic.
pub(super) fn ranked_delay_ms(unix_ms: u64, spread: u64, rank: usize, count: usize) -> Option<u64> {
    if count <= 64 || rank >= count || !(1001..=MAX_BACKOFF_MS).contains(&spread) {
        return None;
    }
    let period = spread - 1000;
    let slot = (rank as u128 * u128::from(period) / count as u128) as u64;
    let earliest = (unix_ms % period + 1000) % period;
    Some(1000 + (period + slot - earliest) % period)
}

fn automatic_delay(
    cause: Renewal,
    local: NodeId,
    trust: &FleetTrustSnapshot,
) -> (u64, Option<u64>) {
    let mut count = 0;
    let mut rank = None;
    for (id, _) in trust.participants() {
        if id == local {
            rank = Some(count);
        }
        count += 1;
    }
    let spread = renewal_spread_ms(cause, count);
    let unix_ms = asyncrt::wall_ms().max(0) as u64;
    (
        spread,
        rank.and_then(|r| ranked_delay_ms(unix_ms, spread, r, count)),
    )
}

/// A staggered resume can lose the head CAS to a different host renewing.
/// Rebase only when a verified successor proves that this boot and its
/// discovery binding are unchanged. An observed local change needs the
/// original journal lookup, even if the new advertisement looks identical.
pub(super) fn resume_can_rebase(
    previous: &FleetTrustSnapshot,
    next: &FleetTrustSnapshot,
    node: NodeId,
) -> bool {
    if next.revision() <= previous.revision()
        || next.disruption_held
        || next.check_successor(previous).is_err()
    {
        return false;
    }
    let (Some(old), Some(new)) = (previous.node(node), next.node(node)) else {
        return false;
    };
    let (Ok(boot), Some(binding)) = (old.boot_binding(), previous.discovery_for(old)) else {
        return false;
    };
    new.permits_transport()
        && new.boot_binding().is_ok_and(|current| current == boot)
        && next.discovery_for(new) == Some(binding)
        && !next.revoked(binding.1.certificate)
}

async fn resume_progress(
    trust: &mut watch::Receiver<Trust>,
    previous: &FleetTrustSnapshot,
    node: NodeId,
) -> bool {
    let observed = asyncrt::timeout(Duration::from_millis(750), async {
        trust
            .wait_for(|(_, latest)| latest.revision() > previous.revision())
            .await
            .map(|view| view.clone())
    })
    .await;
    matches!(observed, Ok(Ok((at, ref next)))
        if asyncrt::mono_ms().saturating_sub(at) < 5000 && resume_can_rebase(previous, next, node))
}

impl Service {
    pub(crate) async fn supervise(
        self,
        reader: FleetTrustReader,
        trust: watch::Receiver<Trust>,
        stop: watch::Receiver<bool>,
        validate: impl Fn(&FleetTrustSnapshot) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let signer = asyncrt::services().peer_probe_signer()?;
        self.supervise_with(signer, reader, trust, stop, validate)
            .await
    }

    pub(super) async fn supervise_with(
        self,
        signer: std::sync::Arc<crate::peer_probe::PeerProbeSigner>,
        reader: FleetTrustReader,
        mut trust: watch::Receiver<Trust>,
        stop: watch::Receiver<bool>,
        validate: impl Fn(&FleetTrustSnapshot) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        // Keep the independent Raft safety poll free of service-page reads.
        // Projection retains the original observation time, including on retry.
        let catalog = reader.service_reader();
        let local = self.local;
        let (at, mut first) = trust.borrow_and_update().clone();
        catalog
            .project_services(local, &mut first, None, Duration::from_secs(4))
            .await?;
        let (tx, rx) = watch::channel((at, first.clone()));
        self.monitor.follow_services(rx.clone());
        let updates = async move {
            let mut prior = first;
            loop {
                trust.changed().await?;
                let (checked, mut cut) = trust.borrow_and_update().clone();
                if cut.has_services() {
                    match catalog
                        .project_services(local, &mut cut, Some(&prior), Duration::from_secs(4))
                        .await
                    {
                        Ok(()) => (),
                        Err(
                            FleetCatalogError::Overloaded
                            | FleetCatalogError::Unconfirmed
                            | FleetCatalogError::Storage(_),
                        ) => continue,
                        Err(e) => return Err(anyhow::Error::from(e)),
                    }
                }
                prior = cut.clone();
                tx.send_replace((checked, cut));
            }
        };
        // Feed closure must not drop an entered renewal CAS. Signal the
        // owner, join its bounded work, and preserve any projection error.
        let mut stop = stop;
        let (shutdown, done) = watch::channel(*stop.borrow());
        let owner = self.supervise_attached(signer, reader, rx, done, validate);
        tokio::pin!(owner);
        let result = asyncrt::select! {
            result = updates => {
                if *stop.borrow() || stop.has_changed().is_err() { Ok(()) } else { result }
            },
            _ = stop.changed() => Ok(()),
            result = &mut owner => return result,
        };
        shutdown.send_replace(true);
        let joined = owner.await;
        result.and(joined)
    }

    async fn supervise_attached(
        mut self,
        signer: std::sync::Arc<crate::peer_probe::PeerProbeSigner>,
        reader: FleetTrustReader,
        mut trust: watch::Receiver<Trust>,
        mut stop: watch::Receiver<bool>,
        validate: impl Fn(&FleetTrustSnapshot) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let mut rotations = self
            .options
            .rotations
            .take()
            .and_then(|rx| rx.lock().take());
        let mut control = self.monitor.control(self.options.observe_only);
        let mut staged = None;
        let mut admitted = VecDeque::<u64>::new();
        let mut suspended = None;
        'owner: loop {
            if *stop.borrow() {
                return Ok(());
            }
            let initial = trust.borrow().1.clone();
            // Keep the baseline across offline rotations and interrupted
            // resumes. Capturing a scheduling hint must never block a stop
            // or make the targeted directory depend on gossip.
            let resume_seeds = if self.listener.is_some() {
                suspended.take()
            } else {
                suspended.get_or_insert_with(|| {
                    seeds::ResumeSeeds::capture(
                        &initial,
                        self.local,
                        &mut asyncrt::rng("raft-discovery-resume"),
                    )
                    .unwrap_or_else(|error| {
                        tracing::warn!(%error, "no discovery sample for resume");
                        seeds::ResumeSeeds::default()
                    })
                });
                None
            };
            let host = initial
                .node(self.local)
                .ok_or_else(|| anyhow::anyhow!("missing local discovery node"))?;
            let (old, _) = initial
                .discovery_for(host)
                .ok_or_else(|| anyhow::anyhow!("missing discovery identity"))?;
            let generation = old
                .checked_add(1)
                .ok_or_else(|| anyhow::anyhow!("discovery generation exhausted"))?;
            // Both futures own all their sockets. Dropping the instance here
            // discards every pending handshake, timer and stale broadcast.
            let not_before = if admitted.len() >= MAX_RENEWALS {
                admitted[0].saturating_add(WINDOW_MS)
            } else {
                0
            };
            let mut resume = None;
            let mut pending: Option<FleetTrustSnapshot> = None;
            let mut committed = None;
            let mut running = Box::pin(self.run(trust.clone(), stop.clone(), 0, resume_seeds));
            let (mut rotation, cause) = loop {
                let request = asyncrt::select! {
                    result = &mut running => {
                        drop(running);
                        match result {
                            Ok(()) => return Ok(()),
                            Err(error) => {
                                tracing::warn!(%error, "retiring Foca instance");
                                let cause = error.downcast_ref::<Renewal>().copied()
                                    .unwrap_or(Renewal::ServiceFailure);
                                break (None, cause);
                            },
                        }
                    },
                    request = self.transport_change(&mut control) => {
                        drop(running);
                        if request.mode == RaftDiscoveryMode::TargetedOnly {
                            self.listener.take();
                            self.monitor.policy(request.mode);
                            self.monitor.phase("suspended");
                            self.hints.lock().clear();
                            let _ = request.reply.send(Ok(()));
                            continue 'owner;
                        }
                        match self.rebind(&trust, not_before).await {
                            Ok(listener) => resume = Some((request, listener)),
                            Err(error) => {
                                let _ = request.reply.send(Err(error));
                                continue 'owner;
                            }
                        }
                        break (None, Renewal::Resume)
                    },
                    request = self.next_rotation(
                        &mut rotations, &mut staged, &trust, host.server_name(), not_before,
                    ) => request,
                };
                let cause = if staged.as_ref().is_some_and(|r| r.campaign.is_some()) {
                    Renewal::Rollout
                } else {
                    Renewal::Rotation
                };
                if request.retirement.is_none() || self.listener.is_none() {
                    drop(running);
                    break (Some(request), cause);
                }
                // Park the exact running instance during the first retirement
                // CAS. Two neighbors may both have valid traffic at preflight,
                // but only one can win that revision. A verified losing
                // writer can resume its existing instance to collect traffic
                // from the winner without burning its final renewal slot.
                let (checked, cut) = trust.borrow().clone();
                let local = self.local;
                let now = asyncrt::mono_ms();
                validate(&cut)?;
                anyhow::ensure!(
                    cut.node(local).and_then(|host| cut.discovery_for(host))
                        == Some((old, self.options.advertise)),
                    "unexpected discovery generation"
                );
                if cut.disruption_held
                    || !now.checked_sub(checked).is_some_and(|age| age < 5000)
                    || request.needs_exchange(&cut, local, now)
                {
                    continue;
                }
                let outcome = {
                    let mut attempt = Box::pin(reader.advance_discovery(
                        &cut,
                        request.options.advertise,
                        &signer,
                        || {
                            *stop.borrow()
                                || validate(&cut).is_err()
                                || request.needs_exchange(&cut, local, asyncrt::mono_ms())
                        },
                        Duration::from_secs(5),
                    ));
                    asyncrt::select! {
                        result = &mut attempt => {
                            if result.is_err() && resume_progress(&mut trust, &cut, local).await {
                                continue;
                            }
                            drop(running);
                            result
                        },
                        suspend = self.transport_change(&mut control) => {
                            // A stop takes effect immediately, but cannot
                            // cancel an entered publication.
                            drop(running);
                            self.listener.take();
                            self.monitor.policy(suspend.mode);
                            self.monitor.phase("suspended");
                            self.hints.lock().clear();
                            let _ = suspend.reply.send(Ok(()));
                            attempt.await
                        },
                    }
                };
                match outcome {
                    Ok(revision) => committed = Some(revision),
                    Err(error) => tracing::warn!(%error, "reconciling discovery retirement"),
                }
                pending = Some(cut);
                break (Some(request), cause);
            };
            self.monitor.phase("renewing");
            self.hints.lock().clear();
            let mut ad = rotation
                .as_ref()
                .map_or(self.options.advertise, |r| r.options.advertise);
            let mut jitter = asyncrt::rng("raft-discovery-rejoin");
            let (spread, ranked) = if rotation.is_some() || resume.is_some() {
                (0, None)
            } else {
                let latest = trust.borrow().1.clone();
                automatic_delay(cause, self.local, &latest)
            };
            let mut delay = if spread == 0 {
                0
            } else {
                ranked.unwrap_or_else(|| jitter.gen_range(1000..=spread))
            };
            let mut backoff = spread;
            let mut rebases = 0;
            let mut uncertain_retirement = None;
            loop {
                if *stop.borrow() {
                    return Ok(());
                }
                let now = asyncrt::mono_ms();
                while admitted
                    .front()
                    .is_some_and(|t| now.saturating_sub(*t) >= WINDOW_MS)
                {
                    admitted.pop_front();
                }
                if admitted.len() >= MAX_RENEWALS {
                    delay = delay.max(admitted[0].saturating_add(WINDOW_MS).saturating_sub(now));
                }
                if delay > 0 {
                    asyncrt::select! {
                        _ = stop.changed()=>return Ok(()),
                        _ = mode::during_renewal(
                            &self.monitor, &mut self.listener, &mut resume, &mut control,
                            asyncrt::sleep(Duration::from_millis(delay)),
                        ) => (),
                    }
                }
                let (checked, cut) = trust.borrow_and_update().clone();
                let stale = asyncrt::mono_ms().saturating_sub(checked) >= 5000;
                let held =
                    spread != 0 && pending.is_none() && committed.is_none() && cut.disruption_held;
                if !stale && held {
                    validate(&cut)?;
                }
                if stale || held || committed.is_some_and(|revision| cut.revision() < revision) {
                    asyncrt::select! {
                        _ = stop.changed()=>return Ok(()),
                        changed = mode::during_renewal(
                            &self.monitor, &mut self.listener, &mut resume, &mut control,
                            trust.changed(),
                        ) => changed?,
                    }
                    // A shared outage can outlast the initial delay. Do
                    // not let the first successful poll wake every writer
                    // at once. Confirmed writes only wait for visibility.
                    delay = if committed.is_some() {
                        0
                    } else if spread != 0 && pending.is_none() {
                        let latest = trust.borrow().1.clone();
                        if latest.disruption_held {
                            0
                        } else {
                            automatic_delay(cause, self.local, &latest)
                                .1
                                .unwrap_or_else(|| jitter.gen_range(1000..=backoff.max(5000)))
                        }
                    } else {
                        jitter.gen_range(1000..=backoff.max(5000))
                    };
                    continue;
                }
                validate(&cut)?;
                let local = cut
                    .node(self.local)
                    .ok_or_else(|| anyhow::anyhow!("missing discovery owner"))?;
                let (current, pin) = cut
                    .discovery_for(local)
                    .ok_or_else(|| anyhow::anyhow!("missing discovery binding"))?;
                if committed.is_some() {
                    anyhow::ensure!(
                        current == generation && pin == ad,
                        "unconfirmed discovery successor"
                    );
                    if cut.revoked(ad.certificate) {
                        if let Some((request, _)) = resume.take() {
                            let _ = request
                                .reply
                                .send(Err(anyhow::anyhow!("revoked discovery successor")));
                        }
                    }
                    break;
                }
                // An intervening revision with the previous generation proves
                // that an earlier CAS lost. A new generation instead requires
                // reconciliation against the original journal request.
                if current == old {
                    let same_request = pending
                        .as_ref()
                        .is_some_and(|prior| prior.revision() == cut.revision());
                    if !same_request {
                        uncertain_retirement = None;
                    }
                    // A peer can join, rotate or lose its pin during backoff.
                    // Renew under both roots to collect new traffic. If the
                    // previous write is still ambiguous, either signed request
                    // could win the same conditional head, never both.
                    if rotation
                        .as_ref()
                        .is_some_and(|r| r.needs_exchange(&cut, self.local, asyncrt::mono_ms()))
                    {
                        uncertain_retirement = rotation.take().filter(|_| same_request);
                        ad = self.options.advertise;
                    }
                    if cut.revoked(ad.certificate) {
                        self.monitor.phase(if self.listener.is_none() {
                            "suspended"
                        } else {
                            "joining"
                        });
                        if let Some((request, _)) = resume.take() {
                            let _ = request
                                .reply
                                .send(Err(anyhow::anyhow!("revoked discovery leaf")));
                        }
                        // A newer denial won the CAS. If a successor was
                        // committed instead, reconcile its journal above.
                        if rotation.is_some() {
                            if let Some(request) = staged.take() {
                                let _ = request
                                    .reply
                                    .send(Err(anyhow::anyhow!("revoked discovery leaf")));
                            }
                        }
                        continue 'owner;
                    }
                    pending = Some(cut);
                } else if current == generation
                    && uncertain_retirement
                        .as_ref()
                        .is_some_and(|r| r.options.advertise == pin)
                {
                    // A lost response hid the original final step. Select its
                    // exact request for journal verification, never infer a
                    // successful install from the advertisement alone.
                    rotation = uncertain_retirement.take();
                    ad = pin;
                }
                let request = pending
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("unexpected discovery generation"))?;
                match mode::during_renewal(
                    &self.monitor,
                    &mut self.listener,
                    &mut resume,
                    &mut control,
                    reader.advance_discovery(
                        request,
                        ad,
                        &signer,
                        || {
                            *stop.borrow()
                                || validate(request).is_err()
                                // Also checked immediately before the head CAS.
                                // A later generation only permits journal replay.
                                || (current == old && rotation.as_ref().is_some_and(|r| {
                                    r.needs_exchange(request, self.local, asyncrt::mono_ms())
                                }))
                        },
                        Duration::from_secs(5),
                    ),
                )
                .await
                {
                    Ok(revision) => {
                        committed = Some(revision);
                        delay = 0;
                    }
                    Err(error) => {
                        if resume.is_some()
                            && rebases < MAX_RESUME_REBASES
                            && matches!(error, FleetCatalogError::Conflict)
                        {
                            let advanced = asyncrt::select! {
                                _ = stop.changed() => return Ok(()),
                                advanced = mode::during_renewal(
                                    &self.monitor, &mut self.listener, &mut resume, &mut control,
                                    resume_progress(&mut trust, request, self.local),
                                ) => advanced,
                            };
                            if advanced && resume.is_some() {
                                rebases += 1;
                                delay = jitter.gen_range(50..=200);
                                continue;
                            }
                        }
                        tracing::warn!(%error,"discovery renewal deferred");
                        backoff = backoff.saturating_mul(2).clamp(2000, MAX_BACKOFF_MS);
                        delay = jitter.gen_range(backoff / 2..=backoff);
                    }
                }
            }
            if let Some((request, listener)) = resume {
                self.listener = Some(listener);
                self.monitor.policy(request.mode);
                self.monitor.renewed(cause);
                let _ = request.reply.send(Ok(()));
            } else {
                self.monitor.renewed(cause);
            }
            admitted.push_back(asyncrt::mono_ms());
            if let Some(prepared) = rotation {
                self.options = prepared.options;
                if staged.as_ref().is_some_and(|r| r.options.advertise == ad) {
                    if let Some(request) = staged.take() {
                        let _ = request.reply.send(Ok(generation.get()));
                    }
                }
            }
        }
    }
}
