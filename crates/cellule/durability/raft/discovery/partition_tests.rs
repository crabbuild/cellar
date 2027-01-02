// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Independent membership oracle for the managed multi-partition trials.
use super::*;
use crate::{asyncrt, raft::fleet_catalog::FleetTrustSnapshot};
use anyhow::{ensure, Context, Result};
use foca::{Codec, Header, Message};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, time::Duration};
use tokio::sync::watch;

fn assignment(node: NodeId, count: u16) -> u16 {
    let digest = Sha256::digest(node.bytes());
    (u64::from_be_bytes(digest[..8].try_into().unwrap()) % u64::from(count)) as u16
}

pub(super) struct Challenge {
    src: NodeId,
    options: RaftFocaOptions,
    dst: NodeId,
    monitor: Monitor,
}

impl Challenge {
    pub(super) fn prepare(owners: &[Service], trust: &FleetTrustSnapshot) -> Result<Option<Self>> {
        let count = trust.discovery_partitions.get();
        if count == 1 {
            return Ok(None);
        }
        let src = &owners[0];
        let target = owners
            .iter()
            .find(|o| assignment(o.local, count) != assignment(src.local, count))
            .context("missing remote owner")?;
        Ok(Some(Self {
            src: src.local,
            options: src.options.clone(),
            dst: target.local,
            monitor: target.monitor.clone(),
        }))
    }

    // Retire a service generation through an authenticated peer. The next
    // convergence check must see its committed successor at every observer.
    pub(super) async fn rejoin_service(
        &self,
        services: &[Peer],
        observers: &[Monitor],
        count: u16,
    ) -> Result<()> {
        let member = services
            .iter()
            .find(|p| assignment(self.src, count) == assignment(p.node, count))
            .context("service in sender partition")?;
        let observer = observers
            .iter()
            .find(|o| o.loopback_observer() == member.node)
            .context("service monitor")?;
        let trust = observer.loopback_trust().context("service authority")?;
        let host = trust.node(self.src).context("managed sender")?;
        let (generation, ad) = trust.discovery_for(host).context("managed sender boot")?;
        ensure!(self.options.advertise == ad);
        let src = Peer::from_host(host, generation)?;
        let row = trust
            .services
            .entries
            .get(&member.node)
            .context("target service binding")?;
        let dst = Peer::from_service(member.node, row)?;
        ensure!(dst.boot == member.boot && dst.process == member.process);
        let peers = Roster::from([(self.src, src), (dst.node, dst)]);
        let mut packet = Vec::new();
        codec::Wire(&peers).encode_header(
            &Header {
                src,
                dst,
                src_incarnation: 0,
                message: Message::TurnUndead,
            },
            &mut packet,
        )?;
        let mut scope = [0; 64];
        scope[..16].copy_from_slice(&trust.cluster().bytes());
        scope[16..32].copy_from_slice(&trust.fleet());
        scope[32..].copy_from_slice(&trust.catalog());
        let before = observer.loopback_renewals().0;
        // Retirement can cancel the reply. Require the specific cause and
        // fresh generation below regardless of the transport result.
        let _ = asyncrt::timeout(
            Duration::from_secs(5),
            self.options
                .send(row.ad, row.server_name.clone(), scope, packet.into()),
        )
        .await;
        let start = asyncrt::mono_ms();
        loop {
            let page = observer.page(None, 1)?.context("rejoining observer")?;
            if page.fresh && page.automatic_renewals == before + 1 {
                ensure!(
                    page.last_renewal.as_deref() == Some("defunct")
                        && page.generation == dst.generation.get() + 1
                );
                eprintln!("verified service rejoin at generation {}", page.generation);
                return Ok(());
            }
            ensure!(
                asyncrt::mono_ms() - start < 75_000,
                "service rejoin timeout"
            );
            asyncrt::sleep(Duration::from_millis(100)).await;
        }
    }

    // Use a real trusted client and the receiver's exact scope, leaf,
    // generation and address. Only its gossip partition should exclude us.
    pub(super) async fn reject(self, rx: &watch::Receiver<Trust>) -> Result<()> {
        let trust = rx.borrow().1.clone();
        let src = trust.node(self.src).context("sender")?;
        let dst = trust.node(self.dst).context("receiver")?;
        ensure!(src.discovery_partition() != dst.discovery_partition());
        let (generation, ad) = trust.discovery_for(src).context("source advertisement")?;
        ensure!(self.options.advertise == ad);
        let src = Peer::from_host(src, generation)?;
        let (generation, target) = trust.discovery_for(dst).context("target advertisement")?;
        let peer = Peer::from_host(dst, generation)?;
        let mut scope = [0; 64];
        scope[..16].copy_from_slice(&trust.cluster().bytes());
        scope[16..32].copy_from_slice(&trust.fleet());
        scope[32..].copy_from_slice(&trust.catalog());
        let mut packet = Vec::new();
        let peers = Roster::from([(self.src, src), (self.dst, peer)]);
        let mut wire = codec::Wire(&peers);
        wire.encode_header(
            &Header {
                src,
                dst: peer,
                src_incarnation: 0,
                message: Message::Announce,
            },
            &mut packet,
        )?;
        ensure!(wire.decode_header(&packet[..])?.src == src);
        let rejected = || -> Result<u64> {
            Ok(self
                .monitor
                .page(None, 1)?
                .context("target page")?
                .rejected_frames)
        };
        let before = rejected()?;
        let response = asyncrt::timeout(
            Duration::from_secs(5),
            self.options
                .send(target, dst.server_name().to_owned(), scope, packet.into()),
        )
        .await
        .map_err(|_| anyhow::anyhow!("foreign announce timed out"))?;
        ensure!(
            response.is_err() && rejected()? > before,
            "foreign gossip was not refused"
        );
        ensure!(!self.monitor.loopback_members().1.contains_key(&self.src));
        eprintln!("verified rejection of authenticated cross-partition announcement");
        Ok(())
    }
}

// Service epochs are the revisions that first published each boot. The
// independent managed reader may still precede the final registration even
// when every listener has verified its own publication. Never compare that
// older cut with the final roster, or wait for a particular member count.
pub(super) async fn wait_for_publications(
    rx: &watch::Receiver<Trust>,
    services: &[Peer],
) -> Result<()> {
    if let Some(revision) = services.iter().map(|peer| peer.epoch).max() {
        let mut updates = rx.clone();
        updates
            .wait_for(|(_, cut)| cut.revision() >= revision)
            .await
            .map(drop)
            .context("managed trust reader stopped before service publication")?;
    }
    Ok(())
}

pub(super) async fn converge(
    rx: &watch::Receiver<Trust>,
    observers: &[Monitor],
    expected: usize,
    minimum_revision: u64,
    services: &[Peer],
) -> Result<()> {
    wait_for_convergence(rx, observers, expected, minimum_revision, services, None).await
}

/// Count from the final scheduled handoff, including admission and any
/// wait for catalog propagation. A stale or incomplete observation loses
/// its timestamp. Only report samples when all peers agree on one roster.
pub(super) async fn after_join(
    rx: &watch::Receiver<Trust>,
    observers: &[Monitor],
    revision: u64,
    services: &[Peer],
    scheduled: u64,
) -> Result<()> {
    ensure!(observers.len() == 1000 && services.len() == 996);
    wait_for_convergence(
        rx,
        observers,
        1000,
        revision,
        services,
        Some(Start::Join(scheduled)),
    )
    .await
}

enum Start {
    Join(u64),
    Resume(u64),
}

/// Include the final mode change and its publication in the timing.
/// All transport and trust checks still have to pass for every survivor.
pub(super) async fn after_resume(
    rx: &watch::Receiver<Trust>,
    observers: &[Monitor],
    services: &[Peer],
    revision: u64,
    started: u64,
) -> Result<()> {
    ensure!(observers.len() > 1);
    wait_for_convergence(
        rx,
        observers,
        observers.len(),
        revision,
        services,
        Some(Start::Resume(started)),
    )
    .await
}

// Diagnostics only. Keep the deadline anchored to the scheduled handoff
// even when an unrelated owner has to retire and publish a new generation.
struct RenewalWindow {
    initial: Vec<u64>,
    peak_renewing: usize,
    last_renewing_ms: Option<u64>,
    roster_changes: usize,
    last_change_ms: Option<u64>,
}

impl RenewalWindow {
    fn start(observers: &[Monitor]) -> Self {
        Self {
            initial: observers.iter().map(|m| m.loopback_renewals().0).collect(),
            peak_renewing: 0,
            last_renewing_ms: None,
            roster_changes: 0,
            last_change_ms: None,
        }
    }

    fn sample(&mut self, observers: &[Monitor], elapsed: u64, changed: bool) {
        let renewing = observers.iter().filter(|m| m.loopback_renewing()).count();
        if renewing > 0 {
            self.peak_renewing = self.peak_renewing.max(renewing);
            self.last_renewing_ms = Some(elapsed);
        }
        if changed {
            self.roster_changes += 1;
            self.last_change_ms = Some(elapsed);
        }
    }

    fn report(self, observers: &[Monitor]) -> Result<serde_json::Value> {
        let mut confirmed = 0;
        let mut causes = BTreeMap::<String, usize>::new();
        for (monitor, before) in observers.iter().zip(self.initial) {
            let (after, last) = monitor.loopback_renewals();
            let delta = after.checked_sub(before).context("renewal counter reset")?;
            if delta > 0 {
                confirmed += delta;
                let reason = last.context("missing renewal reason")?.to_string();
                *causes.entry(reason).or_default() += 1;
            }
        }
        Ok(serde_json::json!({
            "peak_renewing": self.peak_renewing, "last_renewing_ms": self.last_renewing_ms,
            "roster_changes": self.roster_changes, "last_change_ms": self.last_change_ms,
            "confirmed": confirmed, "owners_by_last_cause": causes,
        }))
    }
}

#[test]
fn churn_timing_counts_only_new_automatic_renewals() -> Result<()> {
    use super::observation::Renewal;
    let owners = [Monitor::default(), Monitor::default()];
    owners[0].renewed(Renewal::TrustExpired);
    let mut window = RenewalWindow::start(&owners);
    owners[0].phase("renewing");
    window.sample(&owners, 2700, false);
    owners[0].renewed(Renewal::Defunct);
    owners[1].renewed(Renewal::Rotation);
    window.sample(&owners, 3100, true);
    window.sample(&owners, 3600, false);
    assert_eq!(
        window.report(&owners)?,
        serde_json::json!({
            "peak_renewing":1, "last_renewing_ms":2700,
            "roster_changes":1, "last_change_ms":3100,
            "confirmed":1, "owners_by_last_cause":{"defunct":1}
        })
    );
    Ok(())
}

async fn wait_for_convergence(
    rx: &watch::Receiver<Trust>,
    observers: &[Monitor],
    expected: usize,
    minimum_revision: u64,
    services: &[Peer],
    timing: Option<Start>,
) -> Result<()> {
    let resuming = matches!(timing, Some(Start::Resume(_)));
    let scheduled = timing.map(|start| match start {
        Start::Join(at) | Start::Resume(at) => at,
    });
    let start = asyncrt::mono_ms();
    let mut window = scheduled.map(|_| RenewalWindow::start(observers));
    let mut matches_since = vec![None; observers.len()];
    let mut prior = None;
    asyncrt::timeout(
        Duration::from_secs(180),
        wait_for_publications(rx, services),
    )
    .await
    .map_err(|_| anyhow::anyhow!("managed reader missed service publication deadline"))??;
    loop {
        let (at, cut) = rx.borrow().clone();
        let count = cut.discovery_partitions.get();
        let mut rosters = BTreeMap::<u16, Roster>::new();
        let mut ids = BTreeSet::new();
        for h in cut.nodes().iter().filter(|h| h.permits_transport()) {
            let (generation, ad) = cut.discovery_for(h).context("missing pin")?;
            ensure!(!cut.revoked(ad.certificate));
            let p = assignment(h.node(), count);
            ensure!(p == h.discovery_partition());
            ids.insert(h.node());
            rosters
                .entry(p)
                .or_default()
                .insert(h.node(), Peer::from_host(h, generation)?);
        }
        ensure!(cut.service_count as usize == services.len());
        if !services.is_empty() {
            let reader = cut
                .nodes()
                .first()
                .context("managed authority")?
                .trust_reader()
                .service_reader();
            let mut partitions = BTreeMap::new();
            for original in services {
                let node = original.node;
                ensure!(ids.insert(node) && cut.node(node).is_none());
                let p = assignment(node, count);
                if let std::collections::btree_map::Entry::Vacant(slot) = partitions.entry(p) {
                    let mut projected = cut.clone();
                    reader
                        .project_services(node, &mut projected, None, Duration::from_secs(4))
                        .await?;
                    slot.insert(projected.services);
                }
                let row = partitions[&p]
                    .entries
                    .get(&node)
                    .context("missing service")?;
                let current = Peer::from_service(node, row)?;
                ensure!(
                    !cut.revoked(row.ad.certificate)
                        && current.generation >= original.generation
                        && Peer {
                            generation: original.generation,
                            ..current
                        } == *original
                );
                rosters.entry(p).or_default().insert(node, current);
            }
        }
        let mut samples = Vec::new();
        let mut seen = BTreeSet::new();
        let mut pending_renewals = 0;
        if let (Some(origin), Some(window)) = (scheduled, &mut window) {
            let changed = prior.as_ref() != Some(&rosters);
            window.sample(
                observers,
                asyncrt::mono_ms().saturating_sub(origin),
                changed && prior.is_some(),
            );
            if changed {
                matches_since.fill(None);
                prior = Some(rosters.clone());
            }
        }
        for (index, observer) in observers.iter().enumerate() {
            let id = observer.loopback_observer();
            let p = assignment(id, count);
            ensure!(seen.insert(id));
            if count > 1 {
                ensure!(
                    observer
                        .loopback_members()
                        .1
                        .keys()
                        .all(|&n| n != id && assignment(n, count) == p),
                    "foreign observation"
                );
            }
            let local = rosters.get(&p).context("observer partition")?;
            let owner = local.get(&id).context("observer identity")?;
            // A service can first renew automatically and later be
            // explicitly resumed. Both changes advance the signed row.
            let pending = owner.service_only
                && owner.generation.get() != 1 + observer.loopback_generation_changes();
            if pending {
                pending_renewals += 1;
            }
            let sample = observer.loopback_sample(local);
            if let Some(origin) = scheduled {
                if !pending
                    && sample.0 + 1 == local.len()
                    && sample.1
                    && cut.revision() >= minimum_revision
                    && observer.loopback_current(cut.revision())
                    && observer.mode() == RaftDiscoveryMode::Active
                    && (!resuming || observer.loopback_load_ready(cut.revision(), false))
                {
                    matches_since[index].get_or_insert(asyncrt::mono_ms().saturating_sub(origin));
                } else {
                    matches_since[index] = None;
                }
            }
            samples.push(sample);
        }
        let edges: usize = samples.iter().map(|s| s.0).sum();
        let target: usize = rosters.values().map(|r| r.len() * (r.len() - 1)).sum();
        let recent = samples.iter().filter(|s| s.1).count();
        let current = observers
            .iter()
            .filter(|o| o.loopback_current(cut.revision()))
            .count();
        let failed: u64 = samples.iter().map(|s| s.2).sum();
        let elapsed = asyncrt::mono_ms().saturating_sub(start);
        eprintln!("partitions: {count}, local observations {edges}/{target}, recent inbound {recent}, current trust {current}, failed {failed}");
        if ids == seen
            && (scheduled.is_none() || matches_since.iter().all(Option::is_some))
            && pending_renewals == 0
            && cut.revision() >= minimum_revision
            && edges == target
            && recent == expected
            && current == expected
            && asyncrt::mono_ms().saturating_sub(at) < 5000
            && rx.borrow().1.revision() == cut.revision()
        {
            ensure!(rosters.len() == usize::from(count));
            if count == 1 {
                ensure!(resuming && target == expected * (expected - 1));
            } else {
                ensure!(target < expected * (expected - 1));
            }
            // Read the public pages as well as the raw observer state.
            for observer in observers {
                if count == 1 {
                    // A single partition can exceed the public page size.
                    // The exact identities above come from the full view.
                    let page = observer.page(None, 1)?.context("missing rejoin page")?;
                    ensure!(
                        page.fresh
                            && page.phase == "active"
                            && page.mode == RaftDiscoveryMode::Active
                            && page.partition == 0
                            && page.partitions == 1
                            && page.eligible_peers + 1 == expected
                            && page.remote_participants == 0
                    );
                    continue;
                }
                let page = observer
                    .page(None, 256)?
                    .context("missing partition page")?;
                let partition = assignment(observer.loopback_observer(), count);
                let roster = &rosters[&partition];
                ensure!(page.partition == partition && page.partitions == count);
                if scheduled.is_some() {
                    ensure!(
                        page.fresh
                            && page.phase == "active"
                            && page.mode == RaftDiscoveryMode::Active
                    );
                }
                ensure!(
                    page.eligible_peers + 1 == roster.len()
                        && page.remote_participants + roster.len() == expected
                );
                ensure!(page.members.len() == page.eligible_peers && page.next_cursor.is_none());
                for member in page.members {
                    let node = NodeId::new(hex::decode(member.node)?.try_into().unwrap())?;
                    ensure!(roster
                        .get(&node)
                        .is_some_and(|p| p.service_only == member.service_only
                            && p.generation.get() == member.generation
                            && p.epoch == member.epoch));
                }
            }
            if let Some(window) = window {
                let mut times = matches_since
                    .into_iter()
                    .collect::<Option<Vec<_>>>()
                    .context("missing owner convergence sample")?;
                times.sort_unstable();
                let p99 = times[(99 * times.len()).div_ceil(100) - 1];
                let event = if resuming { "rejoin" } else { "churn" };
                eprintln!(
                    "verified {event} convergence {}",
                    serde_json::json!({
                        "owners": times.len(), "p99_ms": p99, "last_ms": times.last(),
                        "edges": edges, "expected_edges": target,
                        "renewals": window.report(observers)?,
                    })
                );
            }
            if count == 1 {
                eprintln!("converged: {expected} owners in {elapsed} ms");
            } else {
                eprintln!("converged: {expected} owners in {elapsed} ms across {count} partitions");
            }
            super::tests::failures(observers);
            return Ok(());
        }
        if elapsed >= 180_000 {
            if let Some(window) = window {
                let event = if resuming { "rejoin" } else { "churn" };
                eprintln!("{event} timeout renewals {}", window.report(observers)?);
            }
            anyhow::bail!("partition convergence timeout");
        }
        let interval = if scheduled.is_some() { 250 } else { 5000 };
        asyncrt::sleep(Duration::from_millis(interval)).await;
    }
}
