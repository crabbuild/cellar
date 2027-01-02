// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded lease admission and refresh, independent of SWIM timers. There is
//! no storage operation in the probe, rumor, or actor notification path.
use super::*;
use crate::actor::Message;
use cellule_logic::consensus::NodeId;
use futures_util::{stream::FuturesUnordered, StreamExt};
use std::collections::BTreeSet;
use std::ops::Bound::{Excluded, Unbounded};
use tokio::sync::oneshot;

#[derive(Clone)]
pub(super) struct Cut {
    scope: [u8; 64],
    routes: Arc<service::Routes>,
    until: u64,
    expires: u64,
}

impl Cut {
    pub(super) fn new(local: &Entry) -> Self {
        let mut scope = [0; 64];
        scope[..32].copy_from_slice(&local.binding.scope);
        scope[32..].copy_from_slice(&local.binding.ad.bundle);
        let mut cut = Self {
            scope,
            routes: Arc::default(),
            until: local.until,
            expires: local.expires,
        };
        cut.insert(local);
        cut
    }

    fn insert(&mut self, entry: &Entry) {
        let routes = Arc::make_mut(&mut self.routes);
        routes.peers.insert(entry.peer.node, entry.peer);
        routes.destinations.insert(
            entry.peer.node,
            (entry.binding.ad, entry.binding.server_name.clone()),
        );
        self.until = self.until.min(entry.until);
        self.expires = self.expires.min(entry.expires);
    }
}

impl service::Publication for Cut {
    type Rollout = ();

    // Local lease and certificate checks precede publication. Managed
    // probe hints have no authority in the lease directory.
    fn revoked(&self, _: [u8; 32]) -> bool {
        false
    }

    fn allows_hint(&self, local: Peer, peer: Peer) -> bool {
        // Both are lease participants. The queue only schedules lease reads.
        local.service_only && peer.service_only
    }

    fn large_at_start(&self, _: bool) -> bool {
        true
    }

    fn routes(&self, _: u16) -> Result<service::Routes> {
        service::check_membership_budget(self.routes.peers.len(), 0)?;
        Ok((*self.routes).clone())
    }

    fn scope(&self, _: NodeId) -> ([u8; 64], u16) {
        (self.scope, 0)
    }

    fn same_discovery(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.routes, &other.routes)
    }

    fn live(&self, now: u64) -> bool {
        now < self.until && ownership_store::now_ms() < self.expires
    }
}

pub(super) struct Directory<'a> {
    bucket: &'a Bucket,
    app: &'a AppHandle,
    discovery: &'a FleetLeaseDiscovery,
    service: &'a Service,
    local: Entry,
    peers: BTreeMap<String, Entry>,
    confirmed: Option<bytes::Bytes>,
    outstanding: Option<oneshot::Receiver<()>>,
}

impl<'a> Directory<'a> {
    pub(super) fn new(
        bucket: &'a Bucket,
        app: &'a AppHandle,
        discovery: &'a FleetLeaseDiscovery,
        service: &'a Service,
        local: Entry,
    ) -> Self {
        Self {
            bucket,
            app,
            discovery,
            service,
            local,
            peers: BTreeMap::new(),
            confirmed: None,
            outstanding: None,
        }
    }

    fn check_local(&mut self, now: u64, wall: u64) -> Result<bool> {
        ensure!(
            !self.app.is_draining() && self.local.valid(now, wall),
            "Fleet discovery lost its local lease"
        );
        let bytes = ownership_store::live_lease().context("Fleet lease absent")?;
        if self
            .confirmed
            .as_ref()
            .is_some_and(|last| last.as_ptr() == bytes.as_ptr() && last.len() == bytes.len())
        {
            return Ok(false);
        }
        let lease: NodeLeaseWire = serde_json::from_slice(&bytes)?;
        let next = Entry::local(self.app, lease, &self.local.binding)?;
        ensure!(
            next.same_boot(&self.local) && next.expires >= self.local.expires,
            "local Fleet lease changed"
        );
        self.confirmed = Some(bytes);
        if next.expires == self.local.expires {
            return Ok(false);
        }
        self.local = next;
        Ok(true)
    }

    fn install(&mut self, entry: Entry) -> bool {
        // Never let two routes authenticate with the same leaf. The first
        // verified boot retains its place until replacement or expiry.
        if self.peers.values().any(|peer| {
            peer.name != entry.name
                && (peer.binding.ad.certificate == entry.binding.ad.certificate
                    || peer.binding.ad.address == entry.binding.ad.address
                    || peer.peer.node == entry.peer.node)
        }) {
            return false;
        }
        self.peers.insert(entry.name.clone(), entry);
        true
    }

    fn notify(&mut self) -> Result<()> {
        if let Some(receipt) = self.outstanding.as_mut() {
            match receipt.try_recv() {
                Ok(()) => self.outstanding = None,
                Err(oneshot::error::TryRecvError::Empty) => return Ok(()),
                Err(_) => anyhow::bail!("Fleet actor closed"),
            }
        }
        let Some(node) = self.service.hints.lock().pop_first() else {
            return Ok(());
        };
        if let Some(entry) = self.peers.values().find(|e| e.peer.node == node) {
            let (consumed, receipt) = oneshot::channel();
            self.app
                .tx
                .send(Message::PeerLeaseHint {
                    owner: entry.name.clone(),
                    consumed,
                })
                .map_err(|_| anyhow::anyhow!("Fleet actor closed"))?;
            self.outstanding = Some(receipt);
        }
        Ok(())
    }

    pub(super) async fn follow(
        mut self,
        mut samples: watch::Receiver<Arc<Candidates>>,
        tx: watch::Sender<(u64, Cut)>,
    ) -> Result<()> {
        let identity = self.local.clone();
        let local = &identity;
        let mut pending = FuturesUnordered::new();
        let mut checking = BTreeSet::new();
        let mut retry = BTreeMap::new();
        let mut cursor = String::new();
        let mut next_tick = asyncrt::mono_ms();
        let mut changed = false;
        let mut renewed = false;
        let (bucket, app, config) = (self.bucket, self.app, self.discovery);
        loop {
            let now = asyncrt::mono_ms();
            if now >= next_tick {
                next_tick = now.saturating_add(50);
                let wall = ownership_store::now_ms();
                renewed |= self.check_local(now, wall)?;
                let sample = samples.borrow_and_update().clone();
                let candidates = &sample.names;
                let before = self.peers.len();
                // Remove near-expiry bindings before the transport's hard
                // cutoff, including when a remote refresh is still in flight.
                self.peers.retain(|name, e| {
                    candidates
                        .get(name)
                        .is_some_and(|c| c.nonce == e.binding.nonce)
                        && e.valid(now.saturating_add(100), wall.saturating_add(100))
                });
                changed |= self.peers.len() != before;
                retry.retain(|name, _| candidates.contains_key(name));
                if changed {
                    let mut cut = Cut::new(&self.local);
                    for member in self.peers.values() {
                        cut.insert(member);
                    }
                    let peers = self
                        .peers
                        .iter()
                        .map(|(name, e)| (name.clone(), e.peer))
                        .collect();
                    if let Some(observed) = self.discovery.observed.lock().as_mut() {
                        observed.peers = peers;
                    }
                    tx.send_replace((now, cut));
                    changed = false;
                    renewed = false;
                } else if renewed {
                    // Extending a verified lease must not restart seed walks
                    // or rebuild unchanged Foca routes.
                    let (until, expires) = self.peers.values().fold(
                        (self.local.until, self.local.expires),
                        |(until, expires), e| (until.min(e.until), expires.min(e.expires)),
                    );
                    tx.send_modify(|(at, cut)| {
                        *at = now;
                        cut.until = until;
                        cut.expires = expires;
                    });
                    renewed = false;
                } else if now.saturating_sub(tx.borrow().0) >= 1000 {
                    tx.send_modify(|v| v.0 = now);
                }
                self.notify()?;
                // Never let a slow prefix consume every admission slot.
                let order = candidates
                    .range((Excluded(cursor.clone()), Unbounded))
                    .chain(candidates.range(..=cursor.clone()));
                for (name, candidate) in order {
                    if pending.len() >= 16 {
                        break;
                    }
                    if checking.contains(name)
                        || retry.get(name).is_some_and(|at| *at > now)
                        || self
                            .peers
                            .get(name)
                            .map_or(candidate.expires <= wall, |e| e.refresh > now)
                    {
                        continue;
                    }
                    cursor.clone_from(name);
                    let (name, nonce) = (name.clone(), candidate.nonce);
                    checking.insert(name.clone());
                    let prior = self.peers.get(&name).cloned();
                    pending.push(async move {
                        let read =
                            Entry::verify(bucket, app, config, local, &name, nonce, prior.as_ref());
                        let result = asyncrt::timeout(Duration::from_secs(1), read).await;
                        (name, nonce, prior.is_some(), result)
                    });
                }
            }
            asyncrt::select! {
                _ = asyncrt::sleep_until(next_tick) => (),
                Some((name, nonce, renewal, result)) = pending.next(), if !pending.is_empty() => {
                    checking.remove(&name);
                    if !samples.borrow().names.get(&name).is_some_and(|c| c.nonce == nonce)
                        || renewal != self.peers.contains_key(&name) {
                        continue;
                    }
                    match result {
                        Ok(Ok(entry)) => {
                            if renewal {
                                self.peers.insert(name.clone(), entry);
                                renewed = true;
                                retry.remove(&name);
                                continue;
                            }
                            if self.install(entry) {
                                changed = true;
                                retry.remove(&name);
                                continue;
                            }
                        }
                        Ok(Err(error)) => tracing::debug!(%error,"Fleet discovery admission deferred"),
                        Err(_) => tracing::debug!("Fleet discovery admission timed out"),
                    }
                    retry.insert(name, asyncrt::mono_ms().saturating_add(1000));
                }
            }
        }
    }
}
