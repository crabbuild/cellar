// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Ordinary Fleet discovery. The node's existing CAS is the only publisher.
//! A placement sample can suggest a key, never supply a route or renew a lease.
mod directory;
mod identity;
mod lifecycle;
mod rotation;
pub use lifecycle::FleetLeaseDiscoveryStatus;
pub(crate) use lifecycle::LeaseListener;

use super::{observation::Renewal, supervisor};
use super::{service, Monitor, Peer, Queue, RaftDiscoveryMode, RaftFocaOptions, Service};
use crate::{
    actor::AppHandle,
    asyncrt,
    bucket::Bucket,
    ownership_store::{self, LiveLoad, NodeLeaseWire},
};
use anyhow::{ensure, Context, Result};
use identity::{Binding, Entry};
use parking_lot::Mutex;
use rand::{Rng, RngCore};
use serde_json::value::RawValue;
use std::{
    collections::{BTreeMap, VecDeque},
    num::NonZeroU16,
    sync::Arc,
    time::Duration,
};
use tokio::{net::TcpListener, sync::watch};

// Leave space for a full round of retired identities in the transport.
const MAX_PEERS: usize = 1023;

struct Candidate {
    nonce: [u8; 16],
    expires: u64,
}

#[derive(Default)]
struct Candidates {
    sampled_ms: u64,
    names: BTreeMap<String, Candidate>,
}

struct Observations {
    monitor: Monitor,
    peers: BTreeMap<String, Peer>,
    rotation: Option<rotation::Slot>,
}

/// An ordinary Fleet listener, independent of the Raft catalog. Start with
/// [Node::start_with_lease_discovery](crate::daemon::Node::start_with_lease_discovery).
/// Use a distinct TLS leaf per node. All peers must agree on the partition
/// count. Cross-partition traffic continues to use targeted lease lookups.
pub struct FleetLeaseDiscovery {
    options: Mutex<RaftFocaOptions>,
    server_name: String,
    partitions: NonZeroU16,
    observed: Mutex<Option<Observations>>,
}

pub(crate) struct LeaseOffer {
    pub(crate) wire: Box<RawValue>,
    binding: Binding,
    candidates: watch::Sender<Arc<Candidates>>,
}

impl std::fmt::Debug for LeaseOffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LeaseOffer").finish_non_exhaustive()
    }
}

impl LeaseOffer {
    pub(crate) fn observe(&self, sampled_ms: u64, leases: &[NodeLeaseWire]) {
        let now = ownership_store::now_ms();
        if sampled_ms > now || sampled_ms <= self.candidates.borrow().sampled_ms {
            return;
        }
        let mut names = BTreeMap::new();
        for record in leases {
            if record.expires_ms <= now {
                continue;
            }
            if let Some(ad) = Binding::read(record) {
                if ad.scope == self.binding.scope && ad.nonce != self.binding.nonce {
                    names.insert(
                        record.node.clone(),
                        Candidate {
                            nonce: ad.nonce,
                            expires: record.expires_ms,
                        },
                    );
                    if names.len() > MAX_PEERS {
                        tracing::warn!("Fleet discovery partition full, use targeted resolution");
                        names.clear();
                        break;
                    }
                }
            }
        }
        self.candidates.send_if_modified(|current| {
            if current.sampled_ms >= sampled_ms {
                return false;
            }
            *current = Arc::new(Candidates { sampled_ms, names });
            true
        });
    }
}

struct Registration<'a> {
    live: Arc<LiveLoad>,
    discovery: &'a FleetLeaseDiscovery,
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        // No conditional mutation on cancellation. The next ordinary lease
        // omits the binding and any previously issued lease still expires.
        self.live.discovery.lock().take();
        self.discovery.observed.lock().take();
    }
}

impl FleetLeaseDiscovery {
    /// Configure the listener before publication. Use [Self::rotate_at] for
    /// a Fleet leaf. A managed rotation handle requires a catalog.
    pub fn new(
        options: RaftFocaOptions,
        server_name: String,
        partitions: NonZeroU16,
    ) -> Result<Self> {
        ensure!(
            options.rotations.is_none(),
            "managed discovery rotation requires a catalog"
        );
        ensure!(
            server_name.len() <= 253
                && rustls::pki_types::ServerName::try_from(server_name.as_str()).is_ok(),
            "invalid Fleet TLS name"
        );
        Ok(Self {
            options: Mutex::new(options),
            server_name,
            partitions,
            observed: Mutex::new(None),
        })
    }

    /// Last locally observed live names. This snapshot is diagnostic only.
    /// No name returned here is evidence for routing, ownership or durability.
    pub fn observed_peers(&self) -> Vec<String> {
        let guard = self.observed.lock();
        let Some(observed) = guard.as_ref() else {
            return Vec::new();
        };
        observed.monitor.observed_names(&observed.peers)
    }

    /// Name and nonce of the last inbound Foca request accepted by this
    /// session, if its exact sender is still admitted and observed. An
    /// outbound reply or a rumor alone cannot set this diagnostic. It
    /// provides no freshness guarantee or permission to use a route.
    pub fn last_inbound_session(&self) -> Option<(String, [u8; 16])> {
        let guard = self.observed.lock();
        let observed = guard.as_ref()?;
        let sender = observed.monitor.last_inbound()?;
        let (name, _) = observed.peers.iter().find(|(_, peer)| **peer == sender)?;
        Some((name.clone(), sender.boot.bytes()))
    }

    pub(crate) async fn run(
        &self,
        bucket: &Bucket,
        app: &AppHandle,
        mut stop: watch::Receiver<bool>,
        status: Option<&watch::Sender<FleetLeaseDiscoveryStatus>>,
    ) -> Result<()> {
        let stopping = async {
            while !*stop.borrow_and_update() {
                if stop.changed().await.is_err() {
                    break;
                }
            }
        };
        asyncrt::select! {
            _ = stopping => Ok(()),
            result = self.supervise(bucket, app, status) => result,
        }
    }

    async fn supervise(
        &self,
        bucket: &Bucket,
        app: &AppHandle,
        status: Option<&watch::Sender<FleetLeaseDiscoveryStatus>>,
    ) -> Result<()> {
        let mut attempts = VecDeque::new();
        loop {
            let Err(error) = self.listen(bucket, app, status).await else {
                return Ok(());
            };
            let Some(&cause) = error.downcast_ref::<Renewal>() else {
                return Err(error);
            };
            // A Foca failure may retire this session. Loss of the Fleet
            // lease, failed preflight or a changed boot is terminal.
            let now = asyncrt::mono_ms();
            attempts.retain(|&at| now.saturating_sub(at) < supervisor::WINDOW_MS);
            if attempts.len() >= supervisor::MAX_RENEWALS || app.is_draining() {
                return Err(error);
            }
            attempts.push_back(now);
            if let Some(status) = status {
                status.send_replace(FleetLeaseDiscoveryStatus::Rejoining);
            }
            let spread = supervisor::renewal_spread_ms(cause, MAX_PEERS);
            let delay = asyncrt::rng("fleet-discovery-rejoin").gen_range(1000..=spread.max(1000));
            tracing::warn!(%cause, delay, "retired Fleet discovery session, delaying rejoin");
            asyncrt::sleep(Duration::from_millis(delay)).await;
        }
    }

    async fn listen(
        &self,
        bucket: &Bucket,
        app: &AppHandle,
        status: Option<&watch::Sender<FleetLeaseDiscoveryStatus>>,
    ) -> Result<()> {
        ensure!(
            !app.is_draining() && ownership_store::live_lease().is_some(),
            "missing active Fleet lease"
        );
        let live = asyncrt::services()
            .node_load()
            .context("missing Fleet lease owner")?;
        let bind = self.options.lock().bind;
        let mut socket = TcpListener::bind(bind).await?;
        self.preflight().await?;
        let mut confirming: Option<rotation::Confirmation> = None;
        loop {
            let options = self.options.lock().clone();
            let mut nonce = [0u8; 16];
            asyncrt::rng("fleet-discovery-boot").fill_bytes(&mut nonce);
            let binding = Binding::new(self, bucket, app, nonce, options.advertise)?;
            let (candidates, names) = watch::channel(Arc::new(Candidates::default()));
            let offer = Arc::new(LeaseOffer {
                wire: serde_json::value::to_raw_value(&binding)?,
                binding,
                candidates,
            });
            let monitor = Monitor::default();
            let _registration = {
                let mut slot = live.discovery.lock();
                let mut observed = self.observed.lock();
                ensure!(
                    slot.is_none() && observed.is_none(),
                    "Fleet discovery already running"
                );
                *slot = Some(offer.clone());
                *observed = Some(Observations {
                    monitor: monitor.clone(),
                    peers: BTreeMap::new(),
                    rotation: None,
                });
                Registration {
                    live: live.clone(),
                    discovery: self,
                }
            };

            // The bound socket does not serve until the lease writer has read
            // back or confirmed this exact publication. No extra CAS is issued.
            let local = loop {
                ensure!(!app.is_draining(), "Fleet node draining");
                let record = ownership_store::live_lease()
                    .context("Fleet lease lost during registration")?;
                let lease: NodeLeaseWire = serde_json::from_slice(&record)?;
                if Binding::read(&lease).as_ref() == Some(&offer.binding) {
                    break Entry::local(app, lease, &offer.binding)?;
                }
                asyncrt::sleep(Duration::from_millis(50)).await;
            };
            if options.observe_only {
                monitor.policy(RaftDiscoveryMode::ObserveOnly);
            }
            let service = Service {
                local: local.peer.node,
                listener: Some(socket),
                options,
                revision: 1,
                monitor,
                hints: Queue::default(),
            };
            let (tx, rx) = watch::channel((asyncrt::mono_ms(), directory::Cut::new(&local)));
            let (_running, stop) = watch::channel(false);
            let directory = directory::Directory::new(bucket, app, self, &service, local);
            let inbox = self.open_rotation(nonce)?;
            if let Some(status) = status {
                status.send_replace(FleetLeaseDiscoveryStatus::Published);
            }
            if let Some(reply) = confirming.take() {
                tracing::info!(event = "fleet_discovery_rotation_published");
                let _ = reply.send(Ok(nonce));
            }
            let next = asyncrt::select! {
                result = directory.follow(names, tx) => return result,
                result = service.run(rx, stop, 0, None) => return result,
                result = self.next_rotation(inbox, app, &offer.binding, &service.options) => result?,
            };
            // Both old owners and their pending TLS work have been dropped. Keep
            // the socket bound throughout the handoff, without accepting again
            // until the lease writer confirms the successor session.
            socket = service.listener.context("Fleet discovery socket lost")?;
            *self.options.lock() = next.options;
            confirming = Some(next.reply);
            if let Some(status) = status {
                status.send_replace(FleetLeaseDiscoveryStatus::Starting);
            }
        }
    }
}
