// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The supervisor serializes policy changes with transport retirement and
//! signed generation changes. The safety poll and the directory run separately.
use super::{Monitor, RaftDiscoveryMode, Service, Trust};
use crate::asyncrt;
use std::time::Duration;
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot, watch},
};

pub(super) struct Request {
    pub mode: RaftDiscoveryMode,
    pub basis: Option<String>,
    pub reply: oneshot::Sender<anyhow::Result<()>>,
}

impl Request {
    fn admitted(self, monitor: &Monitor) -> Option<Self> {
        if let Some(basis) = &self.basis {
            if self.reply.is_closed() || !monitor.accepts_mode(self.mode, basis) {
                let _ = self
                    .reply
                    .send(Err(anyhow::anyhow!("stale discovery mode request")));
                return None;
            }
        }
        Some(self)
    }
}

/// A local transport stop does not require trust or a generation change.
/// Keep polling the *same* publication or backoff across a stop. A dropped
/// publication response could hide a successful CAS and an old listener
/// must never reopen when a superseded resume eventually commits.
pub(super) async fn during_renewal<T>(
    monitor: &Monitor,
    listener: &mut Option<TcpListener>,
    resume: &mut Option<(Request, TcpListener)>,
    control: &mut mpsc::Receiver<Request>,
    work: impl std::future::Future<Output = T>,
) -> T {
    let mut work = std::pin::pin!(work);
    loop {
        let request = asyncrt::select! {
            result = &mut work => return result,
            request = control.recv() => request,
        };
        let Some(request) = request else {
            return work.await;
        };
        let Some(request) = request.admitted(monitor) else {
            continue;
        };
        if request.mode != RaftDiscoveryMode::TargetedOnly {
            let _ = request
                .reply
                .send(Err(anyhow::anyhow!("Foca renewal in progress")));
            continue;
        }
        listener.take();
        let superseded = resume.take().map(|(pending, socket)| {
            drop(socket);
            pending
        });
        monitor.policy(request.mode);
        monitor.phase("suspended");
        if let Some(pending) = superseded {
            let _ = pending.reply.send(Err(anyhow::anyhow!(
                "Foca resume superseded by suspension, check discovery generation"
            )));
        }
        let _ = request.reply.send(Ok(()));
    }
}

impl Service {
    // Switching scheduling policy must not drop the live SWIM instance.
    // Return to the outer select only when the transport itself must change.
    pub(super) async fn transport_change(&self, control: &mut mpsc::Receiver<Request>) -> Request {
        while let Some(request) = control.recv().await {
            let Some(request) = request.admitted(&self.monitor) else {
                continue;
            };
            let suspend = request.mode == RaftDiscoveryMode::TargetedOnly;
            if suspend == self.listener.is_some() {
                return request;
            }
            self.monitor.policy(request.mode);
            if request.mode != RaftDiscoveryMode::Active {
                self.hints.lock().clear();
            }
            let _ = request.reply.send(Ok(()));
        }
        std::future::pending().await
    }

    pub(super) async fn rebind(
        &self,
        trust: &watch::Receiver<Trust>,
        not_before: u64,
    ) -> anyhow::Result<TcpListener> {
        let now = asyncrt::mono_ms();
        let (at, cut) = trust.borrow().clone();
        anyhow::ensure!(now >= not_before, "discovery renewal rate limited");
        anyhow::ensure!(
            now.saturating_sub(at) < 5000 && trust.has_changed().is_ok(),
            "stale discovery trust"
        );
        anyhow::ensure!(!cut.disruption_held, "fleet disruption in progress");
        let host = cut
            .node(self.local)
            .ok_or_else(|| anyhow::anyhow!("missing discovery owner"))?;
        anyhow::ensure!(
            host.permits_transport()
                && cut.discovery_for(host).is_some_and(
                    |(_, ad)| ad == self.options.advertise && !cut.revoked(ad.certificate)
                ),
            "discovery identity unavailable"
        );
        // A denied or expired leaf can still be replaced through the rotation
        // handle while targeted-only. Never open the listener on its behalf.
        asyncrt::timeout(
            Duration::from_secs(2),
            self.options.preflight(host.server_name().to_owned()),
        )
        .await
        .map_err(|_| anyhow::anyhow!("discovery preflight timeout"))??;
        Ok(TcpListener::bind(self.options.bind).await?)
    }
}
