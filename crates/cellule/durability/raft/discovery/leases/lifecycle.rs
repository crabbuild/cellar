// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A single listener task owned and joined by the node's execution domain.
use super::*;

/// Local progress of the node-owned Fleet listener. No state here proves
/// peer reachability, application readiness, ownership or durability.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FleetLeaseDiscoveryStatus {
    /// No node-owned listener. A prior lease may still await renewal or expiry.
    Disabled,
    /// Waiting for the socket, TLS preflight or exact lease confirmation.
    Starting,
    /// The lease writer confirmed the active listener's binding.
    Published,
    /// The last session retired and a bounded automatic rejoin is pending.
    Rejoining,
    /// The listener stopped. Targeted resolution retains its normal checks.
    Unavailable,
}

pub(crate) struct LeaseListener {
    stop: watch::Sender<bool>,
    progress: watch::Receiver<FleetLeaseDiscoveryStatus>,
    task: asyncrt::TaskHandle<()>,
}

impl LeaseListener {
    pub(crate) fn start(
        domain: &asyncrt::ExecutionDomain,
        bucket: Bucket,
        app: AppHandle,
        listener: Arc<FleetLeaseDiscovery>,
    ) -> Result<Self> {
        let (stop, stopped) = watch::channel(false);
        let (status, progress) = watch::channel(FleetLeaseDiscoveryStatus::Starting);
        let task = domain.spawn(async move {
            if let Err(error) = listener.run(&bucket, &app, stopped, Some(&status)).await {
                if !app.is_draining() {
                    tracing::warn!(%error, "Fleet discovery stopped, using targeted resolution");
                }
            }
        })?;
        Ok(Self {
            stop,
            progress,
            task,
        })
    }

    pub(crate) fn status(&self) -> FleetLeaseDiscoveryStatus {
        if *self.stop.borrow() || self.progress.has_changed().is_err() {
            FleetLeaseDiscoveryStatus::Unavailable
        } else {
            *self.progress.borrow()
        }
    }

    pub(crate) async fn stop(&mut self) -> Result<()> {
        self.stop.send_replace(true);
        (&mut self.task).await?;
        Ok(())
    }
}

impl FleetLeaseDiscovery {
    pub(crate) async fn preflight(&self) -> Result<()> {
        let options = self.options.lock().clone();
        options.preflight(self.server_name.clone()).await
    }
}
