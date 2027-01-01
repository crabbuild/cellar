// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One staged leaf per confirmed Fleet session. The session owns both the
//! activation timer and preflight. No issuer task or private key is persisted.
use super::*;
use tokio::sync::oneshot;

pub(super) type Confirmation = oneshot::Sender<Result<[u8; 16]>>;

pub(super) struct Request {
    activate_unix_ms: u64,
    pub(super) options: RaftFocaOptions,
    pub(super) reply: Confirmation,
}

pub(super) struct Slot {
    nonce: [u8; 16],
    sender: Option<oneshot::Sender<Request>>,
}

impl FleetLeaseDiscovery {
    /// The nonce confirmed by this listener's lease writer. Use it as the
    /// expected session for a rotation. It conveys no storage authority.
    pub fn published_session(&self) -> Option<[u8; 16]> {
        Some(self.observed.lock().as_ref()?.rotation.as_ref()?.nonce)
    }

    /// Stage one new leaf for this exact session. Keep the listener addresses,
    /// trust roots and observation mode unchanged. Pass zero for immediate
    /// activation. The listener continues to serve through TLS preflight.
    ///
    /// Returns the new session nonce after local lease confirmation. Verify
    /// remote convergence separately. Dropping this future after submission
    /// does not withdraw the request. After interruption check the current
    /// lease before retrying. A restart or rejoin discards pending requests.
    pub async fn rotate_at(
        &self,
        expected_session: [u8; 16],
        activate_unix_ms: u64,
        options: RaftFocaOptions,
    ) -> Result<[u8; 16]> {
        let (reply, result) = oneshot::channel();
        let sender = {
            let mut observed = self.observed.lock();
            let slot = observed
                .as_mut()
                .and_then(|o| o.rotation.as_mut())
                .context("Fleet discovery is not published")?;
            ensure!(
                slot.nonce == expected_session,
                "Fleet discovery session changed"
            );
            slot.sender
                .take()
                .context("Fleet rotation already staged")?
        };
        sender
            .send(Request {
                activate_unix_ms,
                options,
                reply,
            })
            .map_err(|_| anyhow::anyhow!("Fleet discovery session stopped"))?;
        result
            .await
            .context("Fleet rotation interrupted, check the lease")?
    }

    pub(super) fn open_rotation(&self, nonce: [u8; 16]) -> Result<oneshot::Receiver<Request>> {
        let (sender, inbox) = oneshot::channel();
        let mut observed = self.observed.lock();
        let state = observed
            .as_mut()
            .context("Fleet discovery session missing")?;
        state.rotation = Some(Slot {
            nonce,
            sender: Some(sender),
        });
        Ok(inbox)
    }

    pub(super) async fn next_rotation(
        &self,
        mut inbox: oneshot::Receiver<Request>,
        app: &AppHandle,
        binding: &Binding,
        current: &RaftFocaOptions,
    ) -> Result<Request> {
        loop {
            let request = inbox.await?;
            tracing::info!(
                event = "fleet_discovery_rotation_staged",
                activate_unix_ms = request.activate_unix_ms
            );
            if let Err(error) = request.prepare(current, &self.server_name).await {
                inbox = self.open_rotation(binding.nonce)?;
                tracing::warn!(event = "fleet_discovery_rotation_refused", %error);
                let _ = request.reply.send(Err(error));
                continue;
            }
            // A valid certificate alone cannot carry an expired or superseded
            // registration into another session. Recheck after the timer and
            // both TLS roles, even if a directory tick is due at the same time.
            ensure!(!app.is_draining(), "Fleet node draining");
            let bytes =
                ownership_store::live_lease().context("Fleet lease lost during rotation")?;
            Entry::local(app, serde_json::from_slice(&bytes)?, binding)?;
            return Ok(request);
        }
    }
}

impl Request {
    async fn prepare(&self, current: &RaftFocaOptions, name: &str) -> Result<()> {
        let next = &self.options;
        ensure!(
            next.rotations.is_none()
                && next.observe_only == current.observe_only
                && next.bind == current.bind
                && next.advertise.address == current.advertise.address
                && next.advertise.bundle == current.advertise.bundle
                && next.advertise.verified_by == current.advertise.verified_by
                && next.advertise.certificate != current.advertise.certificate,
            "Fleet rotation requires a different leaf with unchanged roots, endpoints and mode"
        );
        loop {
            let wait = self
                .activate_unix_ms
                .saturating_sub(ownership_store::now_ms());
            if wait != 0 {
                asyncrt::sleep(Duration::from_millis(wait.min(60_000))).await;
                continue;
            }
            asyncrt::timeout(Duration::from_secs(2), next.preflight(name.to_owned()))
                .await
                .map_err(|_| anyhow::anyhow!("Fleet rotation preflight timeout"))??;
            if ownership_store::now_ms() >= self.activate_unix_ms {
                return Ok(());
            }
        }
    }
}
