// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Permanent discovery leaf denials. Only the digest lives on the polling
//! path. A changed digest requires a complete, monotone, verified replacement.
use super::*;

const PREFIX: &str = "discovery-revoke/";
const KIND: u8 = 193;
const MAX_PINS: usize = 4096;

type PinDigest = [u8; 32];

#[derive(Clone, Debug, Default)]
pub(super) struct Revocations {
    digest: Option<PinDigest>,
    pins: Arc<Vec<PinDigest>>,
}

impl Revocations {
    pub(super) fn latest(&self, previous: &Self) -> Result<()> {
        if self.digest != previous.digest
            && !previous
                .pins
                .iter()
                .all(|pin| self.pins.binary_search(pin).is_ok())
        {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(())
    }
}

impl FleetTrustSnapshot {
    pub(crate) fn revoked(&self, pin: PinDigest) -> bool {
        self.revocations.pins.binary_search(&pin).is_ok()
    }

    pub(super) fn same_denials(&self, other: &Self) -> bool {
        self.revocations.digest == other.revocations.digest
    }
}

fn path(digest: PinDigest) -> String {
    format!("discovery-denials/{}", hex::encode(digest))
}

impl FleetSnapshot {
    pub(super) async fn revocations(
        &self,
        previous: Option<&FleetTrustSnapshot>,
    ) -> Result<Revocations> {
        let digest = self.head.discovery_denials;
        if let Some(old) = previous.filter(|p| p.revocations.digest == digest) {
            return Ok(old.revocations.clone());
        }
        let Some(expected) = digest else {
            return Ok(Revocations::default());
        };
        self.owner.read_denials(expected).await
    }

    pub(super) async fn require_allowed_leaf(&self, pin: PinDigest) -> Result<()> {
        if self
            .revocations(None)
            .await?
            .pins
            .binary_search(&pin)
            .is_ok()
        {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(())
    }
}

impl Inner {
    async fn read_denials(&self, expected: PinDigest) -> Result<Revocations> {
        let (pins, _) = self
            .read::<Vec<PinDigest>>(&path(expected), KIND, ROOT_LIMIT)
            .await?
            .ok_or(FleetCatalogError::MissingRoot)?;
        if pins.is_empty()
            || pins.len() > MAX_PINS
            || pins[0] == [0; 32]
            || !pins.windows(2).all(|w| w[0] < w[1])
            || hash(&encode(KIND, &pins, ROOT_LIMIT)?) != expected
        {
            return Err(FleetCatalogError::Corrupt("discovery denials"));
        }
        Ok(Revocations {
            digest: Some(expected),
            pins: Arc::new(pins),
        })
    }
}

/// One immutable denial list per catalog family. Neither the mutable head
/// nor a caller's decision is cached. An older digest cannot serve a new cut.
#[derive(Default)]
pub(super) struct ServiceDenials(tokio::sync::Mutex<Option<(DomainToken, Revocations)>>);

impl FleetCatalog {
    pub(crate) async fn allows_service_caller(
        &self,
        status: &FleetServiceStatus,
        pin: PinDigest,
    ) -> Result<bool> {
        self.allows_service_leaves(status.authority.denials, pin, None)
            .await
    }

    // Only service lookups reuse immutable lists. Boot changes and trust
    // refreshes retain their independent reads and monotonicity checks.
    pub(super) async fn allows_service_leaves(
        &self,
        digest: Option<PinDigest>,
        leaf: PinDigest,
        second: Option<PinDigest>,
    ) -> Result<bool> {
        let Some(expected) = digest else {
            return Ok(true);
        };
        let allows = |set: &Revocations| {
            set.pins.binary_search(&leaf).is_err()
                && second.is_none_or(|pin| set.pins.binary_search(&pin).is_err())
        };
        let mut cached = self.inner.heartbeat_io.service_denials.0.lock().await;
        if let Some((owner, denials)) = cached.as_ref() {
            if owner.same_owner(&self.inner.domain) && denials.digest == Some(expected) {
                return Ok(allows(denials));
            }
        }
        let denials = self.inner.read_denials(expected).await?;
        let allowed = allows(&denials);
        *cached = Some((self.inner.domain.clone(), denials));
        Ok(allowed)
    }

    /// Permanently deny the SHA-256 digest of a discovery, application server
    /// or application caller leaf in this fleet. This never fences storage,
    /// changes a voter, or proves isolation.
    /// Keep the original request identity to reconcile an uncertain result.
    pub async fn revoke_discovery_certificate(
        &self,
        cut: &FleetSnapshot,
        request: &FleetRequestIdentity,
        pin: [u8; 32],
        timeout: Duration,
    ) -> Result<FleetCommit> {
        self.check_snapshot(cut)?;
        histories::validate_request(request)?;
        if pin == [0; 32] {
            return Err(FleetCatalogError::Invalid("discovery leaf digest"));
        }
        let mutation = FleetMutation {
            id: request.id,
            operation: request.operation,
            expected_revision: request.expected_revision,
            principal: request.principal.clone(),
            changes: vec![FleetChange {
                table: FleetTable::Operations,
                key: format!("{PREFIX}{}", hex::encode(pin)),
                value: Some(pin.to_vec()),
            }],
        };
        mutation.validate()?;
        self.run(
            timeout,
            Box::pin(self.commit_with_disruption(
                cut,
                &mutation,
                None,
                resources::Authority::RevokeDiscovery,
                || Ok(()),
            )),
        )
        .await
    }

    pub(super) async fn check_revocation(
        &self,
        cut: &FleetSnapshot,
        mutation: &FleetMutation,
        authority: resources::Authority,
    ) -> Result<Option<PinDigest>> {
        let event = mutation
            .changes
            .iter()
            .find(|c| c.table == FleetTable::Operations && c.key.starts_with(PREFIX));
        if event.is_some() != (authority == resources::Authority::RevokeDiscovery) {
            return Err(FleetCatalogError::Invalid("discovery revocation authority"));
        }
        let Some(event) = event else {
            return Ok(cut.head.discovery_denials);
        };
        let pin: PinDigest = event
            .value
            .as_deref()
            .and_then(|v| v.try_into().ok())
            .ok_or(FleetCatalogError::Invalid("discovery leaf digest"))?;
        if pin == [0; 32]
            || mutation.changes.len() != 1
            || event.key != format!("{PREFIX}{}", hex::encode(pin))
        {
            return Err(FleetCatalogError::Conflict);
        }
        let mut current = cut.revocations(None).await?;
        let pins = Arc::make_mut(&mut current.pins);
        let Err(index) = pins.binary_search(&pin) else {
            return Err(FleetCatalogError::Conflict);
        };
        if pins.len() >= MAX_PINS {
            return Err(FleetCatalogError::Limit);
        }
        pins.insert(index, pin);
        let bytes = encode(KIND, pins, ROOT_LIMIT)?;
        let digest = hash(&bytes);
        self.inner
            .create_exact(&path(digest), &bytes, ROOT_LIMIT)
            .await?;
        Ok(Some(digest))
    }
}
