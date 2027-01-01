// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Deployment-owned caller credentials. One generation covers the client
//! identity, trust roots and all verification reads for one assignment.
use super::{
    asyncrt, FleetCatalog, FleetServiceCredentials, FleetServiceDialError as Error,
    FleetServiceName,
};
use std::future::Future;
use tokio::sync::watch;

#[derive(Clone)]
struct Version {
    generation: u64,
    credentials: Option<FleetServiceCredentials>,
}

/// A platform-owned outbound credential stream for one catalog and service.
/// Keep this handle at the issuer. Dropping it stops new assignments on every
/// subscriber. Existing admitted work keeps its original caller identity.
pub struct FleetServiceCredentialSource {
    catalog: [u8; 32],
    name: FleetServiceName,
    updates: watch::Sender<Version>,
}

impl FleetServiceCredentialSource {
    /// Create an authority for one scoped dependency, starting at generation 1.
    /// The platform remains responsible for issuing the correct caller role.
    pub fn new(
        catalog: &FleetCatalog,
        name: FleetServiceName,
        credentials: FleetServiceCredentials,
    ) -> Result<Self, Error> {
        Ok(Self {
            catalog: catalog.catalog_id().map_err(Error::Authority)?,
            name,
            updates: watch::channel(Version {
                generation: 1,
                credentials: Some(credentials),
            })
            .0,
        })
    }

    /// Capture before requesting replacement material from the issuer.
    pub fn generation(&self) -> u64 {
        self.updates.borrow().generation
    }

    /// Replace the client leaf and trust roots atomically or suspend new calls
    /// with None. A late issuer response cannot overwrite a later decision.
    /// This local change does not revoke a leaked leaf in the fleet catalog.
    pub fn publish(
        &self,
        expected: u64,
        credentials: Option<FleetServiceCredentials>,
    ) -> Result<u64, Error> {
        let generation = expected.checked_add(1).ok_or(Error::Invalid)?;
        if !self.updates.send_if_modified(move |current| {
            if current.generation != expected {
                return false;
            }
            *current = Version {
                generation,
                credentials,
            };
            true
        }) {
            return Err(Error::Superseded);
        }
        Ok(generation)
    }
}

impl Drop for FleetServiceCredentialSource {
    fn drop(&mut self) {
        self.updates
            .send_modify(|version| version.credentials = None);
    }
}

/// A subscriber cannot publish to the platform's credential stream.
#[derive(Clone)]
pub(crate) struct CallerCredentials(Identity);

#[derive(Clone)]
enum Identity {
    Fixed(FleetServiceCredentials),
    Rotating {
        catalog: [u8; 32],
        name: FleetServiceName,
        updates: watch::Receiver<Version>,
    },
}

impl CallerCredentials {
    pub(crate) fn fixed(credentials: FleetServiceCredentials) -> Self {
        Self(Identity::Fixed(credentials))
    }

    pub(crate) fn subscribe(source: &FleetServiceCredentialSource) -> Self {
        Self(Identity::Rotating {
            catalog: source.catalog,
            name: source.name,
            updates: source.updates.subscribe(),
        })
    }

    pub(super) fn validate(
        &self,
        expected: &FleetCatalog,
        service: FleetServiceName,
    ) -> Result<(), Error> {
        if let Identity::Rotating {
            catalog,
            name,
            updates,
        } = &self.0
        {
            if *catalog != expected.catalog_id().map_err(Error::Authority)?
                || *name != service
                || updates.has_changed().is_err()
                || updates.borrow().credentials.is_none()
            {
                return Err(Error::Unauthorized);
            }
        }
        Ok(())
    }

    // Acquire once per checkout. Updates cancel only pre-dispatch work, even
    // when a queued read or TLS handshake would otherwise hold the last slot.
    pub(super) async fn checkout<T, F>(
        &self,
        work: impl FnOnce(FleetServiceCredentials, u64) -> F,
    ) -> Result<T, Error>
    where
        F: Future<Output = Result<T, Error>>,
    {
        let mut updates = match &self.0 {
            Identity::Fixed(credentials) => return work(credentials.clone(), 0).await,
            Identity::Rotating { updates, .. } => updates.clone(),
        };
        let version = updates.borrow_and_update().clone();
        let credentials = version.credentials.ok_or(Error::Unauthorized)?;
        let result = asyncrt::select! {
            _ = updates.changed() => return Err(Error::Superseded),
            result = work(credentials,version.generation) => result,
        };
        if !matches!(updates.has_changed(), Ok(false)) {
            return Err(Error::Superseded);
        }
        result
    }
}
