// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded, advisory snapshots. A refresh can span independent publishers.
//! An assignment always rechecks the chosen instance on its own channel.
use super::*;
use crate::raft::discovery::FleetServiceDialError as Error;

/// Opaque revisions keyed by participant and instance ID. An empty instance
/// ID denotes a single-service catalog boot. Never use a revision to dial.
pub type ServiceInstanceSnapshot = BTreeMap<(String, String), [u8; 32]>;

/// Changes since the last successful refresh. A replacement of a slot
/// appears once in upserted, with its new revision.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ServiceInstanceChanges {
    pub upserted: ServiceInstanceSnapshot,
    pub removed: Vec<(String, String)>,
}

/// Changes to a single declared dependency. Re-read at most 1,024 slots.
/// Errors and interrupted reads preserve the last complete snapshot.
pub struct ServiceInstanceWatch {
    dependency: Dependency,
    owner: tokio::sync::watch::Receiver<Option<crate::raft::discovery::FleetServiceBoot>>,
    partition: (u16, u16),
    boots: Option<([u8; 32], crate::sdk::FleetServiceInstances)>,
    cache: crate::discovery::bindings::WatchCache,
    last: Option<ServiceInstanceSnapshot>,
}

impl ServiceDirectory {
    pub fn watch_instances<T: ServiceApi>(
        &self,
        label: &str,
    ) -> Result<ServiceInstanceWatch, Failure> {
        let service = self.service::<T>(label)?;
        Ok(ServiceInstanceWatch {
            dependency: service.dependency,
            owner: service.owner,
            partition: (0, 1),
            boots: None,
            cache: Default::default(),
            last: None,
        })
    }
}

impl ServiceInstanceWatch {
    /// Restrict a new watch to one stable hash range. Use distinct watches
    /// for indexes 0..count. Count must be a power of two through 8192.
    /// Splitting publication pages never changes a slot's watch range.
    pub fn partition(mut self, index: u16, count: u16) -> Result<Self, Error> {
        if self.last.is_some() || !count.is_power_of_two() || count > 8192 || index >= count {
            return Err(Error::Invalid);
        }
        self.partition = (index, count);
        self.boots = None;
        Ok(self)
    }

    /// The initial delta contains the current publications. Both refresh
    /// methods share a cursor. A failed read never advances it.
    pub async fn refresh_delta(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<ServiceInstanceChanges>, Error> {
        let Some(next) = self.read(timeout).await? else {
            return Ok(None);
        };
        let previous = self.last.replace(next).unwrap_or_default();
        let current = self.last.as_ref().ok_or(Error::NotReady)?;
        Ok(Some(ServiceInstanceChanges {
            upserted: current
                .iter()
                .filter(|(key, value)| previous.get(*key) != Some(*value))
                .map(|(key, value)| (key.clone(), *value))
                .collect(),
            removed: previous
                .into_keys()
                .filter(|key| !current.contains_key(key))
                .collect(),
        }))
    }

    pub async fn refresh(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<ServiceInstanceSnapshot>, Error> {
        let Some(next) = self.read(timeout).await? else {
            return Ok(None);
        };
        self.last = Some(next.clone());
        Ok(Some(next))
    }

    async fn read(&mut self, timeout: Duration) -> Result<Option<ServiceInstanceSnapshot>, Error> {
        if !(Duration::from_millis(1)..=Duration::from_secs(5)).contains(&timeout) {
            return Err(Error::Invalid);
        }
        self.owner.has_changed().map_err(|_| Error::Unauthorized)?;
        let dependency = &self.dependency;
        let _slot = dependency
            .calls
            .try_acquire()
            .map_err(|_| Error::Overloaded)?;
        let next = dependency
            .domain
            .run(async {
                asyncrt::timeout(timeout, async {
                    match &dependency.resolver {
                        Route::Lease(host, target) => {
                            Box::pin(host.upgrade().ok_or(Error::Unauthorized)?.snapshot(
                                target,
                                &mut self.cache,
                                self.partition,
                            ))
                            .await
                            .map_err(|e| e.downcast::<Error>().unwrap_or(Error::NotReady))
                        }
                        Route::Catalog(resolver, selection) => {
                            let boots = Box::pin(resolver.watch_partition(
                                timeout,
                                self.partition,
                                &mut self.boots,
                            ))
                            .await?;
                            if let Some(selection) = selection {
                                Box::pin(selection.snapshot(boots, timeout)).await
                            } else {
                                Ok(boots
                                    .instances
                                    .into_iter()
                                    .map(|(node, boot)| {
                                        (
                                            (hex::encode(node.bytes()), String::new()),
                                            Sha256::digest(boot.bytes()).into(),
                                        )
                                    })
                                    .collect())
                            }
                        }
                    }
                })
                .await
                .map_err(|_| Error::Deadline)?
            })
            .await
            .map_err(|_| Error::Unauthorized)??;
        self.owner.has_changed().map_err(|_| Error::Unauthorized)?;
        if self.last.as_ref() == Some(&next) {
            return Ok(None);
        }

        Ok(Some(next))
    }
}
