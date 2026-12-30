// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Attachment of existing archives to already hosted groups, on demand and by a
//! slow scan. No initialization, membership admission, replica recovery or quorum
//! fallback.
use super::*;
use crate::raft::budget::Permit;
use std::collections::BTreeSet;
use std::ops::Bound::{Excluded, Unbounded};

type Outcome = std::result::Result<CellGroupArchiveRegistration, CellGroupControllerError>;

const SCAN_MS: u64 = 5_000;
const MAX_SCAN_MS: u64 = 300_000;

pub(in crate::raft::cell_groups::controller) struct Completed {
    group: GroupHistory,
    result: Outcome,
    _memory: Permit,
}

#[derive(Default)]
pub(in crate::raft::cell_groups::controller) struct Manager {
    pending: BTreeSet<GroupHistory>,
    after: Option<GroupHistory>,
    job: Option<BoxFuture<'static, Completed>>,
    active_group: Option<GroupHistory>,
    scan_at: u64,
    scan_pause: u64,
}

impl Manager {
    pub fn request(
        &mut self,
        group: GroupHistory,
        archives: &super::Manager,
        shared: &Shared,
    ) -> std::result::Result<(), CellGroupControllerError> {
        if self.pending.len() < shared.limits.max_groups && detached(&group, archives, shared)? {
            self.pending.insert(group);
        } else {
            self.release(group, shared);
        }
        Ok(())
    }

    /// Only S3 requests and an Active transition ask for an archive owner. A
    /// voter that was slow during its transition would otherwise leave a Quorum
    /// group without one until it restarts.
    pub fn scan<'a>(
        &mut self,
        groups: impl Iterator<Item = &'a GroupHistory>,
        archives: &super::Manager,
        shared: &Shared,
        now: u64,
    ) -> std::result::Result<(), CellGroupControllerError> {
        if now < self.scan_at {
            return Ok(());
        }
        let configured = shared
            .provisioning
            .lock()
            .map_err(|_| CellGroupControllerError::Closed)?
            .as_ref()
            .is_some_and(|config| config.archives.is_some());
        let mut found = false;
        if configured {
            for group in groups {
                if self.pending.len() >= shared.limits.max_groups {
                    break;
                }
                if !detached(group, archives, shared)? {
                    continue;
                }
                // A pending child has no archive yet, and a sealed source needs
                // none. This only looks for work: it skips a closing group.
                let marker = shared
                    .runtime
                    .log()
                    .cell_group(group)
                    .and_then(|group| group.group_manifest());
                if matches!(marker, Ok(Some(marker)) if marker.is_active()) {
                    self.pending.insert(*group);
                    found = true;
                }
            }
        }
        self.scan_pause = scan_pause(self.scan_pause, found);
        self.scan_at = now.saturating_add(self.scan_pause);
        Ok(())
    }

    pub fn running(&self) -> bool {
        self.job.is_some()
    }

    pub async fn next(&mut self) -> Completed {
        self.job.as_mut().expect("entered archive discovery").await
    }

    pub fn launch(
        &mut self,
        archives: &super::Manager,
        shared: &Arc<Shared>,
    ) -> std::result::Result<(), CellGroupControllerError> {
        if self.running() || shared.closing.load(Ordering::Acquire) {
            return Ok(());
        }
        let group = self
            .after
            .and_then(|after| {
                self.pending
                    .range((Excluded(after), Unbounded))
                    .next()
                    .copied()
            })
            .or_else(|| self.pending.first().copied());
        let Some(group) = group else {
            return Ok(());
        };
        self.after = Some(group);
        if !detached(&group, archives, shared)? {
            self.pending.remove(&group);
            self.release(group, shared);
            return Ok(());
        }
        let config = shared
            .provisioning
            .lock()
            .map_err(|_| CellGroupControllerError::Closed)?
            .clone();
        let Some(config) = config.filter(|config| config.archives.is_some()) else {
            self.pending.remove(&group);
            self.release(group, shared);
            return Ok(());
        };
        let Some(memory) = config.preparations.acquire(config.bytes) else {
            return Ok(());
        };
        let runtime = shared.runtime.clone();
        self.active_group = Some(group);
        self.job = Some(Box::pin(async move {
            let result = async {
                let _parallel = config
                    .parallel
                    .acquire()
                    .await
                    .map_err(|_| CellGroupControllerError::Closed)?;
                let directory = config
                    .settings
                    .namespaces
                    .iter()
                    .find(|namespace| {
                        let scope = namespace.directory.namespace_config();
                        scope.cluster == group.cluster && scope.namespace == group.namespace
                    })
                    .ok_or(CellGroupControllerError::Invalid(
                        "archive discovery namespace",
                    ))?
                    .directory
                    .clone();
                let birth = directory
                    .materialize_selected_history(group)
                    .await
                    .map_err(|error| {
                        CellGroupControllerError::Archive(Arc::new(Error::Binding(
                            CellGroupArchiveBindingError::Catalog(error),
                        )))
                    })?;
                let local = runtime
                    .log()
                    .cell_group(&group)
                    .map_err(RuntimeError::from)?;
                let marker = runtime
                    .log()
                    .domain()
                    .blocking(move || local.group_manifest())
                    .map_err(|_| CellGroupControllerError::Closed)?
                    .await
                    .map_err(|_| CellGroupControllerError::Closed)?
                    .map_err(RuntimeError::from)?
                    .ok_or(RuntimeError::NotFound)?;
                if marker.route() != birth.route()
                    || !marker.is_active()
                    || marker.source_seal().is_some()
                {
                    return Err(RuntimeError::NotReady.into());
                }
                // Open only the selected immutable identity and existing registry
                // counters. Missing setup fails without minting replacement state.
                config
                    .archives
                    .as_ref()
                    .expect("checked archive resources")
                    .prepare(&directory, &birth, &config.settings, &runtime, None)
                    .await
            }
            .await;
            Completed {
                group,
                result,
                _memory: memory,
            }
        }));
        Ok(())
    }

    pub fn complete(
        &mut self,
        completed: Completed,
        archives: &mut super::Manager,
        shared: &Shared,
    ) {
        self.job = None;
        self.active_group = None;
        self.pending.remove(&completed.group);
        match completed.result {
            Ok(registration) => {
                if shared.closing.load(Ordering::Acquire)
                    || archives.contains(&completed.group)
                    || !shared.groups.contains(&completed.group).unwrap_or(false)
                {
                    registration.store.close();
                } else {
                    // Keep a clone until the internal handoff has either taken
                    // custody or refused. A refused private verifier is closed.
                    let store = registration.store.clone();
                    if let Err(error) = archives.provision(registration, shared) {
                        store.close();
                        tracing::debug!(group=?completed.group, %error, "late archive attachment refused");
                    }
                }
            }
            Err(error) => {
                tracing::debug!(group=?completed.group, %error, "archive identity not ready for local attachment")
            }
        }
        self.release(completed.group, shared);
    }

    fn release(&self, group: GroupHistory, shared: &Shared) {
        shared
            .archive_discovery
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&group);
    }

    pub(in crate::raft::cell_groups::controller) fn retire(
        &mut self,
        group: GroupHistory,
        shared: &Shared,
    ) -> bool {
        self.pending.remove(&group);
        if self.active_group == Some(group) {
            return false;
        }
        self.release(group, shared);
        true
    }

    pub async fn join(&mut self, shared: &Shared) {
        if let Some(job) = self.job.take() {
            let completed = job.await;
            if let Ok(registration) = completed.result {
                registration.store.close();
            }
            self.release(completed.group, shared);
        }
        self.pending.clear();
        shared
            .archive_discovery
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clear();
    }
}

/// Every attempt reads the catalog, and a binding may never exist. Wait longer
/// after each scan that still finds a group without an archive owner.
fn scan_pause(previous: u64, found: bool) -> u64 {
    if found {
        previous.saturating_mul(2).clamp(SCAN_MS, MAX_SCAN_MS)
    } else {
        SCAN_MS
    }
}

/// Hosted, serving and without an archive owner. One quarantined group must not
/// fail the discovery that its node shares.
fn detached(
    group: &GroupHistory,
    archives: &super::Manager,
    shared: &Shared,
) -> std::result::Result<bool, CellGroupControllerError> {
    match shared.groups.contains(group) {
        Ok(hosted) => Ok(hosted && !archives.contains(group)),
        Err(RuntimeError::GroupQuarantined) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scans_back_off_while_a_group_stays_without_an_archive() {
        let mut pause = 0;
        let seconds = [true; 8].map(|found| {
            pause = scan_pause(pause, found);
            pause / 1_000
        });
        assert_eq!(seconds, [5, 10, 20, 40, 80, 160, 300, 300]);
        assert_eq!(scan_pause(pause, false), SCAN_MS);
    }
}
