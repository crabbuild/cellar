// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded labels for logical store starts. Keys never leave this function.
//! Classification is diagnostic only and gives no authority over a key.
use super::performance::{Counter, Registry};
use object_store::path::Path;
use std::future::Future;

tokio::task_local! {
    static PURPOSE: ReadPurpose;
    static PUBLICATION: Counter;
}

#[derive(Clone, Copy)]
pub(crate) enum ReadPurpose {
    Confirmation,
    Verification,
    Collection,
    Restore,
}

impl ReadPurpose {
    pub(crate) fn during<F: Future>(self, work: F) -> impl Future<Output = F::Output> {
        PURPOSE.scope(self, work)
    }
}

// Scope follows the polled future, including when two lanes share a task.
pub(crate) fn publication<F: Future>(background: bool, work: F) -> impl Future<Output = F::Output> {
    let lane = if background {
        Counter::ObjectBackgroundStarts
    } else {
        Counter::ObjectForegroundStarts
    };
    PUBLICATION.scope(lane, work)
}

fn family(relative: &str) -> (Counter, Counter) {
    use Counter::*;
    let mut parts = relative.split('/');
    let other = (ObjectOtherReads, ObjectOtherWrites);
    let directory = (ObjectDirectoryReads, ObjectDirectoryWrites);
    let catalog = (ObjectCatalogReads, ObjectCatalogWrites);
    match (parts.next(), parts.next(), parts.next()) {
        (Some("namespaces"), Some(_), Some("cell-groups")) => directory,
        (Some("namespaces" | "groups"), Some(_), _) => catalog,
        (Some("raft"), Some(_), Some("nodes")) => directory,
        (Some("raft"), Some(_), Some(_)) => match parts.next() {
            Some("cell-payloads-1") => (ObjectPayloadReads, ObjectPayloadWrites),
            Some("cell-group-archives") => {
                // Skip the format domain and history digest.
                match parts.nth(2) {
                    Some("ownership") => (ObjectRegistryReads, ObjectRegistryWrites),
                    Some("registries") => match (parts.nth(1), parts.nth(1)) {
                        (Some("generations"), Some("chunks" | "indexes")) => {
                            (ObjectCheckpointReads, ObjectCheckpointWrites)
                        }
                        (Some("generations"), Some("entries" | "tails" | "roots")) => {
                            (ObjectTailReads, ObjectTailWrites)
                        }
                        _ => other,
                    },
                    _ => other,
                }
            }
            Some("version-keys") => catalog,
            _ => other,
        },
        _ => other,
    }
}

pub(super) fn start(registry: &Registry, prefix: &str, path: &Path, read: bool) {
    let (reads, writes) = family(path.as_ref().strip_prefix(prefix).unwrap_or_default());
    registry.increment(if read { reads } else { writes }, 1);
    if let Ok(lane) = PUBLICATION.try_with(|lane| *lane) {
        registry.increment(lane, 1);
    }
    if read {
        if let Ok(purpose) = PURPOSE.try_with(|purpose| *purpose) {
            registry.increment(
                match purpose {
                    ReadPurpose::Confirmation => Counter::ObjectConfirmationReads,
                    ReadPurpose::Verification => Counter::ObjectVerificationReads,
                    ReadPurpose::Collection => Counter::ObjectCollectionReads,
                    ReadPurpose::Restore => Counter::ObjectRestoreReads,
                },
                1,
            );
        }
    }
}
