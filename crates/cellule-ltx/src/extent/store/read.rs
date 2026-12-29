// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Read-only, pinned local cache handles. The durable inventory owns the data;
//! the image cache owns bounded descriptors and verification metadata only.

use super::{inventory::object_name, *};
use crate::extent::file::ExtentFile;
use crate::stream_snapshot::ScratchReservation;

#[cfg(test)]
#[path = "read_tests.rs"]
mod tests;

impl RootView {
    pub(crate) fn invalidate_extent(&self, id: ExtentId) -> Result<(), StoreError> {
        let mut state = self.inner.state()?;
        let entry = state.objects.get_mut(&id).ok_or(StoreError::Missing)?;
        entry.persistence = ObjectPersistence::Unverified;
        entry.read_proof = None;
        Ok(())
    }

    pub(crate) fn cached_extent(
        &self,
        id: ExtentId,
        scratch: &ScratchPool,
    ) -> Result<ExtentFile, stream_snapshot::Error> {
        if !self.data.objects.contains(&id) {
            return Err(stream_snapshot::Error::Invalid(
                "extent outside pinned root",
            ));
        }
        // Keep the same conservative byte/file admission as an anonymous
        // download. A refused reservation performs no file open or sync.
        let reservation = scratch.acquire(u64::from(id.length()), 1)?;
        self.open_cached_extent(id, reservation)
            .map_err(|error| stream_snapshot::Error::Io(io::Error::other(error)))
    }

    fn open_cached_extent(
        &self,
        id: ExtentId,
        reservation: ScratchReservation,
    ) -> Result<ExtentFile, StoreError> {
        let result = (|| {
            let (verified, owed, proof) = {
                let state = self.inner.state()?;
                let entry = state.objects.get(&id).ok_or(StoreError::Missing)?;
                if entry.bytes != u64::from(id.length()) {
                    return Err(StoreError::Integrity);
                }
                (
                    entry.persistence == ObjectPersistence::Durable,
                    matches!(
                        entry.persistence,
                        ObjectPersistence::Written | ObjectPersistence::FileSynced
                    ) && state.owed.owes_object(&id),
                    entry.read_proof.clone(),
                )
            };
            let mut file = self.inner.checked_file(
                &self.inner.directory.join(object_name(id)),
                u64::from(id.length()),
            )?;
            // Restart clears persistence observations. Re-establish both
            // barriers before deriving a read capability from reopened bytes.
            // An owed object was verified by this process and keeps its owed
            // syncs: every chunk read rechecks its block proof, and durability
            // follows only from the barrier.
            if !verified && !owed {
                file.sync_all()?;
                self.inner.filesystem.sync_all(&self.inner.directory)?;
            }
            let trusted = verified || owed;
            let reused = trusted && proof.is_some();
            let file = ExtentFile::from_local(
                file,
                reservation,
                self.clone(),
                id,
                if trusted { proof } else { None },
            )?;
            if !reused {
                let mut state = self.inner.state()?;
                let entry = state.objects.get_mut(&id).ok_or(StoreError::Missing)?;
                if !owed {
                    entry.persistence = ObjectPersistence::Durable;
                }
                // Only complete verification can restore admission. A read
                // reusing block hashes must not override another verifier's
                // failure while this descriptor was being opened.
                entry.read_proof = Some(file.block_proof());
            }
            Ok(file)
        })();
        if result.is_err() {
            if let Some(entry) = self.inner.state()?.objects.get_mut(&id) {
                entry.persistence = ObjectPersistence::Unverified;
                entry.read_proof = None;
            }
        }
        result
    }
}
