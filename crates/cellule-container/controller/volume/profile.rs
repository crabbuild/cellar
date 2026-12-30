// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The admitted capture and restore profile for a provider volume.
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Provider-owned names at the volume root. Capture excludes them and the
/// replacement provider recreates them from its own configuration.
pub const RESERVED_ROOT_NAMES: &[&str] = &[".cellule-egress-ca.pem"];

/// Permission bits a captured entry may carry. Set-user-ID, set-group-ID and
/// sticky bits refuse capture; ownership is set by the admitted provider.
pub const PERMISSION_BITS: u32 = 0o777;

/// Bounds for one volume cut. Admission binds this exact profile into the
/// mounted configuration; capture and restore enforce the same values.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VolumeProfile {
    /// Directories and regular files, excluding the root.
    pub max_entries: u32,
    /// Bytes in one path component.
    pub max_name_bytes: u32,
    /// Bytes in one relative path.
    pub max_path_bytes: u32,
    /// Components in one relative path.
    pub max_depth: u32,
    /// Every chunk except a file's last has exactly this length.
    pub chunk_bytes: u32,
    pub max_file_bytes: u64,
    pub max_total_bytes: u64,
    pub max_manifest_bytes: u32,
}

impl Default for VolumeProfile {
    fn default() -> Self {
        Self {
            max_entries: 65_536,
            max_name_bytes: 255,
            max_path_bytes: 4096,
            max_depth: 64,
            chunk_bytes: 4 * 1024 * 1024,
            max_file_bytes: 1024 * 1024 * 1024,
            max_total_bytes: 4 * 1024 * 1024 * 1024,
            max_manifest_bytes: 32 * 1024 * 1024,
        }
    }
}

impl VolumeProfile {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            (1..=1_048_576).contains(&self.max_entries)
                && (1..=255).contains(&self.max_name_bytes)
                && (self.max_name_bytes..=16_384).contains(&self.max_path_bytes)
                && (1..=256).contains(&self.max_depth)
                && (4096..=16 * 1024 * 1024).contains(&self.chunk_bytes)
                && (1..=self.max_total_bytes).contains(&self.max_file_bytes)
                && (1..=1 << 44).contains(&self.max_total_bytes)
                && (4096..=256 * 1024 * 1024).contains(&self.max_manifest_bytes),
            "invalid provider-volume profile"
        );
        Ok(())
    }

    /// The identity admission binds into the mounted configuration.
    pub fn digest(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"cellule-volume-profile-1\0");
        for value in [
            u64::from(self.max_entries),
            u64::from(self.max_name_bytes),
            u64::from(self.max_path_bytes),
            u64::from(self.max_depth),
            u64::from(self.chunk_bytes),
            self.max_file_bytes,
            self.max_total_bytes,
            u64::from(self.max_manifest_bytes),
        ] {
            hash.update(value.to_be_bytes());
        }
        hash.finalize().into()
    }

    /// Validate a relative path and return its component count. Names are
    /// nonempty UTF-8 components; empty, `.` and `..` components, NULs and
    /// absolute or trailing separators refuse.
    pub fn check_path(&self, path: &str) -> Result<u32> {
        ensure!(
            !path.is_empty()
                && path.len() <= self.max_path_bytes as usize
                && !path.starts_with('/')
                && !path.ends_with('/')
                && !path.contains('\0'),
            "invalid provider-volume path"
        );
        let mut depth = 0u32;
        for component in path.split('/') {
            ensure!(
                !component.is_empty()
                    && component != "."
                    && component != ".."
                    && component.len() <= self.max_name_bytes as usize,
                "invalid provider-volume path component"
            );
            depth += 1;
        }
        ensure!(
            depth <= self.max_depth,
            "provider-volume path exceeds depth"
        );
        Ok(depth)
    }
}

/// The directory that must contain `path`, or `None` at the volume root.
pub fn parent(path: &str) -> Option<&str> {
    path.rsplit_once('/').map(|(parent, _)| parent)
}

/// The final component of a validated relative path.
pub fn name(path: &str) -> &str {
    path.rsplit_once('/').map_or(path, |(_, name)| name)
}

/// Whether a root-level entry belongs to the provider rather than the cut.
pub fn reserved(path: &str) -> bool {
    RESERVED_ROOT_NAMES.contains(&path)
}
