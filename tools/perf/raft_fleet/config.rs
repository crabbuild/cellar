// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Explicit deployment inputs. Platform measurements are supplied separately.
use super::*;
use cellar::raft::hosting::{FleetDockerResourcePolicy, FleetRequestIdentity, RaftExtentOptions};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ec2: Option<crate::ec2::Host>,
    pub incarnation: [u8; 16],
    pub physical_host: [u8; 16],
    pub owner: String,
    pub nodes: u8,
    /// Nodes seeded initially when the last node is staged empty for a later
    /// scale-out. Absent, a six-node policy stages its sixth node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_active: Option<u8>,
    pub cells: u32,
    pub cells_per_group: u32,
    pub group_capacity: u32,
    pub image_bytes: u64,
    pub extent_bytes: u64,
    pub replay_extent_bytes: u64,
    pub durable_bytes: u64,
    pub storage: StorageBounds,
    pub resources: FleetDockerResourcePolicy,
}

/// Hard filesystem ceilings installed by the dedicated Colima deployment.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageBounds {
    pub metadata_bytes: u64,
    pub raft_bytes: u64,
    pub images_bytes: u64,
    pub replay_bytes: u64,
    pub object_store_bytes: u64,
    pub snapshot_scratch_bytes: u64,
    pub extent_cache_bytes: u64,
}

impl Config {
    pub fn initial_nodes(&self) -> u8 {
        if self.ec2.as_ref().is_some_and(|host| host.start_balanced) {
            self.nodes
        } else {
            self.initial_active.unwrap_or(self.nodes.min(5))
        }
    }

    /// Whether the last node starts Registered and empty for scale-out.
    pub fn staged(&self) -> bool {
        self.initial_nodes() < self.nodes
    }

    pub fn placement(&self) -> Result<Placement> {
        if self.ec2.is_some() && self.initial_nodes() == 10 {
            Ok(Placement { nodes: 10 })
        } else {
            Placement::new(self.initial_nodes())
        }
    }

    pub fn validate(&self) -> Result<()> {
        IncarnationId::new(self.incarnation)?;
        IncarnationId::new(self.physical_host)?;
        ensure!(
            if self.ec2.is_some() {
                matches!(self.nodes, 5 | 10)
            } else {
                (3..=6).contains(&self.nodes)
            },
            "invalid managed fleet size for platform"
        );
        ensure!(
            self.initial_active.is_none_or(|active| self.ec2.is_none()
                && matches!(active, 4 | 5)
                && active + 1 == self.nodes),
            "initial_active must stage exactly one node after four or five active nodes"
        );
        ensure!(
            (1..=4096).contains(&self.group_capacity),
            "invalid group capacity"
        );
        // The EC2 counter can enforce a smaller, page-aligned SQLite quota.
        // Retain all eight image charges, including transfer and capture.
        let minimum = if self.ec2.is_some() {
            256 << 10
        } else {
            1 << 20
        };
        ensure!(
            (minimum..=64 << 20).contains(&self.image_bytes)
                && self.image_bytes.is_multiple_of(4096),
            "invalid image quota"
        );
        ensure!(
            !self.owner.is_empty()
                && self.owner.len() <= 64
                && self
                    .owner
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-'),
            "invalid deployment owner"
        );
        ensure!(
            (1..=1_000_000).contains(&self.cells)
                && (1..=crate::raft_groups::MAX_OCCUPANCY as u32).contains(&self.cells_per_group),
            "invalid cell-group population"
        );
        let groups = (self.cells as usize).div_ceil(self.cells_per_group as usize);
        let initial_nodes = self.initial_nodes();
        let placement = self.placement()?;
        for node in 1..=initial_nodes {
            ensure!(
                placement.local_count(groups, node)? <= self.group_capacity as usize,
                "group capacity is below frozen placement"
            );
        }
        let charge = self.image_bytes * 8;
        let group_charge = charge * u64::from(self.cells_per_group);
        ensure!(
            self.extent_bytes >= group_charge && self.replay_extent_bytes >= group_charge,
            "extent inventories cannot cover image work"
        );
        let workspace = cellar::raft::verification::RootPrivateOptions::workspace_bounds(
            cellar::raft::verification::ExecutionLimits {
                max_image_bytes: self.image_bytes,
                ..Default::default()
            },
        )?
        .reservation()?;
        ensure!(
            self.extent_bytes >= workspace + group_charge * u64::from(self.group_capacity),
            "extent inventory cannot cover native WAL, capture and image ownership"
        );
        let storage = &self.storage;
        ensure!(
            [
                storage.metadata_bytes,
                storage.raft_bytes,
                storage.replay_bytes,
                storage.object_store_bytes,
                storage.snapshot_scratch_bytes,
                storage.extent_cache_bytes
            ]
            .iter()
            .all(|n| (64 << 20..=64 << 30).contains(n) && n.is_multiple_of(1 << 20)),
            "invalid storage bound"
        );
        // EC2 shares one measured EBS filesystem. Check the whole physical
        // inventory, including free headroom, before accepting a larger pool.
        let image_ceiling = if let Some(host) = &self.ec2 {
            let allocated = storage.metadata_bytes + storage.raft_bytes + storage.replay_bytes;
            ensure!(
                storage
                    .images_bytes
                    .checked_add(allocated)
                    .is_some_and(|n| n <= host.available_bytes),
                "EC2 storage pools exceed measured free space"
            );
            256 << 30
        } else {
            64 << 30
        };
        ensure!(
            (64 << 20..=image_ceiling).contains(&storage.images_bytes)
                && storage.images_bytes.is_multiple_of(1 << 20),
            "invalid image storage bound"
        );
        ensure!(
            storage.snapshot_scratch_bytes >= charge
                && storage.snapshot_scratch_bytes * 2 <= storage.raft_bytes,
            "snapshot scratch cannot cover image work and shared-log headroom"
        );
        let image_work = (group_charge * u64::from(self.group_capacity))
            .checked_add(self.extent_bytes)
            .and_then(|n| n.checked_add(charge))
            .and_then(|n| n.checked_add(storage.extent_cache_bytes))
            .context("image storage overflow")?;
        ensure!(
            image_work <= storage.images_bytes * 9 / 10,
            "image filesystem cannot cover images, extents and archive replay"
        );
        ensure!(
            self.replay_extent_bytes
                .checked_add(charge)
                .is_some_and(|n| n <= storage.replay_bytes * 9 / 10),
            "replay filesystem cannot cover its inventories"
        );
        let inventory_overhead = storage.metadata_bytes
            + storage.raft_bytes
            + storage.replay_bytes
            + self.extent_bytes
            + storage.extent_cache_bytes
            + charge
            + (32 << 20);
        ensure!(
            self.resources.durable_overhead_bytes >= inventory_overhead,
            "durable overhead omits bounded storage pools"
        );
        let capacity = storage.metadata_bytes
            + storage.raft_bytes
            + storage.images_bytes
            + storage.replay_bytes;
        ensure!(
            self.durable_bytes <= capacity * 9 / 10,
            "usable disk budget omits filesystem overhead"
        );
        let required = (group_charge * u64::from(self.group_capacity))
            .checked_add(self.resources.durable_overhead_bytes)
            .context("disk budget overflow")?;
        ensure!(
            self.durable_bytes >= required,
            "disk budget does not cover all group reservations"
        );
        ensure!(
            self.resources.resident.durable_bytes >= group_charge
                && self.resources.peak.durable_bytes >= self.resources.resident.durable_bytes
                && self.resources.durable_overhead_bytes > 0
                && self.resources.resident.engine_slots == 1
                && self.resources.peak.engine_slots == 1
                && self.resources.resident.memory_bytes > 0
                && self.resources.peak.memory_bytes >= self.resources.resident.memory_bytes
                && self.resources.reserve.engine_slots <= 32_768,
            "resource policy undercharges images"
        );
        Ok(())
    }

    pub(super) fn configure_log(&self, log: &mut ReplicaLogOptions) -> Result<()> {
        if self.ec2.is_none() || self.image_bytes != 256 << 10 {
            return Ok(());
        }
        // Enrollment and two full mutation passes may all be retained while
        // the archive catches up. Count every replica slot and keep the
        // separate election and membership progress reserve intact.
        let limits = &mut log.cell_group_retention;
        let entries = (self.group_capacity as usize)
            .checked_mul(self.cells_per_group as usize)
            .and_then(|n| n.checked_mul(3))
            .and_then(|n| n.checked_add(limits.progress_node.entries))
            .context("dense log entry reservation overflow")?;
        ensure!(
            entries <= 1_048_576,
            "dense log entry reservation exceeds node bound"
        );
        limits.node.entries = limits.node.entries.max(entries);
        // The later unarchived-byte clamp still applies. Keep cache room
        // for engine metadata beyond the charged entries.
        limits.node.bytes = 512 << 20;
        log.max_cache_bytes = 640 << 20;
        Ok(())
    }

    pub fn extent_options(&self) -> RaftExtentOptions {
        let mut options = RaftExtentOptions::default();
        options.inventory.max_bytes = self.extent_bytes;
        if self.ec2.is_some() && self.image_bytes <= 256 << 10 {
            // The on-disk byte budget still covers eight image charges.
            // A small image fits one extent. Bound simultaneous inventory
            // entries for current, snapshot, prepare and receive ownership.
            // GC must be able to mark that entire inventory while the
            // movement and cleanup services retain their control permits.
            let versions = self.group_capacity as usize * self.cells_per_group as usize * 4;
            let limits = &mut options.inventory;
            limits.max_roots = limits.max_roots.max(versions);
            limits.max_objects = limits.max_objects.max(versions);
            limits.max_root_extents = limits.max_root_extents.max(versions);
            limits.max_references = limits.max_references.max(versions);
            options.cache_scratch.max_files = 256;
        }
        options.cache_scratch.max_bytes = self.storage.extent_cache_bytes;
        options
    }

    pub fn request(&self, step: u8, revision: u64) -> FleetRequestIdentity {
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        hash.update(b"cellar-managed-lab-bootstrap-1");
        hash.update(self.incarnation);
        hash.update([step]);
        let digest = hash.finalize();
        let mut id = [0; 16];
        id.copy_from_slice(&digest[..16]);
        FleetRequestIdentity {
            id,
            operation: self.incarnation,
            principal: self.owner.clone(),
            expected_revision: revision,
        }
    }
}
