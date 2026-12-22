// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Explicit node-wide banks. Producer/job/batch settings are upper ceilings;
//! the shared archive scheduler currently processes one physical group at a time.
use super::*;
use cellar::raft::hosting::{
    CellGroupArchiveLimits, CellGroupArchiveTailLimits, CellGroupArchiveUploadLimits,
    CellGroupCheckpointLimits, CellGroupCheckpointPolicy, CellGroupControllerLimits,
    CellGroupHostLimits, CellGroupNodeArchiveOptions, CellGroupNodeLimits,
    CellGroupProvisionLimits, CellSqlLimits, DirectoryLimits, GroupEntryLimits, ManifestLimits,
    RaftExtentOptions,
};

/// One background archive job can run beside one that serves S3 requests. Each
/// holds a checkpoint source through its object reads and writes.
const ARCHIVE_LANES: usize = 2;

/// Pin the reference workload's encoded delta ceiling before deriving any
/// bank. A large delta must fail encoding even when its request body is tiny.
pub fn small_delta(host: &mut RaftHostOptions) -> Result<()> {
    const LIMIT: usize = 1024 * 1024;
    ensure!(
        host.max_input_bytes <= LIMIT && LIMIT <= host.execution.envelope.max_payload_bytes,
        "incompatible reference workload input or envelope"
    );
    host.execution.envelope.max_payload_bytes = LIMIT;
    host.archive.limits.envelope = host.execution.envelope;
    Ok(())
}

pub fn shared(
    host: &RaftHostOptions,
    groups: usize,
    occupancy: usize,
) -> Result<CellGroupNodeLimits> {
    let capacity = host.max_groups;
    let sources = host
        .archive
        .max_producers
        .min(host.archive.max_blocking_jobs)
        .min(capacity);
    ensure!(sources > 0, "empty checkpoint producer bank");
    Ok(CellGroupNodeLimits {
        payloads: None,
        namespaces: CellGroupHostLimits {
            max_namespaces: 1,
            namespace_bytes: 256 * 1024 * 1024,
        },
        controller: CellGroupControllerLimits {
            max_groups: capacity,
            // Physical apply is bounded blocking work admitted by the SQL
            // pool's apply bank, not a SQL worker thread, so every group a node
            // holds may apply in parallel. One group's syncs then overlap
            // another's instead of waiting behind the SQL worker count.
            max_parallel_apply: capacity,
            retry_interval_ms: host.poll_ms,
            max_commands: host.max_requests,
            max_command_bytes: host.max_pending_bytes,
            max_callbacks: 2,
            checkpoints: (host.checkpoint_entries > 0).then_some(CellGroupCheckpointPolicy {
                interval_entries: host.checkpoint_entries,
                max_parallel: sources,
            }),
        },
        sql: CellSqlLimits {
            workers: host.blocking_workers,
            queue_per_worker: host.worker_queue,
            max_pending_cells: host.max_requests,
            group_pending_cells: host.max_requests.min(occupancy),
            node_bytes: 512 * 1024 * 1024,
            group_bytes: 256 * 1024 * 1024,
        },
        provisioning: CellGroupProvisionLimits {
            max_preparations: sources,
            max_preparation_bytes: 512 * 1024 * 1024,
            max_parallel_preparations: sources,
            max_waiters: host.max_requests,
            peer_revision: 1,
        },
        directory: DirectoryLimits {
            max_groups: u32::try_from(groups)?,
            ..Default::default()
        },
        dispatch: CellDispatchLimits {
            max_cached_routes: 1024,
            route_cache_bytes: 1024 * 1024,
            max_invocations: host.max_requests,
            retained_bytes: host.max_pending_bytes,
            max_input_bytes: host.max_input_bytes,
        },
        manifest: ManifestLimits {
            max_cells: u32::try_from(occupancy)?,
            max_depth: 32,
        },
        entries: GroupEntryLimits {
            envelope: host.execution.envelope,
            ..Default::default()
        },
        manifest_pages: 32_768,
        manifest_bytes: 64 * 1024 * 1024,
        retained_roots: 16,
        max_effect_rows: 1024,
        // Local checkpoints need sources beside the archive jobs, and every
        // replica keeps a cut while the archive works through the others.
        checkpoints: Some(
            CellGroupCheckpointLimits {
                max_sources: ARCHIVE_LANES + sources,
                max_retained_bytes: 32 * 1024 * 1024,
                max_cells: u32::try_from(occupancy)?,
                max_transfer_bytes: 256 * 1024 * 1024,
                max_chunk_bytes: 64 * 1024,
            }
            .fit_waiting_cuts(capacity)
            .context("checkpoint pool for waiting cuts")?,
        ),
        archive: Some(CellGroupNodeArchiveOptions {
            io: CellGroupArchiveLimits {
                background_interval_ms: 2_000,
                ..CellGroupArchiveLimits::default()
            },
            uploads: CellGroupArchiveUploadLimits::default(),
            tails: tail_limits(host, occupancy)?,
        }),
    })
}

/// Disk set aside for each parked writer. It charges the bytes its files hold,
/// and a writer that finds this shared bank full closes instead of parking.
const PARKED_WRITER_BYTES: u64 = 16 * 1024 * 1024;

/// Back one shared live-image bank, complete workspaces for active writers and
/// the files of parked ones. The generic 64-GiB extent default is not a lab
/// disk reservation.
pub fn extents(host: &RaftHostOptions) -> Result<RaftExtentOptions> {
    use cellar::raft::verification::RootPrivateOptions;
    let workspace = RootPrivateOptions::workspace_bounds(host.execution)?.reservation()?;
    let active_workspaces = host.blocking_workers.saturating_mul(4).max(16);
    let total_workspaces = host
        .warm_writers
        .saturating_add(active_workspaces)
        .min(1024);
    let parked = PARKED_WRITER_BYTES * (total_workspaces - active_workspaces) as u64;
    let mut options = RaftExtentOptions::default();
    options.inventory.max_workspaces = options.inventory.max_workspaces.max(total_workspaces);
    options.inventory.max_roots = options.inventory.max_roots.max(16_384);
    options.inventory.max_objects = options.inventory.max_objects.max(32_768);
    options.inventory.max_bytes = workspace
        .checked_mul(active_workspaces as u64)
        .and_then(|n| n.checked_add(parked))
        .and_then(|n| n.checked_add(host.images.max_bytes))
        .and_then(|n| n.checked_add(4 * host.execution.max_image_bytes))
        .context("shared extent inventory reservation")?;
    options.cache_scratch.max_files = options
        .cache_scratch
        .max_files
        .max(active_workspaces.saturating_mul(8).min(512));
    Ok(options)
}

pub fn retention(log: &mut ReplicaLogOptions, requested_bytes: u64) -> Result<()> {
    // The requested unarchived ceiling also bounds all retained entry debt.
    // Shared ledger ceilings can be tighter; never silently enlarge either.
    let limits = &mut log.cell_group_retention;
    limits.node.bytes = limits.node.bytes.min(usize::try_from(requested_bytes)?);
    limits.group.bytes = limits.group.bytes.min(limits.node.bytes);
    limits.progress_node.bytes = limits.progress_node.bytes.min(limits.node.bytes / 8);
    limits.progress_group.bytes = limits.progress_group.bytes.min(limits.group.bytes / 8);
    Ok(())
}

/// Keep the existing 512 MiB replay bank. Wider groups reserve more manifest
/// metadata, so archive smaller tails rather than increasing node memory.
/// The apply charge follows both configured image backends, including their
/// one-extent scratch buffer, instead of reserving an unrelated 128 MiB.
fn tail_limits(host: &RaftHostOptions, occupancy: usize) -> Result<CellGroupArchiveTailLimits> {
    use cellar::raft::verification::cell_groups::CellGroupArchiveTailPool;
    let decoded = host
        .images
        .apply
        .max_total_decoded_bytes
        .max(host.execution.envelope.max_decoded_bytes);
    let mut limits = CellGroupArchiveTailLimits {
        max_cells: u32::try_from(occupancy)?,
        max_apply_bytes: usize::try_from(decoded)?
            .checked_add(4 * 1024 * 1024)
            .context("archive apply workspace")?,
        ..Default::default()
    };
    while CellGroupArchiveTailPool::new(limits).is_err() {
        limits.max_tail_bytes /= 2;
        ensure!(
            limits.max_tail_bytes >= 128 * 1024,
            "archive replay cannot fit the fixed node bank"
        );
    }
    Ok(limits)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn small_delta_keeps_execution_replay_and_entries_in_sync() -> Result<()> {
        let mut host = RaftHostOptions::default();
        let original = shared(&host, 50, 20)?;
        let image_bytes = host.execution.max_image_bytes;
        small_delta(&mut host)?;
        host.extents = Some(extents(&host)?);
        let limits = shared(&host, 50, 20)?;
        assert_eq!(limits.entries.envelope.max_payload_bytes, 1024 * 1024);
        assert_eq!(limits.entries.envelope, host.execution.envelope);
        assert_eq!(host.archive.limits.envelope, host.execution.envelope);
        assert_eq!(image_bytes, host.execution.max_image_bytes);
        assert_eq!(limits.sql.node_bytes, original.sql.node_bytes);
        assert_eq!(limits.sql.group_bytes, original.sql.group_bytes);
        host.max_input_bytes += 1;
        assert!(small_delta(&mut host).is_err());
        Ok(())
    }

    #[test]
    fn every_replica_keeps_a_checkpoint_while_others_are_archived() -> Result<()> {
        let mut host = RaftHostOptions {
            checkpoint_entries: 256,
            ..Default::default()
        };
        // Replicas per node and cells per group of both qualification targets
        // and of the five-node EC2 density run.
        for (replicas, occupancy) in [(50, 20), (100, 100), (41, 1_000)] {
            host.max_groups = replicas;
            let limits = shared(&host, replicas, occupancy)?;
            let policy = limits.controller.checkpoints.context("policy")?;
            let pool = limits.checkpoints.context("pool")?;
            assert_eq!(pool.max_sources, ARCHIVE_LANES + policy.max_parallel);
            let fitted = pool.fit_waiting_cuts(replicas)?;
            assert_eq!(pool.max_retained_bytes, fitted.max_retained_bytes);
        }
        Ok(())
    }

    #[test]
    fn every_supported_occupancy_fits_the_original_replay_bank() -> Result<()> {
        let host = RaftHostOptions::default();
        for occupancy in 1..=crate::raft_groups::MAX_OCCUPANCY {
            let limits = tail_limits(&host, occupancy)?;
            assert_eq!(limits.max_cells, occupancy as u32);
            assert_eq!(limits.max_retained_bytes, 512 * 1024 * 1024);
            assert!(limits.max_tail_bytes <= CellGroupArchiveTailLimits::default().max_tail_bytes);
            assert!(limits.max_tail_bytes >= 128 * 1024);
        }
        Ok(())
    }
}
