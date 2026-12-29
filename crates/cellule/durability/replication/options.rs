// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Modified for Cellule.

//! Immutable production replication policy supplied by the application.

pub use crate::ltx_repl::CompactionConfig;
use std::time::Duration;

// A passive checkpoint restarts the WAL without an image of the database, and
// sparse WAL reads skip the stale frames behind it. This keeps about 2 MiB of
// WAL per busy cell at 4 KiB per page.
pub(crate) const CHECKPOINT_PAGES: u32 = 512;

// A truncation makes writers wait and ends in a boundary image of the whole
// database, so it is only for a WAL that some read kept from restarting. Large
// databases still have the database-size floor.
pub(crate) const DEFAULT_TRUNCATE_PAGES: u32 = 4 * CHECKPOINT_PAGES;

/// Settings captured before any replication task starts. Durations are rounded
/// up to milliseconds, matching the engine's monotonic durability deadlines.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicationOptions {
    /// Bucket upload cadence. Zero disables pacing.
    pub flush_interval: Duration,
    pub durability_timeout: Duration,
    pub compaction: Option<CompactionConfig>,
    /// Deletes a file of a cell's history a minute after a larger file replaced
    /// it. Without this, only the number of files that a restore reads is
    /// bounded, and the bucket keeps every file of the current epoch.
    pub delete_replaced: bool,
    pub sync_concurrency: usize,
    pub restore_concurrency: usize,
    pub hydration_concurrency: usize,
    /// Maximum remembered (cell, epoch) coverage watermarks. Zero disables
    /// caching. Eviction only adds durable-store reads; it never deletes data.
    pub coverage_cache_entries: usize,
    pub log_batch_interval: Duration,
    /// Superseded-epoch GC grace. None disables deletion; Some(ZERO) enables
    /// deletion without a grace period. Live epochs are never deleted by GC.
    pub epoch_gc_grace: Option<Duration>,
    /// Background hydration rate in bytes/second; zero disables hydration.
    pub hydrate_bytes_per_second: u64,
    pub paged_restore: bool,
    pub paged_min_bytes: u64,
    /// The WAL pages after which a non-Queue cell truncates a WAL that passive
    /// checkpoints could not restart. Zero disables truncation. A Queue stream
    /// uses passive checkpoints only, whatever this value is.
    pub truncate_pages: u32,
}

impl Default for ReplicationOptions {
    fn default() -> Self {
        Self {
            flush_interval: Duration::from_secs(2),
            durability_timeout: Duration::from_secs(10),
            compaction: Some(CompactionConfig {
                min_txids: 256,
                min_bytes: 32 << 20,
                concurrency: 2,
            }),
            delete_replaced: true,
            sync_concurrency: 64,
            restore_concurrency: 64,
            hydration_concurrency: 1,
            coverage_cache_entries: 4096,
            log_batch_interval: Duration::from_millis(crate::queue_batching::timing().log_ms),
            epoch_gc_grace: None,
            hydrate_bytes_per_second: 16 << 20,
            paged_restore: true,
            paged_min_bytes: 256 << 20,
            truncate_pages: DEFAULT_TRUNCATE_PAGES,
        }
    }
}

pub(crate) fn duration_ms(duration: Duration) -> u64 {
    duration
        .as_millis()
        .saturating_add(u128::from(
            !duration.subsec_nanos().is_multiple_of(1_000_000),
        ))
        .min(u64::MAX as u128) as u64
}

impl ReplicationOptions {
    /// The same admission width funds the upload windows and bounds the
    /// cells beginning a final durability pass during a preserving stop.
    pub(crate) fn direct_concurrency(&self) -> usize {
        self.sync_concurrency.min(64)
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.durability_timeout.is_zero(),
            "durability_timeout must be positive"
        );
        for (name, limit) in [
            ("sync_concurrency", self.sync_concurrency),
            ("restore_concurrency", self.restore_concurrency),
            ("hydration_concurrency", self.hydration_concurrency),
        ] {
            anyhow::ensure!(
                limit > 0 && limit <= tokio::sync::Semaphore::MAX_PERMITS,
                "{name} must fit a positive semaphore limit"
            );
        }
        anyhow::ensure!(
            self.coverage_cache_entries <= 1_048_576,
            "coverage_cache_entries must not exceed 1048576"
        );
        if let Some(config) = self.compaction {
            anyhow::ensure!(
                config.min_txids >= 2,
                "compaction min_txids must be at least 2"
            );
            anyhow::ensure!(
                config.min_bytes > 0
                    && config.min_bytes <= crate::ltx_repl::COMPACTION_MAX_INPUT_BYTES,
                "compaction min_bytes must be positive and within the supported input bound"
            );
            anyhow::ensure!(
                config.concurrency > 0 && config.concurrency <= tokio::sync::Semaphore::MAX_PERMITS,
                "compaction concurrency must fit a positive semaphore limit"
            );
        }
        Ok(())
    }

    /// Resolve the CLI's environment at construction. Library constructors
    /// take explicit options and never call this adapter.
    pub fn from_env() -> anyhow::Result<Self> {
        let defaults = Self::default();
        let retention = crate::env_vars::optional::<u64>("CELLULE_LTX_RETENTION_SECS")?;
        let mb = |name, default| -> anyhow::Result<u64> {
            crate::env_vars::with_default::<u64>(name, default)?
                .checked_mul(1 << 20)
                .ok_or_else(|| anyhow::anyhow!("{name} exceeds the supported byte range"))
        };
        let options = Self {
            compaction: crate::ltx_repl::compaction_config_from_env()?,
            delete_replaced: crate::env_vars::flag(
                "CELLULE_LTX_DELETE_REPLACED",
                defaults.delete_replaced,
            )?,
            coverage_cache_entries: crate::env_vars::with_default(
                "CELLULE_LTX_COVERAGE_CACHE_ENTRIES",
                defaults.coverage_cache_entries,
            )?,
            flush_interval: Duration::from_millis(crate::env_vars::with_default(
                "CELLULE_LOG_FLUSH_MS",
                2000u64,
            )?),
            durability_timeout: Duration::from_secs(crate::env_vars::positive_or(
                "CELLULE_LTX_DURABILITY_TIMEOUT_SECS",
                10,
            )?),
            epoch_gc_grace: retention.filter(|s| *s > 0).map(Duration::from_secs),
            hydrate_bytes_per_second: mb(
                "CELLULE_LTX_HYDRATE_MBPS",
                defaults.hydrate_bytes_per_second >> 20,
            )?,
            paged_restore: crate::env_vars::flag("CELLULE_LTX_PAGED", defaults.paged_restore)?,
            paged_min_bytes: mb("CELLULE_LTX_PAGED_MIN_MB", defaults.paged_min_bytes >> 20)?,
            truncate_pages: crate::env_vars::with_default(
                "CELLULE_LTX_TRUNCATE_PAGES",
                defaults.truncate_pages,
            )?,
            ..defaults
        };
        options.validate()?;
        Ok(options)
    }
}
