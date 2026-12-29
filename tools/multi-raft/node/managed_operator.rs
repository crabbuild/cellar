// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Disposable operator handoff: each invocation opens the existing S3 roots
//! and private replay stores. The infrastructure controller signs externally.
use super::*;
use cellule::fleet::management::{
    RaftFleetConnection, RaftFleetControl, RaftFleetTransitionRecoverySelection,
};
use cellule::raft::hosting::{FleetGroupArchiveReplayOptions, FleetGroupArchiveVerifier};
use serde::Deserialize;

/// The verification and recovery envelope a managed deployment selects. Voters
/// and the operators that prepare, verify and restore its archives share it.
#[derive(Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum Capacity {
    /// The managed fixture's functional envelope: two groups, four-cell restores.
    #[default]
    Fixture,
    /// The rustfs_disaster layout: one 256-cell group split into four of 64,
    /// a further split of group 0, and sustained open-loop load.
    Cg13,
}

pub(super) fn recovery_pool(capacity: Capacity) -> Result<CellGroupRecoveryPool> {
    // A CG-13 transfer partitions the whole 256-cell first group.
    // Admission accounting, not allocation: the pool must budget roughly one
    // MiB of workspace per cell, so 256 cells need more than the default.
    let (max_cells, max_image_bytes, max_restore_bytes, max_retained_bytes) = match capacity {
        Capacity::Fixture => (4, 1024 * 1024, 4 * 1024 * 1024, None),
        Capacity::Cg13 => (256, 1024 * 1024, 256 * 1024 * 1024, Some(384 * 1024 * 1024)),
    };
    let defaults = CellGroupRecoveryLimits::default();
    Ok(CellGroupRecoveryPool::new(CellGroupRecoveryLimits {
        max_cells,
        max_image_bytes,
        max_restore_bytes,
        max_retained_bytes: max_retained_bytes.unwrap_or(defaults.max_retained_bytes),
        ..defaults
    })?)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ManagedConfig {
    rooted: bool,
    endpoint: String,
    bucket: String,
    prefix: String,
    access: String,
    secret: String,
    bucket_prefix: String,
    connection: RaftFleetConnection,
    principal: String,
    namespace_id: String,
    operation_id: String,
    intent_digest: String,
    selection: Option<RaftFleetTransitionRecoverySelection>,
    fence_public: [u8; 32],
    certificate: Vec<u8>,
}

pub(super) async fn run(domain: &ExecutionDomain, options: &Options) -> Result<()> {
    ensure!(
        matches!(
            options.action.as_str(),
            "managed-challenge" | "managed-fence" | "managed-reopen"
        ),
        "unknown managed operator action"
    );
    let bytes = std::fs::read(&options.config)?;
    ensure!(bytes.len() <= 256 * 1024, "managed config too large");
    let config: ManagedConfig = serde_json::from_slice(&bytes)?;
    ensure!(
        (config.endpoint == "http://rustfs:9000"
            || config.endpoint.starts_with("http://127.0.0.1:"))
            && (config.prefix.starts_with("cellule-cg-dr-")
                || config.prefix.starts_with("cell-groups/")),
        "isolated RustFS run required"
    );
    ensure!(
        config.connection.namespaces.len() == 1
            && config.connection.namespaces[0].namespace_id == config.namespace_id
            && (config.connection.namespaces[0].image_storage == RaftImageStorage::Extents)
                == config.rooted,
        "exact namespace and image mode required"
    );
    let bucket = super::managed_store::open(
        &config.endpoint,
        &config.bucket,
        &config.prefix,
        &config.access,
        &config.secret,
        &config.bucket_prefix,
    )?;
    let control = RaftFleetControl::connect(domain, bucket, config.connection, bounds().timeout)
        .await?
        .with_transition_preparer(
            verifier(
                domain,
                options.data.clone(),
                config.rooted,
                Capacity::Fixture,
            )
            .await?,
            CellGroupRecoveryPool::new(Default::default())?,
        );
    if options.action == "managed-challenge" {
        let intent = control
            .reopen_transition_recovery_intent(
                &config.principal,
                &config.namespace_id,
                &config.operation_id,
                bounds().timeout,
            )
            .await?
            .context("retained recovery intent")?;
        ensure!(
            hex::encode(intent.digest()) == config.intent_digest,
            "different recovery intent"
        );
        let (selection, challenge) = control
            .transition_recovery_challenge(
                &config.principal,
                &config.namespace_id,
                &intent,
                bounds().timeout,
            )
            .await?;
        return output(
            json!({"selection":selection,"challenge":serde_json::from_slice::<Value>(&challenge)?}),
        );
    }
    let selection = config.selection.context("retained recovery selection")?;
    ensure!(
        selection.namespace_id == config.namespace_id
            && selection.operation_id == config.operation_id
            && selection.intent_digest == config.intent_digest,
        "different retained recovery selection"
    );
    let authority = CellGroupPermanentFenceAuthority::new(config.fence_public)?;
    let fenced = if options.action == "managed-fence" {
        control
            .fence_selected_transition_recovery(
                &config.principal,
                &selection,
                &authority.with_certificate(config.certificate)?,
                bounds().timeout,
            )
            .await?
    } else {
        ensure!(
            config.certificate.is_empty(),
            "read-only reopen uses the pinned public key"
        );
        control
            .reopen_fenced_transition_recovery(
                &config.principal,
                &selection,
                &authority,
                bounds().timeout,
            )
            .await?
    };
    output(
        json!({"selection":selection,"fence_digest":hex::encode(fenced.request().digest()),
        "receipt_digest":hex::encode(fenced.receipt_digest()),"ranges":fenced.archives().len()}),
    )
}

pub(super) async fn verifier(
    domain: &ExecutionDomain,
    directory: PathBuf,
    rooted: bool,
    capacity: Capacity,
) -> Result<FleetGroupArchiveVerifier> {
    let base = directory.clone();
    let images = domain
        .blocking(move || physical::Physical::open(&base, rooted).map(|physical| physical.images))?
        .await??;
    // A CG-13 stable recovery verifies up to five sources at once, and its
    // first split verifies the whole 256-cell group. Every verified source
    // keeps one checkpoint receiver, of up to 32 MiB, and one tail replay
    // admission, of about 254 MiB at 256 cells, until its intent is staged.
    // These are admission budgets, not allocations.
    let (sources, cells, bytes, replay) = match capacity {
        Capacity::Fixture => (
            2,
            32,
            32 * 1024 * 1024,
            2 * CellGroupArchiveTailLimits::default().max_retained_bytes,
        ),
        Capacity::Cg13 => (8, 256, 256 * 1024 * 1024, 8 * 320 * 1024 * 1024),
    };
    let tails = CellGroupArchiveTailLimits {
        max_operations: sources,
        max_retained_bytes: replay,
        max_cells: CellGroupArchiveTailLimits::default().max_cells.max(cells),
        ..Default::default()
    };
    Ok(FleetGroupArchiveVerifier::new(
        CellGroupArchivePool::new(Default::default())?,
        CellGroupArchiveTailPool::new(tails)?,
        CellGroupCheckpointPool::new(CellGroupCheckpointLimits {
            max_sources: sources,
            max_retained_bytes: bytes,
            max_cells: cells,
            max_transfer_bytes: bytes as u64,
            max_chunk_bytes: 4093,
        })?,
        physical::scratch(8)?,
        FleetGroupArchiveReplayOptions {
            directory,
            filesystem: Arc::new(DirectFileSystem),
            materialized: (!rooted).then(|| images.clone()),
            extents: rooted.then_some(images),
            manifest: ManifestLimits {
                max_cells: cells,
                max_depth: 16,
            },
            entries: Default::default(),
            max_pages: 1024,
            max_page_bytes: 16 * 1024 * 1024,
            max_retained_roots: 16,
            max_effect_rows: 100,
        },
    )?)
}
