// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Public SDK observations retain fresh quorum without publishing a receipt.
use super::*;
use cellule::raft::hosting::RaftCellsOperator;

pub(super) async fn qualify(cluster: &mut ManagedCluster, group: GroupHistory) -> Result<()> {
    public_ok(cluster, 2, "SeedListPages").await?;
    let leader = managed_fixture::leader(&cluster.hosts, group).await?;
    let handle = RaftCellsOperator::new(&cluster.hosts[leader]).group(group)?;
    let before = handle.replication_status(TIMEOUT).await?;
    let committed = handle.status().await?.committed;
    for node in 0..3 {
        public_ok(cluster, node, "Read").await?;
        public_ok(cluster, node, "ListPages").await?;
    }
    let after_reads = handle.status().await?.committed;
    let after = handle.replication_status(TIMEOUT).await?;
    // A real public mutation must still traverse the same group and advance it.
    public_ok(cluster, 2, "Write").await?;
    let after_write = handle.status().await?.committed;
    ensure!(
        before.term == after.term && before.membership_revision == after.membership_revision,
        "inline KV read comparison changed leadership or membership"
    );
    ensure!(
        after_write > after_reads,
        "public KV write did not advance the group"
    );
    eprintln!(
        "inline KV read publication: before={committed:?} after_reads={after_reads:?} after_write={after_write:?}"
    );
    ensure!(
        after_reads == committed,
        "inline KV reads appended mutations"
    );

    // A stateful source's eligible reads take the same pure query. Its writes,
    // and every read the callback declines, keep their journaled commands.
    let mut source = StatefulSource::enroll(cluster, "inline-source", 0x61).await?;
    // The first call may still discover the target on its command path.
    source.ok(cluster, "Read").await?;
    let committed = handle.status().await?.committed;
    for method in ["Read", "List", "ListPages", "ReadMetadata"] {
        source.ok(cluster, method).await?;
    }
    ensure!(
        handle.status().await?.committed == committed,
        "stateful KV reads appended mutations"
    );
    source.ok(cluster, "WriteRead").await?;
    public_ok(cluster, 0, "Boundary").await?;
    public_ok(cluster, 0, "Large").await?;
    // Enrolled but never opened: no schema exists for the callback to read.
    cluster.hosts[leader]
        .cell(CellHistory {
            cluster: group.cluster,
            namespace: group.namespace,
            cell: CellId::new(cellule::engine_api::kv_cell_scope("shared/other-cache", 0))?,
            incarnation: IncarnationId::new([0x62; 16])?,
        })?
        .enroll(
            CellEnrollmentRequest {
                creation: ProposalId::new([0x62; 16])?,
                durability: Durability::Quorum,
            },
            TIMEOUT,
        )
        .await
        .context("enroll the cold KV namespace")?;
    for method in ["ReadBoundary", "ReadLarge", "ReadColdSide"] {
        let committed = handle.status().await?.committed;
        source.ok(cluster, method).await?;
        ensure!(
            handle.status().await?.committed > committed,
            "stateful KV {method} did not keep its command"
        );
    }
    let committed = handle.status().await?.committed;
    source.ok(cluster, "ReadColdSide").await?;
    ensure!(
        handle.status().await?.committed == committed,
        "stateful KV read of the initialized namespace appended mutations"
    );

    let stopped = cluster.nodes.split_off(1);
    managed_fixture::close_group_nodes_with_groups(stopped, &cluster.hosts[1..], 2).await?;
    cluster.hosts.truncate(1);
    for method in ["Read", "ListPages"] {
        let (status, _) = public(cluster, 0, method).await?;
        ensure!(
            status == 503,
            "inline KV {method} escaped missing fresh quorum: {status}"
        );
    }
    Ok(())
}

struct ArchiveOutage(Arc<catalog_fault::Store>);

impl Drop for ArchiveOutage {
    fn drop(&mut self) {
        self.0
            .deny_group_archive_writes
            .store(false, Ordering::Release);
    }
}

pub(super) async fn qualify_boundaries(
    cluster: &mut ManagedCluster,
    group: GroupHistory,
) -> Result<()> {
    let leader = managed_fixture::leader(&cluster.hosts, group).await?;
    let owner = cluster.hosts[leader].clone();
    let handle = RaftCellsOperator::new(&owner).group(group)?;
    let history = owner
        .resolve_cell_history(
            group.cluster,
            group.namespace,
            CellId::new(cellule::engine_api::kv_cell_scope(NAMESPACE, 0))?,
            QueryOptions {
                timeout: TIMEOUT,
                ..Default::default()
            },
        )
        .await?
        .context("initialized S3 KV history")?;
    let cell = owner.cell(history)?;
    let committed = handle.status().await?.committed;
    for node in 0..3 {
        public_ok(cluster, node, "Read").await?;
        public_ok(cluster, node, "List").await?;
    }
    ensure!(
        handle.status().await?.committed == committed,
        "S3 KV reads appended mutations"
    );
    let mut source = StatefulSource::enroll(cluster, "s3-source", 0x63).await?;
    // The first call may still discover the target on its command path.
    source.ok(cluster, "Read").await?;
    let warmed = handle.status().await?.committed;
    for method in ["Read", "List"] {
        source.ok(cluster, method).await?;
    }
    ensure!(
        handle.status().await?.committed == warmed,
        "stateful S3 KV reads appended mutations"
    );
    for (id, operation) in [
        (241, "__cellule_kv_inline_read"),
        (244, "__cellule_kv_inline_list"),
    ] {
        let stale = cell
            .query(
                ProposalId::new([id; 16])?,
                &cell.contract(operation)?,
                vec![],
                QueryOptions {
                    consistency: QueryConsistency::Stale,
                    timeout: TIMEOUT,
                    ..Default::default()
                },
            )
            .await;
        ensure!(
            stale.is_err_and(|error| error.to_string().contains("KV inline read consistency")),
            "{operation} did not refuse stale consistency before decoding"
        );
    }
    let sequence = cell.contract("__sqlIngressSequence")?;
    let before = cell
        .query(
            ProposalId::new([242; 16])?,
            &sequence,
            0_u64.to_be_bytes().to_vec(),
            QueryOptions {
                timeout: TIMEOUT,
                ..Default::default()
            },
        )
        .await?;
    let store = cluster.fixtures[0].store.clone();
    let denied = store.denied_group_archive_writes.load(Ordering::Acquire);
    store
        .deny_group_archive_writes
        .store(true, Ordering::Release);
    let outage = ArchiveOutage(store.clone());
    // Keep the ambiguous write's original identity. No mutation is reissued.
    let (status, body) = public(cluster, 0, "Write").await?;
    eprintln!(
        "CELLULE_KV_ARCHIVE_OUTAGE_RESPONSE {}",
        json!({"status":status,"body":body})
    );
    ensure!(
        status == 503,
        "S3 KV write escaped the actual archive outage: {status}"
    );
    let after = cell
        .query(
            ProposalId::new([243; 16])?,
            &sequence,
            0_u64.to_be_bytes().to_vec(),
            QueryOptions {
                timeout: TIMEOUT,
                ..Default::default()
            },
        )
        .await?;
    ensure!(
        after.version.sequence > before.version.sequence
            && handle.status().await?.committed > committed
            && store.denied_group_archive_writes.load(Ordering::Acquire) > denied,
        "archive outage did not cover a newly applied KV mutation"
    );
    let committed = handle.status().await?.committed;
    // The independent metadata query above succeeds at Quorum. Business reads
    // of this S3 namespace still require the selected image's archive proof.
    for node in 0..3 {
        for method in ["Read", "List"] {
            let (status, _) = public(cluster, node, method).await?;
            ensure!(
                status == 503,
                "S3 KV {method} bypassed missing coverage: {status}"
            );
        }
    }
    // A stateful refusal is the read's own error, never its journaled command:
    // the read's deadline expires without the selected image's archive proof,
    // and the source command definitely did not commit.
    for method in ["Read", "List"] {
        let error = source
            .call(cluster, method)
            .await
            .err()
            .with_context(|| format!("stateful S3 KV {method} bypassed missing coverage"))?;
        ensure!(
            error
                .downcast_ref::<Arc<CellCommandError>>()
                .is_some_and(|error| matches!(
                    dispatch_fault(error.cause.as_ref()),
                    Some(DispatchFault::Execution(ExecutionError::Storage(cause)))
                        if cause.chain().any(|cause| {
                            cause.downcast_ref::<RuntimeError>() == Some(&RuntimeError::DeadlineExceeded)
                        })
                )),
            "stateful S3 KV {method} was not refused for missing coverage: {error:#}"
        );
    }
    ensure!(
        handle.status().await?.committed == committed,
        "S3 KV refusals appended mutations"
    );
    drop(outage);
    for node in 0..3 {
        public_ok(cluster, node, "Read").await?;
        public_ok(cluster, node, "List").await?;
    }
    for method in ["Read", "List"] {
        source.ok(cluster, method).await?;
    }
    named_service::restart(cluster).await?;
    managed_fixture::leader(&cluster.hosts, group).await?;
    for node in 0..3 {
        public_ok(cluster, node, "Read").await?;
        public_ok(cluster, node, "List").await?;
    }
    let stopped = cluster.nodes.split_off(1);
    managed_fixture::close_group_nodes_with_groups(stopped, &cluster.hosts[1..], 2).await?;
    cluster.hosts.truncate(1);
    for method in ["Read", "List"] {
        let (status, _) = public(cluster, 0, method).await?;
        ensure!(
            status == 503,
            "S3 KV {method} escaped missing quorum: {status}"
        );
    }
    Ok(())
}
