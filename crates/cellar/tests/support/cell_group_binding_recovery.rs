// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Recovery settles the original parent receipt without replaying the callback.
use super::*;
use cellar::raft::hosting::RaftCellsOperator;
use cellar::raft::verification::cell_groups::{cell_image_history_digest, CellImageCommitment};
use sha2::{Digest, Sha256};

#[derive(Clone, Copy, PartialEq, Eq)]
enum RecoveryCut {
    Restart,
    StopLeader,
}

pub(super) async fn interrupted(
    cell: &RaftCellHandle,
    contract: &OperationContract,
    input: Vec<u8>,
    original: CommandOptions,
) -> Result<()> {
    let request = CellReceiptRequest {
        id: original.id,
        contract: contract.clone(),
        input,
        durability: original.durability,
    };
    let settled = interrupted_receipt(cell, &request).await?;
    let error = cell
        .command(contract, request.input, original)
        .await
        .err()
        .context("an interrupted parent returned business output")?;
    ensure!(!error.ambiguous && error.cause.refusal() == Some(&settled));
    Ok(())
}

pub(super) async fn interrupted_receipt(
    cell: &RaftCellHandle,
    request: &CellReceiptRequest,
) -> Result<CommandFailure> {
    let until = cellar::asyncrt::mono_ms() + 60_000;
    loop {
        let error = cell
            .receipt(request.clone(), TIMEOUT)
            .await
            .err()
            .context("an interrupted invocation returned a successful receipt")?;
        if let Some(
            failure @ CommandFailure::Interrupted {
                command,
                checkpoints,
            },
        ) = error.refusal()
        {
            ensure!(*command == request.id && *checkpoints > 0);
            return Ok(failure.clone());
        }
        ensure!(
            matches!(
                error.as_ref(),
                CellDispatchError::Execution(ExecutionError::Uncertain)
            ) || matches!(
                error.refusal(),
                Some(CommandFailure::Unavailable | CommandFailure::ArchiveUnavailable { .. })
            ),
            "unexpected error observing original receipt: {error}"
        );
        ensure!(
            cellar::asyncrt::mono_ms() < until,
            "original receipt did not settle"
        );
        cellar::asyncrt::sleep(Duration::from_millis(200)).await;
    }
}

pub async fn run(
    rooted: bool,
    durability: Durability,
    store: Arc<catalog_fault::Store>,
) -> Result<()> {
    run_case(rooted, durability, store, None, RecoveryCut::Restart).await
}

pub(super) async fn qualify_at_capacity() -> Result<()> {
    run_case(
        false,
        Durability::Quorum,
        Arc::new(catalog_fault::Store::default()),
        Some(bindings::RecoveryCapacity {
            retained_receipts: 12,
            clients: 3,
            image_bytes: None,
            minimum: Durability::Quorum,
        }),
        RecoveryCut::Restart,
    )
    .await
}

pub(super) async fn qualify_at_capacity_on_rustfs(durability: Durability) -> Result<()> {
    qualify_limits_on_rustfs(
        false,
        durability,
        Durability::Quorum,
        None,
        RecoveryCut::Restart,
    )
    .await
}

pub(super) async fn qualify_at_full_image_on_rustfs(durability: Durability) -> Result<()> {
    qualify_limits_on_rustfs(
        false,
        durability,
        Durability::Quorum,
        Some(128 * 1024),
        RecoveryCut::Restart,
    )
    .await
}

pub(super) async fn qualify_full_image_after_leader_stop(durability: Durability) -> Result<()> {
    qualify_limits_on_rustfs(
        false,
        durability,
        Durability::Quorum,
        Some(128 * 1024),
        RecoveryCut::StopLeader,
    )
    .await
}

pub(super) async fn qualify_s3_target_full_image_after_leader_stop(rooted: bool) -> Result<()> {
    qualify_limits_on_rustfs(
        rooted,
        Durability::S3,
        Durability::S3,
        Some(128 * 1024),
        RecoveryCut::StopLeader,
    )
    .await
}

async fn qualify_limits_on_rustfs(
    rooted: bool,
    durability: Durability,
    minimum: Durability,
    image_bytes: Option<u64>,
    cut: RecoveryCut,
) -> Result<()> {
    if let Ok(filter) = tracing_subscriber::EnvFilter::try_from_default_env() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_test_writer()
            .try_init();
    }
    let case = match (durability, cut, image_bytes.is_some()) {
        (Durability::S3, RecoveryCut::StopLeader, true) if minimum == Durability::S3 => {
            "binding-image-leader-stop-s3-target"
        }
        (Durability::Quorum, RecoveryCut::StopLeader, _) => "binding-image-leader-stop-quorum",
        (Durability::S3, RecoveryCut::StopLeader, _) => "binding-image-leader-stop-s3",
        (Durability::Quorum, RecoveryCut::Restart, false) => "binding-capacity-quorum",
        (Durability::S3, RecoveryCut::Restart, false) => "binding-capacity-s3",
        (Durability::Quorum, RecoveryCut::Restart, true) => "binding-image-capacity-quorum",
        (Durability::S3, RecoveryCut::Restart, true) => "binding-image-capacity-s3",
    };
    run_case(
        rooted,
        durability,
        Arc::new(catalog_fault::Store::around(rustfs::store(case, rooted)?)),
        Some(bindings::RecoveryCapacity {
            retained_receipts: 12,
            clients: 3,
            image_bytes,
            minimum,
        }),
        cut,
    )
    .await
}

async fn run_case(
    rooted: bool,
    durability: Durability,
    store: Arc<catalog_fault::Store>,
    capacity: Option<bindings::RecoveryCapacity>,
    cut: RecoveryCut,
) -> Result<()> {
    if capacity.is_some() {
        let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
            tracing_subscriber::EnvFilter::new("warn,cellar::raft::binding=debug")
        });
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_test_writer()
            .try_init();
    }
    let checkpoint = Arc::new(Notify::new());
    let mut cluster = Box::pin(bindings::start_with_recovery_observer(
        rooted,
        store,
        checkpoint.clone(),
        None,
        capacity,
    ))
    .await?;
    let domain = cluster.fixtures[0].domain.clone();
    let work = domain
        .run(async {
            let group = cluster.history;
            let leader = managed_fixture::leader(&cluster.hosts, group).await?;
            let source = cluster.hosts[leader].cell(CellHistory {
                cluster: group.cluster,
                namespace: group.namespace,
                cell: bindings::identity("source")?,
                incarnation: IncarnationId::new([119; 16])?,
            })?;
            source
                .enroll(
                    CellEnrollmentRequest {
                        creation: ProposalId::new([120; 16])?,
                        durability,
                    },
                    TIMEOUT,
                )
                .await?;
            let pressure = match capacity {
                Some(capacity) => {
                    ensure!(
                        cluster.directory.namespace_config().minimum_durability == capacity.minimum,
                        "running group has the wrong durable namespace minimum"
                    );
                    Some(preload_target(&cluster, leader, durability, capacity).await?)
                }
                None => None,
            };
            let before_stop = if cut == RecoveryCut::StopLeader {
                let old = RaftCellsOperator::new(&cluster.hosts[leader])
                    .group(group)?
                    .quorum_membership(TIMEOUT)
                    .await?;
                ensure!(old.status().leader == Some(old.replica().member.get()));
                ensure!(
                    old.replica().node_identity()
                        == RaftCellsOperator::new(&cluster.hosts[leader]).identity()
                );
                ensure!(old.configuration().voters == [1, 2, 3]);
                let survivors = cluster
                    .hosts
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| *index != leader)
                    .map(|(index, host)| {
                        (index as u64 + 1, RaftCellsOperator::new(host).identity())
                    })
                    .collect::<Vec<_>>();
                Some((old.barrier().term, old.membership().revision(), survivors))
            } else {
                None
            };
            let original = bindings::options(1, durability)?;
            ensure!(original.timeout == TIMEOUT);
            let original_call = source
                .command(
                    &source.contract("Abandon")?,
                    b"{}".to_vec(),
                    original.clone(),
                )
                .boxed();
            let source_history = source.history().clone();
            let image_bytes = capacity.and_then(|limits| limits.image_bytes);
            let original_result = if image_bytes.is_some() && cut == RecoveryCut::Restart {
                let result = original_call.await;
                ensure!(
                    checkpoint.notified().now_or_never().is_some(),
                    "target did not publish its full image and attempt the result: {result:?}"
                );
                result
            } else {
                let original_call = cellar::asyncrt::timeout(TIMEOUT, async {
                    match futures_util::future::select(checkpoint.notified().boxed(), original_call)
                        .await
                    {
                        futures_util::future::Either::Left(((), call)) => Ok(call),
                        futures_util::future::Either::Right((result, _)) => {
                            anyhow::bail!(
                                "binding returned before its target recovery cut: {result:?}"
                            )
                        }
                    }
                })
                .await
                .context("target recovery cut within the original deadline")??;
                if capacity.is_some() && image_bytes.is_none() {
                    let admission = RaftCellsOperator::new(&cluster.hosts[leader])
                        .resource_usage()
                        .host
                        .controller;
                    ensure!(
                        admission.ordinary.items == 2 && admission.ordinary.max_items == 2,
                        "the parent and held child must fill ordinary admission: {:?}",
                        admission.ordinary,
                    );
                }
                if let Some((term, _, _)) = &before_stop {
                    let current = RaftCellsOperator::new(&cluster.hosts[leader])
                        .group(group)?
                        .status()
                        .await?;
                    ensure!(
                        current.ready
                            && current.term == *term
                            && current.leader == Some(leader as u64 + 1),
                        "the selected voter lost leadership before the shutdown cut"
                    );
                }
                // Poll the public waiter while shutdown joins admitted work.
                let (stopped, result) = futures_util::future::join(
                    async {
                        match cut {
                            RecoveryCut::Restart => Box::pin(bindings::restart(&mut cluster)).await,
                            RecoveryCut::StopLeader => stop_leader(&mut cluster, leader).await,
                        }
                    },
                    original_call,
                )
                .await;
                stopped?;
                result
            };
            let error = original_result
                .err()
                .context("interrupted call cannot complete")?;
            ensure!(
                error.ambiguous,
                "source intent must have committed: {error}"
            );
            drop(source);
            if image_bytes.is_some() && cut == RecoveryCut::Restart {
                bindings::restart(&mut cluster).await?;
            }
            let (leader, former_term) = match before_stop {
                Some((term, revision, survivors)) => {
                    ensure!(cluster.nodes.len() == 2 && cluster.hosts.len() == 2);
                    ensure!(cluster
                        .hosts
                        .iter()
                        .map(|cells| RaftCellsOperator::new(cells).identity())
                        .eq(survivors.iter().map(|(_, identity)| *identity)));
                    ensure!(cluster
                        .hosts
                        .iter()
                        .all(|host| !RaftCellsOperator::new(host).is_closed()));
                    let members = survivors
                        .iter()
                        .map(|(member, _)| *member)
                        .collect::<Vec<_>>();
                    let leader =
                        managed_fixture::movement::current_leader(&cluster.hosts, &members, group)
                            .await?;
                    let observed = RaftCellsOperator::new(&cluster.hosts[leader])
                        .group(group)?
                        .quorum_membership(TIMEOUT)
                        .await?;
                    ensure!(
                        observed.barrier().term > term
                            && observed.status().leader == Some(members[leader])
                            && observed.replica().member.get() == members[leader]
                            && observed.replica().node_identity() == survivors[leader].1
                            && observed.membership().revision() == revision
                            && observed.configuration().voters == [1, 2, 3],
                        "the original surviving voters did not prove a fresh term"
                    );
                    (leader, Some(term))
                }
                None => (managed_fixture::leader(&cluster.hosts, group).await?, None),
            };
            let source = cluster.hosts[leader].cell(source_history.clone())?;
            let target_history = cluster.hosts[leader]
                .resolve_cell_history(
                    group.cluster,
                    group.namespace,
                    bindings::identity("held-target")?,
                    QueryOptions::default(),
                )
                .await?
                .context("interrupted binding enrolled its exact target")?;
            let target = cluster.hosts[leader].cell(target_history.clone())?;
            let value = target
                .query(
                    ProposalId::new([130; 16])?,
                    &target.contract("Get")?,
                    vec![],
                    QueryOptions::default(),
                )
                .await?;
            ensure!(
                value.result == b"1",
                "target checkpoint committed before the lost response"
            );
            if let Some((last, expected_result)) = pressure {
                interrupted(
                    &source,
                    &source.contract("Abandon")?,
                    b"{}".to_vec(),
                    original,
                )
                .await?;
                if let Some(term) = former_term {
                    let settled = source
                        .query(
                            ProposalId::new([137; 16])?,
                            &source.contract("Get")?,
                            vec![],
                            QueryOptions::default(),
                        )
                        .await?;
                    ensure!(
                        settled.result == b"0" && settled.witness.position.term > term,
                        "parent settlement must commit in the surviving quorum"
                    );
                    ensure!(
                        matches!(
                            settled.version.image.commitment,
                            CellImageCommitment::Extents { .. }
                        ) == rooted,
                        "parent receipt settled under a different image profile"
                    );
                }
                let probe = source
                    .command(
                        &source.contract("RecoveryProbe")?,
                        b"{}".to_vec(),
                        bindings::options(2, durability)?,
                    )
                    .await?;
                ensure!(
                    probe.result == b"true",
                    "settlement left a source obligation"
                );
                ensure!(
                    probe.durability >= durability,
                    "missing source durability proof"
                );
                if let Some(image_bytes) = image_bytes {
                    verify_full_image(
                        &target,
                        &source_history,
                        durability,
                        image_bytes,
                        former_term,
                        rooted,
                    )
                    .await?;
                    if !rooted {
                        return Ok(());
                    }
                }
                return verify_target_at_capacity(&target, last, expected_result).await;
            }
            drop((target, value));
            // Give the node-owned due worker time to act without any client retry.
            cellar::asyncrt::sleep(Duration::from_secs(2)).await;
            let end = cellar::asyncrt::mono_ms() + 60_000;
            let mut sequence = 2;
            loop {
                let probe = source
                    .command(
                        &source.contract("RecoveryProbe")?,
                        b"{}".to_vec(),
                        bindings::options(sequence, durability)?,
                    )
                    .await?;
                sequence += 1;
                if probe.result == b"true" {
                    break;
                }
                ensure!(probe.result == b"false");
                ensure!(
                    cellar::asyncrt::mono_ms() < end,
                    "autonomous recovery did not release the source obligation"
                );
                cellar::asyncrt::sleep(Duration::from_millis(200)).await;
            }
            interrupted(
                &source,
                &source.contract("Abandon")?,
                b"{}".to_vec(),
                original,
            )
            .await?;
            let target = cluster.hosts[leader].cell(target_history)?;
            let value = target
                .query(
                    ProposalId::new([131; 16])?,
                    &target.contract("Get")?,
                    vec![],
                    QueryOptions::default(),
                )
                .await?;
            ensure!(
                value.result == b"1",
                "recovery must not replay the target mutation"
            );
            let source_value = source
                .query(
                    ProposalId::new([132; 16])?,
                    &source.contract("Get")?,
                    vec![],
                    QueryOptions::default(),
                )
                .await?;
            ensure!(
                source_value.result == b"0",
                "recovery probe must roll back every mutation"
            );
            let again = source
                .command(
                    &source.contract("Again")?,
                    b"{}".to_vec(),
                    bindings::options(sequence, durability)?,
                )
                .await?;
            ensure!(
                serde_json::from_slice::<serde_json::Value>(&again.result)?
                    == json!({"value":3,"name":"held-target"}),
                "next binding must advance beyond the sealed child sequence"
            );
            Ok::<_, anyhow::Error>(())
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(std::convert::identity);
    let joined =
        managed_fixture::close_group_nodes(std::mem::take(&mut cluster.nodes), &cluster.hosts)
            .await;
    if work.is_err() || joined.is_err() {
        for root in std::mem::take(&mut cluster.roots) {
            eprintln!("retained binding recovery disk: {}", root.keep().display());
        }
    }
    cluster.fixtures[0].domain.shutdown().await;
    work?;
    joined
}

async fn stop_leader(cluster: &mut ManagedCluster, leader: usize) -> Result<()> {
    let host = cluster.hosts.remove(leader);
    let node = cluster.nodes.remove(leader);
    cluster.peers.remove(leader);
    // Seal Raft admission immediately. An admitted application event can
    // hold the node's graceful pre-drain past the original invocation deadline.
    let (outcome, report) = futures_util::future::join(
        node.shutdown(cellar::sdk::ShutdownMode::Preserve),
        RaftCellsOperator::new(&host).close(),
    )
    .await;
    let outcome = outcome?;
    ensure!(
        matches!(outcome, cellar::sdk::NodeOutcome::Stopped(_)),
        "leader shutdown: {outcome:?}"
    );
    let report = report?;
    ensure!(
        report.node == RaftCellsOperator::new(&host).identity()
            && report.groups_total == 1
            && report.mutation_outcomes == MutationOutcomes::NoUnresolvedLocalProducers,
        "leader shutdown must join the original Raft owner: {report:?}"
    );
    Ok(())
}

async fn preload_target(
    cluster: &ManagedCluster,
    leader: usize,
    durability: Durability,
    capacity: bindings::RecoveryCapacity,
) -> Result<(CommandOptions, Vec<u8>)> {
    let group = cluster.history;
    let target = cluster.hosts[leader].cell(CellHistory {
        cluster: group.cluster,
        namespace: group.namespace,
        cell: bindings::identity("held-target")?,
        incarnation: IncarnationId::new([133; 16])?,
    })?;
    target
        .enroll(
            CellEnrollmentRequest {
                creation: ProposalId::new([134; 16])?,
                durability,
            },
            TIMEOUT,
        )
        .await?;
    // The system client writes the reservation receipt. The binding client
    // uses its reserved receipt and its unfinished owner's settlement slot.
    let count = u64::try_from(capacity.retained_receipts - 3)?;
    let mut last = bindings::options(1, durability)?;
    if capacity.minimum == Durability::S3 {
        // An ordinary target command requesting Quorum must cross the
        // running namespace's S3 admission floor independently of the parent.
        last.durability = Durability::Quorum;
    }
    last.retry_until_ms = u64::try_from(cellar::asyncrt::wall_ms())? + 180_000;
    let add = target.contract("Add")?;
    let mut result = Vec::new();
    for sequence in 1..=count {
        last.id = CommandId::new(last.id.client, sequence)?;
        let receipt = target.command(&add, b"0".to_vec(), last.clone()).await?;
        ensure!(receipt.version.history == *target.history());
        ensure!(
            receipt.durability >= capacity.minimum,
            "ordinary target admission did not enforce its namespace minimum"
        );
        ensure!(serde_json::from_slice::<serde_json::Value>(&receipt.result)?["value"] == json!(0));
        result = receipt.result;
    }
    Ok((last, result))
}

async fn verify_full_image(
    target: &RaftCellHandle,
    source: &CellHistory,
    durability: Durability,
    image_bytes: u64,
    former_term: Option<Term>,
    rooted: bool,
) -> Result<()> {
    let request = first_binding_receipt(target, source, "held-target", "Hold", durability)?;
    let id = request.id;
    ensure!(
        interrupted_receipt(target, &request).await?
            == (CommandFailure::Interrupted {
                command: id,
                checkpoints: 1,
            }),
        "the original target must keep exactly its first checkpoint"
    );
    let bytes = target
        .query(
            ProposalId::new([136; 16])?,
            &target.contract("ImageBytes")?,
            vec![],
            QueryOptions::default(),
        )
        .await?;
    ensure!(
        serde_json::from_slice::<u64>(&bytes.result)? == image_bytes,
        "recovery changed the committed target image allocation"
    );
    ensure!(
        matches!(
            bytes.version.image.commitment,
            CellImageCommitment::Extents { .. }
        ) == rooted,
        "original target settled under a different image profile"
    );
    if let Some(term) = former_term {
        ensure!(
            bytes.witness.position.term > term,
            "target settlement must commit in the surviving quorum"
        );
    }
    Ok(())
}

pub(super) fn first_binding_receipt(
    target: &RaftCellHandle,
    source: &CellHistory,
    name: &str,
    operation: &str,
    durability: Durability,
) -> Result<CellReceiptRequest> {
    // These fixtures use the first outgoing lane of a fresh source and the
    // first destination sequence on its pre-enrolled target.
    let mut identity = Sha256::new();
    identity.update(b"cellar-native-binding-client-1");
    identity.update(cell_image_history_digest(source));
    identity.update(0_u64.to_be_bytes());
    let mut client: [u8; 16] = identity.finalize()[..16].try_into()?;
    client[..4].copy_from_slice(b"RCB1");
    let id = CommandId::new(ClientId::new(client)?, 1)?;
    let mut input = b"CRPC\x01\x01\x01".to_vec();
    input.extend_from_slice(&u32::try_from(name.len())?.to_le_bytes());
    input.extend_from_slice(name.as_bytes());
    input.push(1);
    input.extend_from_slice(&2_u32.to_le_bytes());
    input.extend_from_slice(b"{}");
    Ok(CellReceiptRequest {
        id,
        contract: target.contract(operation)?,
        input,
        durability,
    })
}

async fn verify_target_at_capacity(
    target: &RaftCellHandle,
    last: CommandOptions,
    expected_result: Vec<u8>,
) -> Result<()> {
    let add = target.contract("Add")?;
    let duplicate = target.command(&add, b"0".to_vec(), last.clone()).await?;
    ensure!(
        duplicate.result == expected_result,
        "recovery changed a retained result"
    );

    let mut fresh = last.clone();
    fresh.id = CommandId::new(ClientId::new([135; 16])?, 1)?;
    let refused = target
        .command(&add, b"0".to_vec(), fresh)
        .await
        .err()
        .context("target released a client identity during recovery")?;
    ensure!(
        !refused.ambiguous && refused.cause.refusal() == Some(&CommandFailure::Overloaded),
        "expected a definite target admission refusal: {refused:?}"
    );

    // Completing the reserved callback exchanges two occupied slots for
    // one receipt. Fill the released slot with a zero-delta command from the
    // preloaded client before testing the ordinary ceiling again.
    let mut next = last;
    next.id = CommandId::new(next.id.client, next.id.sequence() + 1)?;
    let reused = target.command(&add, b"0".to_vec(), next.clone()).await?;
    ensure!(serde_json::from_slice::<serde_json::Value>(&reused.result)?["value"] == json!(1));
    next.id = CommandId::new(next.id.client, next.id.sequence() + 1)?;
    let refused = target
        .command(&add, b"1000".to_vec(), next)
        .await
        .err()
        .context("target admitted an ordinary command at the receipt ceiling")?;
    ensure!(
        !refused.ambiguous && refused.cause.refusal() == Some(&CommandFailure::Overloaded),
        "expected a definite target admission refusal: {refused:?}"
    );
    let value = target
        .query(
            ProposalId::new([131; 16])?,
            &target.contract("Get")?,
            vec![],
            QueryOptions::default(),
        )
        .await?;
    ensure!(
        value.result == b"1",
        "recovery changed the committed business state"
    );
    Ok(())
}
