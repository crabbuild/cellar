// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Filesystem isolation, transaction authority and retained RF3 recovery.

use super::*;
use cellule::fleet::management::{
    RaftFleetControl, RaftFleetParkPhase, RaftFleetParkRequest, RaftFleetTransitionGroup,
};
use cellule::raft::hosting::{NamespaceQueryOrigin, RaftCellsOperator};
use cellule::sdk::filesystem::{Errno, Error as FsError, File, Filesystem, OpenOptions, Policy};

struct Files {
    fs: Filesystem,
    escaped: Mutex<Option<File>>,
    writes: Arc<AtomicUsize>,
}

fn snapshot(storage: &Storage) -> Result<Vec<u8>> {
    let bytes = storage.fs()?.read_file("/value")?;
    ensure!(storage.get_json("value")? == Some(json!(bytes)));
    Ok(bytes)
}

pub(super) fn retained_receipt(original: &CommandReceipt, replay: &CommandReceipt) -> Result<()> {
    ensure!(
        replay.id == original.id && replay.result == original.result,
        "retry changed the stored command identity or result"
    );
    // Versions select an image covering the receipt. Autonomous maintenance
    // can advance that image without executing the original command again.
    ensure!(
        replay.version.history == original.version.history
            && replay.version.sequence.get() >= original.version.sequence.get(),
        "retry lost original logical history or committed coverage"
    );
    ensure!(
        replay.witness.group == original.witness.group && replay.durability == original.durability
    );
    Ok(())
}

fn refuse_erasure(storage: &Storage, fs: &Filesystem, stage: &str) -> Result<()> {
    let before = (storage.get_json("value")?, fs.statvfs()?);
    let failure = storage
        .delete_all()
        .err()
        .with_context(|| format!("delete_all accepted {stage}"))?;
    let failure = failure
        .downcast_ref::<FsError>()
        .context("filesystem refusal")?;
    ensure!(
        failure.errno == Errno::EBUSY && failure.code == "FilesystemPresent",
        "unexpected delete_all refusal for {stage}: {failure:?}"
    );
    ensure!(
        before == (storage.get_json("value")?, fs.statvfs()?),
        "delete_all changed business or filesystem state with {stage}"
    );
    Ok(())
}

fn erase_quiescent_filesystem(storage: &Storage, fs: &Filesystem) -> Result<()> {
    refuse_erasure(storage, fs, "linked entries")?;
    ensure!(snapshot(storage)? == b"initial");
    let root = fs.stat("/")?;
    fs.unlink("/value")?;
    fs.rmdir("/dir")?;
    refuse_erasure(storage, fs, "unfinished reclamation")?;
    ensure!(fs.collect_garbage()? > 0);
    let quiescent = fs.statvfs()?;
    ensure!(quiescent.inodes == 1 && quiescent.allocated_bytes == 0);

    // Opening the root leaves no linked entries or garbage to explain a refusal.
    let pinned_root = fs.opendir("/")?;
    refuse_erasure(storage, fs, "an open root descriptor")?;
    pinned_root.closedir()?;
    storage.delete_all()?;
    ensure!(storage.get_json("value")?.is_none());
    ensure!(fs.stat("/")?.inode == root.inode && fs.statvfs()? == quiescent);
    Ok(())
}

fn leave_unlinked_file(fs: &Filesystem) -> Result<()> {
    const CHUNK: usize = 64 * 1024;
    // Finish reclamation that earlier commands left for scheduled maintenance,
    // such as the range a truncating write discarded. Each collection below
    // then measures only this file.
    while fs.collect_garbage()? > 0 {}
    fs.write_file("/garbage", &vec![7; 3 * CHUNK])?;
    let held = fs.open("/garbage", OpenOptions::read_write())?;
    fs.rename("/garbage", "/rewritten")?;
    ensure!(fs.stat("/rewritten")?.inode == held.fstat()?.inode);

    // Shrinking hides two chunks. A write back into the discarded range
    // must survive collection, and the other chunk must become a hole.
    held.ftruncate(CHUNK as u64)?;
    ensure!(held.pwrite(b"new", (2 * CHUNK) as u64)? == 3);
    let allocated = fs.statvfs()?.allocated_bytes;
    ensure!(fs.collect_garbage()? > 0);
    ensure!(fs.statvfs()?.allocated_bytes + CHUNK as u64 == allocated);
    let mut expected = vec![7; CHUNK];
    expected.resize(2 * CHUNK, 0);
    expected.extend_from_slice(b"new");
    ensure!(fs.read_file("/rewritten")? == expected);

    fs.unlink("/rewritten")?;
    fs.collect_garbage()?;
    ensure!(held.fstat()?.nlink == 0, "live inode was reclaimed");
    let mut tail = [0; 3];
    ensure!(held.pread(&mut tail, (2 * CHUNK) as u64)? == tail.len() && tail == *b"new");
    held.close()?;
    Ok(())
}

impl Cell for Files {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::CellRpc { method, args } = invocation else {
                anyhow::bail!("maintenance entered application code")
            };
            let storage = context.storage()?;
            let fs = self.fs.clone();
            if let Some(old) = self.escaped.lock().unwrap().take() {
                ensure!(
                    old.fstat().is_err(),
                    "descriptor crossed invocation authority"
                );
            }
            let RpcData::Json(args) = args else {
                anyhow::bail!("JSON required")
            };
            let bytes: Vec<u8> = serde_json::from_str(&args)?;
            match method.as_str() {
                "Write" => {
                    self.writes.fetch_add(1, Ordering::AcqRel);
                    storage.tx(|tx| {
                        ensure!(
                            fs.stat("/value").is_err(),
                            "outer capability entered a savepoint"
                        );
                        tx.fs()?.write_file("/value", &bytes)?;
                        tx.put_json("value", &json!(bytes))?;
                        Ok(())
                    })?;
                    let rolled: Result<()> = storage.tx(|tx| {
                        tx.fs()?.write_file("/value", b"uncommitted")?;
                        tx.put_json("value", &json!(false))?;
                        anyhow::bail!("roll back file and business state")
                    });
                    ensure!(rolled.is_err() && snapshot(&storage)? == bytes);
                    let directory = fs.opendir("/")?;
                    let file = fs.openat(&directory, "value", OpenOptions::read_only())?;
                    let mut actual = vec![0; bytes.len()];
                    ensure!(file.read(&mut actual)? == bytes.len() && actual == bytes);
                    let duplicate = file.dup()?;
                    ensure!(duplicate.read(&mut [0; 1])? == 0, "dup lost shared offset");
                    duplicate.close()?;
                    directory.closedir()?;
                    file.fsync().await?;
                    *self.escaped.lock().unwrap() = Some(file);
                }
                "Orphan" => {
                    leave_unlinked_file(&fs)?;
                }
                "EraseProbe" => {
                    erase_quiescent_filesystem(&storage, &fs)?;
                    return Ok(Output::Rpc(RpcData::Json("true".into())));
                }
                "Read" => (),
                _ => anyhow::bail!("unknown filesystem operation"),
            }
            Ok(Output::Rpc(RpcData::Json(
                json!(snapshot(&storage)?).to_string(),
            )))
        })
    }
}

fn application(writes: Arc<AtomicUsize>) -> Result<Arc<Registry>> {
    let mut class = RaftClass::new("Counter", 1, [151; 32])?
        .filesystem(Policy::default())?
        .initializer([152; 32], |_, transaction| {
            let storage = transaction.storage()?;
            storage.fs()?.write_file("/value", b"initial")?;
            storage.fs()?.mkdir("/dir", 0o755)?;
            storage.put_json("value", &json!(b"initial"))?;
            Ok(())
        })?
        .query("Snapshot", [153; 32], |query, _| {
            let storage = query.storage();
            ensure!(
                storage
                    .fs()?
                    .write_file("/value", b"refused")
                    .unwrap_err()
                    .errno
                    == Errno::EROFS
            );
            snapshot(&storage)
        })?
        .query("Usage", [154; 32], |query, _| {
            let usage = query.storage().fs()?.statvfs()?;
            Ok(serde_json::to_vec(&json!([
                usage.inodes,
                usage.allocated_bytes
            ]))?)
        })?
        .query("Cursor", [169; 32], |query, _| {
            let cursor = query
                .storage()
                .fs()?
                .read_dir("/", 1, None)?
                .next
                .context("directory continuation")?;
            Ok(serde_json::to_vec(&cursor)?)
        })?
        .query("UseCursor", [170; 32], |query, input| {
            let cursor = serde_json::from_slice(input)?;
            Ok(vec![u8::from(
                query
                    .storage()
                    .fs()?
                    .read_dir("/", 1, Some(&cursor))
                    .is_ok(),
            )])
        })?;
    for (method, digest) in [
        ("Write", 155),
        ("Read", 156),
        ("Orphan", 157),
        ("EraseProbe", 174),
    ] {
        class = class.json_cell_rpc(method, [digest; 32])?;
    }
    Ok(Arc::new(
        Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_cell(
            class,
            move |context, _| {
                Ok(Arc::new(Files {
                    fs: context.fs()?,
                    escaped: Mutex::new(None),
                    writes: writes.clone(),
                }))
            },
        )?,
    ))
}

async fn park_and_wake(
    cluster: &ManagedCluster,
    history: &CellHistory,
    former_voter: usize,
    retry: u64,
) -> Result<()> {
    let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
    let membership = RaftCellsOperator::new(&cluster.hosts[leader])
        .group(cluster.history)?
        .quorum_membership(TIMEOUT)
        .await?;
    let voters = membership.configuration().voters.clone();
    ensure!(voters.len() == 3, "filesystem park lost RF3 membership");
    ensure!(
        !voters.contains(&(former_voter as u64 + 1)),
        "filesystem wake must route through the removed voter"
    );
    drop(membership);
    let catalog = &cluster.fixtures[0].catalog;
    let revision = catalog.read(TIMEOUT).await?.revision();
    // The removed voter is now an ingress node. Its retained membership
    // cannot grant namespace query authority on the serving voters.
    let ingress = &cluster.peers[former_voter];
    for member in &voters {
        let index = usize::try_from(member.checked_sub(1).context("zero voter")?)?;
        let host = cluster.hosts.get(index).context("unknown park voter")?;
        managed_fixture::inspect_current(host, ingress.node, revision).await?;
        RaftCellsOperator::new(host).grant_query_origin(NamespaceQueryOrigin {
            cluster: history.cluster,
            namespace: history.namespace,
            revision,
            peer: ingress.clone(),
        })?;
    }
    let control = RaftFleetControl::new(
        &cluster.fixtures[0].domain,
        catalog.clone(),
        vec![cluster.directory.clone()],
    )?
    .with_node_observer(cluster.hosts[leader].clone());
    let selection = RaftFleetParkRequest {
        catalog_id: control.catalog_id().into(),
        namespace_id: hex::encode(cluster.history.namespace.bytes()),
        group: RaftFleetTransitionGroup {
            group_id: hex::encode(cluster.history.group.bytes()),
            incarnation_id: hex::encode(cluster.history.incarnation.bytes()),
        },
        operation_id: hex::encode([177; 16]),
        request_id: hex::encode([178; 16]),
        settlement_request_id: hex::encode([179; 16]),
        expected_revision: revision,
    };
    let parked = control
        .park_group(
            &managed_fixture::request(178, revision).principal,
            &selection,
            TIMEOUT,
        )
        .await?;
    ensure!(parked.phase == RaftFleetParkPhase::Delivered);
    for member in voters {
        let index = usize::try_from(member.checked_sub(1).context("zero voter")?)?;
        let host = cluster.hosts.get(index).context("unknown park voter")?;
        ensure!(
            !RaftCellsOperator::new(host)
                .group(cluster.history)?
                .status()
                .await?
                .ready,
            "filesystem group did not park"
        );
    }
    let cell = cluster.hosts[former_voter].cell(history.clone())?;
    let observed = cell
        .query(
            ProposalId::new([180; 16])?,
            &cell.contract("Snapshot")?,
            vec![],
            QueryOptions::default(),
        )
        .await
        .context("first filesystem read through the former voter")?;
    ensure!(
        observed.result == vec![1; 17],
        "first filesystem read after wake lost bytes"
    );
    let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
    let resumed = cluster.hosts[leader].cell(history.clone())?;
    let replayed = resumed
        .command(
            &resumed.contract("Read")?,
            b"[]".to_vec(),
            CommandOptions::new(CommandId::new(ClientId::new([181; 16])?, 1)?, retry),
        )
        .await?;
    ensure!(
        serde_json::from_slice::<Vec<u8>>(&replayed.result)? == vec![1; 17],
        "new activation lost filesystem authority"
    );
    Ok(())
}

async fn move_voter(cluster: &ManagedCluster, history: &CellHistory, retry: u64) -> Result<usize> {
    use managed_fixture::movement;
    let source = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
    let obsolete = (source + 1) % 3;
    movement::discover(cluster).await?;
    let (_, execution) = movement::admit_replacement(
        cluster,
        movement::ReplacementTarget {
            source,
            obsolete,
            spare: 3,
        },
        [182, 183],
        true,
    )
    .await?;
    let catalog = &cluster.fixtures[0].catalog;
    let mut completed = false;
    for _ in 0..8 {
        movement::discover(cluster).await?;
        let cut = catalog.read(TIMEOUT).await?;
        let progress = match catalog
            .reconcile_movement(&cut, &execution, &cluster.hosts[source], TIMEOUT)
            .await
        {
            Ok(progress) => progress,
            Err(cellule::raft::verification::FleetCatalogError::Unconfirmed) => {
                let current = catalog.read(TIMEOUT).await?;
                let pending = catalog.pending_reservations(&current, TIMEOUT).await?;
                ensure!(
                    pending.is_empty()
                        || (pending.len() == 1 && pending[0].reservation == execution.reservation),
                    "filesystem replacement lost its resource debit"
                );
                continue;
            }
            Err(error) => return Err(error).context("reconcile filesystem replacement"),
        };
        if progress.settled {
            completed = true;
            break;
        }
    }
    ensure!(completed, "filesystem S3 voter movement did not settle");
    let membership = RaftCellsOperator::new(&cluster.hosts[source])
        .group(cluster.history)?
        .quorum_membership(TIMEOUT)
        .await?;
    ensure!(
        membership.configuration().voters.contains(&4)
            && !membership
                .configuration()
                .voters
                .contains(&(obsolete as u64 + 1)),
        "filesystem replacement did not change actual quorum membership"
    );
    drop(membership);
    movement::discover(cluster).await?;
    let moved = cluster.hosts[3].cell(history.clone())?;
    let local = moved
        .query(
            ProposalId::new([185; 16])?,
            &moved.contract("Snapshot")?,
            vec![],
            QueryOptions {
                routing: QueryRouting::Local,
                ..Default::default()
            },
        )
        .await?;
    ensure!(
        local.result == vec![1; 17],
        "new voter did not read its local filesystem image"
    );
    let options = CommandOptions {
        durability: Durability::S3,
        ..CommandOptions::new(CommandId::new(ClientId::new([184; 16])?, 1)?, retry)
    };
    let result = moved
        .command(&moved.contract("Read")?, b"[]".to_vec(), options.clone())
        .await;
    let result = match result {
        Ok(result) => result,
        Err(error) if error.ambiguous => {
            // Movement may close an in-flight remote response. Reconcile the
            // exact stored request on the current leader; never mint a new ID
            // or infer non-commit from the broken connection.
            eprintln!("filesystem moved command response lost: {error}");
            let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
            let cell = cluster.hosts[leader].cell(history.clone())?;
            cell.command(&cell.contract("Read")?, b"[]".to_vec(), options)
                .await
                .context("reconcile exact moved filesystem command")?
        }
        Err(error) => return Err(error.into()),
    };
    ensure!(
        serde_json::from_slice::<Vec<u8>>(&result.result)? == vec![1; 17],
        "moved filesystem lost its data"
    );
    Ok(obsolete)
}

pub async fn qualify_cold_gc(real_rustfs: bool) -> Result<()> {
    for rooted in [false, true] {
        for (minimum, case) in [
            (Durability::Quorum, "filesystem-cold-gc-quorum"),
            (Durability::S3, "filesystem-cold-gc-s3"),
        ] {
            let store = Arc::new(if real_rustfs {
                catalog_fault::Store::around(rustfs::store(case, rooted)?)
            } else {
                catalog_fault::Store::default()
            });
            cold_gc(rooted, minimum, store).await.with_context(|| {
                format!("cold filesystem GC extents={rooted} minimum={minimum:?}")
            })?;
        }
    }
    Ok(())
}

async fn cold_gc(
    rooted: bool,
    minimum: Durability,
    store: Arc<catalog_fault::Store>,
) -> Result<()> {
    const CHUNK: usize = 64 * 1024;
    let attempts = Arc::new(AtomicUsize::new(0));
    let factories = attempts.clone();
    let class = RaftClass::new("Counter", 1, [201; 32])?
        .filesystem(Policy::default())?
        .initializer([202; 32], |_, transaction| {
            let storage = transaction.storage()?;
            let fs = storage.fs()?;
            fs.write_file("/kept", b"keep")?;
            fs.write_file("/orphan", &vec![7; 2 * CHUNK])?;
            fs.unlink("/orphan")?;
            ensure!(fs.statvfs()?.allocated_bytes == (3 * CHUNK) as u64);
            storage.put_json("value", &json!("keep"))?;
            Ok(())
        })?
        .query("Usage", [203; 32], |query, _| {
            let storage = query.storage();
            let fs = storage.fs()?;
            let usage = fs.statvfs()?;
            ensure!(fs.read_file("/kept")? == b"keep");
            ensure!(storage.get_json("value")? == Some(json!("keep")));
            Ok(serde_json::to_vec(&(usage.inodes, usage.allocated_bytes))?)
        })?
        .json_cell_rpc("Read", [204; 32])?;
    let application = Arc::new(
        Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_cell(
            class,
            move |_, _| {
                factories.fetch_add(1, Ordering::AcqRel);
                anyhow::bail!("filesystem business constructor is unavailable")
            },
        )?,
    );
    let options = configuration::options("cold-filesystem-gc");
    application.validate_configuration(&options)?;
    let definition = application.resolve_raft_class("Counter")?;
    let mut fixture =
        Fixture::with_definition_policies(rooted, vec![(definition, minimum)], application, store)
            .await?;
    fixture.configuration = Some(options);
    fixture.sql_workers = 1;
    fixture.cell_limits.filesystem.gc_batch_chunks = 1;
    fixture.effects = Some(RaftEffectOptions {
        callback_timeout_ms: 5000,
        ..Default::default()
    });
    let domain = fixture.domain.clone();
    let mut cluster = Box::pin(ManagedCluster::start_with_applications(
        fixture,
        &[],
        ArchiveSetup::Initialized,
        false,
        None,
        FirstGroupSetup::Normal,
    ))
    .await?;
    let work = domain
        .run(async {
            let group = cluster.history;
            let leader = managed_fixture::leader(&cluster.hosts, group).await?;
            let group = RaftCellsOperator::new(&cluster.hosts[leader]).group(group)?;
            let before = group.observe_partition(TIMEOUT).await?;
            ensure!(before.cells == 0);
            let history = CellHistory {
                cluster: cluster.history.cluster,
                namespace: cluster.history.namespace,
                cell: CellId::new("Counter:cold-filesystem")?,
                incarnation: IncarnationId::new([205; 16])?,
            };
            let cell = cluster.hosts[leader].cell(history)?;
            let enrollment = cell
                .enroll(
                    CellEnrollmentRequest {
                        creation: ProposalId::new([206; 16])?,
                        durability: minimum,
                    },
                    TIMEOUT,
                )
                .await?;
            ensure!(enrollment.durability() == minimum);
            drop(enrollment);

            // Sample group metadata only. One enrollment and three reclamation
            // batches must publish a new leaf. Each batch removes one chunk or
            // the now-empty inode and first publishes its independent claim.
            let target = before.workload.applied_writes + 7;
            cellule::asyncrt::timeout(Duration::from_secs(20), async {
                loop {
                    ensure!(
                        attempts.load(Ordering::Acquire) == 0,
                        "filesystem work entered the cold business constructor"
                    );
                    let observed = group.observe_partition(TIMEOUT).await?;
                    if observed.workload.applied_writes >= target {
                        ensure!(observed.cells == 1);
                        return Ok::<_, anyhow::Error>(());
                    }
                    cellule::asyncrt::sleep(Duration::from_millis(100)).await;
                }
            })
            .await
            .context("cold filesystem reclamation did not publish its batches")??;

            let usage = cell
                .query(
                    ProposalId::new([207; 16])?,
                    &cell.contract("Usage")?,
                    Vec::new(),
                    QueryOptions::default(),
                )
                .await?;
            ensure!(serde_json::from_slice::<(u64, u64)>(&usage.result)? == (2, CHUNK as u64));
            ensure!(attempts.load(Ordering::Acquire) == 0);

            // Confirm the factory would refuse an actual business command.
            // This request is issued only after the idle-recovery oracle.
            let command = CommandOptions {
                durability: minimum,
                ..CommandOptions::new(
                    CommandId::new(ClientId::new([208; 16])?, 1)?,
                    u64::try_from(cellule::asyncrt::wall_ms())? + 60_000,
                )
            };
            ensure!(cell
                .command(&cell.contract("Read")?, b"[]".to_vec(), command)
                .await
                .is_err());
            ensure!(attempts.load(Ordering::Acquire) > 0);
            Ok::<_, anyhow::Error>(())
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(std::convert::identity);
    let joined =
        managed_fixture::close_group_nodes(std::mem::take(&mut cluster.nodes), &cluster.hosts)
            .await;
    domain.shutdown().await;
    work?;
    joined
}

pub async fn qualify(real_rustfs: bool) -> Result<()> {
    qualify_mode(real_rustfs, false).await
}

pub async fn qualify_lifecycle(real_rustfs: bool) -> Result<()> {
    qualify_mode(real_rustfs, true).await
}

async fn verify_erasure(
    cluster: &ManagedCluster,
    leader: usize,
    minimum: Durability,
    tag: u8,
) -> Result<()> {
    let group = cluster.history;
    let cell = cluster.hosts[leader].cell(CellHistory {
        cluster: group.cluster,
        namespace: group.namespace,
        cell: CellId::new(format!("Counter:filesystem-erase-{tag}"))?,
        incarnation: IncarnationId::new([tag; 16])?,
    })?;
    cell.enroll(
        CellEnrollmentRequest {
            creation: ProposalId::new([tag; 16])?,
            durability: minimum,
        },
        TIMEOUT,
    )
    .await?;
    let contract = cell.contract("EraseProbe")?;
    let options = CommandOptions {
        durability: minimum,
        ..CommandOptions::new(
            CommandId::new(ClientId::new([tag; 16])?, 1)?,
            u64::try_from(cellule::asyncrt::wall_ms())? + 60_000,
        )
    };
    let receipt = cell
        .command(&contract, b"[]".to_vec(), options.clone())
        .await?;
    ensure!(receipt.result == b"true" && receipt.durability == minimum);
    let replay = cell.command(&contract, b"[]".to_vec(), options).await?;
    retained_receipt(&receipt, &replay)
}

async fn qualify_mode(real_rustfs: bool, lifecycle: bool) -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(std::env::var("RUST_LOG").unwrap_or_else(|_| "warn".into()))
        .with_test_writer()
        .try_init();
    for rooted in [false, true] {
        let store = Arc::new(if real_rustfs {
            catalog_fault::Store::around(rustfs::store(
                if lifecycle {
                    "filesystem-lifecycle"
                } else {
                    "filesystem"
                },
                rooted,
            )?)
        } else {
            catalog_fault::Store::default()
        });
        let writes = Arc::new(AtomicUsize::new(0));
        let application = application(writes.clone())?;
        let declared = configuration::options("quorum-filesystem");
        application.validate_configuration(&declared)?;
        let mut fixture =
            Fixture::with_application(rooted, "Counter", application, store.clone()).await?;
        fixture.configuration = Some(declared);
        fixture.sql_workers = 1;
        fixture.effects = Some(RaftEffectOptions {
            callback_timeout_ms: 5000,
            ..Default::default()
        });
        let domain = fixture.domain.clone();
        let mut cluster = Box::pin(ManagedCluster::start_with_applications(
            fixture,
            if lifecycle { &[7] } else { &[] },
            ArchiveSetup::Initialized,
            false,
            None,
            FirstGroupSetup::Normal,
        ))
        .await?;
        let work = domain
            .run(async {
                let group = cluster.history;
                let leader = managed_fixture::leader(&cluster.hosts, group).await?;
                let retry = u64::try_from(cellule::asyncrt::wall_ms())?
                    + if lifecycle { 180_000 } else { 60_000 };
                let mut histories = Vec::new();
                for index in 0..2u8 {
                    let history = CellHistory {
                        cluster: group.cluster,
                        namespace: group.namespace,
                        cell: CellId::new(format!("Counter:files-{index}"))?,
                        incarnation: IncarnationId::new([158 + index; 16])?,
                    };
                    let cell = cluster.hosts[leader].cell(history.clone())?;
                    cell.enroll(
                        CellEnrollmentRequest {
                            creation: ProposalId::new([160 + index; 16])?,
                            durability: Durability::Quorum,
                        },
                        TIMEOUT,
                    )
                    .await?;
                    let bytes = vec![index + 1; 17];
                    let options = CommandOptions {
                        durability: if index == 0 {
                            Durability::Quorum
                        } else {
                            Durability::S3
                        },
                        ..CommandOptions::new(
                            CommandId::new(ClientId::new([162 + index; 16])?, 1)?,
                            retry,
                        )
                    };
                    let input = serde_json::to_vec(&bytes)?;
                    let contract = cell.contract("Write")?;
                    let receipt = cell
                        .command(&contract, input.clone(), options.clone())
                        .await
                        .with_context(|| {
                            format!("initial filesystem write extents={rooted} cell={index}")
                        })?;
                    ensure!(serde_json::from_slice::<Vec<u8>>(&receipt.result)? == bytes);
                    ensure!(
                        receipt.witness.group == group && receipt.durability == options.durability
                    );
                    let duplicate = cell
                        .command(&contract, input.clone(), options.clone())
                        .await?;
                    retained_receipt(&receipt, &duplicate)?;
                    ensure!(
                        writes.load(Ordering::Acquire) == usize::from(index) + 1,
                        "receipt lookup re-executed the write handler"
                    );
                    cell.command(
                        &cell.contract("Orphan")?,
                        b"[]".to_vec(),
                        CommandOptions::new(
                            CommandId::new(ClientId::new([164 + index; 16])?, 1)?,
                            retry,
                        ),
                    )
                    .await?;
                    histories.push((history, input, options, receipt));
                }
                // Block the actual group archive provider while preserving
                // ordinary quorum service. Keep the exact S3 command identity
                // when its first response cannot establish an archive proof.
                if lifecycle {
                    let outage_history = CellHistory {
                        cluster: group.cluster,
                        namespace: group.namespace,
                        cell: CellId::new("Counter:files-outage")?,
                        incarnation: IncarnationId::new([173; 16])?,
                    };
                    let outage = cluster.hosts[leader].cell(outage_history.clone())?;
                    outage
                        .enroll(
                            CellEnrollmentRequest {
                                creation: ProposalId::new([174; 16])?,
                                durability: Durability::Quorum,
                            },
                            TIMEOUT,
                        )
                        .await?;
                    store
                        .deny_group_archive_writes
                        .store(true, Ordering::Release);
                    let outage_bytes = vec![43u8; 32];
                    let input = serde_json::to_vec(&outage_bytes)?;
                    let options =
                        CommandOptions::new(CommandId::new(ClientId::new([175; 16])?, 1)?, retry);
                    let receipt = outage
                        .command(&outage.contract("Write")?, input.clone(), options.clone())
                        .await?;
                    ensure!(
                        receipt.durability == Durability::Quorum
                            && serde_json::from_slice::<Vec<u8>>(&receipt.result)? == outage_bytes
                    );
                    let protected = CommandOptions {
                        durability: Durability::S3,
                        ..CommandOptions::new(CommandId::new(ClientId::new([176; 16])?, 1)?, retry)
                    };
                    let result = outage
                        .command(&outage.contract("Read")?, b"[]".to_vec(), protected.clone())
                        .await;
                    ensure!(
                        result.is_err(),
                        "filesystem S3 acknowledgement bypassed archive outage"
                    );
                    ensure!(
                        store.denied_group_archive_writes.load(Ordering::Acquire) != 0,
                        "outage did not reach actual group archive writes"
                    );
                    store
                        .deny_group_archive_writes
                        .store(false, Ordering::Release);
                    let recovered = outage
                        .command(&outage.contract("Read")?, b"[]".to_vec(), protected)
                        .await?;
                    ensure!(
                        recovered.durability == Durability::S3
                            && serde_json::from_slice::<Vec<u8>>(&recovered.result)?
                                == outage_bytes
                    );
                    histories.push((outage_history, input, options, receipt));
                }
                cellule::asyncrt::timeout(Duration::from_secs(20), async {
                    loop {
                        let mut complete = true;
                        for (history, _, _, _) in &histories {
                            let cell = cluster.hosts[leader].cell(history.clone())?;
                            let value = cell
                                .query(
                                    ProposalId::new([166; 16])?,
                                    &cell.contract("Usage")?,
                                    vec![],
                                    QueryOptions::default(),
                                )
                                .await?;
                            let usage: Vec<u64> = serde_json::from_slice(&value.result)?;
                            complete &= usage[0] == 3 && usage[1] == 64 * 1024;
                        }
                        if complete {
                            return Ok::<_, anyhow::Error>(());
                        }
                        cellule::asyncrt::sleep(Duration::from_millis(100)).await;
                    }
                })
                .await
                .context("autonomous filesystem GC deadline")??;
                let first = cluster.hosts[leader].cell(histories[0].0.clone())?;
                let cursor = first
                    .query(
                        ProposalId::new([171; 16])?,
                        &first.contract("Cursor")?,
                        vec![],
                        QueryOptions::default(),
                    )
                    .await?
                    .result;
                for (index, (history, _, _, _)) in histories.iter().enumerate() {
                    let cell = cluster.hosts[leader].cell(history.clone())?;
                    let accepted = cell
                        .query(
                            ProposalId::new([172; 16])?,
                            &cell.contract("UseCursor")?,
                            cursor.clone(),
                            QueryOptions::default(),
                        )
                        .await?;
                    ensure!(
                        accepted.result == [u8::from(index == 0)],
                        "directory cursor crossed cell history"
                    );
                }
                if lifecycle {
                    let former_voter = move_voter(&cluster, &histories[0].0, retry)
                        .await
                        .context("filesystem voter replacement")?;
                    park_and_wake(&cluster, &histories[0].0, former_voter, retry)
                        .await
                        .context("filesystem park and first wake")?;
                }
                bindings::restart(&mut cluster).await?;
                let resumed_leader = managed_fixture::leader(&cluster.hosts, group).await?;
                let refusal_history = histories[0].0.clone();
                for (history, input, options, receipt) in histories {
                    let cell = cluster.hosts[resumed_leader].cell(history.clone())?;
                    let replay = cell
                        .command(&cell.contract("Write")?, input, options)
                        .await
                        .context("filesystem receipt replay after retained restart")?;
                    retained_receipt(&receipt, &replay)?;
                    ensure!(
                        writes.load(Ordering::Acquire) == 2 + usize::from(lifecycle),
                        "retained restart re-executed the write handler"
                    );
                    let observed = cell
                        .query(
                            ProposalId::new([167; 16])?,
                            &cell.contract("Snapshot")?,
                            vec![],
                            QueryOptions {
                                consistency: QueryConsistency::AtLeast(
                                    replay.version_token.clone(),
                                ),
                                ..Default::default()
                            },
                        )
                        .await?;
                    ensure!(observed.result == serde_json::from_slice::<Vec<u8>>(&receipt.result)?);
                }
                verify_erasure(&cluster, resumed_leader, Durability::Quorum, 175).await?;
                verify_erasure(&cluster, resumed_leader, Durability::S3, 176).await?;
                let cell = cluster.hosts[0].cell(refusal_history)?;
                let stopped = cluster.nodes.split_off(1);
                for node in stopped {
                    node.shutdown(cellule::sdk::ShutdownMode::Preserve).await?;
                }
                let refused = cell
                    .command(
                        &cell.contract("Write")?,
                        b"[9]".to_vec(),
                        CommandOptions::new(CommandId::new(ClientId::new([168; 16])?, 1)?, retry),
                    )
                    .await;
                ensure!(refused.is_err(), "filesystem write bypassed quorum");
                Ok::<_, anyhow::Error>(())
            })
            .await
            .map_err(anyhow::Error::from)
            .and_then(std::convert::identity);
        let mut cleanup = Vec::new();
        store
            .deny_group_archive_writes
            .store(false, Ordering::Release);
        for node in std::mem::take(&mut cluster.nodes) {
            if let Err(error) = node.shutdown(cellule::sdk::ShutdownMode::Preserve).await {
                cleanup.push(error.to_string());
            }
        }
        for host in &cluster.hosts {
            if let Err(error) = RaftCellsOperator::new(host).close().await {
                cleanup.push(error.to_string());
            }
        }
        if work.is_err() || !cleanup.is_empty() {
            for root in std::mem::take(&mut cluster.roots) {
                eprintln!("retained filesystem disk: {}", root.keep().display());
            }
        }
        domain.shutdown().await;
        work?;
        ensure!(cleanup.is_empty(), "filesystem cleanup: {cleanup:?}");
    }
    Ok(())
}
