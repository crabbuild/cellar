// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Run the public native filesystem assertions on real shared RF3 storage.

use super::*;
use cellule::raft::hosting::RaftCellsOperator;
use cellule::sdk::{
    filesystem::{Directory, Errno, Filesystem, Policy},
    Storage,
};
use std::{sync::atomic::AtomicI64, time::Instant};

#[path = "filesystem_contracts.rs"]
mod contracts;
#[path = "cell_group_filesystem_sync_cut.rs"]
mod sync_cut;

const PHASES: &[&str] = &["Transactions", "Metadata", "Namespace", "Permissions", "Io"];

struct Clock {
    start: Instant,
    wall: i64,
    sampled: AtomicI64,
}

impl Clock {
    #[allow(clippy::disallowed_methods)] // The test clock samples time outside the voters.
    fn new() -> Self {
        Self {
            start: Instant::now(),
            wall: cellule::asyncrt::wall_ms(),
            sampled: AtomicI64::new(0),
        }
    }

    fn now(&self) -> i64 {
        match self.sampled.load(Ordering::SeqCst) {
            0 => self.wall.saturating_add(
                i64::try_from(self.start.elapsed().as_millis()).unwrap_or(i64::MAX),
            ),
            held => held,
        }
    }

    fn metadata(&self, fs: &Filesystem) -> Result<()> {
        struct Unfreeze<'a>(&'a AtomicI64);

        impl Drop for Unfreeze<'_> {
            fn drop(&mut self) {
                self.0.store(0, Ordering::SeqCst);
            }
        }
        let wall = self.now();
        self.sampled
            .compare_exchange(0, wall, Ordering::SeqCst, Ordering::SeqCst)
            .map_err(|_| anyhow::anyhow!("another metadata profile owns the test clock"))?;
        let _unfreeze = Unfreeze(&self.sampled);
        contracts::metadata(fs, &self.sampled)
    }
}

struct Retained {
    fs: Filesystem,
    storage: Storage,
    directory: Directory,
}

struct Observed {
    retained: Mutex<Option<Arc<Retained>>>,
    capture_ready: Notify,
    capture_release: Notify,
    calls: AtomicUsize,
    sync: sync_cut::Signals,
}

struct Conformance {
    clock: Arc<Clock>,
    observed: Arc<Observed>,
}

impl Cell for Conformance {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::CellRpc { method, .. } = invocation else {
                anyhow::bail!("filesystem conformance requires a cell RPC");
            };
            let fs = context.fs()?;
            self.observed.calls.fetch_add(1, Ordering::AcqRel);
            match method.as_str() {
                "Transactions" => contracts::transactions(&context).await?,
                "Metadata" => self.clock.metadata(&fs)?,
                "Namespace" => {
                    contracts::directory_mutation(&fs)?;
                    contracts::directory_relative(&fs)?;
                    contracts::namespace(&context)?;
                    contracts::reserved_namespace(&fs)?;
                }
                "Permissions" => contracts::permissions_and_sync_affinity(&context, &fs).await?,
                "Io" => contracts::io_and_partial_outcomes(&context, &fs).await?,
                sync_cut::METHOD => return self.observed.sync.invoke(&context).await,
                "Capture" => {
                    let retained = Arc::new(Retained {
                        directory: fs.opendir("/")?,
                        fs,
                        storage: context.storage()?,
                    });
                    let snapshot = || -> Result<_> {
                        Ok((
                            retained.fs.stat("/")?,
                            retained.fs.statvfs()?,
                            retained.directory.telldir()?,
                        ))
                    };
                    let original = snapshot()?;
                    {
                        let mut saved = self.observed.retained.lock().unwrap();
                        ensure!(
                            saved.is_none(),
                            "filesystem capabilities were captured twice"
                        );
                        *saved = Some(retained.clone());
                    }
                    self.observed.capture_ready.notify_one();
                    self.observed.capture_release.notified().await;
                    ensure!(
                        snapshot()? == original,
                        "foreign operation changed the owner"
                    );
                }
                "Foreign" => {
                    let previous = self
                        .observed
                        .retained
                        .lock()
                        .unwrap()
                        .clone()
                        .context("retained filesystem capabilities")?;
                    contracts::preflight_authority(&context, &previous.fs, &previous.storage)
                        .await?;
                    contracts::foreign_directory(&context, &previous.directory, Errno::ESTALE)?;
                }
                "Expired" => {
                    let previous = self
                        .observed
                        .retained
                        .lock()
                        .unwrap()
                        .take()
                        .context("retired filesystem capabilities")?;
                    contracts::foreign_directory(&context, &previous.directory, Errno::EBADF)?;
                }
                _ => anyhow::bail!("unknown filesystem conformance phase"),
            }
            Ok(Output::Rpc(RpcData::Json(json!(method).to_string())))
        })
    }
}

fn application(clock: Arc<Clock>, observed: Arc<Observed>) -> Result<Arc<Registry>> {
    let mut class = RaftClass::new("Counter", 1, [181; 32])?
        .filesystem(Policy::default())?
        .initializer([182; 32], |_, _| Ok(()))?
        .query("SyncState", [193; 32], |query, _| {
            sync_cut::state(&query.storage())
        })?
        .query("ProfileState", [183; 32], |query, _| {
            let storage = query.storage();
            let fs = storage.fs()?;
            Ok(serde_json::to_vec(&json!({
                "transaction": fs.read_file("/tx-base")?,
                "edited": fs.read_file("/published")?,
                "permissions": fs.read_file("/permissions/file")?,
                "receipt": fs.read_file("/receipt.txt")?,
                "business": storage.get_json("receipt")?,
            }))?)
        })?;
    for (index, method) in PHASES
        .iter()
        .copied()
        .chain(["Capture", "Foreign", sync_cut::METHOD, "Expired"])
        .enumerate()
    {
        class = class.json_cell_rpc(method, [184 + u8::try_from(index)?; 32])?;
    }
    Ok(Arc::new(
        Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_cell(
            class,
            move |_, _| {
                Ok(Arc::new(Conformance {
                    clock: clock.clone(),
                    observed: observed.clone(),
                }))
            },
        )?,
    ))
}

async fn check_state(
    cluster: &ManagedCluster,
    history: &CellHistory,
    completed: &CommandReceipt,
) -> Result<()> {
    let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
    let follower = &cluster.hosts[(leader + 1) % cluster.hosts.len()];
    let reader = follower.cell(history.clone())?;
    let result = reader
        .query(
            ProposalId::new([203; 16])?,
            &reader.contract("ProfileState")?,
            vec![],
            QueryOptions {
                consistency: QueryConsistency::AtLeast(completed.version_token.clone()),
                routing: QueryRouting::Local,
                ..Default::default()
            },
        )
        .await?;
    let expected = json!({
        "transaction": b"ASYNCnal",
        "edited": b"nOOw",
        "permissions": b"TXghts",
        "receipt": b"committed together",
        "business": {"saved":true},
    });
    ensure!(
        result.served_by_node.node == RaftCellsOperator::new(follower).identity().node
            && serde_json::from_slice::<serde_json::Value>(&result.result)? == expected,
        "independent filesystem bytes or atomic business state changed"
    );
    Ok(())
}

async fn run(real: bool, rooted: bool, minimum: Durability) -> Result<()> {
    let store = Arc::new(if real {
        let name = match minimum {
            Durability::Quorum => "filesystem-conformance-quorum",
            Durability::S3 => "filesystem-conformance-s3",
        };
        catalog_fault::Store::around(rustfs::store(name, rooted)?)
    } else {
        catalog_fault::Store::default()
    });
    let clock = Arc::new(Clock::new());
    let observed = Arc::new(Observed {
        retained: Mutex::default(),
        capture_ready: Notify::new(),
        capture_release: Notify::new(),
        calls: AtomicUsize::new(0),
        sync: sync_cut::Signals::new(store.clone()),
    });
    let app = application(clock.clone(), observed.clone())?;
    let declared = configuration::options("quorum-filesystem-conformance");
    app.validate_configuration(&declared)?;
    let class = app.resolve_raft_class("Counter")?;
    let mut fixture =
        Fixture::with_definition_policies(rooted, vec![(class, minimum)], app, store.clone())
            .await?;
    fixture.configuration = Some(declared);
    // Match the Fleet conformance fixture. The partial-write cases exercise
    // two bounded transfers and assert the exact eight-byte prefix.
    fixture.cell_limits.filesystem.max_transfer_bytes = 8;
    for index in 4..=6 {
        let sample = clock.clone();
        fixture
            .wall_clocks
            .insert(NodeId::new([index; 16])?, Arc::new(move || sample.now()));
    }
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
    let checked = domain
        .run(async {
            let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
            let histories = [0u8, 1].map(|index| -> Result<CellHistory> {
                Ok(CellHistory {
                    cluster: cluster.history.cluster,
                    namespace: cluster.history.namespace,
                    cell: CellId::new(format!("Counter:filesystem-profile-{index}"))?,
                    incarnation: IncarnationId::new([194 + index; 16])?,
                })
            });
            let [first, second] = histories;
            let (first, second) = (first?, second?);
            for (index, history) in [&first, &second].into_iter().enumerate() {
                cluster.hosts[leader]
                    .cell(history.clone())?
                    .enroll(
                        CellEnrollmentRequest {
                            creation: ProposalId::new([197 + index as u8; 16])?,
                            durability: minimum,
                        },
                        TIMEOUT,
                    )
                    .await?;
            }
            let horizon = u64::try_from(cellule::asyncrt::wall_ms())? + 120_000;
            let owner = cluster.hosts[leader].cell(first.clone())?;
            let mut persisted = None;
            for (index, phase) in PHASES.iter().enumerate() {
                let options = CommandOptions {
                    durability: minimum,
                    ..CommandOptions::new(
                        CommandId::new(ClientId::new([200; 16])?, index as u64 + 1)?,
                        horizon,
                    )
                };
                let response = owner
                    .command(&owner.contract(phase)?, b"null".to_vec(), options.clone())
                    .await
                    .with_context(|| format!("filesystem conformance phase {phase}"))?;
                ensure!(
                    response.durability == minimum
                        && response.witness.group == cluster.history
                        && serde_json::from_slice::<String>(&response.result)? == *phase
                );
                if *phase == "Io" {
                    persisted = Some((options, response));
                }
            }
            let other = cluster.hosts[leader].cell(second.clone())?;
            let mut capture = Box::pin(owner.command(
                &owner.contract("Capture")?,
                b"null".to_vec(),
                CommandOptions {
                    durability: minimum,
                    ..CommandOptions::new(
                        CommandId::new(ClientId::new([200; 16])?, PHASES.len() as u64 + 1)?,
                        horizon,
                    )
                },
            ));
            let foreign_client = ClientId::new([201; 16])?;
            let foreign = async {
                observed.capture_ready.notified().await;
                other
                    .command(
                        &other.contract("Foreign")?,
                        b"null".to_vec(),
                        CommandOptions {
                            durability: minimum,
                            ..CommandOptions::new(CommandId::new(foreign_client, 1)?, horizon)
                        },
                    )
                    .await
                    .context("live foreign shared-group filesystem capabilities")
            };
            let foreign = cellule::asyncrt::select! {
                result = &mut capture => anyhow::bail!("filesystem capture ended before the foreign probe: {result:?}"),
                result = foreign => result,
            };
            observed.capture_release.notify_one();
            let captured = capture.await;
            let foreign = foreign?;
            ensure!(serde_json::from_slice::<String>(&foreign.result)? == "Foreign");
            ensure!(
                serde_json::from_slice::<String>(
                    &captured.context("joining filesystem capture")?.result
                )? == "Capture"
            );
            let expired = other
                .command(
                    &other.contract("Expired")?,
                    b"null".to_vec(),
                    CommandOptions {
                        durability: minimum,
                        ..CommandOptions::new(CommandId::new(foreign_client, 2)?, horizon)
                    },
                )
                .await
                .context("expired shared-group filesystem directory")?;
            ensure!(serde_json::from_slice::<String>(&expired.result)? == "Expired");
            let (options, original) = persisted.context("missing I/O receipt")?;
            check_state(&cluster, &first, &original).await?;
            let sync = if minimum == Durability::S3 {
                Some(
                    sync_cut::lose_response(&cluster, &second, &observed.sync, horizon)
                        .await
                        .context("filesystem fsync archive proof and response loss")?,
                )
            } else {
                None
            };
            bindings::restart(&mut cluster).await?;
            let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
            let owner = cluster.hosts[leader].cell(first.clone())?;
            let replay = owner
                .command(&owner.contract("Io")?, b"null".to_vec(), options)
                .await?;
            filesystem::retained_receipt(&original, &replay)?;
            if let Some(sync) = &sync {
                sync.verify(&cluster, &second)
                    .await
                    .context("filesystem fsync receipt after retained restart")?;
            }
            ensure!(
                observed.calls.load(Ordering::Acquire)
                    == PHASES.len() + 3 + usize::from(sync.is_some()),
                "the filesystem conformance receipt re-executed application code"
            );
            check_state(&cluster, &first, &replay).await
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(std::convert::identity);
    let joined =
        managed_fixture::close_group_nodes(std::mem::take(&mut cluster.nodes), &cluster.hosts)
            .await;
    if checked.is_err() || joined.is_err() {
        for root in std::mem::take(&mut cluster.roots) {
            eprintln!(
                "retained filesystem conformance disk: {}",
                root.keep().display()
            );
        }
    }
    domain.shutdown().await;
    checked?;
    joined
}

pub async fn qualify(real: bool) -> Result<()> {
    let mut failures = Vec::new();
    for rooted in [false, true] {
        for minimum in [Durability::Quorum, Durability::S3] {
            let configuration = format!("RustFS={real} extents={rooted} minimum={minimum:?}");
            match Box::pin(run(real, rooted, minimum)).await {
                Ok(()) => eprintln!("FILESYSTEM_CONFORMANCE {configuration} PASS"),
                Err(error) => {
                    eprintln!("FILESYSTEM_CONFORMANCE {configuration} FAILED: {error:#}");
                    failures.push(error.context(configuration));
                }
            }
        }
    }
    match failures.into_iter().next() {
        Some(error) => Err(error),
        None => Ok(()),
    }
}
