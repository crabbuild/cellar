// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Four independent storage owners. Only test control, telemetry and fresh
//! platform observations use pipes. All replication and discovery use TCP.
use super::super::{partition_tests, Peer, Roster};
use super::service_fleet::{
    benchmark::{Meter, Storage, StorageSample},
    Prepared,
};
use super::*;
use cellule::raft::hosting::{
    CellGroupBirthSpec, CellRange, FleetBootBinding, FleetResourceAttestation, InitialMember,
    RaftManagedFirstGroupRequest, RouteEpoch,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::BTreeMap, net::SocketAddr, process::Stdio};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::Mutex as AsyncMutex,
};

#[path = "cell_group_discovery_worker.rs"]
mod worker;

pub(super) fn enabled() -> Result<bool> {
    match std::env::var("CELLULE_BENCH_STORAGE_PROCESSES") {
        Err(std::env::VarError::NotPresent) => Ok(false),
        Ok(count) if count == "4" => Ok(true),
        _ => anyhow::bail!("expected four independent storage processes"),
    }
}

type Addresses = [SocketAddr; 3];
type Resources = (FleetResourceAttestation, u64);
type Observation = (NodeId, usize, bool, bool);

#[derive(Serialize, Deserialize)]
struct Member {
    service_only: bool,
    node: [u8; 16],
    boot: [u8; 16],
    process: [u8; 16],
    epoch: u64,
    generation: std::num::NonZeroU64,
}

impl From<&Peer> for Member {
    fn from(p: &Peer) -> Self {
        Self {
            service_only: p.service_only,
            node: p.node.bytes(),
            boot: p.boot.bytes(),
            process: p.process.bytes(),
            epoch: p.epoch,
            generation: p.generation,
        }
    }
}

#[derive(Serialize, Deserialize)]
enum Action {
    Capacity,
    Activate(usize),
    Check(u64),
    Observe {
        partition: u16,
        revision: u64,
        total: usize,
        members: Vec<Member>,
    },
    Leader(usize),
    Transfer(usize, u64),
    Rotate,
    Grant(Addresses, u64),
    Seed(usize),
    Manifest(u64),
    Confirm,
    Arm(u64),
    End(u64, u64),
    Commands(bool),
    Resources,
    Remove(u64),
    Repair(Box<FleetBootBinding>),
    Proof(usize),
    Verify,
    Close,
}

struct Pipe {
    child: Child,
    tx: ChildStdin,
    rx: Lines<BufReader<ChildStdout>>,
}

impl Pipe {
    async fn write(&mut self, request: &impl Serialize) -> Result<()> {
        let mut line = serde_json::to_vec(request)?;
        line.push(b'\n');
        self.tx.write_all(&line).await?;
        Ok(())
    }

    async fn response<T: DeserializeOwned>(&mut self) -> Result<T> {
        while let Some(line) = self.rx.next_line().await? {
            if let Some(json) = line.strip_prefix("worker ") {
                return Ok(serde_json::from_str(json)?);
            }
        }
        anyhow::bail!("storage process stopped without a reply")
    }

    async fn join(&mut self) -> Result<()> {
        self.tx.shutdown().await?;
        ensure!(
            tokio::time::timeout(TIMEOUT * 3, self.child.wait())
                .await??
                .success(),
            "storage worker failed"
        );
        Ok(())
    }
}

struct Worker {
    pid: u32,
    addresses: Addresses,
    pipe: AsyncMutex<Pipe>,
}

impl Worker {
    async fn spawn(index: usize, ca: &Issuer) -> Result<Self> {
        let mut child = Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "--test-threads=1",
                "--color=never",
                "--ignored",
                "--nocapture",
                "raft::discovery::quorum_tests::process_fleet::worker::storage_owner",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let pid = child.id().context("missing worker PID")?;
        let mut pipe = Pipe {
            tx: child.stdin.take().context("stdin")?,
            rx: BufReader::new(child.stdout.take().context("stdout")?).lines(),
            child,
        };
        // Ephemeral test CA only travels over inherited, private pipes.
        pipe.write(&(index, ca.key().serialize_der())).await?;
        let (actual, addresses): (u32, Addresses) =
            tokio::time::timeout(TIMEOUT * 8, pipe.response()).await??;
        ensure!(pid == actual && addresses.iter().all(|a| a.ip().is_loopback()));
        Ok(Self {
            pid,
            addresses,
            pipe: AsyncMutex::new(pipe),
        })
    }

    async fn ask<T: DeserializeOwned>(&self, action: Action) -> Result<T> {
        tokio::time::timeout(TIMEOUT * 10, async {
            let mut pipe = self.pipe.lock().await;
            pipe.write(&action).await?;
            pipe.response().await
        })
        .await?
        .with_context(|| format!("storage process {}", self.pid))
    }

    async fn run(&self, action: Action) -> Result<()> {
        self.ask(action).await
    }
}

pub(in super::super) struct Workers {
    live: BTreeMap<usize, Worker>,
    stopped: Mutex<Option<StorageSample>>,
    removed: AtomicBool,
}

fn id(index: usize) -> Result<NodeId> {
    Ok(NodeId::new([4 + u8::try_from(index)?; 16])?)
}

fn histories(f: &Fixture) -> Result<[GroupHistory; 2]> {
    let make = |namespace, group, incarnation| -> Result<_> {
        Ok(GroupHistory {
            cluster: f.declaration.namespace.cluster,
            namespace,
            group: GroupId::new([group; 16])?,
            incarnation: IncarnationId::new([incarnation; 16])?,
        })
    };
    Ok([
        make(f.declaration.namespace.namespace, 3, 7)?,
        make(f.additional_namespaces[0].namespace.namespace, 181, 182)?,
    ])
}

fn adapter(f: &Fixture) -> Result<Catalog> {
    Ok(Catalog::new(
        f.store.clone(),
        CatalogOptions {
            prefix: "managed/".into(),
            ..Default::default()
        },
    )?)
}

async fn publish(f: &Fixture, index: usize) -> Result<()> {
    let mut database = f.clone();
    if index == 1 {
        database.declaration = f.additional_namespaces[0].clone();
    }
    let declaration = &database.declaration;
    let adapter = adapter(f)?;
    let history = histories(f)?[index];
    let standby = f
        .catalog
        .observe_managed_standby(&adapter, declaration, DirectoryLimits::default(), TIMEOUT)
        .await?;
    let (reserve, publication, creation) = if index == 0 {
        (60, 121, 150)
    } else {
        (210, 183, 184)
    };
    let cut = f.catalog.read(TIMEOUT).await?;
    let request_group = |n| -> Result<_> {
        Ok(RaftManagedFirstGroupRequest {
            reservation: request(n, cut.revision()),
            standby,
            publication: ProposalId::new([publication; 16])?,
            group: CellGroupBirthSpec {
                history,
                range: CellRange::all(),
                epoch: RouteEpoch::new(1)?,
                creation: ProposalId::new([creation; 16])?,
                voters: (0..3)
                    .map(|i| {
                        Ok(InitialMember {
                            member: MemberId::new(i as u64 + 1)?,
                            node: id(i)?,
                        })
                    })
                    .collect::<Result<_>>()?,
                learners: Vec::new(),
            },
        })
    };
    let reserved = f
        .catalog
        .reserve_managed_first_group(
            &adapter,
            declaration,
            request_group(reserve)?,
            DirectoryLimits::default(),
            TIMEOUT,
        )
        .await?;
    let cut = f.catalog.read(TIMEOUT).await?;
    f.catalog
        .publish_managed_first_group(&reserved, &request(reserve + 1, cut.revision()), TIMEOUT)
        .await?;
    let disk = tempfile::tempdir()?;
    fixture::archives::initialize(&database, &adapter, history, disk.path()).await
}

impl Workers {
    fn active(&self) -> impl Iterator<Item = (&usize, &Worker)> {
        self.live
            .iter()
            .filter(|&(&i, _)| i != 1 || !self.removed.load(Ordering::Acquire))
    }

    async fn start(f: &Fixture, ca: &Issuer) -> Result<Self> {
        for n in 5..=7 {
            peer_fixture(f, n).await?;
        }
        let mut workers = Self {
            live: BTreeMap::new(),
            stopped: Mutex::new(None),
            removed: AtomicBool::new(false),
        };
        for i in 0..4 {
            let w = Worker::spawn(i, ca)
                .await
                .with_context(|| format!("boot host {i}"))?;
            workers.live.insert(i, w);
        }
        let pids: Vec<_> = workers.live.values().map(|w| w.pid).collect();
        eprintln!(
            "verified storage PIDs {}",
            json!({"coordinator":std::process::id(),"storage":pids})
        );
        for w in workers.live.values() {
            w.run(Action::Capacity).await?;
        }
        workers.activate(f, 0).await?;
        Ok(workers)
    }

    async fn activate(&self, f: &Fixture, index: usize) -> Result<()> {
        publish(f, index).await?;
        for (_, w) in self.active().take(3) {
            w.run(Action::Activate(index)).await?;
        }
        self.leader(index).await?;
        Ok(())
    }

    async fn leader(&self, index: usize) -> Result<usize> {
        tokio::time::timeout(fixture::LEADER_TIMEOUT, async {
            loop {
                for (&i, w) in self.active() {
                    if w.ask::<bool>(Action::Leader(index)).await? {
                        return Ok(i);
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .context("elect storage leader")?
    }

    async fn transfer(&self, index: usize, target: usize) -> Result<()> {
        let current = self.leader(index).await?;
        if current != target {
            self.live[&current]
                .run(Action::Transfer(index, target as u64 + 1))
                .await?;
            tokio::time::timeout(TIMEOUT, async {
                while self.leader(index).await? != target {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Ok::<_, anyhow::Error>(())
            })
            .await??;
        }
        Ok(())
    }

    pub(in super::super) async fn observations(
        &self,
        rosters: &BTreeMap<u16, Roster>,
        revision: u64,
        total: usize,
    ) -> Result<Vec<Observation>> {
        let mut samples = Vec::new();
        for (&i, w) in self.active() {
            let node = id(i)?;
            let (&partition, roster) = rosters
                .iter()
                .find(|(_, r)| r.contains_key(&node))
                .context("worker missing from roster")?;
            let (count, recent, current) = w
                .ask(Action::Observe {
                    partition,
                    revision,
                    total,
                    members: roster.values().map(Member::from).collect(),
                })
                .await?;
            samples.push((node, count, recent, current));
        }
        Ok(samples)
    }

    pub(super) async fn arm(&self, revision: u64) -> Result<()> {
        for (_, w) in self.active() {
            w.run(Action::Arm(revision)).await?;
        }
        Ok(())
    }

    pub(super) async fn commands(&self, hot: bool) -> Result<usize> {
        self.live[&0].ask(Action::Commands(hot)).await
    }

    pub(super) async fn collect(&self, start: u64, end: u64) -> Result<Vec<StorageSample>> {
        let mut samples = Vec::new();
        for (_, w) in self.active() {
            samples.push(w.ask(Action::End(start, end)).await?);
        }
        if let Some(closed) = self.stopped.lock().unwrap().take() {
            samples.push(closed);
        }
        Ok(samples)
    }

    async fn close(&self) -> Result<()> {
        let mut failures = Vec::new();
        for (_, w) in self.active() {
            if let Err(error) = w.run(Action::Close).await {
                failures.push(error);
            }
            if let Err(error) = w.pipe.lock().await.join().await {
                failures.push(error);
            }
        }
        ensure!(failures.is_empty(), "worker shutdown failed: {failures:?}");
        Ok(())
    }
}

impl Workers {
    async fn prepare(&self, f: &Fixture) -> Result<u64> {
        self.activate(f, 1).await?;
        let revision = f.catalog.read(TIMEOUT).await?.revision();
        for w in self.live.values() {
            w.run(Action::Check(revision)).await?;
        }
        self.transfer(0, 0).await?;
        self.live[&0].run(Action::Rotate).await?;
        Ok(f.catalog.read(TIMEOUT).await?.revision())
    }

    async fn seed(&self, revision: u64) -> Result<()> {
        let origin = self.live[&0].addresses;
        for w in self.live.values().skip(1) {
            w.run(Action::Grant(origin, revision)).await?;
        }
        for group in 0..2 {
            self.transfer(group, 0).await?;
            self.live[&0].run(Action::Seed(group)).await?;
            for w in self.live.values().take(3) {
                w.run(Action::Manifest(2 * (group as u64 + 1))).await?;
            }
        }
        self.transfer(1, 1).await?;
        self.live[&0].run(Action::Confirm).await?;
        Ok(())
    }

    async fn repair(&self, since: u64) -> Result<u64> {
        ensure!(
            self.leader(0).await? != 1 && self.leader(1).await? == 1,
            "expected follower and leader loss"
        );
        let failed = &self.live[&1];
        let (boot, counts): (FleetBootBinding, StorageSample) =
            failed.ask(Action::Remove(since)).await?;
        failed.pipe.lock().await.join().await?;
        ensure!(boot.node == id(1)?.bytes());
        self.removed.store(true, Ordering::Release);
        *self.stopped.lock().unwrap() = Some(counts);
        // The controller must ask the live owners for fresh evidence on
        // each retry, even though there is only one eligible replacement.
        let revision = tokio::time::timeout(TIMEOUT * 35, async {
            let mut pipe = self.live[&0].pipe.lock().await;
            pipe.write(&Action::Repair(Box::new(boot))).await?;
            loop {
                let (target, revision): (Option<usize>, u64) = pipe.response().await?;
                let Some(i) = target else {
                    return Ok::<_, anyhow::Error>(revision);
                };
                ensure!(matches!(i, 2 | 3));
                let resources: Resources = self.live[&i].ask(Action::Resources).await?;
                pipe.write(&resources).await?;
            }
        })
        .await??;
        for group in 0..2 {
            let leader = self.leader(group).await?;
            self.live[&leader].run(Action::Proof(group)).await?;
        }
        self.live[&0].run(Action::Verify).await?;
        eprintln!("verified two repaired RF3 groups, four cell receipts and terminal removal");
        Ok(revision)
    }
}

pub(super) async fn trial(f: Fixture, ca: Arc<Issuer>, mut prepared: Prepared) -> Result<()> {
    let workers = Arc::new(Workers::start(&f, &ca).await?);
    prepared.workers = Some(workers.clone());
    let fleet = workers.clone();
    let domain = f.domain.clone();
    let result = domain
        .run(
            prepared.with_services(Vec::new(), move |monitors, services, work| async move {
                let Some(Workload::Full(load, meter)) = work else {
                    anyhow::bail!("requires all-paths workload")
                };
                let rx = monitors[0].loopback_updates().context("service watch")?;
                let converge = |n, revision| {
                    partition_tests::wait_for_convergence(
                        &rx,
                        &monitors,
                        n,
                        revision,
                        &services,
                        None,
                        Some(&fleet),
                    )
                };
                let revision = Box::pin(fleet.prepare(&f)).await?;
                Box::pin(converge(1000, revision)).await?;
                fleet.seed(revision).await?;
                Box::pin(meter.run(&load, &monitors, revision, Storage::Independent(&fleet)))
                    .await?;
                fleet.arm(revision).await?;
                let repair = meter.begin("repair");
                let removed = Box::pin(fleet.repair(repair.since)).await?;
                repair
                    .complete(json!({"groups":2,"receipts":4}), Some(&fleet))
                    .await?;
                Box::pin(converge(999, removed)).await?;
                for (_, w) in fleet.active() {
                    w.run(Action::Check(removed)).await?;
                }
                Ok(services)
            }),
        )
        .await;
    let shutdown = workers.close().await;
    result??;
    shutdown
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "four-process RustFS storage and repair preflight"]
async fn storage_preflight() -> Result<()> {
    ensure!(enabled()?);
    let meter = Meter::default();
    let (backing, history, _) = meter.open()?;
    let mut store = fixture::fault::Store::around(backing);
    store.availability_store = Some(history);
    let application: Arc<dyn Application> = Arc::new(
        Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_class(counter_class()?)?,
    );
    let class = application.resolve_raft_class("Counter")?;
    let f = Box::pin(Fixture::with_discovery_partitions(
        false,
        vec![
            (class.clone(), Durability::Quorum),
            (class, Durability::Quorum),
        ],
        application,
        Arc::new(store),
        // Without the 996 service listeners, two of the four managed
        // owners would have no peer in their seven-partition buckets.
        std::num::NonZeroU16::MIN,
    ))
    .await?;
    let ca = super::super::service_owner_tests::issuer()?;
    let domain = f.domain.clone();
    let result = domain
        .run(async {
            let workers = Box::pin(Workers::start(&f, &ca)).await?;
            let revision = Box::pin(workers.prepare(&f)).await?;
            workers.seed(revision).await?;
            workers.arm(revision).await?;
            let repair = meter.begin("repair");
            workers.repair(repair.since).await?;
            repair
                .complete(json!({"groups":2,"receipts":4}), Some(&workers))
                .await?;
            workers.close().await
        })
        .await;
    domain.shutdown().await;
    result?
}
