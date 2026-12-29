// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! SDK/native/Axum reads use actual admission, Raft persistence and SQL callbacks.
use super::read_gate as gate;
use super::*;
use crate::storage_fault;
use cellule::raft::hosting::RaftCellsOperator;
use cellule::raft::verification::cell_groups::CellGroupStatus;
use futures_util::{future::BoxFuture, FutureExt};
use std::sync::atomic::AtomicU64;

#[path = "cell_group_routing_read_configuration.rs"]
mod configuration;
#[path = "cell_group_routing_read_evidence.rs"]
mod evidence;
#[path = "cell_group_routing_read_pending.rs"]
mod pending;

#[derive(Clone, Copy, Debug)]
enum Ingress {
    Sdk,
    Native,
    Axum,
}

#[derive(Debug)]
enum Read {
    Selected(ProposalId, serde_json::Value),
    GenerationRefused(ProposalId),
}

type ReadCall = (ProposalId, BoxFuture<'static, Result<Read>>);
type Waiter = (ProposalId, tokio::task::JoinHandle<Result<Read>>);

#[derive(Default)]
struct Waiters([Option<Waiter>; 2]);

impl Drop for Waiters {
    fn drop(&mut self) {
        for (_, task) in self.0.iter_mut().filter_map(Option::take) {
            task.abort();
        }
    }
}

impl Waiters {
    fn start(&mut self, index: usize, (invocation, read): ReadCall) {
        assert!(self.0[index].is_none());
        self.0[index] = Some((invocation, tokio::spawn(read)));
    }

    async fn finish(&mut self, index: usize) -> Result<Read> {
        self.0[index]
            .take()
            .context("public query waiter")?
            .1
            .await?
    }

    async fn cancel(&mut self, index: usize) -> Result<ProposalId> {
        let (invocation, task) = self.0[index].take().context("entered query waiter")?;
        task.abort();
        ensure!(task.await.unwrap_err().is_cancelled());
        Ok(invocation)
    }
}

struct Drill<'a> {
    run: String,
    local: usize,
    cluster: &'a nodes::Cluster,
    callbacks: &'a Arc<gate::Callbacks>,
    filesystem: &'a Arc<storage_fault::Gate>,
    client: reqwest::Client,
    queries: &'a AtomicU64,
    retry: u64,
}

fn unix_ms() -> Result<u64> {
    Ok(u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis(),
    )?)
}

impl Drill<'_> {
    fn host(&self) -> &RaftCells {
        &self.cluster.managed.hosts[self.local]
    }

    fn history(&self, name: &str) -> Result<CellHistory> {
        let group = self.cluster.managed.history;
        counter::history(group.cluster, group.namespace, name)
    }

    async fn wait(&self, label: &str, mut ready: impl FnMut() -> Result<bool>) -> Result<()> {
        // The reads were admitted earlier, so they give up before this wait
        // does. Look at the node while they still wait.
        let halfway = tokio::time::Instant::now() + TIMEOUT / 2;
        let mut seen = None;
        tokio::time::timeout(TIMEOUT, async {
            while !ready()? {
                self.callbacks.clean()?;
                if seen.is_none() && tokio::time::Instant::now() >= halfway {
                    seen = Some(self.state().await?);
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .with_context(|| {
            let seen = seen.as_deref().unwrap_or("no answer");
            format!("{label}; halfway: {seen}")
        })??;
        self.callbacks.clean()
    }

    /// The local group, its reads, and each operation that has not ended yet.
    async fn state(&self) -> Result<String> {
        let host = RaftCellsOperator::new(self.host());
        let group = host
            .group(self.cluster.managed.history)?
            .observe(TIMEOUT)
            .await?;
        let usage = host.resource_usage();
        let unfinished: Vec<_> = host
            .performance()
            .operations
            .into_iter()
            .map(|o| {
                let ended = o.succeeded + o.failed + o.abandoned;
                (o.name, o.started.saturating_sub(ended))
            })
            .filter(|(_, count)| *count != 0)
            .collect();
        Ok(format!(
            "{:?}, {:?}, queued reads {}, pins {}, admitted {}, in callback {:?}, unfinished {unfinished:?}",
            group.role,
            group.status,
            group.queued_linearizable_reads,
            usage.runtime.read_pins.items,
            usage.host.controller.ordinary.items,
            self.callbacks.entered(),
        ))
    }

    fn sample(&self) -> Result<[u64; 2]> {
        let snapshot = RaftCellsOperator::new(self.host()).performance();
        ensure!(snapshot.available && !snapshot.saturated);
        let mut values = [0; 2];
        for (n, name) in [
            "cell_linearizable_read_cohorts_started",
            "cell_linearizable_read_cohort_joins",
        ]
        .into_iter()
        .enumerate()
        {
            values[n] = snapshot
                .counters
                .iter()
                .find(|c| c.name == name)
                .context("read observation")?
                .value;
        }
        Ok(values)
    }

    async fn drained(&self) -> Result<()> {
        self.wait("join physical query owners", || {
            let usage = RaftCellsOperator::new(self.host()).resource_usage();
            Ok(usage.runtime.read_pins.items == 0 && usage.host.controller.ordinary.items == 0)
        })
        .await
    }

    fn read(&self, ingress: Ingress, name: &'static str) -> ReadCall {
        let ordinal = self.queries.fetch_add(1, Ordering::AcqRel) + 1;
        let invocation = ProposalId::new((1000_u128 + u128::from(ordinal)).to_be_bytes()).unwrap();
        let run = self.run.clone();
        evidence::emit(serde_json::json!({
            "event": "request", "run": run, "invocation": hex::encode(invocation.bytes()),
            "ingress": format!("{ingress:?}"), "history": format!("{:?}", self.history(name)),
            "requested_member": self.local + 1,
            "required": "linearizable_fresh_quorum", "timeout_ms": TIMEOUT.as_millis(),
            "max_attempts": 1, "attempt_ms": if matches!(ingress, Ingress::Sdk) { 5000 } else { 4000 },
        }));
        let cell = self
            .history(name)
            .and_then(|history| self.host().cell(history).map_err(Into::into));
        let url = self
            .cluster
            .web()
            .map(|web| web.url(self.local, matches!(ingress, Ingress::Axum), name));
        let member = self.local + 1;
        let client = self.client.clone();
        let read = async move {
            eprintln!("public cohort request ingress={ingress:?} cell={name} ordinal={ordinal}");
            if matches!(ingress, Ingress::Sdk) {
                let cell = cell?;
                eprintln!("public SDK cohort invocation={invocation:?}");
                let result = cell
                    .query(
                        invocation,
                        &cell.contract("Get")?,
                        vec![],
                        QueryOptions {
                            consistency: QueryConsistency::Linearizable,
                            routing: QueryRouting::Local,
                            max_attempts: 1,
                            timeout: TIMEOUT,
                            ..Default::default()
                        },
                    )
                    .await;
                return match result {
                    Ok(reply) => Ok(Read::Selected(
                        invocation,
                        serde_json::json!({
                            "cell": reply.version.history.cell.as_str(),
                            "value": i64::from_be_bytes(reply.result.as_slice().try_into()?),
                            "sequence": reply.version.sequence.get(),
                            "version_token": reply.version_token.as_str(),
                            "served_by": reply.served_by.get(),
                        }),
                    )),
                    Err(error) if error.is_not_leader() => Ok(Read::GenerationRefused(invocation)),
                    Err(error) => Err(anyhow::anyhow!("SDK query refused: {error}")),
                };
            }
            let reply = http::Web::send(
                client
                    .get(url?)
                    .header("x-query-id", hex::encode(invocation.bytes()))
                    .header("x-read-consistency", "linearizable")
                    .header("x-query-members", member)
                    .header("x-query-attempt-ms", "4000"),
                format!("public cohort {ingress:?} {name} ordinal={ordinal}"),
            )
            .await?;
            if reply.status == 503 {
                reply.refused(503, "NotLeader { leader: None }")?;
                Ok(Read::GenerationRefused(invocation))
            } else {
                Ok(Read::Selected(invocation, reply.success()?))
            }
        };
        (
            invocation,
            async move {
                let result = read.await;
                evidence::outcome(&run, invocation, &result);
                result
            }
            .boxed(),
        )
    }

    fn verify(&self, reply: Read, expected: &CommandReceipt) -> Result<()> {
        let Read::Selected(invocation, reply) = reply else {
            anyhow::bail!("unexpected term refusal");
        };
        ensure!(reply["cell"].as_str() == Some(expected.version.history.cell.as_str()));
        ensure!(
            reply["value"].as_i64()
                == Some(i64::from_be_bytes(expected.result.as_slice().try_into()?))
        );
        ensure!(reply["sequence"].as_u64() == Some(expected.version.sequence.get()));
        ensure!(reply["served_by"].as_u64() == Some(self.local as u64 + 1));
        let token = CellVersionToken::from_encoded(
            reply["version_token"]
                .as_str()
                .context("query version token")?,
        )?;
        let observed = Fixture::version_keys()?.verify_cell(
            &token,
            &expected.version.history,
            self.cluster.managed.fixtures[0]
                .declaration
                .namespace
                .schema_digest,
            unix_ms()?,
        )?;
        ensure!(
            observed.version == expected.version
                && observed.witness.group == expected.witness.group
        );
        ensure!(observed.witness.position.index >= expected.witness.position.index);
        evidence::emit(serde_json::json!({
            "event": "verified_result", "run": self.run, "invocation": hex::encode(invocation.bytes()),
            "version": format!("{:?}", observed.version), "witness": format!("{:?}", observed.witness),
            "served_by": reply["served_by"], "value": reply["value"],
        }));
        Ok(())
    }

    fn options(&self, ordinal: u8) -> CommandOptions {
        CommandOptions {
            durability: Durability::S3,
            timeout: TIMEOUT,
            ..CommandOptions::new(
                CommandId::new(ClientId::new([210 + ordinal; 16]).unwrap(), 1).unwrap(),
                self.retry,
            )
        }
    }

    async fn write(
        &self,
        leader: usize,
        name: &str,
        delta: i64,
        ordinal: u8,
    ) -> Result<CommandReceipt> {
        let cell = self.cluster.managed.hosts[leader].cell(self.history(name)?)?;
        let receipt = cell
            .command(
                &cell.contract("Increment")?,
                delta.to_be_bytes().to_vec(),
                self.options(ordinal),
            )
            .await?;
        ensure!(receipt.durability == Durability::S3);
        eprintln!(
            "public cohort gating command {:?}: S3 at {:?}",
            receipt.id, receipt.witness.position
        );
        evidence::emit(serde_json::json!({
            "event": "receipt", "run": self.run, "id": format!("{:?}", receipt.id),
            "version": format!("{:?}", receipt.version), "witness": format!("{:?}", receipt.witness),
            "required": "S3", "achieved": format!("{:?}", receipt.durability), "value": i64::from_be_bytes(receipt.result.as_slice().try_into()?),
        }));
        Ok(receipt)
    }

    /// Ask the leader to hand over. It refuses for a moment after each quorum
    /// check, until its followers answer again, so this call retries.
    async fn handoff(&self, from: usize, to: usize) -> Result<()> {
        let group = RaftCellsOperator::new(&self.cluster.managed.hosts[from])
            .group(self.cluster.managed.history)
            .with_context(|| format!("public cohort source group {from}"))?;
        let progress = group.replication_status(TIMEOUT).await?;
        group
            .transfer_leadership(
                LeadershipTransfer {
                    target: MemberId::new(to as u64 + 1)?,
                    expected_term: progress.term,
                    expected_revision: progress.membership_revision,
                },
                TIMEOUT,
            )
            .await
            .with_context(|| format!("public cohort handoff {from} -> {to}"))
    }

    async fn leader(&self, target: usize) -> Result<()> {
        let old = self
            .cluster
            .leader()
            .await
            .context("public cohort find current leader")?;
        if old != target {
            self.handoff(old, target).await?;
        }
        tokio::time::timeout(TIMEOUT, async {
            loop {
                let status = RaftCellsOperator::new(&self.cluster.managed.hosts[target])
                    .group(self.cluster.managed.history)?
                    .status()
                    .await?;
                if status.ready && status.leader == Some(target as u64 + 1) {
                    return Ok::<_, anyhow::Error>(());
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await??;
        Ok(())
    }

    async fn caught_up(&self, leader: usize) -> Result<()> {
        let floor = RaftCellsOperator::new(&self.cluster.managed.hosts[leader])
            .group(self.cluster.managed.history)?
            .status()
            .await?;
        tokio::time::timeout(TIMEOUT, async {
            loop {
                let local = RaftCellsOperator::new(self.host())
                    .group(self.cluster.managed.history)?
                    .status()
                    .await?;
                if local.term == floor.term
                    && local.leader == floor.leader
                    && local.applied.index >= floor.applied.index
                {
                    return Ok::<_, anyhow::Error>(());
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await??;
        Ok(())
    }

    /// Run `work` and hold the first log sync of the gated voter that starts
    /// while its group's status is `selected`. Archive and other engine metadata
    /// also sync that log, so its next sync need not belong to `work`.
    async fn hold_sync(
        &self,
        work: impl std::future::Future<Output = Result<()>>,
        selected: impl Fn(&CellGroupStatus) -> bool,
    ) -> Result<storage_fault::Release> {
        let group = RaftCellsOperator::new(&self.cluster.managed.hosts[0])
            .group(self.cluster.managed.history)?;
        let (candidates, mut syncing) = tokio::sync::mpsc::unbounded_channel();
        *self.filesystem.sync_when.lock().unwrap() = Some(Arc::new(move || {
            let (reply, answer) = std::sync::mpsc::sync_channel(1);
            if candidates.send(reply).is_err() {
                return false;
            }
            answer.recv().unwrap_or(false)
        }));
        let sync = self.filesystem.arm(storage_fault::HOLD_SYNC);
        let held = async {
            loop {
                cellule::asyncrt::select! {
                    _ = self.filesystem.entered.notified() => return Ok::<_, anyhow::Error>(()),
                    Some(reply) = syncing.recv() => {
                        let _ = reply.send(selected(&group.status().await?));
                    }
                }
            }
        };
        tokio::time::timeout(TIMEOUT, async { tokio::try_join!(work, held) }).await??;
        Ok(sync)
    }

    async fn prequeued(
        &self,
        ingress: Ingress,
        expected: &[CommandReceipt; 2],
        cancel: bool,
    ) -> Result<()> {
        self.leader(1).await?;
        self.caught_up(1).await?;
        self.evidence(&format!("prequeued_start_{ingress:?}_cancel={cancel}"))
            .await?;
        let old_term = RaftCellsOperator::new(self.host())
            .group(self.cluster.managed.history)?
            .status()
            .await?
            .term;
        let before = self.sample()?;
        let ordinary = RaftCellsOperator::new(self.host())
            .resource_usage()
            .host
            .controller
            .ordinary;
        ensure!(ordinary.items == 0 && ordinary.max_items == 2);
        let sync = self
            .hold_sync(self.handoff(1, 0), |status| status.term > old_term)
            .await
            .context("hold a log sync of the handoff")?;
        let held_status = RaftCellsOperator::new(self.host())
            .group(self.cluster.managed.history)?
            .status()
            .await?;
        ensure!(
            held_status.term > old_term,
            "the held sync must belong to the actual handoff"
        );
        let callbacks = self.callbacks.arm();
        let mut reads = Waiters::default();
        reads.start(0, self.read(ingress, "one"));
        reads.start(1, self.read(ingress, "two"));
        let group = RaftCellsOperator::new(self.host()).group(self.cluster.managed.history)?;
        tokio::time::timeout(TIMEOUT, async {
            loop {
                let usage = RaftCellsOperator::new(self.host()).resource_usage();
                if usage.runtime.read_pins.items == 2
                    && usage.host.controller.ordinary.items == 2
                    && group.observe(TIMEOUT).await?.queued_linearizable_reads == 2
                {
                    return self.callbacks.clean();
                }
                self.callbacks.clean()?;
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .context("two public reads in the Raft actor queue behind actual persistence")??;
        ensure!(self.sample()? == before);
        self.evidence("prequeued_admitted_behind_sync").await?;
        drop(sync);
        self.wait("cohort selected separate image pins", || {
            Ok(self.callbacks.entered().is_some()
                && RaftCellsOperator::new(self.host())
                    .resource_usage()
                    .runtime
                    .read_pins
                    .items
                    == 2)
        })
        .await?;
        let after = self.sample()?;
        ensure!(
            after == [before[0] + 1, before[1] + 1],
            "prequeued {ingress:?} reads (cancel={cancel}) must share one barrier, cohort and join counts {before:?} -> {after:?}"
        );
        self.evidence("shared_barrier_independent_pins").await?;
        let cancelled = if cancel {
            let index = self
                .callbacks
                .entered()
                .context("entered physical callback")?;
            let invocation = reads.cancel(index).await?;
            evidence::emit(
                serde_json::json!({"event": "caller_cancelled", "run": self.run, "invocation": hex::encode(invocation.bytes()), "waiter_joined": true}),
            );
            Some(index)
        } else {
            None
        };
        let retained = RaftCellsOperator::new(self.host()).resource_usage();
        ensure!(
            retained.runtime.read_pins.items == 2 && retained.host.controller.ordinary.items == 2
        );
        ensure!(
            retained.host.controller.ordinary.max_items == ordinary.max_items
                && retained.host.controller.ordinary.max_bytes == ordinary.max_bytes
        );
        if cancel {
            self.evidence("cancelled_waiter_retains_physical_pins")
                .await?;
        }
        drop(callbacks);
        for (index, receipt) in expected.iter().enumerate() {
            if cancelled != Some(index) {
                self.verify(reads.finish(index).await?, receipt)?;
            }
        }
        self.drained().await?;
        self.evidence("prequeued_drained").await?;
        eprintln!("public cohort {ingress:?}: two queued reads, one barrier, separate pins, cancelled={cancel}");
        Ok(())
    }

    async fn late(&self, ingress: Ingress, expected: &[CommandReceipt; 2]) -> Result<()> {
        self.leader(0).await?;
        self.evidence(&format!("late_start_{ingress:?}")).await?;
        let before = self.sample()?;
        let callbacks = self.callbacks.arm();
        let mut reads = Waiters::default();
        reads.start(0, self.read(ingress, "one"));
        self.wait("first query entered its immutable image", || {
            Ok(self.callbacks.entered() == Some(0))
        })
        .await?;
        ensure!(self.sample()? == [before[0] + 1, before[1]]);
        reads.start(1, self.read(ingress, "two"));
        self.wait(
            "later arrival initiates a fresh barrier and its own pin",
            || {
                Ok(self.sample()?[0] == before[0] + 2
                    && RaftCellsOperator::new(self.host())
                        .resource_usage()
                        .runtime
                        .read_pins
                        .items
                        == 2)
            },
        )
        .await?;
        ensure!(self.sample()? == [before[0] + 2, before[1]]);
        self.evidence("late_arrival_has_second_barrier_and_pin")
            .await?;
        drop(callbacks);
        self.verify(reads.finish(0).await?, &expected[0])?;
        self.verify(reads.finish(1).await?, &expected[1])?;
        self.drained().await?;
        self.evidence("late_drained").await?;
        eprintln!("public cohort {ingress:?}: later arrival used a second barrier with original two-slot admission");
        Ok(())
    }

    async fn term(&self, ingress: Ingress, ordinal: u8) -> Result<CommandReceipt> {
        self.leader(1).await?;
        self.caught_up(1).await?;
        self.evidence(&format!("term_start_{ingress:?}")).await?;
        let old = RaftCellsOperator::new(self.host())
            .group(self.cluster.managed.history)?
            .status()
            .await?
            .term;
        let sync = self.filesystem.arm(storage_fault::HOLD_SYNC);
        let (entered, receipt) = tokio::join!(
            tokio::time::timeout(TIMEOUT, self.filesystem.entered.notified()),
            self.write(1, "one", 1, ordinal)
        );
        entered?;
        let receipt = receipt?;
        let callbacks = self.callbacks.queries.load(Ordering::Acquire);
        let mut reads = Waiters::default();
        reads.start(0, self.read(ingress, "one"));
        reads.start(1, self.read(ingress, "two"));
        self.wait("public reads queued before term cut", || {
            let usage = RaftCellsOperator::new(self.host()).resource_usage();
            Ok(usage.runtime.read_pins.items == 2 && usage.host.controller.ordinary.items == 2)
        })
        .await?;
        self.evidence("term_reads_admitted_behind_sync").await?;
        RaftCellsOperator::new(self.host())
            .group(self.cluster.managed.history)?
            .status()
            .await?;
        self.leader(2).await?;
        ensure!(
            RaftCellsOperator::new(self.host())
                .group(self.cluster.managed.history)?
                .status()
                .await?
                .term
                == old
        );
        drop(sync);
        ensure!(
            matches!(reads.finish(0).await?, Read::GenerationRefused(_))
                && matches!(reads.finish(1).await?, Read::GenerationRefused(_))
        );
        ensure!(self.callbacks.queries.load(Ordering::Acquire) == callbacks);
        ensure!(
            RaftCellsOperator::new(self.host())
                .group(self.cluster.managed.history)?
                .status()
                .await?
                .term
                > old
        );
        let replayed = self.write(2, "one", 1, ordinal).await?;
        ensure!(
            receipt.id == replayed.id
                && receipt.result == replayed.result
                && receipt.version == replayed.version
        );
        self.drained().await?;
        self.evidence("term_refused_and_drained").await?;
        for (index, host) in self.cluster.managed.hosts[..3].iter().enumerate() {
            ensure!(
                !RaftCellsOperator::new(host).is_closed(),
                "handoff closed voter {index}"
            );
            RaftCellsOperator::new(host)
                .group(self.cluster.managed.history)?
                .status()
                .await?;
        }
        eprintln!("public cohort {ingress:?}: actual higher term refused queued reads without callback; S3 command replay unchanged");
        Ok(receipt)
    }
}

pub(super) async fn run(make: Option<RoutingStoreFactory>) -> Result<()> {
    for rooted in [false, true] {
        Box::pin(run_cluster(rooted, true, make)).await?;
        Box::pin(run_cluster(rooted, false, make)).await?;
    }
    Ok(())
}

async fn run_cluster(rooted: bool, full: bool, make: Option<RoutingStoreFactory>) -> Result<()> {
    let callbacks = Arc::new(gate::Callbacks::default());
    let query_callback = callbacks.clone();
    let command_callback = callbacks.clone();
    let filesystem = storage_fault::Gate::new(None);
    let mut cluster = Box::pin(nodes::Cluster::start_with_read_control(
        rooted,
        Arc::new(match make {
            Some(make) => fault::Store::around(make(
                if full {
                    "routing-read-cohorts-full"
                } else {
                    "routing-read-cohorts-configuration"
                },
                rooted,
            )?),
            None => fault::Store::default(),
        }),
        Arc::new(storage_fault::FaultFileSystem {
            gate: filesystem.clone(),
        }),
        Arc::new(move || {
            command_callback.commands.fetch_add(1, Ordering::AcqRel);
        }),
        Arc::new(move |cell| query_callback.query(cell)),
    ))
    .await?;
    let work = async {
        cluster.authorize_commands()?;
        cluster.bind()?;
        let queries = AtomicU64::new(0);
        let drill = Drill {
            run: format!("extents={rooted},full={full}"),
            local: 0,
            cluster: &cluster,
            callbacks: &callbacks,
            filesystem: &filesystem,
            client: reqwest::Client::builder()
                .no_proxy()
                .timeout(TIMEOUT + Duration::from_secs(1))
                .build()?,
            queries: &queries,
            retry: unix_ms()? + 60_000,
        };
        drill.leader(1).await?;
        for (name, tag) in [("one", 181), ("two", 182)] {
            cluster.managed.hosts[1]
                .cell(drill.history(name)?)?
                .enroll(
                    CellEnrollmentRequest {
                        creation: ProposalId::new([tag; 16])?,
                        durability: Durability::Quorum,
                    },
                    TIMEOUT,
                )
                .await?;
        }
        let mut expected = [
            drill.write(1, "one", 1, 1).await?,
            drill.write(1, "two", 2, 2).await?,
        ];
        if full {
            drill.invalid_query_ids().await?;
            for (ordinal, ingress) in [Ingress::Sdk, Ingress::Native, Ingress::Axum]
                .into_iter()
                .enumerate()
            {
                Box::pin(drill.prequeued(ingress, &expected, false))
                    .await
                    .with_context(|| format!("completed queued ingress={ingress:?}"))?;
                Box::pin(drill.prequeued(ingress, &expected, true))
                    .await
                    .with_context(|| format!("queued ingress={ingress:?}"))?;
                Box::pin(drill.late(ingress, &expected))
                    .await
                    .with_context(|| format!("late ingress={ingress:?}"))?;
                expected[1] =
                    Box::pin(drill.pending_late(ingress, &expected[0], 9 + ordinal as u8))
                        .await
                        .with_context(|| format!("pending late ingress={ingress:?}"))?;
                expected[0] = Box::pin(drill.term(ingress, 3 + ordinal as u8)).await?;
                ensure!(callbacks.commands.load(Ordering::Acquire) == 4 + 2 * ordinal);
                ensure!(callbacks.queries.load(Ordering::Acquire) == 8 * (ordinal + 1));
            }
        }
        let ingress = if full {
            [Ingress::Sdk, Ingress::Native]
        } else {
            [Ingress::Axum, Ingress::Sdk]
        };
        Box::pin(drill.configuration(ingress, &expected)).await?;
        ensure!(callbacks.commands.load(Ordering::Acquire) == if full { 10 } else { 4 });
        callbacks.clean()?;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    callbacks.resume();
    let joined = cluster.close().await;
    if work.is_err() || joined.is_err() {
        for root in std::mem::take(&mut cluster.managed.roots) {
            eprintln!(
                "retained public read cohort disk: {}",
                root.keep().display()
            );
        }
    }
    cluster.managed.fixtures[0].domain.shutdown().await;
    work.with_context(|| format!("public read cohorts extents={rooted}"))?;
    joined?;
    evidence::emit(serde_json::json!({
        "event": "completed", "run": format!("extents={rooted},full={full}"),
        "external_store": make.is_some(), "joined": true,
        "commands": callbacks.commands.load(Ordering::Acquire),
        "queries": callbacks.queries.load(Ordering::Acquire),
    }));
    Ok(())
}
