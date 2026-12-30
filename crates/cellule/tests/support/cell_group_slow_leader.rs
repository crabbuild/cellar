// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Public RF3 command latency while only the leader's next log sync is held.
use super::{managed_fixture::*, storage_fault::*};
use anyhow::{ensure, Context, Result};
use cellule::raft::hosting::{RaftCellsOperator, RuntimeError};
use cellule::sdk::consensus::*;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Debug)]
enum Scenario {
    Benchmark,
    Pipeline,
    Gated,
    Sustained,
    SlowLeader,
    CatchUp,
    SlowFollower,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "timing benchmark with an injected 250 ms delay"]
async fn quorum_latency() -> Result<()> {
    for extents in [false, true] {
        eprintln!("extents={extents}");
        Box::pin(run(extents, Scenario::Benchmark)).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "four sequential commands during one 1 s leader log stall"]
async fn pipeline_latency() -> Result<()> {
    for extents in [false, true] {
        eprintln!("extents={extents}");
        Box::pin(run(extents, Scenario::Pipeline)).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "sequential write latency with frequent checkpoint and seal demand"]
async fn sustained_latency() -> Result<()> {
    for extents in [false, true] {
        eprintln!("extents={extents}");
        Box::pin(run(extents, Scenario::Sustained)).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pipeline_across_leader_syncs() -> Result<()> {
    for extents in [false, true] {
        eprintln!("extents={extents}");
        Box::pin(run(extents, Scenario::Gated))
            .await
            .with_context(|| format!("gated pipeline extents={extents}"))?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn first_two_durable_voters_commit() -> Result<()> {
    for scenario in [Scenario::SlowLeader, Scenario::SlowFollower] {
        for extents in [false, true] {
            Box::pin(run(extents, scenario))
                .await
                .with_context(|| format!("{scenario:?} extents={extents}"))?;
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_catches_up_with_one_follower_stalled() -> Result<()> {
    for extents in [false, true] {
        Box::pin(run(extents, Scenario::CatchUp))
            .await
            .with_context(|| format!("extents={extents}"))?;
    }
    Ok(())
}

async fn run(extents: bool, scenario: Scenario) -> Result<()> {
    if let Ok(filter) = tracing_subscriber::EnvFilter::try_from_default_env() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_test_writer()
            .try_init();
    }
    let gates = [Gate::new(None), Gate::new(None), Gate::new(None)];
    let mut first = Fixture::with_class(extents, counter_class()?).await?;
    first.small_segments = matches!(scenario, Scenario::Sustained);
    let mut cluster = Box::pin(ManagedCluster::start_with_filesystems(
        first,
        gates
            .iter()
            .map(|gate| {
                Arc::new(FaultFileSystem { gate: gate.clone() }) as Arc<dyn cellule_ltx::FileSystem>
            })
            .collect(),
    ))
    .await?;
    let domain = cluster.fixtures[0].domain.clone();
    let result = domain
        .run(async {
            if matches!(scenario, Scenario::Sustained) {
                Box::pin(measure_sustained(&cluster)).await
            } else if matches!(scenario, Scenario::Benchmark) {
                Box::pin(measure(&cluster, &gates, 5)).await
            } else if matches!(scenario, Scenario::Pipeline | Scenario::Gated) {
                Box::pin(measure_pipeline(
                    &cluster,
                    &gates,
                    matches!(scenario, Scenario::Gated),
                ))
                .await
            } else {
                Box::pin(check_quorum(&cluster, &gates, scenario)).await
            }
        })
        .await;
    let joined = close_group_nodes(std::mem::take(&mut cluster.nodes), &cluster.hosts).await;
    domain.shutdown().await;
    result??;
    joined
}

// A seed receipt can arrive with the final log sync or root write still
// pending on any voter. Do not let those writes consume a one-shot gate.
async fn settled_seed(cluster: &ManagedCluster) -> Result<SeededCells> {
    let seed = seed_cells(&cluster.hosts, cluster.history).await?;
    let position = seed
        .receipts
        .last()
        .context("seed receipt")?
        .witness
        .position;
    tokio::time::timeout(Duration::from_secs(20), async {
        for host in &cluster.hosts {
            let group = RaftCellsOperator::new(host).group(cluster.history)?;
            loop {
                let status = group.status().await?;
                if status.applied == position && status.durable == Some(position) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        Ok::<_, anyhow::Error>(())
    })
    .await
    .context("seed roots on all voters")??;
    Ok(seed)
}

async fn measure(cluster: &ManagedCluster, gates: &[Arc<Gate>; 3], trials: u8) -> Result<()> {
    let seed = settled_seed(cluster).await?;
    let index = leader(&cluster.hosts, cluster.history).await?;
    let group = RaftCellsOperator::new(&cluster.hosts[index]).group(cluster.history)?;
    let cell = cluster.hosts[index].cell(seed.cells[0].clone())?;
    let add = cell.contract("Add")?;
    let gate = &gates[index];
    let mut samples = Vec::new();
    for trial in 0..trials {
        let id = CommandId::new(ClientId::new([202; 16])?, u64::from(trial) + 1)?;
        let mut options = CommandOptions::new(id, seed.retry);
        options.timeout = TIMEOUT;
        let before = group.status().await?;
        ensure!(before.leader == Some(index as u64 + 1));
        let release = gate.arm(HOLD_SYNC);
        let started = Instant::now();
        let write = async {
            let receipt = cell
                .command(&add, 1i64.to_be_bytes().to_vec(), options.clone())
                .await?;
            Ok::<_, anyhow::Error>((receipt, started.elapsed()))
        };
        let stall = async {
            tokio::time::timeout(TIMEOUT, gate.entered.notified())
                .await
                .context("leader log sync")?;
            let held = group.status().await?;
            ensure!(
                !held.ready && held.term == before.term && held.leader == before.leader,
                "not a leader persistence turn: {held:?}"
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
            let elapsed = started.elapsed();
            drop(release);
            Ok::<_, anyhow::Error>(elapsed)
        };
        let ((receipt, latency), released) = tokio::try_join!(write, stall)?;
        let expected = (8 + i64::from(trial)).to_be_bytes();
        ensure!(receipt.id == id && receipt.durability == Durability::Quorum);
        ensure!(receipt.result == expected && receipt.witness.position.term == before.term);
        ensure!(receipt.witness.position.index.get() == before.applied.index.get() + 1);
        let read = cell
            .query(
                ProposalId::new([trial + 1; 16])?,
                &cell.contract("Get")?,
                vec![],
                QueryOptions::default(),
            )
            .await?;
        ensure!(read.result == expected && read.version == receipt.version);
        let duplicate = cell
            .command(&add, 1i64.to_be_bytes().to_vec(), options)
            .await?;
        ensure!(duplicate.witness == receipt.witness && duplicate.result == expected);
        eprintln!(
            "trial={trial} leader={} quorum_us={} release_us={} replied_before_sync={}",
            index + 1,
            latency.as_micros(),
            released.as_micros(),
            latency < released
        );
        samples.push(latency);
    }
    samples.sort();
    eprintln!(
        "slow-leader trials={trials} stall_ms=250 median_us={}",
        samples[samples.len() / 2].as_micros()
    );
    Ok(())
}

// Each new command depends on the state selected by the preceding receipt.
// Include a post-release write to exercise the local catch-up boundary.
async fn measure_sustained(cluster: &ManagedCluster) -> Result<()> {
    let seed = settled_seed(cluster).await?;
    let node = leader(&cluster.hosts, cluster.history).await?;
    let host = &cluster.hosts[node];
    let operator = RaftCellsOperator::new(host);
    let group = operator.group(cluster.history)?;
    let before = group.observe(TIMEOUT).await?.checkpoint.index;
    let settlements = || -> Result<u64> {
        operator
            .performance()
            .operations
            .into_iter()
            .find(|op| op.name == "cell_root_settle")
            .map(|op| op.succeeded)
            .context("root settlement counter")
    };
    let baseline = settlements()?;
    let cell = host.cell(seed.cells[0].clone())?;
    let add = cell.contract("Add")?;
    let client = ClientId::new([205; 16])?;
    let mut samples = Vec::new();
    for n in 1..=64 {
        let options = CommandOptions::new(CommandId::new(client, n)?, seed.retry);
        let started = Instant::now();
        let receipt = cell
            .command(&add, 1i64.to_be_bytes().to_vec(), options)
            .await?;
        samples.push(started.elapsed().as_micros());
        ensure!(
            receipt.durability == Durability::Quorum
                && receipt.result == (7 + n as i64).to_be_bytes()
        );
        if n % 8 == 0 {
            // Demand a durable cut without waiting between subsequent writes.
            match group.list_cells(0, 1, TIMEOUT).await {
                Ok(page) => ensure!(page.applied == receipt.witness.position),
                Err(RuntimeError::NotReady) => (),
                Err(error) => return Err(error.into()),
            }
        }
    }
    let after = group.observe(TIMEOUT).await?.checkpoint.index;
    let seals = settlements()? - baseline;
    samples.sort_unstable();
    eprintln!("sustained writes=64 p50_us={} p95_us={} max_us={} seals={seals} checkpoint={before:?}..{after:?}",
        samples[31], samples[60], samples[63]);
    ensure!(
        seals > 0 && after > before,
        "no overlapping seal or checkpoint progress"
    );
    let read = cell
        .query(
            ProposalId::new([213; 16])?,
            &cell.contract("Get")?,
            vec![],
            QueryOptions::default(),
        )
        .await?;
    ensure!(read.result == 71i64.to_be_bytes());
    Ok(())
}

async fn measure_pipeline(
    cluster: &ManagedCluster,
    gates: &[Arc<Gate>; 3],
    gated: bool,
) -> Result<()> {
    let seed = settled_seed(cluster).await?;
    let node = leader(&cluster.hosts, cluster.history).await?;
    let group = RaftCellsOperator::new(&cluster.hosts[node]).group(cluster.history)?;
    let before = group.status().await?;
    let cell = cluster.hosts[node].cell(seed.cells[0].clone())?;
    let add = cell.contract("Add")?;
    let command = |sequence| -> Result<_> {
        let id = CommandId::new(ClientId::new([204; 16])?, sequence)?;
        Ok(CommandOptions::new(id, seed.retry))
    };
    let gate = &gates[node];
    let release = gate.arm(HOLD_SYNC);
    let started = Instant::now();
    let submit = async |n: u64| {
        let receipt = cell
            .command(&add, 1i64.to_be_bytes().to_vec(), command(n)?)
            .await?;
        let elapsed = started.elapsed();
        ensure!(
            receipt.durability == Durability::Quorum
                && receipt.result == (7 + n as i64).to_be_bytes()
        );
        ensure!(receipt.witness.position.term == before.term);
        ensure!(receipt.witness.position.index.get() == before.applied.index.get() + n);
        Ok::<_, anyhow::Error>((elapsed, receipt))
    };
    let writes = async {
        let mut times = Vec::new();
        for n in 1..=4 {
            times.push(submit(n).await?.0);
        }
        Ok::<_, anyhow::Error>(times)
    };
    let entered = async {
        gate.entered.notified().await;
        Ok::<_, anyhow::Error>(started.elapsed())
    };
    let proof = async |n: u64| {
        let held = group.replication_status(TIMEOUT).await?;
        ensure!(held.term == before.term && held.members.len() == 3);
        ensure!(held.committed.get() == before.applied.index.get() + n);
        for m in held.members {
            let local = m.member.get() == node as u64 + 1;
            ensure!(
                m.voter
                    && m.matched.get() == before.applied.index.get() + if local { 0 } else { n }
            );
        }
        Ok::<_, anyhow::Error>(())
    };
    let count = if gated {
        // No timer releases a disk. Each release depends on the exact
        // follower matches, commit and sequential SQL results. Timeouts
        // only fail a stuck test, and the guards release both disks on error.
        let (times, blocked) =
            tokio::time::timeout(TIMEOUT, async { tokio::try_join!(writes, entered) })
                .await
                .context("four receipts before first sync")??;
        proof(4).await?;
        let second = Gate::new(None);
        let catchup = second.arm(HOLD_SYNC);
        *gate.next_log_sync.lock().unwrap() = Some(second.clone());
        let first_release = started.elapsed();
        drop(release);
        tokio::time::timeout(TIMEOUT, second.entered.notified())
            .await
            .context("catch-up sync")?;
        let (fifth, _) = tokio::time::timeout(TIMEOUT, submit(5))
            .await
            .context("receipt during catch-up")??;
        proof(5).await?;
        eprintln!("pipeline gated entered={blocked:?} receipts={times:?} first_release={first_release:?} fifth={fifth:?}");
        drop(catchup);
        5
    } else {
        let stall = async {
            let blocked = tokio::time::timeout(TIMEOUT, entered)
                .await
                .context("leader log sync")??;
            tokio::time::sleep(Duration::from_secs(1)).await;
            let held = group.replication_status(TIMEOUT).await?;
            ensure!(
                held.term == before.term
                    && held
                        .members
                        .iter()
                        .any(|m| m.member.get() == node as u64 + 1
                            && m.matched == before.applied.index)
            );
            let elapsed = started.elapsed();
            drop(release);
            Ok::<_, anyhow::Error>((blocked, elapsed))
        };
        let (times, (blocked, released)) = tokio::try_join!(writes, stall)?;
        eprintln!(
            "pipeline stall_ms=1000 entered_ms={} receipt_ms={:?} release_ms={} before_sync={}",
            blocked.as_millis(),
            times.iter().map(Duration::as_millis).collect::<Vec<_>>(),
            released.as_millis(),
            times.iter().filter(|time| **time < released).count()
        );
        4
    };
    let read = cell
        .query(
            ProposalId::new([212; 16])?,
            &cell.contract("Get")?,
            vec![],
            QueryOptions::default(),
        )
        .await?;
    ensure!(read.result == (7 + count as i64).to_be_bytes());
    let (_, retry) = submit(count).await?;
    ensure!(retry.version == read.version);
    submit(count + 1).await?;
    Ok(())
}

// Hold two disks until the unblocked follower has responded. Check both
// orderings of the remaining syncs, including election without the leader.
async fn check_quorum(
    cluster: &ManagedCluster,
    gates: &[Arc<Gate>; 3],
    scenario: Scenario,
) -> Result<()> {
    move_leader(&cluster.hosts, cluster.history, 2).await?;
    let seed = settled_seed(cluster).await?;
    let group = RaftCellsOperator::new(&cluster.hosts[2]).group(cluster.history)?;
    let before = group.status().await?;
    let index = before.applied.index.get() + 1;
    let cell = cluster.hosts[2].cell(seed.cells[0].clone())?;
    let add = cell.contract("Add")?;
    let id = CommandId::new(ClientId::new([203; 16])?, 1)?;
    let mut options = CommandOptions::new(id, seed.retry);
    options.timeout = TIMEOUT * 2;
    let leader_sync = gates[2].arm(HOLD_SYNC);
    let follower_sync = gates[1].arm(HOLD_SYNC);
    let mut write = Box::pin(cell.command(&add, 1i64.to_be_bytes().to_vec(), options.clone()));
    let one_vote = async {
        tokio::time::timeout(TIMEOUT, async {
            tokio::join!(gates[2].entered.notified(), gates[1].entered.notified());
        })
        .await
        .context("leader and follower log syncs")?;
        loop {
            let status = group.replication_status(TIMEOUT).await?;
            ensure!(status.term == before.term && status.committed.get() < index);
            if status
                .members
                .iter()
                .any(|m| m.member.get() == 1 && m.matched.get() == index)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        Ok::<_, anyhow::Error>(())
    };
    cellule::asyncrt::select! {
        result = &mut write => anyhow::bail!("premature write result with only one durable voter: {result:?}"),
        result = tokio::time::timeout(TIMEOUT + Duration::from_secs(1), one_vote) => result.context("single synced follower")??,
    }
    ensure!(group.status().await?.applied == before.applied);
    let (straggler, release, second_vote) = match scenario {
        Scenario::SlowFollower => (2, follower_sync, leader_sync),
        Scenario::SlowLeader | Scenario::CatchUp => (3, leader_sync, follower_sync),
        Scenario::Benchmark | Scenario::Pipeline | Scenario::Gated | Scenario::Sustained => {
            unreachable!()
        }
    };
    drop(second_vote);
    let receipt = tokio::time::timeout(TIMEOUT, write)
        .await
        .context("two durable voters")??;
    ensure!(
        receipt.id == id
            && receipt.durability == Durability::Quorum
            && receipt.result == 8i64.to_be_bytes()
    );
    let held = group.status().await?;
    ensure!(held.applied == receipt.witness.position && held.applied.index.get() == index);
    let proof = group.replication_status(TIMEOUT).await?;
    ensure!(
        proof.committed.get() == index && proof.term == before.term && proof.members.len() == 3
    );
    for member in proof.members {
        ensure!(
            member.voter && (member.matched.get() == index) == (member.member.get() != straggler)
        );
    }

    let (receipt, options, release) = if straggler == 3 {
        ensure!(!held.ready && held.durable.is_some_and(|p| p.index.get() < index));
        // A durable-only observer must refuse and schedule a flush. Its
        // demand must not stall the next quorum while this disk is blocked.
        ensure!(matches!(
            group.list_cells(0, 1, TIMEOUT).await,
            Err(RuntimeError::NotReady)
        ));
        Box::pin(check_successors(
            cluster, gates, scenario, &seed, &receipt, release,
        ))
        .await?
    } else {
        (receipt, options, release)
    };

    // Both followers must be able to elect a leader, apply the entry and
    // resolve the exact retry with no help from the original leader's disk.
    let successor = if matches!(scenario, Scenario::SlowLeader) {
        let new = leader(&cluster.hosts[..2], cluster.history).await?;
        let elected = RaftCellsOperator::new(&cluster.hosts[new])
            .group(cluster.history)?
            .status()
            .await?;
        ensure!(
            elected.term > before.term && elected.applied.index > receipt.witness.position.index
        );
        new
    } else {
        2
    };
    let fresh = cluster.hosts[successor].cell(seed.cells[0].clone())?;
    let read = fresh
        .query(
            ProposalId::new([211; 16])?,
            &fresh.contract("Get")?,
            vec![],
            QueryOptions::default(),
        )
        .await?;
    ensure!(read.result == receipt.result && read.version == receipt.version);
    let retry = fresh
        .command(&add, 1i64.to_be_bytes().to_vec(), options)
        .await?;
    ensure!(retry.witness == receipt.witness && retry.result == receipt.result);
    if matches!(scenario, Scenario::CatchUp) {
        tokio::time::timeout(TIMEOUT, async {
            while group.status().await?.durable != Some(receipt.witness.position) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .context("requested root flush after catch-up")??;
        let page = group.list_cells(0, 1, TIMEOUT).await?;
        ensure!(page.applied == receipt.witness.position && page.entries.len() == 1);
    }
    drop(release);
    Ok(())
}

// Reuse the applied result twice before releasing the leader disk. Only
// one follower can vote for the third write until another disk is released.
async fn check_successors(
    cluster: &ManagedCluster,
    gates: &[Arc<Gate>; 3],
    scenario: Scenario,
    seed: &SeededCells,
    first: &CommandReceipt,
    release: Release,
) -> Result<(CommandReceipt, CommandOptions, Release)> {
    let index = first.witness.position.index.get();
    let group = RaftCellsOperator::new(&cluster.hosts[2]).group(cluster.history)?;
    let cell = cluster.hosts[2].cell(seed.cells[0].clone())?;
    let add = cell.contract("Add")?;
    let second = CommandOptions::new(CommandId::new(ClientId::new([203; 16])?, 2)?, seed.retry);
    let next = tokio::time::timeout(
        TIMEOUT,
        cell.command(&add, 1i64.to_be_bytes().to_vec(), second),
    )
    .await
    .context("second command while leader stalled")??;
    ensure!(next.result == 9i64.to_be_bytes() && next.witness.position.index.get() == index + 1);
    ensure!(
        next.witness.position.term == first.witness.position.term
            && next.durability == Durability::Quorum
    );
    let first_sync = gates[0].arm(HOLD_SYNC);
    let mut third = CommandOptions::new(CommandId::new(ClientId::new([203; 16])?, 3)?, seed.retry);
    third.timeout = TIMEOUT * 2;
    let mut write = Box::pin(cell.command(&add, 1i64.to_be_bytes().to_vec(), third.clone()));
    let one_vote = async {
        gates[0].entered.notified().await;
        loop {
            let proof = group.replication_status(TIMEOUT).await?;
            ensure!(
                proof.term == first.witness.position.term && proof.committed.get() == index + 1
            );
            if proof.members[1].matched.get() == index + 2 {
                ensure!(proof.members[0].matched.get() == index + 1);
                ensure!(proof.members[2].matched.get() == index - 1);
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        Ok::<_, anyhow::Error>(())
    };
    cellule::asyncrt::select! {
        result = &mut write => anyhow::bail!("pipelined write finished without a majority: {result:?}"),
        result = tokio::time::timeout(TIMEOUT, one_vote) => result.context("single pipelined vote")??,
    }
    ensure!(group.status().await?.applied == next.witness.position);
    let (release, straggler) = if matches!(scenario, Scenario::CatchUp) {
        drop(release);
        (first_sync, 1)
    } else {
        drop(first_sync);
        (release, 3)
    };
    let last = tokio::time::timeout(TIMEOUT, write)
        .await
        .context("third command")??;
    ensure!(last.result == 10i64.to_be_bytes() && last.durability == Durability::Quorum);
    ensure!(
        last.witness.position.term == first.witness.position.term
            && last.witness.position.index.get() == index + 2
    );
    let proof = group.replication_status(TIMEOUT).await?;
    ensure!(proof.committed == last.witness.position.index);
    for member in proof.members {
        ensure!((member.matched == proof.committed) == (member.member.get() != straggler));
    }
    Ok((last, third, release))
}
