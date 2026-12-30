// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A deadline-aware write refusal reaches its caller as a definite outcome.
//!
//! The leader refuses a write when its group's settle estimate (the smoothed
//! settle time plus four mean deviations of this node's submitted writes) would
//! reach the write's deadline while another write is still settling. A refused
//! write never commits, so neither a forwarding sender nor a write refused
//! after its own preparation may report the outcome as ambiguous.
//!
//! After a settle sample S the estimate lies between S and 3S, so a forwarded
//! deadline below S is refused before preparation. A local write whose
//! deadline exceeds 3S passes that check; holding its callback until the
//! estimate reaches the deadline makes the check after preparation refuse.
//! A write that waits for another write's cell writer has entered no SQL
//! either, so it refuses once the estimate reaches its deadline, well before
//! the response deadline whose expiry would report the wait as ambiguous.
use super::*;
use cellule::raft::hosting::{RaftCellsOperator, RuntimeError};
use cellule::raft::verification::cell_groups::{dispatch_fault, DispatchFault};
use std::sync::{Condvar, Mutex};

/// Holds the next command callback on its SQL worker until released.
#[derive(Default)]
struct Gate {
    state: Mutex<GateState>,
    wake: Condvar,
}

#[derive(Default)]
struct GateState {
    armed: bool,
    entered: bool,
    released: bool,
}

impl Gate {
    /// Called by every command callback; only an armed gate holds one.
    fn observe(&self) {
        let mut state = self.state.lock().unwrap();
        if !state.armed {
            return;
        }
        state.armed = false;
        state.entered = true;
        self.wake.notify_all();
        let _held = self
            .wake
            .wait_timeout_while(state, Duration::from_secs(15), |state| !state.released)
            .unwrap();
    }

    fn arm(&self) {
        *self.state.lock().unwrap() = GateState {
            armed: true,
            ..GateState::default()
        };
    }

    fn entered(&self) -> bool {
        self.state.lock().unwrap().entered
    }

    fn release(&self) {
        self.state.lock().unwrap().released = true;
        self.wake.notify_all();
    }
}

/// Holds archive publication, including the group archive puts that S3
/// acknowledgement waits for, and resumes it on every return path.
struct ArchivePause(Arc<fault::Store>);

impl ArchivePause {
    fn hold(&self) {
        self.0.archive_hang.store(true, Ordering::Release);
        self.0
            .group_archive_puts_hang
            .store(true, Ordering::Release);
    }

    fn release(&self) {
        self.0.archive_hang.store(false, Ordering::Release);
        self.0
            .group_archive_puts_hang
            .store(false, Ordering::Release);
        self.0.archive_resume.notify_waiters();
        self.0.group_archive_puts_resume.notify_waiters();
    }
}

impl Drop for ArchivePause {
    fn drop(&mut self) {
        self.release();
    }
}

fn counter(host: &RaftCells, name: &str) -> Result<u64> {
    RaftCellsOperator::new(host)
        .performance()
        .counters
        .iter()
        .find(|counter| counter.name == name)
        .map(|counter| counter.value)
        .with_context(|| format!("missing performance counter {name}"))
}

async fn ordinary_items(host: &RaftCells, items: usize) -> Result<()> {
    tokio::time::timeout(TIMEOUT, async {
        while RaftCellsOperator::new(host)
            .resource_usage()
            .host
            .controller
            .ordinary
            .items
            != items
        {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .with_context(|| format!("destination command bank holds {items} commands"))
}

/// Whether a refused write's error proves it cannot commit, and its cause.
fn outcome(error: &CellCommandError) -> (bool, String) {
    let refused = matches!(error.cause.refusal(), Some(CommandFailure::Overloaded))
        || matches!(
            dispatch_fault(error.cause.as_ref()),
            Some(DispatchFault::Runtime(RuntimeError::DeadlineExceeded))
        );
    (refused && !error.ambiguous, format!("{error}"))
}

pub(super) async fn run() -> Result<()> {
    for rooted in [false, true] {
        let callbacks = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(Gate::default());
        let (count, held) = (callbacks.clone(), gate.clone());
        let observer: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            count.fetch_add(1, Ordering::AcqRel);
            held.observe();
        });
        let store = Arc::new(fault::Store::default());
        // Three command slots: the settling S3 write, a write holding a cell's
        // writer and the write that waits for that writer.
        let mut cluster = Box::pin(nodes::Cluster::start_with_callback_slots(
            rooted,
            store.clone(),
            observer,
            3,
        ))
        .await?;
        let result = Box::pin(exercise(&cluster, &callbacks, &gate)).await;
        gate.release();
        if result.is_err() {
            crate::managed_fixture::diagnostics::record(&cluster.managed, "deadline-refusal").await;
        }
        let joined = cluster.close().await;
        if result.is_err() || joined.is_err() {
            for root in std::mem::take(&mut cluster.managed.roots) {
                eprintln!("retained deadline refusal disk: {}", root.keep().display());
            }
        }
        cluster.managed.fixtures[0].domain.shutdown().await;
        result.with_context(|| format!("deadline refusal, extent images={rooted}"))?;
        joined?;
    }
    Ok(())
}

async fn exercise(cluster: &nodes::Cluster, callbacks: &AtomicUsize, gate: &Gate) -> Result<()> {
    cluster.authorize_commands()?;
    let group = cluster.managed.history;
    let leader = cluster.leader().await?;
    ensure!(leader != INGRESS, "the ingress must forward to the leader");
    let destination = &cluster.managed.hosts[leader];
    let ingress = &cluster.managed.hosts[INGRESS];
    // The counter class authorizes two cells: `one` holds S3 writes in
    // settlement, and the forwarded and local refused writes both target `two`.
    let held = counter::history(group.cluster, group.namespace, "one")?;
    let target = counter::history(group.cluster, group.namespace, "two")?;
    let (forwarded, local) = (target.clone(), target);
    for (cell, identity) in [(&held, 191), (&forwarded, 192)] {
        destination
            .cell(cell.clone())?
            .enroll(
                CellEnrollmentRequest {
                    creation: ProposalId::new([identity; 16])?,
                    durability: Durability::Quorum,
                },
                TIMEOUT,
            )
            .await?;
    }
    let increment = ingress.cell(forwarded.clone())?.contract("Increment")?;
    let retry = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis(),
    )? + 60_000;
    // Each command has its own client, so concurrent sequences stay ordered.
    let options = |client: u8, durability, timeout| CommandOptions {
        durability,
        timeout,
        ..CommandOptions::new(
            CommandId::new(ClientId::new([client; 16]).unwrap(), 1).unwrap(),
            retry,
        )
    };
    let one = || 1i64.to_be_bytes().to_vec();
    // Warm the ingress route so the forwarded write goes straight to the leader.
    let warm = ingress
        .cell(forwarded.clone())?
        .command(&increment, one(), options(211, Durability::Quorum, TIMEOUT))
        .await?;
    ensure!(warm.result == 1i64.to_be_bytes());
    // As in the busy-leader drill, a first S3 write publishes the cell's
    // initial archive proof; only later S3 writes wait on the held archive.
    let warm = destination
        .cell(held.clone())?
        .command(&increment, one(), options(212, Durability::S3, TIMEOUT))
        .await?;
    ensure!(warm.result == 1i64.to_be_bytes() && warm.durability == Durability::S3);
    ordinary_items(destination, 0).await?;

    // One S3 write held for a known time adds a settle sample S to the leader's
    // estimate. The faster warm-up samples only lower its smoothed time, so
    // the bound is at least S and at most 3S, the bound of a first sample. The
    // write's end-to-end latency bounds S from above.
    let pause = ArchivePause(cluster.managed.fixtures[0].store.clone());
    pause.hold();
    let hold = Duration::from_millis(1200);
    let started = tokio::time::Instant::now();
    let sampled = destination.cell(held.clone())?.command(
        &increment,
        one(),
        options(213, Durability::S3, TIMEOUT),
    );
    let mut sampled = Box::pin(sampled);
    let settled = callbacks.load(Ordering::Acquire) + 1;
    cellule::asyncrt::select! {
        result = &mut sampled => anyhow::bail!("held S3 write finished early: {:?}", result.map(|r| r.result)),
        result = tokio::time::timeout(TIMEOUT, async {
            while callbacks.load(Ordering::Acquire) != settled {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            tokio::time::sleep(hold).await;
        }) => result.context("sampled S3 write prepared")?,
    }
    pause.release();
    let receipt = sampled.await?;
    ensure!(receipt.durability == Durability::S3 && receipt.result == 2i64.to_be_bytes());
    let latency = started.elapsed();
    // The sample started after preparation, at most a few milliseconds before
    // the hold began, and ended after the archive resumed.
    let lower = hold - Duration::from_millis(50);
    let upper = 3 * latency;

    // A second held S3 write keeps the group settling while the writes below
    // are checked; its own deadline outlasts all three checks.
    pause.hold();
    let entered = callbacks.load(Ordering::Acquire) + 1;
    let mut settling = tokio::task::JoinSet::new();
    settling.spawn(destination.cell(held.clone())?.command(
        &increment,
        one(),
        options(214, Durability::S3, 4 * TIMEOUT),
    ));
    tokio::time::timeout(TIMEOUT, async {
        while callbacks.load(Ordering::Acquire) != entered {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .context("settling S3 write prepared")?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    ensure!(settling.try_join_next().is_none(), "held S3 write finished");

    // Forwarded: the destination refuses before preparation. The sender must
    // receive that refusal as a rejection, not an unconfirmed reply.
    let deadline_refusals = counter(destination, "cell_command_deadline_refusals")?;
    let rejections = counter(ingress, "cell_command_pre_admission_refusals")?;
    let unconfirmed = counter(ingress, "cell_command_unconfirmed_replies")?;
    let before = callbacks.load(Ordering::Acquire);
    let short = Duration::from_millis(600);
    ensure!(
        short < lower,
        "forwarded deadline {short:?} within the estimate {lower:?}"
    );
    let error = ingress
        .cell(forwarded.clone())?
        .command(&increment, one(), options(215, Durability::Quorum, short))
        .await
        .err()
        .context("forwarded write predicted to miss its deadline")?;
    let (forwarded_definite, forwarded_cause) = outcome(&error);
    ensure!(
        callbacks.load(Ordering::Acquire) == before,
        "refused forwarded write ran"
    );
    let forwarded_refusals =
        counter(destination, "cell_command_deadline_refusals")? - deadline_refusals;
    let forwarded_rejections =
        counter(ingress, "cell_command_pre_admission_refusals")? - rejections;
    let forwarded_unconfirmed = counter(ingress, "cell_command_unconfirmed_replies")? - unconfirmed;

    // Local: the first check passes, the callback holds preparation until the
    // estimate reaches the deadline, and the second check seals the unsubmitted
    // preparation well before the deadline itself.
    let deadline_refusals = counter(destination, "cell_command_deadline_refusals")?;
    let before = callbacks.load(Ordering::Acquire);
    let timeout = upper + Duration::from_millis(600);
    let release = timeout - lower + Duration::from_millis(200);
    gate.arm();
    let dispatched = tokio::time::Instant::now();
    let refused = destination.cell(local.clone())?.command(
        &increment,
        one(),
        options(216, Durability::Quorum, timeout),
    );
    let mut refused = Box::pin(refused);
    cellule::asyncrt::select! {
        result = &mut refused => anyhow::bail!(
            "local write finished before preparation; the first check refused it: {:?}",
            result.map(|r| r.result)
        ),
        result = tokio::time::timeout(TIMEOUT, async {
            while !gate.entered() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }) => result.context("local write entered its callback")?,
    }
    tokio::time::sleep_until(dispatched + release).await;
    gate.release();
    let error = refused
        .await
        .err()
        .context("local write predicted to miss its deadline after preparation")?;
    let elapsed = dispatched.elapsed();
    let (local_definite, local_cause) = outcome(&error);
    ensure!(
        callbacks.load(Ordering::Acquire) == before + 1,
        "the local write's callback ran once"
    );
    let local_refusals =
        counter(destination, "cell_command_deadline_refusals")? - deadline_refusals;

    // Waiting: while one write's callback holds the writer of `two`, a second
    // write to `two` is refused before enqueue and waits for that writer. It
    // waits only while the estimate still fits its deadline, then refuses.
    // The holder's own deadline stays far beyond the estimate, so it commits.
    gate.arm();
    let mut holding = tokio::task::JoinSet::new();
    holding.spawn(destination.cell(local.clone())?.command(
        &increment,
        one(),
        options(217, Durability::Quorum, 4 * TIMEOUT),
    ));
    tokio::time::timeout(TIMEOUT, async {
        while !gate.entered() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .context("writer-holding write entered its callback")?;
    let deadline_refusals = counter(destination, "cell_command_deadline_refusals")?;
    let before = callbacks.load(Ordering::Acquire);
    let waiting = upper + Duration::from_millis(600);
    let dispatched = tokio::time::Instant::now();
    let error = destination
        .cell(local.clone())?
        .command(&increment, one(), options(218, Durability::Quorum, waiting))
        .await
        .err()
        .context("write waiting for a held writer")?;
    let waited = dispatched.elapsed();
    let (waited_definite, waited_cause) = outcome(&error);
    let waited_refusals =
        counter(destination, "cell_command_deadline_refusals")? - deadline_refusals;
    ensure!(
        callbacks.load(Ordering::Acquire) == before,
        "the waiting write ran"
    );
    gate.release();
    while let Some(receipt) = holding.join_next().await {
        ensure!(receipt??.result == 2i64.to_be_bytes());
    }

    pause.release();
    while let Some(receipt) = settling.join_next().await {
        let receipt = receipt??;
        ensure!(receipt.durability == Durability::S3 && receipt.result == 3i64.to_be_bytes());
    }
    // No refused write committed: replaying each exact command executes it
    // once, after only the warm-up and writer-holding writes.
    let before = callbacks.load(Ordering::Acquire);
    let replay = ingress
        .cell(forwarded.clone())?
        .command(&increment, one(), options(215, Durability::Quorum, TIMEOUT))
        .await?;
    ensure!(replay.result == 3i64.to_be_bytes());
    let replay = destination
        .cell(local.clone())?
        .command(&increment, one(), options(216, Durability::Quorum, TIMEOUT))
        .await?;
    ensure!(replay.result == 4i64.to_be_bytes());
    let replay = destination
        .cell(local.clone())?
        .command(&increment, one(), options(218, Durability::Quorum, TIMEOUT))
        .await?;
    ensure!(replay.result == 5i64.to_be_bytes());
    ensure!(callbacks.load(Ordering::Acquire) == before + 3);

    ensure!(
        forwarded_definite && local_definite,
        "deadline refusals must be definite: forwarded definite={forwarded_definite} \
         ({forwarded_cause}); local definite={local_definite} ({local_cause})"
    );
    ensure!(
        forwarded_refusals > 0 && forwarded_rejections > 0 && forwarded_unconfirmed == 0,
        "forwarded refusal accounting: deadline refusals {forwarded_refusals}, \
         rejections {forwarded_rejections}, unconfirmed replies {forwarded_unconfirmed}"
    );
    ensure!(
        local_refusals == 1 && elapsed < timeout,
        "local refusal accounting: deadline refusals {local_refusals}, \
         returned after {elapsed:?} of {timeout:?}"
    );
    // The first check passes, so the refusal follows a real wait. It comes once
    // the deadline is within the bound, at least 600 ms after dispatch, because
    // the bound is at most `upper`.
    ensure!(
        waited_definite
            && waited_refusals == 1
            && waited >= Duration::from_millis(300)
            && waited < waiting,
        "waiting refusal: definite={waited_definite} ({waited_cause}), deadline refusals \
         {waited_refusals}, returned after {waited:?} of {waiting:?}"
    );
    eprintln!(
        "deadline refusals: sample bound {lower:?}..{upper:?}; forwarded {forwarded_refusals} \
         refusals as {forwarded_rejections} rejections; local refusal after preparation in \
         {elapsed:?}; waiting refusal in {waited:?} of {waiting:?}"
    );
    Ok(())
}
