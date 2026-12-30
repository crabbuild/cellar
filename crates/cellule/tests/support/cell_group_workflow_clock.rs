// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Workflow sleep and event-wait replay across clock changes.

use super::*;
use cellule::raft::hosting::{RaftCellsOperator, MAX_ISSUER_CLOCK_LEAD_MS};
use cellule::raft::verification::cell_groups::{dispatch_fault, DispatchFault};
use cellule::raft::verification::TransportError;
use std::{sync::atomic::AtomicI64, time::Instant};

pub(super) const INSTANCE: &str = "absolute-sleep";
pub(super) const EVENT_INSTANCE: &str = "event-before-deadline";
pub(super) const HORIZON_MS: i64 = 15_000;
const MAX_REWIND_MS: i64 = 5_500;
const VOTER_CLOCK_PERIOD_MS: i64 = 10;
const EVENT_WAIT_MS: i64 = 8_000;

#[derive(Default)]
pub(super) struct Observations {
    absolute_sleep_deadline: AtomicI64,
    absolute_sleep_sample: AtomicI64,
    absolute_sleep_woke_ms: AtomicI64,
    event_wait_started_ms: AtomicI64,
}

pub(super) struct Clock {
    wall_ms: i64,
    started: Instant,
    offsets_ms: [AtomicI64; 3],
}

impl Clock {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            wall_ms: cellule::asyncrt::wall_ms(),
            started: cellule::asyncrt::instant(),
            offsets_ms: std::array::from_fn(|_| AtomicI64::new(0)),
        })
    }

    pub(super) fn sampler(self: &Arc<Self>, voter: usize) -> Arc<cellule::asyncrt::WallClock> {
        let clock = self.clone();
        Arc::new(move || clock.now(voter))
    }

    fn now(&self, voter: usize) -> i64 {
        let wall = self.wall_ms
            + self.started.elapsed().as_millis() as i64
            + self.offsets_ms[voter].load(Ordering::SeqCst);
        wall - wall.rem_euclid(VOTER_CLOCK_PERIOD_MS) + voter as i64
    }

    fn rewind_to(&self, voter: usize, wall_ms: i64) -> Result<()> {
        let rewind = self.now(voter) - wall_ms;
        ensure!(
            (1..=MAX_REWIND_MS).contains(&rewind),
            "Workflow clock cut needs a {rewind} ms rewind"
        );
        self.offsets_ms[voter].store(-rewind, Ordering::SeqCst);
        Ok(())
    }

    pub(super) fn restore(&self) {
        for offset in &self.offsets_ms {
            offset.store(0, Ordering::SeqCst);
        }
    }
}

pub(super) async fn workflow(
    steps: Step,
    signals: Arc<contract::Signals>,
    observations: Arc<Observations>,
) -> Result<StructuredValue> {
    let sample = cellule::asyncrt::wall_ms();
    let candidate = sample + HORIZON_MS - 50;
    let deadline = match observations.absolute_sleep_deadline.compare_exchange(
        0,
        candidate,
        Ordering::SeqCst,
        Ordering::SeqCst,
    ) {
        Ok(_) => candidate,
        Err(retained) => retained,
    };
    observations
        .absolute_sleep_sample
        .store(sample, Ordering::SeqCst);
    steps.sleep_until("wake", deadline as f64).await?;
    steps
        .run("after-wake", move |_| async move {
            observations
                .absolute_sleep_woke_ms
                .store(cellule::asyncrt::wall_ms(), Ordering::SeqCst);
            signals.first.fetch_add(1, Ordering::SeqCst);
            StructuredValue::from_json(json!(deadline))
        })
        .await
}

pub(super) async fn event_workflow(
    steps: Step,
    signals: Arc<contract::Signals>,
    observations: Arc<Observations>,
) -> Result<StructuredValue> {
    if signals.first.fetch_add(1, Ordering::SeqCst) == 0 {
        observations
            .event_wait_started_ms
            .store(cellule::asyncrt::wall_ms(), Ordering::SeqCst);
    } else {
        signals.timeout_started.notify_one();
        signals.release_timeout.notified().await;
    }
    let event = steps
        .wait_for_event(
            "approval",
            WaitOptions::new("approve").timeout(EVENT_WAIT_MS as f64),
        )
        .await?;
    contract::check_complex(&contract::field(&event, "payload"));
    signals.last.fetch_add(1, Ordering::SeqCst);
    Ok(event)
}

fn query_bytes_written(host: &RaftCells) -> Result<u64> {
    let snapshot = RaftCellsOperator::new(host).performance();
    ensure!(snapshot.available && !snapshot.saturated);
    snapshot
        .counters
        .iter()
        .find(|counter| counter.name == "transport_query_write_bytes")
        .map(|counter| counter.value)
        .context("Workflow status query socket byte counter")
}

pub(super) async fn exercise_event_wait(
    cluster: &ManagedCluster,
    group: GroupHistory,
    signals: &contract::Signals,
    observations: &Observations,
    clock: &Clock,
) -> Result<()> {
    let owner = managed_fixture::leader(&cluster.hosts, group).await?;
    let follower = (owner + 1) % cluster.hosts.len();
    call_at(cluster, owner, "create", EVENT_INSTANCE).await?;
    state_at(cluster, owner, EVENT_INSTANCE, "waiting").await?;
    let first_sample = observations.event_wait_started_ms.load(Ordering::SeqCst);
    ensure!(first_sample.rem_euclid(VOTER_CLOCK_PERIOD_MS) == owner as i64);
    let earliest_deadline = first_sample + EVENT_WAIT_MS;
    let latest_deadline = clock.now(owner) + EVENT_WAIT_MS;
    call_at(cluster, owner, "event", EVENT_INSTANCE).await?;
    ensure!(
        clock.now(owner) < earliest_deadline,
        "Workflow event did not commit before the recorded wait deadline"
    );
    cellule::asyncrt::timeout(TIMEOUT, signals.timeout_started.notified()).await?;
    ensure!(signals.last.load(Ordering::SeqCst) == 0);

    // Hold only the callback. Its event and original wait remain committed.
    // Leave room for the voter clock's quantization at the signed-token bound.
    let issuer_lead_limit = i64::try_from(MAX_ISSUER_CLOCK_LEAD_MS)?;
    let approach = latest_deadline - clock.now(owner) - issuer_lead_limit / 2;
    if approach > 0 {
        cellule::asyncrt::sleep(Duration::from_millis(approach as u64)).await;
    }
    let before_jump = clock.now(owner);
    ensure!(
        before_jump < latest_deadline,
        "the clock jump missed the held Workflow deadline"
    );
    let advance = latest_deadline - before_jump + VOTER_CLOCK_PERIOD_MS;
    clock.offsets_ms[owner].store(advance, Ordering::SeqCst);
    ensure!(
        clock.now(owner) > latest_deadline
            && clock.now(owner) - clock.now(follower) <= issuer_lead_limit,
        "the clock step did not cross the event deadline within the signed-version allowance"
    );
    signals.release_timeout.notify_one();
    let completed = state_at(cluster, owner, EVENT_INSTANCE, "complete").await?;
    ensure!(managed_fixture::leader(&cluster.hosts, group).await? == owner);
    let before = query_bytes_written(&cluster.hosts[follower])?;
    let forwarded = call_at(cluster, follower, "status", EVENT_INSTANCE)
        .await
        .context("forwarded Workflow status within the signed-version allowance")?;
    ensure!(
        forwarded == completed && query_bytes_written(&cluster.hosts[follower])? > before,
        "the follower did not forward the committed Workflow status"
    );

    // Public status can use another replica's fresh proof. Pin the issuer
    // for the refusal check so a healthy alternate cannot win the query.
    let expected = instance_version(cluster, group, EVENT_INSTANCE, 101).await?;
    let cell = cluster.hosts[follower].cell(expected.history.clone())?;
    let contract = cell.contract("__sqlIngressSequence")?;
    let options = QueryOptions {
        timeout: TIMEOUT,
        routing: QueryRouting::Replicas {
            members: vec![MemberId::new(owner as u64 + 1)?],
            attempt_timeout: TIMEOUT,
            leader_fallback: false,
        },
        ..Default::default()
    };
    let verified = cell
        .query(
            ProposalId::new([102; 16])?,
            &contract,
            0_u64.to_be_bytes().to_vec(),
            options.clone(),
        )
        .await?;
    ensure!(verified.version.covers(&expected)?);
    let invocation = ProposalId::new([103; 16])?;
    clock.offsets_ms[owner].store(issuer_lead_limit * 2, Ordering::SeqCst);
    ensure!(clock.now(owner) - clock.now(follower) > issuer_lead_limit);
    let rejected = cell
        .query(invocation, &contract, 0_u64.to_be_bytes().to_vec(), options)
        .await;
    clock.restore();
    let error = rejected
        .err()
        .context("the selected issuer returned a Workflow version outside the signed allowance")?;
    ensure!(
        matches!(
            dispatch_fault(error.as_ref()),
            Some(DispatchFault::Transport(TransportError::Authentication))
        ),
        "over-limit issuer clock lead returned another error: {error:?}"
    );
    let recovered = call_at(cluster, follower, "status", EVENT_INSTANCE)
        .await
        .context("forwarded Workflow status after restoring both clocks")?;
    ensure!(recovered == completed);
    ensure!(signals.last.load(Ordering::SeqCst) == 1);
    Ok(())
}

pub(super) async fn exercise(
    cluster: &ManagedCluster,
    group: GroupHistory,
    signals: &contract::Signals,
    observations: &Observations,
    clock: &Clock,
) -> Result<()> {
    call(cluster, "create", INSTANCE).await?;
    state(cluster, INSTANCE, "waiting").await?;
    let original = managed_fixture::leader(&cluster.hosts, group).await?;
    let deadline = observations.absolute_sleep_deadline.load(Ordering::SeqCst);
    let initial_sample = observations.absolute_sleep_sample.load(Ordering::SeqCst);
    ensure!(
        deadline > clock.now(original),
        "the initial sleep was not pending"
    );
    ensure!(initial_sample.rem_euclid(VOTER_CLOCK_PERIOD_MS) == original as i64);
    let successor = (original + 1) % cluster.hosts.len();
    let sender = RaftCellsOperator::new(&cluster.hosts[original]).group(group)?;
    let receiver = RaftCellsOperator::new(&cluster.hosts[successor]).group(group)?;
    let target = MemberId::new(successor as u64 + 1)?;
    let before_transfer = sender.replication_status(TIMEOUT).await?;
    sender
        .transfer_leadership(
            LeadershipTransfer {
                target,
                expected_term: before_transfer.term,
                expected_revision: before_transfer.membership_revision,
            },
            TIMEOUT,
        )
        .await?;
    cellule::asyncrt::timeout(TIMEOUT, async {
        loop {
            let status = receiver.status().await?;
            if status.ready
                && status.leader == Some(target.get())
                && status.term > before_transfer.term
            {
                return Ok::<_, anyhow::Error>(());
            }
            cellule::asyncrt::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .context("elect the successor while the Workflow sleep is pending")??;
    let before_wake = instance_version(cluster, group, INSTANCE, 190).await?;

    // Sending an unrelated event makes the new leader replay the pending sleep
    // before its due time. The retained alarm must still use the original cut.
    clock.rewind_to(successor, deadline - HORIZON_MS - 2_000)?;
    let rewound = clock.now(successor);
    call_at(cluster, successor, "event", INSTANCE).await?;
    cellule::asyncrt::timeout(TIMEOUT, async {
        loop {
            let sample = observations.absolute_sleep_sample.load(Ordering::SeqCst);
            if sample >= rewound
                && sample.rem_euclid(VOTER_CLOCK_PERIOD_MS) == successor as i64
                && deadline - sample > HORIZON_MS
            {
                // The runner commits Running before entering the handler. A
                // public Waiting read after this sample observes the replayed
                // wait, even if the alarm claim alone advanced the version.
                let status = call_at(cluster, successor, "status", INSTANCE).await?;
                if status["state"] == "waiting" {
                    let current = instance_version(cluster, group, INSTANCE, 191).await?;
                    ensure!(current.history == before_wake.history);
                    ensure!(current.sequence.get() >= before_wake.sequence.get() + 2);
                    return Ok::<_, anyhow::Error>(());
                }
                ensure!(status["state"] == "running", "replayed Workflow: {status}");
            }
            cellule::asyncrt::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .with_context(|| {
        let sample = observations.absolute_sleep_sample.load(Ordering::SeqCst);
        format!("commit the successor's replay of the pending sleep at {deadline}, last clock sample {sample}")
    })??;
    ensure!(signals.first.load(Ordering::SeqCst) == 0);

    clock.restore();
    // Start the scheduler's original observation budget at the retained
    // deadline. Restoring wall time can leave most of the sleep still ahead.
    let until_due = deadline.saturating_sub(clock.now(successor)).max(0);
    cellule::asyncrt::sleep(Duration::from_millis(u64::try_from(until_due)?)).await;
    cellule::asyncrt::timeout(TIMEOUT, async {
        while signals.first.load(Ordering::SeqCst) == 0 {
            cellule::asyncrt::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .context("rediscover the original sleep without client traffic")?;
    let woke_at = observations.absolute_sleep_woke_ms.load(Ordering::SeqCst);
    ensure!(
        woke_at >= deadline,
        "Workflow woke at {woke_at} before {deadline}"
    );
    state_at(cluster, successor, INSTANCE, "complete").await?;
    ensure!(signals.first.load(Ordering::SeqCst) == 1);
    Ok(())
}
