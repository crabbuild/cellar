// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Case 30's KV TTL schedule against the runner's voter-local clocks.
#![allow(clippy::disallowed_methods)] // Test deadlines use the runner's own monotonic clock.

use super::{call, client_id, listing, observe, outcome, record, value, Command, TEXT};
use crate::{
    evidence::{Execution, KvTtlReadback, OutcomeKind, Plan, Platform},
    primitive_driver::{Deployment, Faults, Path, Record, Slot},
    primitive_lab::{observe_clock, shift_clock, shift_voter_clocks, Action, Lab},
    primitive_leader::{select_leader, settled, view},
};
use anyhow::{ensure, Context as _, Result};
use futures_util::future::try_join_all;
use serde_json::{json, Value};
use std::{collections::BTreeMap, time::Duration};

const GROUP: &str = "kv";
const VOTERS: &[usize] = &[0, 1, 2];
const TTL_SECONDS: i64 = 120;
const REWIND_WINDOW_MS: i64 = 2_500;

// Leave room under the runner's default 10-second node lease. Fail before
// injection if setup makes the positive readback require a larger step.
const MAX_REWIND_MS: i64 = 5_500;
const REARMED: &str = "rearmed";

fn rewind_offset(offset_ms: i64, expired_at: i64, first_expiry: i64) -> Result<i64> {
    let elapsed = expired_at
        .checked_sub(first_expiry)
        .filter(|elapsed| *elapsed >= 0)
        .context("KV expiry recovery wall clock preceded the first expiry")?;
    let remaining = MAX_REWIND_MS - elapsed;
    ensure!(
        remaining > 0,
        "KV expiry recovery left no time before the earliest original expiry within the {MAX_REWIND_MS} ms rewind budget"
    );
    let step = elapsed + remaining.min(REWIND_WINDOW_MS);
    offset_ms
        .checked_sub(step)
        .context("KV clock offset overflow")
}

async fn send(
    deployment: &Deployment,
    slot: &Slot,
    path: Path,
    command: &Command,
    operation: &Value,
) -> Result<(Value, Option<Value>)> {
    match path {
        Path::Sdk => {
            let (status, reply) = command.send(deployment, &slot.command, operation).await?;
            let result = Command::receipt(deployment, (status, reply.clone()))?;
            Ok((result, Some(reply)))
        }
        Path::Native | Path::Axum => {
            let result =
                value(call(deployment, &slot.public, path, "KV0", operation.clone()).await?)?;
            Ok((result, None))
        }
        Path::Admin => anyhow::bail!("operator path cannot run a KV binding clock request"),
    }
}

struct ExpiringKey {
    path: Path,
    key: String,
    command: Command,
    put: Value,
    receipt: Option<Value>,
    state: Value,
    expiry_floor_ms: i64,
    expiry_ceiling_ms: i64,
}

impl ExpiringKey {
    async fn create(
        deployment: &Deployment,
        leader: &Slot,
        path: Path,
        text: &str,
    ) -> Result<Self> {
        let key = format!("case30/clock/{}", path.name());
        let command = Command::new(client_id()?, 1)?;
        let metadata = json!({"path":path.name(),"value":text});
        let put = json!({"name":"put-text","key":key,"text":text,
            "options":{"expiration_ttl":TTL_SECONDS,"metadata":metadata}});
        let before = observe_clock(deployment, leader).await?.wall_ms;
        let (reply, receipt) = send(deployment, leader, path, &command, &put)
            .await
            .with_context(|| format!("{} KV TTL put on voter {}", path.name(), leader.index))?;
        let after = observe_clock(deployment, leader).await?.wall_ms;
        ensure!(reply.is_null(), "{key} put: {reply}");
        let peer = &deployment.slots[(leader.index + 2) % 3].public;
        let state = observe(deployment, peer, &key).await?;
        // The public list reports expiration rounded down to whole seconds.
        let expiry = state["list"]["keys"][0]["expiration"]
            .as_i64()
            .context("committed KV expiration")?;
        let expiry_floor_ms = expiry * 1_000;
        let ttl_ms = TTL_SECONDS * 1_000;
        ensure!(
            (before + ttl_ms - 999..=after + ttl_ms).contains(&expiry_floor_ms)
                && state
                    == json!({"value":{"text":text},"list":listing(&[
                        json!({"name":key,"metadata":metadata,"expiration":expiry})
                    ])}),
            "{key} TTL or committed state differs: {state}"
        );
        Ok(Self {
            path,
            key,
            command,
            put,
            receipt,
            state,
            expiry_floor_ms,
            // The list's rounded-down second and the owner's post-commit
            // sample independently bound the receiver-clock deadline.
            expiry_ceiling_ms: (expiry_floor_ms + 999).min(after + ttl_ms),
        })
    }

    async fn verify_transfer(&self, deployment: &Deployment, successor: &Slot) -> Result<Value> {
        if let Some(original) = &self.receipt {
            let (_, replay) = send(deployment, successor, self.path, &self.command, &self.put)
                .await
                .with_context(|| format!("KV TTL receipt replay on voter {}", successor.index))?;
            ensure!(
                replay.as_ref() == Some(original),
                "{} command receipt changed after transfer",
                self.key
            );
        }
        let state = observe(deployment, &deployment.slots[0].public, &self.key).await?;
        ensure!(
            state == self.state,
            "{} state changed after transfer: {state}",
            self.key
        );
        Ok(state)
    }

    async fn read_expired(&self, deployment: &Deployment, successor: &Slot) -> Result<Value> {
        let (reply, _) = send(
            deployment,
            successor,
            self.path,
            &Command::new(client_id()?, 1)?,
            &json!({"name":"get","key":self.key}),
        )
        .await
        .with_context(|| {
            format!(
                "{} KV absent readback on rewound voter {}",
                self.path.name(),
                successor.index
            )
        })?;
        ensure!(
            reply.is_null(),
            "{} resurrected after the wall-clock rewind: {reply}",
            self.key
        );
        Ok(reply)
    }
}

pub(super) async fn exercise(
    plan: &Plan,
    deployment: &Deployment,
    faults: &mut Faults,
    records: &mut BTreeMap<Path, Vec<Record>>,
) -> Result<()> {
    ensure!(
        plan.platform == Platform::Docker,
        "KV clock scenario requires Docker voter controls"
    );
    let mut lab = Lab::open(plan)?;
    let [old, successor, follower] = deployment.slots.as_slice() else {
        anyhow::bail!("KV clock scenario needs exactly three voter slots");
    };
    let original = select_leader(deployment, VOTERS, GROUP, old.index).await?;
    shift_clock(deployment, &mut lab, faults, old, 0, 120).await?;
    shift_clock(deployment, &mut lab, faults, successor, 0, -120).await?;

    let keys = try_join_all(
        Path::APPLICATION
            .into_iter()
            .map(|path| ExpiringKey::create(deployment, old, path, TEXT)),
    )
    .await?;
    let writer = view(deployment, old.index, GROUP).await?;
    ensure!(
        writer.member == original.member
            && writer.term == original.term
            && writer.history() == original.history(),
        "KV TTL setup changed the owner whose clock bounded the writes"
    );
    let first_expiry = keys
        .iter()
        .map(|key| key.expiry_floor_ms)
        .min()
        .context("no expiring keys")?;
    let last_expiry = keys
        .iter()
        .map(|key| key.expiry_floor_ms + 1_000)
        .max()
        .context("no expiring keys")?;
    let idle_until = keys
        .iter()
        .map(|key| key.expiry_ceiling_ms)
        .max()
        .context("no expiring keys")?;

    lab.action(Action::Pause, follower.index as u64).await?;
    faults.physical("process-suspended", &[follower]);
    let elected = select_leader(
        deployment,
        &[old.index, successor.index],
        GROUP,
        successor.index,
    )
    .await?;
    ensure!(elected.term > original.term && elected.history() == original.history());
    faults.physical("clock-leader-changed", &[old, successor]);
    lab.action(Action::Resume, follower.index as u64).await?;
    faults.physical("process-resumed", &[follower]);
    for key in &keys {
        let readback = key.verify_transfer(deployment, successor).await?;
        records
            .get_mut(&key.path)
            .context("missing KV baseline")?
            .push(record(
                "cellar::sdk::kv::Namespace::get",
                &format!("original/{}", key.key),
                outcome(OutcomeKind::Observed, &key.state["value"], &key.state)?,
                outcome(OutcomeKind::Observed, &readback["value"], &readback)?,
                "none",
            ));
    }
    shift_clock(deployment, &mut lab, faults, successor, -120, 200).await?;

    let before = settled(deployment, &[old.index, successor.index], GROUP, |_, _| {
        true
    })
    .await?;
    ensure!(
        before.member == elected.member
            && before.term == elected.term
            && before.history() == elected.history()
    );
    ensure!(
        observe_clock(deployment, successor).await?.wall_ms < first_expiry,
        "TTL elapsed before the idle interval"
    );
    // Poll only group metadata until autonomous expiry has advanced the same history.
    let expired_at = tokio::time::timeout(Duration::from_secs(150), async {
        loop {
            let leader = view(deployment, successor.index, GROUP).await?;
            ensure!(
                leader.term == before.term && leader.history() == before.history(),
                "KV group changed during idle expiry"
            );
            let now = observe_clock(deployment, successor).await?.wall_ms;
            if now >= idle_until && leader.applied > before.applied {
                break Ok::<_, anyhow::Error>(now);
            }
            let remaining = u64::try_from(idle_until - now).unwrap_or(0);
            let delay = if remaining == 0 {
                250
            } else {
                remaining.min(250)
            };
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
    })
    .await
    .context("KV expiry did not advance the group while idle")??;
    faults.physical("timer-recovered", &[successor]);

    // Read before the old TTL can filter anything. A stored row would reappear.
    let rewind_ms = rewind_offset(200, expired_at, first_expiry)?;
    shift_voter_clocks(
        deployment,
        &mut lab,
        faults,
        [(successor, 200), (old, 120), (follower, 0)],
        rewind_ms,
    )
    .await?;
    // One pair of samples bounds all of the concurrent public requests.
    let before_read = observe_clock(deployment, successor).await?;
    ensure!(
        before_read.wall_ms < first_expiry,
        "clock installation missed the rewind window: before={} earliest_expiry={first_expiry}",
        before_read.wall_ms
    );
    let absent = try_join_all(
        keys.iter()
            .map(|key| key.read_expired(deployment, successor)),
    )
    .await?;
    let after_read = observe_clock(deployment, successor).await?;
    ensure!(
        after_read.wall_ms < first_expiry,
        "absent readbacks missed the rewind window: before={} after={} earliest_expiry={first_expiry}",
        before_read.wall_ms,
        after_read.wall_ms
    );
    for (key, reply) in keys.iter().zip(absent) {
        faults.kv_ttl(
            key.path,
            "kv-ttl-absent",
            &key.key,
            KvTtlReadback {
                voter: successor.process.clone(),
                wall_before_ms: before_read.wall_ms,
                wall_after_ms: after_read.wall_ms,
                mono_before_ms: before_read.monotonic_ms,
                mono_after_ms: after_read.monotonic_ms,
                old_expiry_floor_ms: key.expiry_floor_ms,
                new_expiry_floor_ms: None,
            },
        );
        let absent = outcome(OutcomeKind::Observed, &Value::Null, &Value::Null)?;
        records
            .get_mut(&key.path)
            .context("missing KV baseline")?
            .push(record(
                "cellar::sdk::kv::Namespace::get",
                &key.key,
                absent,
                outcome(OutcomeKind::Observed, &reply, &reply)?,
                "none",
            ));
    }

    // A later value at the same key has its own expiry. Move past every old
    // expiry again while the new values are still inside their own lifetimes.
    let rearmed = try_join_all(keys.iter().map(|key| async {
        let fresh = ExpiringKey::create(deployment, successor, key.path, REARMED)
            .await
            .with_context(|| format!("rearming KV TTL for {}", key.key))?;
        ensure!(fresh.key == key.key && fresh.expiry_floor_ms > last_expiry);
        Ok::<_, anyhow::Error>((key.expiry_floor_ms, fresh))
    }))
    .await?;
    for (_, fresh) in &rearmed {
        faults.push(fresh.path, "kv-ttl-rearmed", &fresh.key);
    }
    let now = observe_clock(deployment, successor).await?.wall_ms;
    let forward_ms = rewind_ms + (last_expiry + 1_000 - now).max(1_000);
    shift_voter_clocks(
        deployment,
        &mut lab,
        faults,
        [
            (successor, rewind_ms),
            (old, rewind_ms),
            (follower, rewind_ms),
        ],
        forward_ms,
    )
    .await?;
    let crossed = view(deployment, successor.index, GROUP).await?;
    ensure!(
        crossed.member == elected.member
            && crossed.term == elected.term
            && crossed.history() == elected.history(),
        "KV group changed owners during the second crossing"
    );
    for (old_expiry_floor_ms, key) in rearmed {
        let before = observe_clock(deployment, successor).await?;
        let (reply, _) = send(
            deployment,
            successor,
            key.path,
            &Command::new(client_id()?, 1)?,
            &json!({"name":"get","key":key.key}),
        )
        .await
        .with_context(|| {
            format!(
                "{} KV rearmed readback on advanced voter {}",
                key.path.name(),
                successor.index
            )
        })?;
        let current = observe(deployment, &old.public, &key.key).await?;
        let readback = observe_clock(deployment, successor).await?;
        ensure!(
            last_expiry <= before.wall_ms && readback.wall_ms < key.expiry_floor_ms,
            "{} readback missed the interval between the old and new expiries",
            key.key
        );
        ensure!(
            reply == key.state["value"] && current == key.state,
            "old expiry changed the newer value, metadata or TTL for {}: {current}",
            key.key
        );
        faults.kv_ttl(
            key.path,
            "kv-ttl-survived",
            &key.key,
            KvTtlReadback {
                voter: successor.process.clone(),
                wall_before_ms: before.wall_ms,
                wall_after_ms: readback.wall_ms,
                mono_before_ms: before.monotonic_ms,
                mono_after_ms: readback.monotonic_ms,
                old_expiry_floor_ms,
                new_expiry_floor_ms: Some(key.expiry_floor_ms),
            },
        );
        records
            .get_mut(&key.path)
            .context("missing KV baseline")?
            .push(record(
                "cellar::sdk::kv::Namespace::get",
                &format!("rearmed/{}", key.key),
                outcome(OutcomeKind::Observed, &key.state["value"], &key.state)?,
                outcome(OutcomeKind::Observed, &reply, &current)?,
                "none",
            ));
    }
    Ok(())
}

/// Force a node lease to expire while the original KV leader is suspended.
/// On resume its wall clock is behind the original expiry. The production
/// host must still fence on its elapsed monotonic deadline.
pub(super) async fn probe_lease_expiry(case: &str) -> Result<()> {
    let Some(execution) = Execution::from_env(case)? else {
        return super::check_public_coverage();
    };
    ensure!(execution.plan().platform == Platform::Docker);
    let deployment = Deployment::open(&execution, false, false).await?;
    super::prepare(&deployment).await?;
    deployment
        .groups(
            &["probe", GROUP],
            deployment.configuration.occupancy,
            Duration::from_secs(60),
        )
        .await?;
    let mut lab = Lab::open(execution.plan())?;
    let owner = &deployment.slots[0];
    let original = select_leader(&deployment, VOTERS, GROUP, owner.index).await?;
    let key = ExpiringKey::create(&deployment, owner, Path::Sdk, TEXT).await?;
    let still_live = observe(&deployment, &deployment.slots[1].public, &key.key).await?;
    ensure!(still_live == key.state);

    lab.action(Action::Pause, owner.index as u64).await?;
    // This exceeds the unchanged ten-second production lease. The waiter
    // runs on the test process's clock, outside the suspended voter.
    tokio::time::sleep(Duration::from_secs(12)).await;
    lab.action(Action::ClockOffset(-30_000), owner.index as u64)
        .await?;
    let command = Command::new(client_id()?, 1)?;
    let stale_put = json!({"name":"put-text", "key":key.key, "text":"stale writer"});
    let submitted = command.send(&deployment, &owner.command, &stale_put);
    tokio::pin!(submitted);
    cellar::asyncrt::select! {
        reply = &mut submitted => anyhow::bail!("the suspended voter was not holding the request: {reply:?}"),
        _ = tokio::time::sleep(Duration::from_millis(150)) => (),
    }
    let (resumed, response) =
        tokio::join!(lab.action(Action::Resume, owner.index as u64), submitted);
    resumed?;
    match response {
        Ok((status, reply)) => {
            let refused = status == 503 && reply["ambiguous"] == false;
            // The request can reach the dispatcher as fencing closes it.
            // Treat that reply as unknown until the joined host outcome and
            // surviving quorum independently establish what happened.
            let closed = status == 504
                && reply["ambiguous"] == true
                && reply["failure"] == "Runtime(Closed)";
            ensure!(
                refused || closed,
                "the expired voter returned an unexpected outcome: {status} {reply}"
            );
        }
        Err(error) => ensure!(
            error.downcast_ref::<reqwest::Error>().is_some(),
            "unexpected error submitting to the expired voter: {error:#}"
        ),
    }
    // This command waits for Docker's exit and the exact joined host outcome.
    // A disconnected HTTP connection alone cannot satisfy the probe.
    let fenced = lab
        .action(Action::WaitLeaseExpired, owner.index as u64)
        .await?;
    ensure!(fenced.exit_code.is_some_and(|code| code != 0));

    let survived = settled(&deployment, &[1, 2], GROUP, |_, leader| {
        leader.term > original.term && leader.history() == original.history()
    })
    .await?;
    let successor = &deployment.slots[survived.member - 1];
    for path in Path::APPLICATION {
        let (reply, _) = send(
            &deployment,
            successor,
            path,
            &Command::new(client_id()?, 1)?,
            &json!({"name":"get", "key":key.key}),
        )
        .await?;
        ensure!(
            reply == key.state["value"],
            "{} observed a stale write: {reply}",
            path.name()
        );
    }
    let independent = &deployment.slots[if successor.index == 1 { 2 } else { 1 }];
    ensure!(
        observe(&deployment, &independent.public, &key.key).await? == key.state,
        "the original value, metadata or TTL changed on a surviving voter"
    );
    eprintln!("KV probe observed physical lease expiry and preserved the original state");
    Ok(())
}

#[test]
fn rewind_covers_original_ttls_within_the_test_budget() -> Result<()> {
    let first_expiry = 120_000;
    let offset = 200;
    let allowed_elapsed = MAX_REWIND_MS - REWIND_WINDOW_MS;
    for elapsed in [0, 1_000, allowed_elapsed] {
        let recovered_at = first_expiry + elapsed;
        let rewind = rewind_offset(offset, recovered_at, first_expiry)?;
        assert_eq!(
            recovered_at - offset + rewind,
            first_expiry - REWIND_WINDOW_MS
        );
    }
    assert!(rewind_offset(offset, first_expiry - 1, first_expiry).is_err());
    for elapsed in [4_001, MAX_REWIND_MS - 1] {
        let recovered_at = first_expiry + elapsed;
        let rewind = rewind_offset(offset, recovered_at, first_expiry)?;
        assert_eq!(offset - rewind, MAX_REWIND_MS);
        assert_eq!(
            recovered_at - offset + rewind,
            first_expiry + elapsed - MAX_REWIND_MS
        );
    }
    assert!(rewind_offset(offset, first_expiry + MAX_REWIND_MS, first_expiry).is_err());
    Ok(())
}
