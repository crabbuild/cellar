// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Case 30's KV TTL schedule against the runner's voter-local clocks.
#![allow(clippy::disallowed_methods)] // Test deadlines use the runner's own monotonic clock.

use super::{call, client_id, listing, observe, outcome, record, value, Command, TEXT};
use crate::{
    evidence::{KvTtlReadback, OutcomeKind, Plan, Platform},
    primitive_driver::{Deployment, Faults, Path, Record, Slot},
    primitive_lab::{observe_clock, shift_clock, shift_voter_clocks, Action, Lab},
    primitive_leader::{select_leader, settled, view},
};
use anyhow::{ensure, Context as _, Result};
use futures_util::future::try_join_all;
use serde_json::{json, Value};
use std::{collections::BTreeMap, fmt, time::Duration};

const GROUP: &str = "kv";
const VOTERS: &[usize] = &[0, 1, 2];
const TTL_SECONDS: i64 = 120;
// Keep the requested backward step within the measured clock profile's lease budget.
const MAX_REWIND_MS: i64 = 5_500;
const REARMED: &str = "rearmed";

#[derive(Debug)]
struct RewindWindowElapsed {
    expiry_ms: i64,
    wall_ms: i64,
}

impl fmt::Display for RewindWindowElapsed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "KV expiry readback has no rewind window before {}: sampled {}",
            self.expiry_ms, self.wall_ms
        )
    }
}

impl std::error::Error for RewindWindowElapsed {}

fn before_expiry(wall_ms: i64, expiry_ms: i64) -> Result<()> {
    ensure!(
        wall_ms < expiry_ms,
        RewindWindowElapsed { expiry_ms, wall_ms }
    );
    Ok(())
}

fn rewind_offset(offset_ms: i64, expired_at: i64, first_expiry: i64) -> Result<i64> {
    ensure!(
        expired_at >= first_expiry,
        "KV expiry recovery wall clock preceded the first expiry"
    );
    let offset = offset_ms
        .checked_sub(MAX_REWIND_MS)
        .context("KV clock offset overflow")?;
    let rewound = expired_at
        .checked_sub(MAX_REWIND_MS)
        .context("KV rewound wall clock overflow")?;
    before_expiry(rewound, first_expiry)
        .context("KV expiry exhausted the 5500 ms rewind budget")?;
    Ok(offset)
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
        let (reply, receipt) = send(deployment, leader, path, &command, &put).await?;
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
        })
    }

    async fn verify_transfer(&self, deployment: &Deployment, successor: &Slot) -> Result<Value> {
        if let Some(original) = &self.receipt {
            let (_, replay) =
                send(deployment, successor, self.path, &self.command, &self.put).await?;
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

    async fn verify_expired(
        &self,
        deployment: &Deployment,
        successor: &Slot,
    ) -> Result<(KvTtlReadback, Value)> {
        let before = observe_clock(deployment, successor).await?;
        before_expiry(before.wall_ms, self.expiry_floor_ms)
            .with_context(|| format!("before {} absent readback", self.key))?;
        let (reply, _) = send(
            deployment,
            successor,
            self.path,
            &Command::new(client_id()?, 1)?,
            &json!({"name":"get","key":self.key}),
        )
        .await
        .with_context(|| format!("{} absent readback on voter {}", self.key, successor.index))?;
        let after = observe_clock(deployment, successor).await?;
        before_expiry(after.wall_ms, self.expiry_floor_ms)
            .with_context(|| format!("after {} absent readback", self.key))?;
        ensure!(
            reply.is_null(),
            "{} resurrected after the wall-clock rewind: {reply}",
            self.key
        );
        Ok((
            KvTtlReadback {
                voter: successor.process.clone(),
                wall_before_ms: before.wall_ms,
                wall_after_ms: after.wall_ms,
                mono_before_ms: before.monotonic_ms,
                mono_after_ms: after.monotonic_ms,
                old_expiry_floor_ms: self.expiry_floor_ms,
                new_expiry_floor_ms: None,
            },
            reply,
        ))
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
            if now >= last_expiry && leader.applied > before.applied {
                break Ok::<_, anyhow::Error>(now);
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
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
    let absent = try_join_all(
        keys.iter()
            .map(|key| key.verify_expired(deployment, successor)),
    )
    .await?;
    for (key, (readback, reply)) in keys.iter().zip(absent) {
        faults.kv_ttl(key.path, "kv-ttl-absent", &key.key, readback);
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
    let mut rearmed = Vec::new();
    for key in keys {
        let fresh = ExpiringKey::create(deployment, successor, key.path, REARMED).await?;
        ensure!(fresh.key == key.key && fresh.expiry_floor_ms > last_expiry);
        faults.push(key.path, "kv-ttl-rearmed", &fresh.key);
        rearmed.push((key.expiry_floor_ms, fresh));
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
        .await?;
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

#[test]
fn rewind_keeps_a_positive_window_within_the_lease_budget() -> Result<()> {
    let first_expiry = 120_000;
    // Recovered 3064 ms after the first expiration in the extent/S3 run.
    // This gives 2436 ms before mailbox and read costs inside the 5500 ms step.
    let offset = rewind_offset(200, first_expiry + 3_064, first_expiry)?;
    assert_eq!(offset, -5_300);
    assert_eq!(first_expiry + 3_064 + offset - 200, first_expiry - 2_436);
    assert!(rewind_offset(200, first_expiry - 1, first_expiry).is_err());
    assert!(rewind_offset(200, first_expiry + MAX_REWIND_MS - 1, first_expiry).is_ok());
    let expired = rewind_offset(200, first_expiry + MAX_REWIND_MS, first_expiry).unwrap_err();
    assert!(expired.downcast_ref::<RewindWindowElapsed>().is_some());
    assert!(before_expiry(first_expiry, first_expiry).is_err());
    Ok(())
}
