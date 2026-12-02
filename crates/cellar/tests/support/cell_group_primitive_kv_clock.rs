// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Case 30's KV TTL schedule against the runner's voter-local clocks.
#![allow(clippy::disallowed_methods)] // Test deadlines use the runner's own monotonic clock.

use super::{call, client_id, listing, observe, outcome, record, value, Command, TEXT};
use crate::{
    evidence::{ClockCut, OutcomeKind, Plan, Platform},
    primitive_driver::{Deployment, Faults, Path, Record, Slot},
    primitive_lab::{Action, Lab},
    primitive_leader::{select_leader, settled, view},
};
use anyhow::{ensure, Context as _, Result};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{collections::BTreeMap, time::Duration};

const GROUP: &str = "kv";
const VOTERS: &[usize] = &[0, 1, 2];
const TTL_SECONDS: i64 = 120;
const REWIND_WINDOW_MS: i64 = 30_000;

#[derive(Deserialize)]
struct Clock {
    slot: usize,
    node: String,
    wall_ms: i64,
    monotonic_ms: u64,
}

async fn clock(deployment: &Deployment, slot: &Slot) -> Result<Clock> {
    let (status, reply) = deployment
        .get(&format!("{}/observe-clock", slot.command))
        .await?;
    ensure!(status == 200, "slot {} clock: {status} {reply}", slot.index);
    let clock: Clock = serde_json::from_value(reply)?;
    ensure!(clock.slot == slot.index && !clock.node.is_empty());
    Ok(clock)
}

async fn shift(
    deployment: &Deployment,
    lab: &mut Lab,
    faults: &mut Faults,
    slot: &Slot,
    old_ms: i64,
    new_ms: i64,
) -> Result<()> {
    let before = clock(deployment, slot).await?;
    lab.action(Action::ClockOffset(new_ms), slot.index as u64)
        .await?;
    let after = clock(deployment, slot).await?;
    ensure!(
        before.node == after.node,
        "clock adjustment changed the voter"
    );
    let elapsed = after
        .monotonic_ms
        .checked_sub(before.monotonic_ms)
        .context("voter monotonic clock regressed")?;
    let measured = after.wall_ms - before.wall_ms - i64::try_from(elapsed)?;
    ensure!(
        (measured - (new_ms - old_ms)).abs() <= 30,
        "slot {} clock changed by {measured} ms, expected {} ms",
        slot.index,
        new_ms - old_ms
    );
    faults.clock(
        slot,
        ClockCut {
            offset_before_ms: old_ms,
            offset_after_ms: new_ms,
            wall_before_ms: before.wall_ms,
            wall_after_ms: after.wall_ms,
            mono_before_ms: before.monotonic_ms,
            mono_after_ms: after.monotonic_ms,
        },
    );
    Ok(())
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
    async fn create(deployment: &Deployment, path: Path) -> Result<Self> {
        let leader = &deployment.slots[0];
        let key = format!("case30/clock/{}", path.name());
        let command = Command::new(client_id()?, 1)?;
        let metadata = json!({"path":path.name()});
        let put = json!({"name":"put-text","key":key,"text":TEXT,
            "options":{"expiration_ttl":TTL_SECONDS,"metadata":metadata}});
        let before = clock(deployment, leader).await?.wall_ms;
        let (reply, receipt) = send(deployment, leader, path, &command, &put).await?;
        let after = clock(deployment, leader).await?.wall_ms;
        ensure!(reply.is_null(), "{key} put: {reply}");
        let state = observe(deployment, &deployment.slots[2].public, &key).await?;
        // The public list reports expiration rounded down to whole seconds.
        let expiry = state["list"]["keys"][0]["expiration"]
            .as_i64()
            .context("committed KV expiration")?;
        let expiry_floor_ms = expiry * 1_000;
        let ttl_ms = TTL_SECONDS * 1_000;
        ensure!(
            (before + ttl_ms - 999..=after + ttl_ms).contains(&expiry_floor_ms)
                && state
                    == json!({"value":{"text":TEXT},"list":listing(&[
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

    async fn verify_transfer(&self, deployment: &Deployment, successor: &Slot) -> Result<()> {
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
        Ok(())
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
    shift(deployment, &mut lab, faults, old, 0, 120).await?;
    shift(deployment, &mut lab, faults, successor, 0, -120).await?;

    let mut keys = Vec::new();
    for path in Path::ALL {
        keys.push(ExpiringKey::create(deployment, path).await?);
    }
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
        key.verify_transfer(deployment, successor).await?;
    }
    shift(deployment, &mut lab, faults, successor, -120, 200).await?;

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
        clock(deployment, successor).await?.wall_ms < first_expiry,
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
            let now = clock(deployment, successor).await?.wall_ms;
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
    let rewind_ms = 200 - (expired_at - first_expiry) - REWIND_WINDOW_MS;
    for (slot, previous) in [(successor, 200), (old, 120), (follower, 0)] {
        shift(deployment, &mut lab, faults, slot, previous, rewind_ms).await?;
    }
    for key in keys {
        let (reply, _) = send(
            deployment,
            successor,
            key.path,
            &Command::new(client_id()?, 1)?,
            &json!({"name":"get","key":key.key}),
        )
        .await?;
        ensure!(
            clock(deployment, successor).await?.wall_ms < first_expiry,
            "rewind window elapsed before {} readback",
            key.key
        );
        ensure!(
            reply.is_null(),
            "{} resurrected after the wall-clock rewind: {reply}",
            key.key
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
    Ok(())
}
