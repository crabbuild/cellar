// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Separate-process diagnostic for an exact dependent receipt at capacity.
#![allow(clippy::disallowed_methods)] // The runner owns these observation deadlines.

use crate::{
    evidence::{Execution, Platform},
    primitive_driver::Deployment,
    primitive_lab::{Action, Lab},
    primitive_leader::{membership, select_leader, settled},
};
use anyhow::{ensure, Context as _, Result};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::time::Duration;

const CASE: &str = "primitive_binding_capacity_leader_probe";
const VOTERS: &[usize] = &[0, 1, 2];
const SURVIVORS: &[usize] = &[0, 1];
const FOLLOWER: usize = 1;
const OWNER: usize = 2;
const COMMAND: Duration = Duration::from_secs(5);
const RECOVERY: Duration = Duration::from_secs(60);

// The reservation command and unfinished child add two actual rows. The
// unfinished child charges the twelfth slot until its in-place retirement.
const SEEDS: u64 = 9;

fn id(client: u8, sequence: u64) -> String {
    format!("{}:{sequence}", hex::encode([client; 16]))
}

fn request(
    deployment: &Deployment,
    slot: usize,
    operation: &str,
    identity: &str,
    until: u64,
) -> reqwest::RequestBuilder {
    deployment
        .client
        .post(format!(
            "{}/sdk/{operation}",
            deployment.slots[slot].command
        ))
        .bearer_auth(&deployment.token)
        .header("x-command-id", identity)
        .header("x-retry-until-ms", until)
        .header("x-command-timeout-ms", COMMAND.as_millis().to_string())
        .header("content-type", "application/json")
        .body("{}")
}

async fn call(
    deployment: &Deployment,
    slot: usize,
    operation: &str,
    identity: &str,
    until: u64,
) -> Result<(u16, Value)> {
    send(request(deployment, slot, operation, identity, until)).await
}

async fn send(request: reqwest::RequestBuilder) -> Result<(u16, Value)> {
    let response = request.send().await?;
    Ok((response.status().as_u16(), response.json().await?))
}

async fn observe(deployment: &Deployment, slot: usize, operation: &str) -> Result<(u16, Value)> {
    deployment
        .get(&format!(
            "{}/fixture/binding-capacity/{operation}",
            deployment.slots[slot].command
        ))
        .await
}

async fn process(deployment: &Deployment, slot: usize) -> Result<(String, String)> {
    let (status, body) = deployment.get(&deployment.slots[slot].observation).await?;
    ensure!(
        status == 200 && body["slot"] == slot,
        "slot {slot}: {status} {body}"
    );
    Ok((
        body["node"].as_str().context("voter node")?.to_owned(),
        body["process"]
            .as_str()
            .context("voter process")?
            .to_owned(),
    ))
}

fn report_has_identity(body: &Value, identity: &(String, String)) -> bool {
    body["node"] == identity.0 && body["process"] == identity.1
}

fn full_state() -> Value {
    json!({"value":1,"bytes":131_072,"limits":{"bytes":131_072,"receipts":12,"clients":3}})
}

fn require_overloaded(status: u16, body: &Value) -> Result<()> {
    ensure!(
        status == 503 && body["ambiguous"] == false && body["failure"] == "Overloaded",
        "expected bounded target to refuse admission: {status} {body}"
    );
    Ok(())
}

pub(super) async fn run() -> Result<()> {
    let Some(execution) = Execution::from_env(CASE)? else {
        return Ok(());
    };
    let plan = execution.plan();
    ensure!(plan.platform == Platform::Development);
    let deployment = Deployment::open(&execution, false, false).await?;
    let configuration = &deployment.configuration;
    ensure!(
        configuration.namespace == "managed"
            && configuration.feature == "native"
            && configuration.image == "materialized"
            && configuration.minimum == "quorum"
            && configuration.occupancy == 2
            && execution
                .cells()
                .iter()
                .all(|cell| cell.context().entry == "sql-binding"
                    && cell.context().scenario == "leader"),
        "capacity diagnostic did not select its exact development deployment"
    );
    let mut lab = Lab::open(plan)?;
    deployment.enroll_probes(COMMAND).await?;
    let old = select_leader(&deployment, VOTERS, "probe", OWNER).await?;
    let identities =
        futures_util::future::try_join_all(VOTERS.iter().map(|&slot| process(&deployment, slot)))
            .await?;
    for (slot, identity) in identities.iter().enumerate() {
        ensure!(identities[..slot]
            .iter()
            .all(|other| other.0 != identity.0 && other.1 != identity.1));
    }

    let until = u64::try_from(cellar::asyncrt::wall_ms())? + 180_000;
    let mut seed = Value::Null;
    for sequence in 1..=SEEDS {
        let (status, reply) = call(
            &deployment,
            OWNER,
            "p1/CapacitySeed",
            &id(121, sequence),
            until,
        )
        .await?;
        ensure!(
            status == 200 && reply["result"] == 0 && reply["durability"] == "quorum",
            "target prefill at sequence {sequence}: {status} {reply}"
        );
        seed = reply;
    }
    let before = seed["sequence"].as_u64().context("prefill version")?;
    eprintln!(
        "capacity probe prefilled {SEEDS} receipts at target version {before} in term {}",
        old.term
    );
    // Carry the original public parent identity's random client key through
    // the accepted named child. Nobody else submits this challenge.
    let mut nonce = [122; 16];
    getrandom::fill(&mut nonce[1..]).map_err(|error| anyhow::anyhow!("challenge: {error}"))?;
    let challenge = hex::encode(nonce);
    let original = format!("{challenge}:1");
    let input = serde_json::to_string(&challenge)?;
    let fingerprint = hex::encode(Sha256::digest(&input));
    let namespace =
        cellar_native::cell_id::Namespace::new("Probe", "cells:v1:18:primitive-coverage:Probe");
    let scope = namespace.id_from_name("capacity-target").scope();
    let parent_request =
        |slot| request(&deployment, slot, "p0/CapacityRelay", &original, until).body(input.clone());
    let child_read = format!("receipt?challenge={challenge}");
    let mut held = Box::pin(parent_request(OWNER).send());
    let cut = async {
        loop {
            let (status, owner) = observe(&deployment, OWNER, "cut").await?;
            ensure!(status == 200 && report_has_identity(&owner, &identities[OWNER]));
            let checkpoint = &owner["checkpoint"];
            if !checkpoint.is_null() {
                ensure!(
                    checkpoint["request_sha256"] == fingerprint
                        && checkpoint["cell"] == scope
                        && checkpoint["name"] == "capacity-target",
                    "old owner's checkpoint was for a different child: {checkpoint}"
                );
                let (status, image) = observe(&deployment, FOLLOWER, "local-state").await?;
                if status == 200 && image["state"] == full_state() {
                    ensure!(
                        report_has_identity(&image, &identities[FOLLOWER])
                            && image["materialized"] == true
                            && image["term"] == old.term
                            && image["sequence"] == before + 2,
                        "follower did not expose the cut's reserve and checkpoint: {image}"
                    );
                    eprintln!("capacity probe confirmed independent follower checkpoint: {image}");
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let roster = membership(&deployment, OWNER, &old, VOTERS).await?;
        ensure!(roster.term == old.term, "owner's term changed at the cut");
        let killed = lab.action(Action::Kill, OWNER as u64).await?;
        ensure!(killed.process == deployment.slots[OWNER].process && killed.exit_code == Some(-9));
        Ok::<_, anyhow::Error>(roster)
    };
    // Keep the request polled through the physical process exit. The mailbox
    // reply may race the socket failure, so accept that failure only when the
    // driver's exact cut and exact process kill are also proven.
    let (cut, lost) = tokio::join!(tokio::time::timeout(COMMAND, cut), &mut held);
    let roster =
        cut.context("full target checkpoint and killed owner within the original command budget")??;
    let lost = lost
        .err()
        .context("the old owner answered the held parent")?;
    ensure!(
        !lost.is_timeout(),
        "parent timed out before owner loss: {lost}"
    );

    let current = settled(&deployment, SURVIVORS, "probe", |_, leader| {
        leader.term > old.term && leader.history() == old.history()
    })
    .await?;
    let leader = current.member - 1;
    eprintln!(
        "capacity probe elected slot {leader} in term {}",
        current.term
    );
    let recovered = membership(&deployment, leader, &current, VOTERS).await?;
    ensure!(
        recovered.history == roster.history
            && recovered.voters == roster.voters
            && recovered.revision == roster.revision
            && recovered.term == current.term
            && recovered.index > roster.index,
        "the surviving quorum changed the initial roster"
    );
    for &slot in SURVIVORS {
        ensure!(process(&deployment, slot).await? == identities[slot]);
    }

    let expected = json!({"failure":"Interrupted","ambiguous":false,"command":original,
                          "checkpoints":2});
    let (parent, child) = tokio::time::timeout(RECOVERY, async {
        loop {
            let (parent, replay) = send(parent_request(leader)).await?;
            let (child, receipt) = observe(&deployment, leader, &child_read).await?;
            ensure!(
                parent == 409 || parent == 503 || parent == 504,
                "unexpected parent reply {parent}: {replay}"
            );
            ensure!(
                child == 200 || child == 503,
                "unexpected child receipt reply {child}: {receipt}"
            );
            if parent == 409 && child == 200 {
                ensure!(replay == expected, "wrong original parent: {replay}");
                ensure!(
                    receipt["checkpoints"] == 1
                        && receipt["command"].as_str().is_some_and(|command| {
                            command.len() == 34
                                && command.starts_with("52434231")
                                && command.ends_with(":1")
                        }),
                    "wrong original child: {receipt}"
                );
                break Ok::<_, anyhow::Error>((replay, receipt));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .context("original parent and child did not settle after the election")??;
    let other = 1 - leader;
    ensure!(send(parent_request(other)).await? == (409, parent));
    ensure!(observe(&deployment, other, &child_read).await? == (200, child));

    let (status, image) = observe(&deployment, leader, "state").await?;
    ensure!(
        status == 200
            && image["state"] == full_state()
            && image["sequence"] == before + 3
            && image["term"] == recovered.term
            && image["materialized"] == true,
        "settlement did not preserve the full committed target in the new term: {status} {image}"
    );
    let (status, duplicate) = call(
        &deployment,
        leader,
        "p1/CapacitySeed",
        &id(121, SEEDS),
        until,
    )
    .await?;
    ensure!(
        status == 200
            && duplicate["result"] == seed["result"]
            && duplicate["durability"] == seed["durability"],
        "original retained seed changed: {duplicate}"
    );

    let (status, refusal) =
        call(&deployment, leader, "p1/CapacitySeed", &id(135, 1), until).await?;
    require_overloaded(status, &refusal)?;
    let (status, refill) = call(
        &deployment,
        leader,
        "p1/CapacitySeed",
        &id(121, SEEDS + 1),
        until,
    )
    .await?;
    ensure!(
        status == 200 && refill["result"] == 1,
        "settlement did not release exactly one receipt slot: {refill}"
    );
    let (status, refusal) = call(
        &deployment,
        leader,
        "p1/CapacitySeed",
        &id(121, SEEDS + 2),
        until,
    )
    .await?;
    require_overloaded(status, &refusal)?;
    let (status, image) = observe(&deployment, leader, "state").await?;
    ensure!(status == 200 && image["state"] == full_state() && image["sequence"] == before + 4);
    println!("original dependent receipts settled after an RF3 process kill at all target limits");
    Ok(())
}
