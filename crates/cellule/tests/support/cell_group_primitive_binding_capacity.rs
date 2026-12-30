// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Separate-process diagnostic for an exact dependent receipt at capacity.
#![allow(clippy::disallowed_methods)] // The runner owns these observation deadlines.

use crate::{
    evidence::{Execution, MembershipCut, Platform},
    primitive_driver::Deployment,
    primitive_lab::{Action, Lab},
    primitive_leader::{membership, select_leader, settled, Group},
};
use anyhow::{ensure, Context as _, Result};
use futures_util::future::{select, Either};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::time::Duration;

const VOTERS: &[usize] = &[0, 1, 2];
const SOURCE: usize = 2;
const REMOTE_TARGET: usize = 1;
const COMMAND: Duration = Duration::from_secs(5);
const RECOVERY: Duration = Duration::from_secs(60);

// The reservation command and unfinished child add two actual rows. The
// unfinished child charges the twelfth slot until its in-place retirement.
const SEEDS: u64 = 9;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum OwnerLoss {
    SameGroup,
    Source,
    Target,
}

impl OwnerLoss {
    fn case(self) -> &'static str {
        match self {
            Self::SameGroup => "primitive_binding_capacity_leader_probe",
            Self::Source => "primitive_binding_capacity_forwarded_source_probe",
            Self::Target => "primitive_binding_capacity_forwarded_target_probe",
        }
    }

    fn killed_slot(self) -> usize {
        match self {
            Self::SameGroup | Self::Source => SOURCE,
            Self::Target => REMOTE_TARGET,
        }
    }
}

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

async fn recover_group(
    deployment: &Deployment,
    survivors: &[usize],
    before: &Group,
    roster: &MembershipCut,
    killed: usize,
) -> Result<Group> {
    let moved = before.member == killed + 1;
    let namespace = before.history().0;
    let after = settled(deployment, survivors, namespace, |_, candidate| {
        !moved || candidate.term > before.term
    })
    .await?;
    ensure!(
        after.history() == before.history()
            && (moved || (after.term == before.term && after.member == before.member)),
        "{namespace} did not preserve its independent history and surviving owner"
    );
    let proof = membership(deployment, after.member - 1, &after, VOTERS).await?;
    ensure!(
        proof.history == roster.history
            && proof.voters == roster.voters
            && proof.revision == roster.revision
            && proof.term == after.term
            && if moved {
                proof.index > roster.index
            } else {
                proof.index >= roster.index
            },
        "{namespace} did not retain its original RF3 roster at the recovered cut"
    );
    Ok(after)
}

pub(super) async fn run(loss: OwnerLoss) -> Result<()> {
    let Some(execution) = Execution::from_env(loss.case())? else {
        return Ok(());
    };
    let plan = execution.plan();
    let deployment = Deployment::open(&execution, false, false).await?;
    let configuration = &deployment.configuration;
    ensure!(
        configuration.namespace == "managed"
            && configuration.feature == "native"
            && matches!(configuration.image.as_str(), "materialized" | "extents")
            && matches!(configuration.minimum.as_str(), "quorum" | "s3")
            && configuration.occupancy == 2
            && execution
                .cells()
                .iter()
                .all(|cell| cell.context().entry == "sql-binding"
                    && cell.context().scenario == "leader"),
        "capacity diagnostic did not select its exact RF3 deployment"
    );
    let materialized = configuration.image == "materialized";
    let minimum = configuration.minimum.as_str();
    let kill_exit = match plan.platform {
        Platform::Docker => 137,
        Platform::Development => -9,
    };
    let mut lab = Lab::open(plan)?;
    deployment.enroll_probes(COMMAND).await?;
    let forwarded = loss != OwnerLoss::SameGroup;
    if forwarded {
        deployment.enroll_probe("t0", 0x40, COMMAND).await?;
        deployment.enroll_probe("t1", 0x41, COMMAND).await?;
    }
    let source_before = select_leader(&deployment, VOTERS, "probe", SOURCE).await?;
    let remote_before = if forwarded {
        Some(select_leader(&deployment, VOTERS, "sql", REMOTE_TARGET).await?)
    } else {
        None
    };
    let target_before = remote_before.as_ref().unwrap_or(&source_before);
    let (target_alias, target_class, observer) = if forwarded {
        ("t0", "CapacityTarget", 0)
    } else {
        ("p1", "Probe", 1)
    };
    let target_owner = target_before.member - 1;
    let seed_operation = format!("{target_alias}/CapacitySeed");
    let killed = loss.killed_slot();
    let survivors: Vec<_> = VOTERS
        .iter()
        .copied()
        .filter(|&slot| slot != killed)
        .collect();
    let identities =
        futures_util::future::try_join_all(VOTERS.iter().map(|&slot| process(&deployment, slot)))
            .await?;
    for (slot, identity) in identities.iter().enumerate() {
        ensure!(identities[..slot]
            .iter()
            .all(|other| other.0 != identity.0 && other.1 != identity.1));
    }

    let until = u64::try_from(cellule::asyncrt::wall_ms())? + 180_000;
    let mut seed = Value::Null;
    for sequence in 1..=SEEDS {
        let (status, reply) = call(
            &deployment,
            target_owner,
            &seed_operation,
            &id(121, sequence),
            until,
        )
        .await?;
        ensure!(
            status == 200 && reply["result"] == 0 && reply["durability"] == minimum,
            "target prefill at sequence {sequence}: {status} {reply}"
        );
        seed = reply;
    }
    let before = seed["sequence"].as_u64().context("prefill version")?;
    eprintln!(
        "capacity probe prefilled {SEEDS} receipts at target version {before}, source slot {SOURCE} term {}, target slot {target_owner} term {}",
        source_before.term, target_before.term
    );
    // Carry the original public parent identity's random client key through
    // the accepted named child. Nobody else submits this challenge.
    let mut nonce = [122; 16];
    getrandom::fill(&mut nonce[1..]).map_err(|error| anyhow::anyhow!("challenge: {error}"))?;
    let challenge = hex::encode(nonce);
    let original = format!("{challenge}:1");
    let input = serde_json::to_string(&challenge)?;
    let fingerprint = hex::encode(Sha256::digest(&input));
    let namespace = cellule_native::cell_id::Namespace::new(
        target_class,
        format!("cells:v1:18:primitive-coverage:{target_class}"),
    );
    let scope = namespace.id_from_name("capacity-target").scope();
    let parent_request =
        |slot| request(&deployment, slot, "p0/CapacityRelay", &original, until).body(input.clone());
    let child_read = format!("receipt?challenge={challenge}");
    let source_baseline = if forwarded {
        let (status, source) = observe(&deployment, SOURCE, "source-cut").await?;
        ensure!(
            status == 200
                && report_has_identity(&source, &identities[SOURCE])
                && source["checkpoint"].is_null(),
            "forwarded source baseline did not observe the original voter: {source}"
        );
        Some(source)
    } else {
        None
    };
    let mut held = Box::pin(parent_request(SOURCE).send());
    let deadline = tokio::time::Instant::now() + COMMAND;
    let cut = async {
        loop {
            let (status, owner) = observe(&deployment, target_owner, "cut").await?;
            ensure!(status == 200 && report_has_identity(&owner, &identities[target_owner]));
            let checkpoint = &owner["checkpoint"];
            if !checkpoint.is_null() {
                ensure!(
                    checkpoint["request_sha256"] == fingerprint
                        && checkpoint["cell"] == scope
                        && checkpoint["name"] == "capacity-target",
                    "old owner's checkpoint was for a different child: {checkpoint}"
                );
                let (status, image) = observe(&deployment, observer, "local-state").await?;
                if status == 200 && image["state"] == full_state() {
                    ensure!(
                        report_has_identity(&image, &identities[observer])
                            && image["materialized"] == materialized
                            && image["term"] == target_before.term
                            && image["sequence"] == before + 2,
                        "follower did not expose the cut's reserve and checkpoint: {image}"
                    );
                    eprintln!("capacity probe confirmed independent follower checkpoint: {image}");
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let parent_checkpoints = if let Some(baseline) = source_baseline.as_ref() {
            let (status, source) = observe(&deployment, SOURCE, "source-cut").await?;
            ensure!(
                status == 200
                    && report_has_identity(&source, &identities[SOURCE])
                    && source["checkpoint"].is_null(),
                "the forwarded child checkpoint also appeared on its source voter"
            );
            let performance_source = baseline["performance_source"]
                .as_str()
                .context("original source performance identity")?;
            ensure!(source["performance_source"] == performance_source);
            // Enrollments and seed commands have finished. Only this parent
            // invokes a binding on the source. A reused history combines
            // Prepare and reservation-open before the separate arm checkpoint.
            let hints_before = baseline["binding_history_hints"]
                .as_u64()
                .context("source binding history hints before the parent")?;
            let hints_after = source["binding_history_hints"]
                .as_u64()
                .context("source binding history hints at the cut")?;
            let reused = hints_after
                .checked_sub(hints_before)
                .filter(|delta| *delta <= 1)
                .context("unexpected source binding history hints during the parent")?;
            3 - reused
        } else {
            2
        };
        let (source_roster, target_roster) = tokio::try_join!(
            membership(&deployment, SOURCE, &source_before, VOTERS),
            async {
                match remote_before.as_ref() {
                    Some(before) => membership(&deployment, target_owner, before, VOTERS)
                        .await
                        .map(Some),
                    None => Ok(None),
                }
            },
        )?;
        ensure!(
            source_roster.term == source_before.term
                && target_roster
                    .as_ref()
                    .is_none_or(|roster| roster.term == target_before.term),
            "a leader changed before the cut"
        );
        Ok::<_, anyhow::Error>((source_roster, target_roster, parent_checkpoints))
    };
    // Observe the applied child checkpoint while the original public caller
    // remains pending. Bound the cut and process kill by the original turn.
    let witness = Box::pin(tokio::time::timeout_at(deadline, cut));
    let (source_roster, target_roster, parent_checkpoints) = match select(&mut held, witness).await
    {
        Either::Left((response, _)) => anyhow::bail!("parent ended before the kill: {response:?}"),
        Either::Right((witness, _)) => {
            witness.context("full target checkpoint before the kill")??
        }
    };
    let (stopped, original_reply) = tokio::join!(
        tokio::time::timeout_at(deadline, lab.action(Action::Kill, killed as u64)),
        &mut held,
    );
    let stopped = stopped.context("owner kill within the original command budget")??;
    ensure!(
        stopped.process == deployment.slots[killed].process && stopped.exit_code == Some(kill_exit),
        "the selected original owner was not killed"
    );
    let expected = json!({"failure":"Interrupted","ambiguous":false,"command":original,
                          "checkpoints":parent_checkpoints});
    if loss == OwnerLoss::Target {
        let response = original_reply.context("the surviving source lost its public connection")?;
        let status = response.status().as_u16();
        let body: Value = response.json().await?;
        ensure!(
            matches!(status, 503 | 504) || (status == 409 && body == expected),
            "the live source answered the original suspended call incorrectly: {status} {body}"
        );
    } else {
        let lost = original_reply
            .err()
            .context("the killed source answered the held parent")?;
        ensure!(
            !lost.is_timeout(),
            "parent timed out before owner loss: {lost}"
        );
    }

    let (source_after, remote_after) = tokio::try_join!(
        recover_group(
            &deployment,
            &survivors,
            &source_before,
            &source_roster,
            killed
        ),
        async {
            match (remote_before.as_ref(), target_roster.as_ref()) {
                (Some(before), Some(roster)) => {
                    recover_group(&deployment, &survivors, before, roster, killed)
                        .await
                        .map(Some)
                }
                (None, None) => Ok(None),
                _ => anyhow::bail!("missing original target roster"),
            }
        },
    )?;
    let target_after = remote_after.as_ref().unwrap_or(&source_after);
    let source_leader = source_after.member - 1;
    let target_leader = target_after.member - 1;
    eprintln!(
        "capacity probe recovered source slot {source_leader} term {}, target slot {target_leader} term {}",
        source_after.term, target_after.term
    );
    for &slot in &survivors {
        ensure!(process(&deployment, slot).await? == identities[slot]);
    }

    let (parent, child) = tokio::time::timeout(RECOVERY, async {
        loop {
            let (parent, replay) = send(parent_request(source_leader)).await?;
            let (child, receipt) = observe(&deployment, target_leader, &child_read).await?;
            ensure!(
                parent == 409 || parent == 503 || parent == 504,
                "unexpected parent reply {parent}: {replay}"
            );
            ensure!(
                child == 200 || child == 503,
                "unexpected child receipt reply {child}: {receipt}"
            );
            if parent == 409 && child == 200 {
                ensure!(
                    replay == expected,
                    "wrong original parent: expected {expected}, got {replay}"
                );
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
    let source_follower = survivors
        .iter()
        .copied()
        .find(|&slot| slot != source_leader)
        .context("source follower")?;
    let target_follower = survivors
        .iter()
        .copied()
        .find(|&slot| slot != target_leader)
        .context("target follower")?;
    ensure!(send(parent_request(source_follower)).await? == (409, parent));
    ensure!(observe(&deployment, target_follower, &child_read).await? == (200, child));

    let (status, image) = observe(&deployment, target_leader, "state").await?;
    ensure!(
        status == 200
            && image["state"] == full_state()
            && image["sequence"] == before + 3
            && image["term"] == target_after.term
            && image["materialized"] == materialized,
        "settlement did not preserve the full committed target in the new term: {status} {image}"
    );
    let (status, duplicate) = call(
        &deployment,
        target_leader,
        &seed_operation,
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

    let (status, refusal) = call(
        &deployment,
        target_leader,
        &seed_operation,
        &id(135, 1),
        until,
    )
    .await?;
    require_overloaded(status, &refusal)?;
    let (status, refill) = call(
        &deployment,
        target_leader,
        &seed_operation,
        &id(121, SEEDS + 1),
        until,
    )
    .await?;
    ensure!(
        status == 200 && refill["result"] == 1 && refill["durability"] == minimum,
        "settlement did not release exactly one receipt slot: {refill}"
    );
    let (status, refusal) = call(
        &deployment,
        target_leader,
        &seed_operation,
        &id(121, SEEDS + 2),
        until,
    )
    .await?;
    require_overloaded(status, &refusal)?;
    let (status, image) = observe(&deployment, target_leader, "state").await?;
    ensure!(status == 200 && image["state"] == full_state() && image["sequence"] == before + 4);
    if forwarded {
        tokio::time::timeout(COMMAND, async {
            loop {
                let (status, image) = observe(&deployment, target_follower, "local-state").await?;
                if status == 200 && image["sequence"] == before + 4 {
                    ensure!(
                        report_has_identity(&image, &identities[target_follower])
                            && image["state"] == full_state()
                            && image["term"] == target_after.term
                            && image["materialized"] == materialized,
                        "the surviving target follower did not expose the settled full image: {image}"
                    );
                    return Ok::<_, anyhow::Error>(());
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }).await.context("the final target image never reached the independent follower")??;
    }
    cellule::cli_output::Output::new(cellule::cli_output::Format::Text).line(format_args!(
        "original dependent receipts settled after an RF3 process kill at all target limits"
    ))?;
    Ok(())
}
