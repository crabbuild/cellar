// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Case 14's RF3 fault schedule. The runner owns the processes and
//! the group and family APIs independently report the effects of each fault.
#![allow(clippy::disallowed_methods)] // Runner polling is outside the voters' execution domains.

use super::{
    evidence::{MembershipCut, Plan, Platform, Replacement},
    primitive_driver::{phase, Deployment, FamilyDriver, Faults, Phase},
    primitive_lab::{Action, Lab},
};
use anyhow::{ensure, Context as _, Result};
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::Duration;

const SURVIVOR: usize = 0; // Also serves the fleet operator API.
const FOLLOWER: usize = 1;
const REMOVED: usize = 2;
const JOINED: usize = 3;
const INITIAL: &[usize] = &[SURVIVOR, FOLLOWER, REMOVED];
const RECOVERED: &[usize] = &[SURVIVOR, FOLLOWER, JOINED];
const OBSERVE: Duration = Duration::from_secs(90);

#[derive(Debug, Deserialize)]
pub(super) struct Group {
    namespace: String,
    group: String,
    incarnation: String,
    pub(super) member: usize,
    leader: Option<usize>,
    pub(super) term: u64,
    ready: bool,
    pub(super) applied: u64,
    pub(super) membership_revision: u64,
    pub(super) committed: u64,
    cells: u64,
}

impl Group {
    pub(super) fn history(&self) -> (&str, &str, &str) {
        (&self.namespace, &self.group, &self.incarnation)
    }
}

pub(super) async fn view(deployment: &Deployment, slot: usize, namespace: &str) -> Result<Group> {
    let (status, body) = deployment
        .get(&format!(
            "{}/{namespace}",
            deployment.slots[slot].observation
        ))
        .await?;
    ensure!(
        status == 200,
        "slot {slot} {namespace} observation: {status} {body}"
    );
    let group: Group = serde_json::from_value(body)?;
    ensure!(group.member == slot + 1 && group.namespace == namespace);
    Ok(group)
}

pub(super) async fn settled(
    deployment: &Deployment,
    slots: &[usize],
    namespace: &str,
    check: impl Fn(&[Group], &Group) -> bool,
) -> Result<Group> {
    let deadline = tokio::time::Instant::now() + OBSERVE;
    loop {
        let views = futures_util::future::try_join_all(
            slots.iter().map(|&slot| view(deployment, slot, namespace)),
        )
        .await;
        if let Ok(groups) = views {
            if let Some(index) = groups.iter().position(|leader| {
                leader.ready
                    && leader.leader == Some(leader.member)
                    && groups.iter().all(|replica| {
                        replica.history() == leader.history()
                            && replica.term == leader.term
                            && replica.leader == leader.leader
                            && replica.cells == deployment.configuration.occupancy
                    })
                    && check(&groups, leader)
            }) {
                return groups.into_iter().nth(index).context("observed leader");
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "{namespace} did not settle: {groups:?}"
            );
        } else if tokio::time::Instant::now() >= deadline {
            views?;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

pub(super) async fn select_leader(
    deployment: &Deployment,
    slots: &[usize],
    namespace: &str,
    target: usize,
) -> Result<Group> {
    let current = settled(deployment, slots, namespace, |_, _| true).await?;
    if current.member == target + 1 {
        return Ok(current);
    }
    let (status, reply) = deployment
        .post(
            &format!(
                "{}/transfer/{namespace}",
                deployment.slots[current.member - 1].command
            ),
            &json!({"member":target + 1,"term":current.term}),
        )
        .await?;
    ensure!(status == 202, "{namespace} transfer: {status} {reply}");
    settled(deployment, slots, namespace, |_, leader| {
        leader.member == target + 1
            && leader.term > current.term
            && leader.history() == current.history()
    })
    .await
}

pub(super) async fn place_forwarded_bookmark_target(deployment: &Deployment) -> Result<Group> {
    select_leader(deployment, RECOVERED, "sql", SURVIVOR).await
}

pub(super) async fn check_forwarded_bookmark_target(
    deployment: &Deployment,
    before: &Group,
) -> Result<()> {
    let after = view(deployment, SURVIVOR, "sql").await?;
    ensure!(
        after.history() == before.history()
            && after.term == before.term
            && after.leader == Some(after.member)
            && after.ready,
        "the SQL leader changed during forwarded bookmark recovery: {after:?}"
    );
    Ok(())
}

fn identity() -> Result<String> {
    let mut id = [0; 16];
    getrandom::fill(&mut id).map_err(|error| anyhow::anyhow!("movement identity: {error}"))?;
    Ok(hex::encode(id))
}

pub(super) async fn membership(
    deployment: &Deployment,
    slot: usize,
    group: &Group,
    slots: &[usize],
) -> Result<MembershipCut> {
    let (status, proof) = deployment
        .get(&format!(
            "{}/membership/{}",
            deployment.slots[slot].command, group.namespace,
        ))
        .await?;
    ensure!(
        status == 200,
        "{} membership on slot {slot}: {status} {proof}",
        group.namespace
    );
    let mut voters: Vec<usize> = serde_json::from_value(proof["voters"].clone())?;
    voters.sort_unstable();
    ensure!(
        proof["namespace"] == group.namespace
            && proof["group"] == group.group
            && proof["incarnation"] == group.incarnation
            && proof["member"] == slot + 1
            && voters.iter().copied().eq(slots.iter().map(|slot| slot + 1))
            && ["learners", "learners_next", "outgoing"]
                .iter()
                .all(|field| proof[field] == json!([])),
        "{} membership on slot {slot}: {status} {proof}",
        group.namespace
    );
    Ok(MembershipCut {
        history: format!("{}/{}/{}", group.namespace, group.group, group.incarnation),
        responder: deployment.slots[slot].process.clone(),
        voters: voters
            .into_iter()
            .map(|member| deployment.slots[member - 1].process.clone())
            .collect(),
        term: proof["term"].as_u64().context("membership term")?,
        index: proof["index"].as_u64().context("membership index")?,
        revision: proof["revision"].as_u64().context("membership revision")?,
    })
}

async fn replace_static(d: &Deployment, group: &Group) -> Result<(MembershipCut, MembershipCut)> {
    let namespace = &group.namespace;
    select_leader(d, INITIAL, namespace, SURVIVOR).await?;
    let before = membership(d, SURVIVOR, group, INITIAL).await?;
    let mut request = json!({"operation":identity()?,"revision":before.revision});
    let endpoint = |slot: usize, action: &str| {
        format!(
            "{}/fixture/static-repair/{namespace}/{action}",
            d.slots[slot].command
        )
    };
    let (status, seed) = d.post(&endpoint(SURVIVOR, "begin"), &request).await?;
    ensure!(
        status == 200,
        "{namespace} learner admission: {status} {seed}"
    );
    let started = seed["started"].as_u64().context("missing learner start")?;
    ensure!(started > before.revision);
    request["seed"] = seed;
    let (status, installed) = d.post(&endpoint(JOINED, "install"), &request).await?;
    ensure!(
        status == 200 && installed["installed"] == started,
        "{namespace} learner seed: {status} {installed}"
    );
    let (status, completed) = d.post(&endpoint(SURVIVOR, "finish"), &request).await?;
    ensure!(
        status == 200 && completed["completed"] == started,
        "{namespace} learner promotion: {status} {completed}"
    );
    select_leader(d, RECOVERED, namespace, JOINED).await?;
    let after = membership(d, JOINED, group, RECOVERED).await?;
    ensure!(after.revision > started && after.index > before.index && after.term > before.term);
    Ok((before, after))
}

async fn replace(
    deployment: &Deployment,
    group: &Group,
    admin: &str,
    capacity: &Value,
) -> Result<(MembershipCut, MembershipCut)> {
    let namespace = &group.namespace;
    let leader = settled(deployment, INITIAL, namespace, |_, _| true).await?;
    let source = if leader.member == REMOVED + 1 {
        select_leader(deployment, INITIAL, namespace, SURVIVOR)
            .await?
            .member
            - 1
    } else {
        leader.member - 1
    };
    let original = membership(deployment, source, group, INITIAL).await?;
    let (status, fleet) = deployment
        .get(&format!("{admin}/api/v1/fleets/primitive/raft/status"))
        .await?;
    ensure!(status == 200, "fleet status: {status} {fleet}");
    let revision = fleet["observed_revision"]
        .as_u64()
        .context("fleet revision")?;
    let (status, standby) = deployment
        .get(&deployment.slots[JOINED].observation)
        .await?;
    let boot_node: Vec<u8> = serde_json::from_value(capacity["boot"]["node"].clone())?;
    ensure!(status == 200 && standby["node"] == hex::encode(boot_node));
    let used = standby["groups"]
        .as_array()
        .context("standby groups")?
        .len();
    let attestation = json!({"boot":capacity["boot"],"profile_revision":capacity["profile_revision"],
        "evidence_digest":capacity["evidence_digest"],"evidence_reference":capacity["evidence_reference"],
        "used":{"engine_slots":used,"durable_bytes":capacity["used_durable_bytes"],"memory_bytes":capacity["used_memory_bytes"]}});
    let reservation = identity()?;
    let argument = json!({"namespace":namespace,"source_slot":source,"removed_slot":REMOVED,
        "reservation":reservation,"operation":identity()?,"fleet_revision":revision,
        "membership_revision":original.revision,"attestation":attestation});
    let endpoint = format!("{admin}/primitive/replacement/reserve");
    let (status, reserved) = deployment.post(&endpoint, &argument).await?;
    ensure!(
        status == 200
            && reserved["reservation"] == reservation
            && reserved["applied_revision"] == revision + 1,
        "{namespace} reserve: {status} {reserved}"
    );
    ensure!(
        deployment.post(&endpoint, &argument).await? == (200, reserved),
        "reservation replay changed"
    );

    let endpoint = format!("{admin}/primitive/replacement/advance");
    let argument = json!({"reservation":reservation,"attestation":attestation,"from_s3":false});
    let deadline = tokio::time::Instant::now() + Duration::from_secs(160);
    loop {
        let (status, progress) = deployment.post(&endpoint, &argument).await?;
        if status == 200 {
            ensure!(
                progress["reservation"] == reservation
                    && matches!(
                        progress["phase"].as_str(),
                        Some("Reserved" | "Seeding" | "Joint" | "Complete")
                    ),
                "{namespace} movement: {progress}"
            );
            if progress["settled"] == true {
                ensure!(progress["phase"] == "Complete");
                break;
            }
        }
        ensure!(
            tokio::time::Instant::now() < deadline,
            "{namespace} movement: {status} {progress}"
        );
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    select_leader(deployment, RECOVERED, namespace, JOINED).await?;
    let replaced = membership(deployment, JOINED, group, RECOVERED).await?;
    ensure!(
        replaced.revision > original.revision
            && replaced.index > original.index
            && replaced.term >= original.term,
        "{namespace} replacement regressed: {original:?} => {replaced:?}"
    );
    eprintln!("primitive driver: {namespace} membership {original:?} => {replaced:?}");
    Ok((original, replaced))
}

/// Run the schedule over exactly the deployment's `namespaces`, each one
/// group whose leader moves to the voter that the schedule kills.
pub(super) async fn run(
    plan: &Plan,
    deployment: &Deployment,
    namespaces: &[&str],
    drivers: &mut [Box<dyn FamilyDriver>],
    faults: &mut Faults,
) -> Result<Vec<Replacement>> {
    let mut lab = Lab::open(plan)?;
    let (status, observation) = deployment
        .get(&deployment.slots[SURVIVOR].observation)
        .await?;
    let managed = deployment.configuration.namespace == "managed";
    ensure!(status == 200 && (managed || deployment.configuration.namespace == "unmanaged"));
    let groups = observation["groups"].as_array().context("initial groups")?;
    let mut leaders = Vec::new();
    for group in groups {
        let namespace = group["namespace"].as_str().context("group namespace")?;
        leaders.push(select_leader(deployment, INITIAL, namespace, REMOVED).await?);
    }
    let mut observed: Vec<_> = leaders
        .iter()
        .map(|leader| leader.namespace.as_str())
        .collect();
    let mut expected = namespaces.to_vec();
    observed.sort_unstable();
    expected.sort_unstable();
    ensure!(
        observed == expected,
        "the leader schedule expected groups {expected:?}, observed {observed:?}"
    );
    phase(
        drivers,
        Phase::LoseReplies {
            leader: Some(REMOVED),
        },
        deployment,
        faults,
    )
    .await?;
    for driver in &mut *drivers {
        driver.hold_child(deployment, REMOVED, faults).await?;
    }
    // Sample the commit cuts after the driver has independently seen its writes.
    for leader in &mut leaders {
        let cut = view(deployment, REMOVED, &leader.namespace).await?;
        ensure!(
            cut.history() == leader.history()
                && cut.term == leader.term
                && cut.leader == Some(cut.member)
                && cut.ready,
            "leader changed before the scheduled kill: {cut:?}"
        );
        *leader = cut;
    }
    let killed = match plan.platform {
        Platform::Docker => 137,
        Platform::Development => -9,
    };
    ensure!(lab.action(Action::Kill, REMOVED as u64).await?.exit_code == Some(killed));
    faults.physical("leader-killed", &[&deployment.slots[REMOVED]]);
    let mut successor_cuts = Vec::with_capacity(leaders.len());
    for cut in &leaders {
        let successor = settled(deployment, &INITIAL[..2], &cut.namespace, |_, leader| {
            leader.term > cut.term
                && leader.history() == cut.history()
                && leader.committed > cut.committed
                && leader.applied >= leader.committed
        })
        .await?;
        successor_cuts.push(successor);
    }
    let probe_leader = successor_cuts
        .iter()
        .find(|cut| cut.namespace == "probe")
        .context("probe leader after owner failure")?
        .member
        - 1;
    for driver in &mut *drivers {
        driver
            .recover_child(deployment, probe_leader, faults)
            .await?;
    }
    // The Docker bridge also carries the node's object-store lease traffic.
    // Kill the second voter explicitly so its retained recovery starts from
    // a known stopped process, regardless of the minority request deadline.
    ensure!(lab.action(Action::Kill, FOLLOWER as u64).await?.exit_code == Some(killed));
    phase(
        drivers,
        Phase::Minority { survivor: SURVIVOR },
        deployment,
        faults,
    )
    .await?;
    faults.physical("quorum-refused", &[&deployment.slots[FOLLOWER]]);

    // Wait for each boot to root before proceeding. Wait for full group
    // readiness only after both voters can reach the survivor.
    lab.action(Action::Start, REMOVED as u64).await?;
    lab.action(Action::Start, FOLLOWER as u64).await?;
    for cut in &successor_cuts {
        settled(deployment, INITIAL, &cut.namespace, |replicas, leader| {
            leader.history() == cut.history()
                && replicas
                    .iter()
                    .all(|replica| replica.applied >= cut.committed)
        })
        .await?;
    }
    faults.physical("follower-caught-up", &[&deployment.slots[FOLLOWER]]);

    let standby = lab.action(Action::Start, JOINED as u64).await?;
    let admission = standby.capacity.zip(standby.admin);
    let (status, standby) = deployment
        .get(&deployment.slots[JOINED].observation)
        .await?;
    ensure!(status == 200 && standby["groups"] == json!([]));
    let mut replaced = Vec::new();
    for group in &leaders {
        if managed {
            let (capacity, admin) = admission.as_ref().context("missing standby admission")?;
            replaced.push(replace(deployment, group, admin, capacity).await?);
        } else {
            ensure!(admission.is_none());
            replaced.push(replace_static(deployment, group).await?);
        }
    }
    faults.physical(
        "voter-replaced",
        &[&deployment.slots[REMOVED], &deployment.slots[JOINED]],
    );
    ensure!(lab.action(Action::Stop, JOINED as u64).await?.exit_code == Some(0));
    lab.action(Action::Start, JOINED as u64).await?;
    let mut replacements = Vec::with_capacity(replaced.len());
    for (group, (initial, joined)) in leaders.iter().zip(replaced) {
        select_leader(deployment, RECOVERED, &group.namespace, JOINED).await?;
        let retained = membership(deployment, JOINED, group, RECOVERED).await?;
        ensure!(
            retained.revision == joined.revision
                && retained.index >= joined.index
                && retained.term >= joined.term,
            "retained membership regressed: {joined:?} => {retained:?}"
        );
        replacements.push(Replacement {
            initial,
            joined,
            retained,
        });
    }
    // The replacement is also a stateless request origin. Membership
    // alone cannot authorize it to forward to the remaining voters.
    // Static rosters declared the fourth origin at provisioning.
    if managed {
        for slot in [SURVIVOR, FOLLOWER] {
            let (status, reply) = deployment
                .post(
                    &format!("{}/fixture/standby-origin", deployment.slots[slot].command),
                    &Value::Null,
                )
                .await?;
            ensure!(
                status == 200 && reply["granted"] == true,
                "voter {slot} did not grant the restarted standby origin: {status} {reply}"
            );
        }
    }
    faults.physical("retained-restart", &[&deployment.slots[JOINED]]);
    phase(
        drivers,
        Phase::Reconcile {
            joined: Some(JOINED),
        },
        deployment,
        faults,
    )
    .await?;
    Ok(replacements)
}
