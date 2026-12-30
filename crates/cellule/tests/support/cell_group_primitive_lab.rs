// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Physical controls belong to the runner that created the deployment.
#![allow(clippy::disallowed_methods)] // The mailbox is runner-owned test I/O.

use super::{
    evidence::{self, ClockCut, Plan, Platform},
    primitive_driver::{Deployment, Faults, Slot},
};
use anyhow::{bail, ensure, Context as _, Result};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::PathBuf, time::Duration};
use tokio::fs;

const CONTROL_ENV: &str = "CELLULE_PRIMITIVE_CONTROL";
const RESPONSE_LIMIT: usize = 64 * 1024;
const ACTION_TIMEOUT: Duration = Duration::from_secs(180);
/// A redeploy stops all three voters before it starts any, then waits for
/// each to serve, so it outlasts a single voter's action.
const REDEPLOY_TIMEOUT: Duration = Duration::from_secs(480);

#[derive(Clone, Copy, Debug)]
pub(super) enum Action {
    Kill,
    Stop,
    Start,
    Disconnect,
    Connect,
    Pause,
    Resume,
    WaitLeaseExpired,
    ClockOffset(i64),
    VoterClockOffset(i64),
    /// Stop the three voters, select their declared successor deployment and
    /// start them together.
    RedeploySuccessor,
    RedeployQueue,
    StoreDown,
    StoreUp,
    Recover,
}

impl Action {
    fn fields(self) -> (&'static str, Option<i64>) {
        match self {
            Self::StoreDown => ("store-down", None),
            Self::Recover => ("recover", None),
            Self::StoreUp => ("store-up", None),
            Self::Kill => ("kill", None),
            Self::Stop => ("stop", None),
            Self::Start => ("start", None),
            Self::Disconnect => ("disconnect", None),
            Self::Connect => ("connect", None),
            Self::Pause => ("pause", None),
            Self::Resume => ("resume", None),
            Self::WaitLeaseExpired => ("wait-lease-expired", None),
            Self::ClockOffset(offset) => ("clock-offset", Some(offset)),
            Self::VoterClockOffset(offset) => ("clock-offset-voters", Some(offset)),
            Self::RedeploySuccessor | Self::RedeployQueue => ("redeploy", None),
        }
    }

    /// The deployment a redeploy selects, from the runner's closed set.
    fn selection(self) -> Option<&'static str> {
        match self {
            Self::RedeploySuccessor => Some("successor"),
            Self::RedeployQueue => Some("queue-successor"),
            _ => None,
        }
    }

    fn timeout(self) -> Duration {
        match self {
            Self::RedeploySuccessor | Self::RedeployQueue | Self::Recover => REDEPLOY_TIMEOUT,
            _ => ACTION_TIMEOUT,
        }
    }
}

#[derive(Serialize)]
struct Request<'a> {
    sequence: u64,
    action: &'static str,
    slot: u64,
    process: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    offset_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    selection: Option<&'static str>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    sequence: u64,
    result: Option<ActionResult>,
    error: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ActionResult {
    pub process: String,
    pub store: Option<String>,
    pub exit_code: Option<i32>,
    pub offset_ms: Option<i64>,
    pub capacity: Option<serde_json::Value>,
    pub admin: Option<String>,
    pub redeploy: Option<evidence::RedeployTiming>,
}

pub(super) struct Lab {
    directory: PathBuf,
    slots: BTreeMap<u64, String>,
    next: Option<u64>,
}

impl Lab {
    pub fn open(plan: &Plan) -> Result<Self> {
        let secrets = PathBuf::from(
            std::env::var_os(evidence::SECRETS_ENV).context("primitive secrets directory")?,
        );
        let directory = PathBuf::from(
            std::env::var_os(CONTROL_ENV).context("runner did not open physical controls")?,
        );
        ensure!(
            directory == secrets.join("control") && directory.is_absolute(),
            "control directory must be under the execution's private secrets"
        );
        let slots: BTreeMap<_, _> = plan
            .slots
            .iter()
            .map(|slot| (slot.slot, slot.process.clone()))
            .collect();
        ensure!(
            slots.len() == plan.slots.len(),
            "duplicate controlled process slot"
        );
        Ok(Self {
            directory,
            slots,
            next: Some(1),
        })
    }

    /// A timeout leaves the action unconfirmed. Disallow subsequent actions
    /// on this handle until the owning runner has joined its controller.
    pub async fn action(&mut self, action: Action, slot: u64) -> Result<ActionResult> {
        let process = self.slots.get(&slot).context("unplanned fault slot")?;
        let sequence = self
            .next
            .take()
            .context("prior physical action unresolved")?;
        let request = self.directory.join("request.json");
        let response = self.directory.join("response.json");
        ensure!(
            !request.try_exists()? && !response.try_exists()?,
            "another physical request is in progress"
        );
        let temporary = self.directory.join("request.tmp");
        let (action_name, offset_ms) = action.fields();
        let data = serde_json::to_vec(&Request {
            sequence,
            action: action_name,
            slot,
            process,
            offset_ms,
            selection: action.selection(),
        })?;
        fs::write(&temporary, data).await?;
        fs::rename(temporary, request).await?;
        let result = tokio::time::timeout(action.timeout(), async {
            loop {
                match fs::read(&response).await {
                    Ok(reply) => return Ok(reply),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
                    Err(error) => return Err(error),
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .with_context(|| format!("runner did not confirm {action:?} on slot {slot}"))??;
        ensure!(result.len() <= RESPONSE_LIMIT, "oversize physical reply");
        let reply: Reply = serde_json::from_slice(&result)?;
        ensure!(
            reply.sequence == sequence,
            "physical reply names another action"
        );
        fs::remove_file(response).await?;
        match (reply.result, reply.error) {
            (Some(result), None) => {
                ensure!(
                    result.process == *process,
                    "physical reply names another process"
                );
                ensure!(
                    result.offset_ms == offset_ms,
                    "physical reply names another clock offset"
                );
                self.next = sequence.checked_add(1);
                Ok(result)
            }
            (None, Some(error)) => bail!("physical action {action:?} on slot {slot}: {error}"),
            _ => bail!("invalid physical reply"),
        }
    }
}

/// The native runner can invoke this check against a deployed plan. It emits
/// no primitive evidence. Ordinary test runs check the same request/reply wire.
#[tokio::test]
async fn primitive_physical_control_round_trip() -> Result<()> {
    if std::env::var_os(CONTROL_ENV).is_some() {
        return check_running_lab().await;
    }
    let root = tempfile::tempdir()?;
    let identity = "a".repeat(64);
    let mut lab = Lab {
        directory: root.path().to_owned(),
        slots: BTreeMap::from([(2, identity.clone())]),
        next: Some(1),
    };
    let answer = async {
        let request = root.path().join("request.json");
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        let bytes = loop {
            match fs::read(&request).await {
                Ok(bytes) => break bytes,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
                Err(error) => return Err(error.into()),
            }
            ensure!(
                std::time::Instant::now() < deadline,
                "missing control request"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        let sent: serde_json::Value = serde_json::from_slice(&bytes)?;
        ensure!(
            sent == serde_json::json!({
                "sequence": 1, "action": "kill", "slot": 2, "process": identity,
            })
        );
        fs::remove_file(request).await?;
        let temporary = root.path().join("response.tmp");
        fs::write(
            &temporary,
            serde_json::to_vec(&serde_json::json!({
                "sequence": 1, "result": {"process": "foreign", "exit_code": -9},
            }))?,
        )
        .await?;
        fs::rename(temporary, root.path().join("response.json")).await?;
        Ok::<_, anyhow::Error>(())
    };
    let (result, answer) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(lab.action(Action::Kill, 2), answer)
    })
    .await?;
    answer?;
    ensure!(result.is_err());
    ensure!(lab.action(Action::Start, 2).await.is_err());
    Ok(())
}

async fn check_running_lab() -> Result<()> {
    let location = std::env::var_os(evidence::PLAN_ENV).context("primitive plan")?;
    let plan: Plan = serde_json::from_slice(&fs::read(location).await?)?;
    let mut lab = Lab::open(&plan)?;
    let slot = plan
        .slots
        .iter()
        .find(|slot| slot.role == "voter" && slot.slot != 0);
    let slot = slot.context("controlled voter other than the operator")?;
    if matches!(plan.platform, Platform::Docker) {
        lab.action(Action::Disconnect, slot.slot).await?;
        lab.action(Action::Connect, slot.slot).await?;
    }
    let killed = lab.action(Action::Kill, slot.slot).await?;
    let expected = match plan.platform {
        Platform::Docker => 137,
        Platform::Development => -9,
    };
    ensure!(killed.exit_code == Some(expected));
    let restarted = lab.action(Action::Start, slot.slot).await?;
    ensure!(restarted.process == slot.process && restarted.exit_code.is_none());
    // A controlled start confirms the rooted boot. Wait until the daemon is
    // serving before permitting the runner to join it during teardown.
    let token = fs::read_to_string(
        PathBuf::from(std::env::var_os(evidence::SECRETS_ENV).context("primitive secrets")?)
            .join("token"),
    )
    .await?;
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()?;
    tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            if let Ok(response) = client
                .get(&slot.endpoints.observation)
                .bearer_auth(token.trim())
                .send()
                .await
            {
                if response.status() == reqwest::StatusCode::OK
                    && response
                        .json::<serde_json::Value>()
                        .await
                        .is_ok_and(|view| view["slot"] == slot.slot)
                {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .context("restarted voter did not resume serving")?;
    let standby = plan
        .slots
        .iter()
        .find(|slot| slot.role == "standby")
        .context("standby slot")?;
    let admitted = lab.action(Action::Start, standby.slot).await?;
    ensure!(admitted.capacity.is_some() && admitted.admin.is_some());
    ensure!(lab.action(Action::Stop, standby.slot).await?.exit_code == Some(0));
    Ok(())
}

#[test]
fn redeploy_names_its_selection_on_the_runner_mailbox() {
    assert_eq!(
        (
            Action::RedeploySuccessor.fields(),
            Action::RedeploySuccessor.selection(),
            Action::Stop.selection(),
        ),
        (("redeploy", None), Some("successor"), None)
    );
}

#[test]
fn suspension_actions_use_the_runner_mailbox_protocol() {
    assert_eq!(Action::Pause.fields(), ("pause", None));
    assert_eq!(Action::Resume.fields(), ("resume", None));
    assert_eq!(
        Action::ClockOffset(-2_501).fields(),
        ("clock-offset", Some(-2_501))
    );
    assert_eq!(
        Action::VoterClockOffset(-5_300).fields(),
        ("clock-offset-voters", Some(-5_300))
    );
}

#[derive(Deserialize)]
pub(super) struct ClockSample {
    slot: usize,
    node: String,
    pub(super) wall_ms: i64,
    pub(super) monotonic_ms: u64,
}

pub(super) async fn observe_clock(deployment: &Deployment, slot: &Slot) -> Result<ClockSample> {
    let (status, reply) = deployment
        .get(&format!("{}/observe-clock", slot.command))
        .await?;
    ensure!(status == 200, "slot {} clock: {status} {reply}", slot.index);
    let clock: ClockSample = serde_json::from_value(reply)?;
    ensure!(clock.slot == slot.index && !clock.node.is_empty());
    Ok(clock)
}

pub(super) async fn shift_clock(
    deployment: &Deployment,
    lab: &mut Lab,
    faults: &mut Faults,
    slot: &Slot,
    old_ms: i64,
    new_ms: i64,
) -> Result<()> {
    let before = observe_clock(deployment, slot).await?;
    lab.action(Action::ClockOffset(new_ms), slot.index as u64)
        .await?;
    let after = observe_clock(deployment, slot).await?;
    faults.clock(slot, clock_cut(slot, old_ms, new_ms, before, after)?);
    Ok(())
}

pub(super) async fn shift_voter_clocks(
    deployment: &Deployment,
    lab: &mut Lab,
    faults: &mut Faults,
    mut voters: [(&Slot, i64); 3],
    new_ms: i64,
) -> Result<()> {
    voters.sort_unstable_by_key(|(voter, _)| voter.index);
    ensure!(
        voters.map(|(voter, _)| voter.index) == [0, 1, 2],
        "clock action must name the three original voters"
    );
    let sample = || {
        futures_util::future::try_join_all(
            voters
                .iter()
                .map(|(slot, _)| observe_clock(deployment, slot)),
        )
    };
    let before = sample().await?;
    lab.action(Action::VoterClockOffset(new_ms), voters[0].0.index as u64)
        .await?;
    let after = sample().await?;
    for (((slot, old_ms), before), after) in voters.into_iter().zip(before).zip(after) {
        faults.clock(slot, clock_cut(slot, old_ms, new_ms, before, after)?);
    }
    Ok(())
}

fn clock_cut(
    slot: &Slot,
    old_ms: i64,
    new_ms: i64,
    before: ClockSample,
    after: ClockSample,
) -> Result<ClockCut> {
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
    Ok(ClockCut {
        offset_before_ms: old_ms,
        offset_after_ms: new_ms,
        wall_before_ms: before.wall_ms,
        wall_after_ms: after.wall_ms,
        mono_before_ms: before.monotonic_ms,
        mono_after_ms: after.monotonic_ms,
    })
}
