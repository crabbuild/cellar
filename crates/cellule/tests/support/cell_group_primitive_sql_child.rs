// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Hold a probe command across a physical owner failure after its dependent
//! SQL mutation has committed.
#![allow(clippy::disallowed_methods)] // The driver's deadlines run outside the voters.
use super::{command_id, retry_until, Call, Interrupted, SqlBinding, COMMAND_BUDGET};
use crate::{
    evidence::Outcome,
    primitive_driver::{Deployment, Faults, Path, Record},
};
use anyhow::{ensure, Context as _, Result};
use futures_util::future::{select, BoxFuture, Either};
use serde_json::{json, Value};
use std::{num::NonZeroU64, sync::Mutex, time::Duration};

const MUTATION: &str = "hold-child";
const STATE: &str = "held-child-state";

pub(super) struct HeldChild {
    identity: String,
    input: Value,
    retry_until: u64,
    connection: Mutex<BoxFuture<'static, reqwest::Result<reqwest::Response>>>,
}

async fn observe(deployment: &Deployment, slot: usize, operation: &str) -> Result<Value> {
    let body = SqlBinding::body(Path::Native, operation, "held-child", &Value::Null);
    let call = Call {
        path: Path::Native,
        operation,
        identity: "held-child",
        body: &body,
        retry_until: 0,
    };
    let (status, reply) =
        SqlBinding::send_wire(deployment, &deployment.slots[slot].public, &call).await?;
    ensure!(
        status == 200,
        "{operation} through voter {slot}: {status} {reply}"
    );
    reply.get("ok").cloned().context("held child result")
}

impl HeldChild {
    pub(super) async fn start(
        deployment: &Deployment,
        leader: usize,
        faults: &mut Faults,
    ) -> Result<Self> {
        let observer = (leader + 1) % 3;
        ensure!(observe(deployment, observer, "prepare-held-child")
            .await?
            .is_null());
        ensure!(observe(deployment, observer, STATE).await? == json!(0));

        let identity = command_id()?;
        let input = SqlBinding::body(Path::Sdk, MUTATION, &identity, &Value::Null);
        let retry_until = retry_until()? + 480_000;
        let call = Call {
            path: Path::Sdk,
            operation: MUTATION,
            identity: &identity,
            body: &input,
            retry_until,
        };
        let request =
            SqlBinding::wire_request(deployment, &deployment.slots[leader].command, &call)?;
        let mut connection = Box::pin(request.send());
        let committed = async {
            loop {
                let value = observe(deployment, observer, STATE).await?;
                if value == json!(1) {
                    return Ok::<_, anyhow::Error>(());
                }
                ensure!(value == json!(0), "unexpected dependent SQL state: {value}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        let commit_window = Box::pin(tokio::time::timeout(COMMAND_BUDGET, committed));
        match select(&mut connection, commit_window).await {
            Either::Left((ended, _)) => anyhow::bail!("parent ended before the fault: {ended:?}"),
            Either::Right((result, _)) => {
                result.context(
                    "dependent SQL mutation did not commit within the original request budget",
                )??;
            }
        }
        faults.push(Path::Sdk, "dependent-commit-observed", &identity);
        Ok(Self {
            identity,
            input,
            retry_until,
            connection: Mutex::new(connection),
        })
    }

    pub(super) async fn recover(
        self,
        driver: &SqlBinding,
        deployment: &Deployment,
        leader: usize,
        faults: &mut Faults,
    ) -> Result<Record> {
        let Self {
            identity,
            input,
            retry_until,
            connection,
        } = self;
        let lost = connection
            .into_inner()
            .map_err(|_| anyhow::anyhow!("held connection state poisoned"))?
            .await
            .err()
            .context("the killed owner sent a response to the held parent")?;
        ensure!(
            !lost.is_timeout(),
            "caller timed out before observing owner failure: {lost}"
        );
        let call = Call {
            path: Path::Sdk,
            operation: MUTATION,
            identity: &identity,
            body: &input,
            retry_until,
        };
        let ended = driver
            .reconcile(deployment, &deployment.slots[leader].command, &call)
            .await;
        let error = ended
            .err()
            .context("held parent returned a final result after the kill")?;
        let refusal = error
            .downcast_ref::<Interrupted>()
            .with_context(|| format!("parent did not reach a definitive Interrupted: {error:#}"))?;
        // The strong read in `start` resolves the target history. Prepare
        // and reservation-open commit together, followed by the arm.
        let checkpoints = NonZeroU64::new(2).unwrap();
        ensure!(
            refusal.command == identity && refusal.checkpoints == checkpoints,
            "parent must retain the original command and both the combined prepare/open and arm checkpoints: {refusal}"
        );
        let observer = if leader == 0 { 1 } else { 0 };
        let observed = observe(deployment, observer, STATE).await?;
        ensure!(
            observed == json!(1),
            "child mutation was lost or replayed: {observed}"
        );
        faults.push(Path::Sdk, "parent-interrupted", &identity);
        Ok(Record {
            symbol: "cellule::sdk::sql::PreparedStatement::run",
            identity,
            expected: Outcome::interrupted(checkpoints, b"1"),
            observed: Outcome::interrupted(refusal.checkpoints, &serde_json::to_vec(&observed)?),
            proof: deployment.configuration.minimum.clone(),
            duplicate_commits: 0,
        })
    }
}
