// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Requests, observations and records shared by case 5's drivers.
//!
//! Every request reaches the named probe `p0` of the events deployment. The
//! `sdk` path sends canonical commands through command ingress with the
//! driver's identity. The native and Axum handlers forward EventStream source
//! operations to the same probe, and send effect and log commands through
//! their voter's Raft handle with the driver's identity.
#![allow(clippy::disallowed_methods)] // Outer fixture deadlines run outside all voters.

use super::{
    evidence::{Outcome, OutcomeKind},
    primitive_driver::{Deployment, Path, Record},
};
use anyhow::{ensure, Context as _, Result};
use serde_json::{json, Value};
use std::collections::BTreeMap;

/// The probe's effect command, which commits a payload and its lane row.
pub const EFFECT: &str = "effects-emit";
pub const SUBMIT: &str = "cell-queue-submit";
pub const APPEND: &str = "log-append";

/// One probe request with its original identity, replayable unchanged.
pub struct Call {
    pub path: Path,
    operation: &'static str,
    pub identity: String,
    retry_until: u64,
    body: Value,
}

impl Call {
    /// A source operation `events-{operation}`, or a direct command, with
    /// `fields` beside the path and operation.
    pub fn new(path: Path, operation: &'static str, fields: Value) -> Result<Self> {
        let identity = format!("{}:1", identity()?);
        // Queue movement and disaster cuts deliberately defer delivery for
        // two minutes. Keep the original identity live through reconciliation.
        let window = if operation == SUBMIT {
            300_000
        } else {
            120_000
        };
        let retry_until = u64::try_from(cellar::asyncrt::wall_ms())? + window;
        let mut body = json!({"path": path.name(), "operation": operation});
        if matches!(operation, EFFECT | APPEND | SUBMIT) {
            body["command"] = json!(identity);
            body["retry_until_ms"] = json!(retry_until);
        }
        for (field, value) in fields.as_object().context("events request fields")? {
            body[field] = value.clone();
        }
        Ok(Self {
            path,
            operation,
            identity,
            retry_until,
            body,
        })
    }

    pub fn effect(path: Path, payload: &str) -> Result<Self> {
        Self::new(path, EFFECT, json!({"key": payload}))
    }

    pub fn payload(&self) -> Result<&str> {
        self.body["key"].as_str().context("events request key")
    }

    pub fn base<'a>(&self, deployment: &'a Deployment, slot: usize) -> &'a str {
        let slot = &deployment.slots[slot];
        if self.path == Path::Sdk {
            &slot.command
        } else {
            &slot.public
        }
    }

    /// The probe's result. Every direct reply, and every `sdk` reply, carries
    /// the command's durability proof, which is checked here.
    pub async fn send(&self, deployment: &Deployment, base: &str) -> Result<Value> {
        self.send_to(deployment, base, "p0", self.path, None).await
    }

    /// Reuse the exact command ID and horizon with a different input in the
    /// second cell of the same group, before the original command is replayed.
    pub async fn sibling(
        &self,
        deployment: &Deployment,
        slot: usize,
        payload: &str,
    ) -> Result<Value> {
        ensure!(
            matches!(self.operation, APPEND | SUBMIT) && deployment.configuration.occupancy == 2
        );
        self.send_to(
            deployment,
            &deployment.slots[slot].command,
            "p1",
            Path::Sdk,
            Some(payload),
        )
        .await
    }

    async fn send_to(
        &self,
        deployment: &Deployment,
        base: &str,
        cell: &str,
        path: Path,
        payload: Option<&str>,
    ) -> Result<Value> {
        let direct = matches!(self.operation, EFFECT | APPEND | SUBMIT);
        let request = match path {
            Path::Sdk => {
                let operation = if direct {
                    self.operation.to_owned()
                } else {
                    format!("events-{}", self.operation)
                };
                let request = deployment
                    .client
                    .post(format!("{base}/sdk/{cell}/{operation}"))
                    .header("x-command-id", &self.identity)
                    .header("x-retry-until-ms", self.retry_until.to_string())
                    .header("x-command-timeout-ms", "30000");
                // Direct commands take the payload itself.
                if direct {
                    request.body(payload.unwrap_or(self.payload()?).to_owned())
                } else {
                    request.json(&self.body)
                }
            }
            Path::Native | Path::Axum => deployment
                .client
                .post(format!("{base}/{}/events/{}", path.name(), self.operation))
                .json(&self.body),
            Path::Admin => anyhow::bail!("the operator path sends no events request"),
        };
        let context = || {
            format!(
                "{} events {} at {base}/{cell} (command {})",
                path.name(),
                self.operation,
                self.identity
            )
        };
        let response = request
            .bearer_auth(&deployment.token)
            .send()
            .await
            .with_context(context)?;
        let status = response.status();
        let value: Value = response
            .json()
            .await
            .with_context(|| format!("{} returned unreadable HTTP {status}", context()))?;
        ensure!(
            status == 200,
            "{} returned HTTP {status} {value}",
            context()
        );
        let reply = if path == Path::Sdk {
            value
        } else {
            value.get("ok").cloned().context("events reply")?
        };
        if !direct && path != Path::Sdk {
            return Ok(reply);
        }
        ensure!(
            reply["durability"] == deployment.configuration.minimum
                && reply["sequence"].as_u64().is_some_and(|value| value > 0),
            "{} lacks its durability proof: {reply}",
            context()
        );
        let result = reply.get("result").context("events command result")?;
        if direct {
            Ok(result.clone())
        } else {
            result.get("ok").cloned().context("probe result")
        }
    }
}

/// A fresh 128-bit identity in the stream protocol's lowercase hex.
pub fn identity() -> Result<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(|error| anyhow::anyhow!("operation identity: {error}"))?;
    Ok(hex::encode(bytes))
}

/// Send one fresh request through `slot`'s route for `path`.
pub async fn send(
    deployment: &Deployment,
    slot: usize,
    path: Path,
    operation: &'static str,
    fields: Value,
) -> Result<Value> {
    let call = Call::new(path, operation, fields)?;
    call.send(deployment, call.base(deployment, slot)).await
}

/// The probe's committed effect state, read linearizably through `slot`.
pub async fn state(deployment: &Deployment, slot: usize) -> Result<Value> {
    query(deployment, slot, "p0", "effects-state").await
}

pub async fn query(
    deployment: &Deployment,
    slot: usize,
    cell: &str,
    operation: &str,
) -> Result<Value> {
    let response = deployment
        .client
        .get(format!(
            "{}/sdk/{cell}/{operation}",
            deployment.slots[slot].command
        ))
        .bearer_auth(&deployment.token)
        .header("x-query-id", identity()?)
        .send()
        .await?;
    let status = response.status();
    let value: Value = response.json().await?;
    ensure!(status == 200, "voter {slot} {operation}: {status} {value}");
    Ok(value)
}

/// The effect target every voter configured, and every delivery attempt.
pub async fn effects(deployment: &Deployment) -> Result<(Value, Vec<Value>)> {
    let mut configured: Option<Value> = None;
    let mut deliveries = Vec::new();
    for slot in &deployment.slots[..3] {
        let (status, value) = deployment
            .get(&format!("{}/observe-effects", slot.command))
            .await?;
        ensure!(
            status == 200,
            "voter {} effect observations: {status} {value}",
            slot.index
        );
        let own = &value["configured"];
        ensure!(
            own.is_object() && configured.get_or_insert_with(|| own.clone()) == own,
            "voters configure different effect targets: {own}"
        );
        deliveries.extend(
            value["deliveries"]
                .as_array()
                .context("effect deliveries")?
                .iter()
                .cloned(),
        );
    }
    Ok((configured.context("no voter")?, deliveries))
}

/// Ledger records by public path.
#[derive(Default)]
pub struct Records(BTreeMap<Path, Vec<Record>>);

impl Records {
    /// Record `symbols` for one checked step: `expected` must equal `actual`.
    /// A refused step carries the probe's typed refusal code.
    pub fn push(
        &mut self,
        path: Path,
        symbols: &[&'static str],
        step: &str,
        kind: OutcomeKind,
        (expected, actual): (&Value, &Value),
        proof: &str,
    ) -> Result<()> {
        ensure!(
            expected == actual,
            "{} events {step}: {actual}",
            path.name()
        );
        let code = match kind {
            OutcomeKind::Refused => Some(
                actual["refused"]["code"]
                    .as_str()
                    .context("refusal without a typed code")?,
            ),
            _ => None,
        };
        let bytes = serde_json::to_vec(actual)?;
        self.0
            .entry(path)
            .or_default()
            .extend(symbols.iter().map(|&symbol| Record {
                symbol,
                identity: format!("{step}/{symbol}"),
                expected: Outcome::new(kind, &bytes, &bytes, code),
                observed: Outcome::new(kind, &bytes, &bytes, code),
                proof: proof.into(),
                duplicate_commits: 0,
            }));
        Ok(())
    }

    pub fn take(&mut self, path: Path) -> Result<Vec<Record>> {
        self.0.remove(&path).context("missing events proof records")
    }
}
