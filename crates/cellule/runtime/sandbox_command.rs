// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One durable command per authenticated native generation, under its lifecycle lock.
use super::sandbox_execution::{save, Record};
use crate::application::{
    containers::{SandboxFailure, SandboxFailureKind},
    sandbox_catalog::{execution::digest, values},
    Context,
};
use crate::container::managed::{Outcome, Spool, Target};
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::Arc;

const SUBMIT: &str = "container.execution.submit";
const OBSERVE: &str = "container.execution.observe";
const READ: &str = "container.execution.read";
const ACK: &str = "container.execution.ack";
const CANCEL: &str = "container.execution.cancel";
pub(super) const OPERATIONS: [&str; 5] = [SUBMIT, OBSERVE, READ, ACK, CANCEL];

pub(super) fn supports(operation: &str) -> bool {
    OPERATIONS.contains(&operation)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    sequence: u64,
    chunk_digest: String,
    commit_digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Command {
    execution_id: String,
    manifest_digest: String,
    command_digest: Option<String>,
    revision: u64,
    target: Option<Target>,
    cancel_requested: bool,
    unknown: bool,
    exit_code: Option<i64>,
    position: u64,
    receipt: Option<Receipt>,
}

fn refused() -> SandboxFailure {
    SandboxFailure {
        kind: SandboxFailureKind::Refused,
    }
}

impl Command {
    fn cursor(&self) -> u64 {
        self.receipt.as_ref().map_or(0, |ack| ack.sequence)
    }

    pub(crate) fn validate(&self) -> Result<()> {
        values::name(&self.execution_id)?;
        ensure!(
            values::hex(&self.manifest_digest, 64)
                && self
                    .command_digest
                    .as_ref()
                    .map_or(self.cancel_requested, |d| values::hex(d, 64))
                && self.revision > 0
                && (self.target.is_some() || (self.exit_code.is_none() && self.position == 0))
                && self.receipt.as_ref().is_none_or(|ack| {
                    (1..=self.position).contains(&ack.sequence)
                        && values::hex(&ack.chunk_digest, 64)
                        && values::hex(&ack.commit_digest, 64)
                }),
            "invalid sandbox command record"
        );
        Ok(())
    }

    pub(crate) fn advances(&self, prior: &Self) -> bool {
        self == prior
            || (prior.revision.checked_add(1) == Some(self.revision)
                && self.execution_id == prior.execution_id
                && self.manifest_digest == prior.manifest_digest
                && self.command_digest == prior.command_digest
                && (prior.target.is_none() || self.target == prior.target)
                && (!prior.cancel_requested || self.cancel_requested)
                && (!prior.unknown || self.unknown)
                && (prior.exit_code.is_none() || self.exit_code == prior.exit_code)
                && self.position >= prior.position
                && (self.receipt == prior.receipt
                    || prior.cursor().checked_add(1) == Some(self.cursor())))
    }

    fn refresh(&mut self, spool: Option<&Mutex<Spool>>) {
        if self.unknown || self.command_digest.is_none() {
            return;
        }
        let Some(spool) = spool else {
            // Only a persisted exit with every byte acknowledged survives host loss.
            self.unknown = self.exit_code.is_none() || self.cursor() != self.position;
            return;
        };
        let mut spool = spool.lock();
        spool.discard_through(self.cursor());
        self.position = spool.position;
        match spool.outcome {
            Outcome::Running => {}
            Outcome::Exited(code) => self.exit_code = Some(code),
            Outcome::Unknown => self.unknown = true,
        }
    }

    fn status(&self) -> Value {
        let state = if self.unknown {
            "unknown"
        } else if self.exit_code.is_some() {
            "terminated"
        } else if self.target.is_some() {
            "running"
        } else {
            "pending"
        };
        json!({"execution_id": self.execution_id, "manifest_digest": self.manifest_digest,
            "state":state, "target":self.target, "revision":self.revision,
            "exit_code":self.exit_code, "cancel_requested":self.cancel_requested,
            "position":self.position, "cursor":self.cursor()})
    }
}

fn spool(record: &Record, command: &Command) -> Option<Arc<Mutex<Spool>>> {
    crate::container::engine_if_ready()?
        .cell(&record.identity.execution_scope)?
        .spool(command.target.as_ref()?)
}

async fn persist(context: &Context, record: &mut Record, command: &mut Command) -> Result<()> {
    if record.command.as_ref() != Some(command) {
        command.revision = command
            .revision
            .checked_add(1)
            .context("execution revision exhausted")?;
        record.command = Some(command.clone());
        save(context, record).await?;
    }
    Ok(())
}

pub(super) async fn run(
    context: &Context,
    record: &mut Record,
    operation: &str,
    mut input: Value,
) -> Result<Value> {
    let fields = input.as_object_mut().ok_or_else(refused)?;
    let execution_id = fields
        .remove("execution_id")
        .and_then(|v| v.as_str().map(String::from))
        .ok_or_else(refused)?;
    let manifest_digest = fields
        .remove("manifest_digest")
        .and_then(|v| v.as_str().map(String::from))
        .ok_or_else(refused)?;
    values::name(&execution_id).map_err(|_| refused())?;
    ensure!(values::hex(&manifest_digest, 64), refused());
    let mut cmd = None;
    let mut command_digest = None;
    if operation == SUBMIT {
        let argv: Vec<String> = serde_json::from_value(fields.remove("cmd").ok_or_else(refused)?)
            .map_err(|_| refused())?;
        ensure!(
            fields.is_empty()
                && argv.first().is_some_and(|arg| !arg.is_empty())
                && argv.iter().all(|arg| !arg.contains('\0')),
            refused()
        );
        command_digest = Some(digest(&json!(argv))?);
        cmd = Some(argv);
    } else if matches!(operation, OBSERVE | CANCEL) {
        ensure!(fields.is_empty(), refused());
    }

    let mut command = match &record.command {
        Some(prior) => {
            ensure!(
                prior.execution_id == execution_id
                    && prior.manifest_digest == manifest_digest
                    && (operation != SUBMIT
                        || prior.command_digest.is_none()
                        || prior.command_digest == command_digest),
                refused()
            );
            // A prior turn may have ended between SQLite commit and sync. Prove
            // its cursor or cancel intent before dropping bytes or signalling.
            context.storage()?.sync().await?;
            context.check_binding_turn()?;
            prior.clone()
        }
        None => {
            if operation == OBSERVE {
                return Ok(json!({"state":"unknown","execution_id":execution_id,"revision":0}));
            }
            ensure!(matches!(operation, SUBMIT | CANCEL), refused());
            // Capacity is a definitive refusal only before the durable command
            // barrier. Duplicate submits and pre-submit cancels need no new slot.
            let submission = if let Some(argv) = cmd {
                let engine =
                    crate::container::engine_if_ready().context("container engine unavailable")?;
                let spool = engine.reserve_output().map_err(|error| {
                    if error.is::<crate::container::CapacityExceeded>() {
                        SandboxFailure {
                            kind: SandboxFailureKind::Capacity,
                        }
                        .into()
                    } else {
                        error
                    }
                })?;
                Some((argv, spool))
            } else {
                None
            };
            let mut first = Command {
                execution_id,
                manifest_digest,
                command_digest,
                revision: 0,
                target: None,
                cancel_requested: operation == CANCEL,
                unknown: false,
                exit_code: None,
                position: 0,
                receipt: None,
            };
            // A lost submit after this barrier is ambiguous forever. Only this
            // stack frame may enter the Engine, even if no exec ID comes back.
            persist(context, record, &mut first).await?;
            if let Some((argv, spool)) = submission {
                let target = context.create_execution(argv).await?;
                // Persist exact identity before start can run code, including when
                // the caller disappears during the Engine upgrade.
                first.target = Some(target.clone());
                persist(context, record, &mut first).await?;
                context.start_execution(target, spool).await?;
            }
            first
        }
    };
    let output = spool(record, &command);
    command.refresh(output.as_deref());
    if operation == CANCEL {
        command.cancel_requested = true;
    }
    persist(context, record, &mut command).await?;
    if operation == CANCEL && command.exit_code.is_none() {
        if let Some(target) = command.target.clone() {
            context.cancel_execution(target).await?;
        }
    }
    if !matches!(operation, READ | ACK) {
        return Ok(command.status());
    }
    output_call(context, record, &mut command, output, operation, input).await
}

async fn output_call(
    context: &Context,
    record: &mut Record,
    command: &mut Command,
    output: Option<Arc<Mutex<Spool>>>,
    operation: &str,
    input: Value,
) -> Result<Value> {
    let cursor = command.cursor();
    let receipt = if operation == ACK {
        let ack: Receipt = serde_json::from_value(input).map_err(|_| refused())?;
        if command.receipt.as_ref() == Some(&ack) {
            return Ok(serde_json::to_value(ack)?);
        }
        ensure!(
            cursor.checked_add(1) == Some(ack.sequence) && values::hex(&ack.commit_digest, 64),
            refused()
        );
        Some(ack)
    } else {
        ensure!(input == json!({"cursor": cursor}), refused());
        None
    };
    ensure!(!command.unknown, "execution output unavailable");
    if cursor == command.position {
        ensure!(receipt.is_none(), refused());
        return Ok(Value::Null);
    }
    let output = output.context("execution spool lost")?;
    let (channel, bytes) = output
        .lock()
        .read(cursor)?
        .context("execution frame lost")?;
    let chunk_digest = hex::encode(Sha256::digest(&bytes));
    if let Some(ack) = receipt {
        ensure!(ack.chunk_digest == chunk_digest, refused());
        command.receipt = Some(ack.clone());
        persist(context, record, command).await?;
        output.lock().discard_through(ack.sequence);
        return Ok(serde_json::to_value(ack)?);
    }
    Ok(
        json!({"sequence":cursor+1,"channel":if channel == 1 {"stdout"} else {"stderr"},
        "data":STANDARD.encode(bytes),"chunk_digest":chunk_digest}),
    )
}
