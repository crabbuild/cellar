// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Lost-reply probe. The command returns before delivery. Only the worker
//! can create the completion state read by the independent query.
use crate::application::digest;
use anyhow::{bail, ensure, Context as _, Result};
use cellule::sdk::{
    cell_queue::{self, Delivery, Error, Policy, Stats},
    cell_storage,
    consensus::{CommandContext, QueryContext, RaftClass},
    Context, Output,
};
use serde_json::json;

pub const SUBMIT: &str = "cell-queue-submit";
pub const STATE: &str = "cell-queue-state";
const PATHS: [&str; 3] = ["sdk", "native", "axum"];

pub fn register(class: RaftClass) -> Result<RaftClass> {
    let policy = Policy {
        max_messages: 1,
        max_message_bytes: 16,
        max_attempts: 2,
        visibility_timeout_ms: 10_000,
        ..Default::default()
    };
    Ok(class
        .cell_queue(
            "manual",
            Policy {
                automatic: false,
                ..policy
            },
        )?
        .cell_queue("jobs", policy)?
        .cell_queue("sdk", policy)?
        .cell_queue("native", policy)?
        .cell_queue("axum", policy)?
        .json_cell_rpc(
            crate::queue_callback::HOLD,
            digest(crate::queue_callback::HOLD),
        )?
        .command(SUBMIT, digest(SUBMIT), submit)?
        .query(STATE, digest(STATE), state)?)
}

fn submit(ctx: &CommandContext<'_>, payload: &[u8]) -> Result<Vec<u8>> {
    let input = std::str::from_utf8(payload)?;
    let (cut, path) = input.split_once('/').unwrap_or(("retry", input));
    ensure!(matches!(
        cut,
        "retry"
            | "clock"
            | "leader"
            | "bounds"
            | "archive"
            | "redeploy"
            | "idle"
            | "movement"
            | "disaster"
    ));
    ensure!(PATHS.contains(&path));
    let storage = ctx.storage()?;
    let command = crate::events::command_text(ctx.command());
    let receipt = storage.tx(|tx| {
        let manual = tx.queue("manual")?;
        if cut == "bounds" {
            ensure!(matches!(
                manual.enqueue(&[0; 17]),
                Err(Error::PayloadTooLarge)
            ));
            let after_refusal = manual.stats()?;
            ensure!(
                after_refusal == Stats::default() && tx.queue("jobs")?.stats()? == Stats::default()
            );
            let id = manual.enqueue(&[0; 16])?;
            let exact = manual.pop()?.context("boundary job missing")?;
            ensure!(exact.id == id && exact.body == [0; 16]);
            ensure!(matches!(
                tx.queue("undeclared"),
                Err(Error::Access(cell_storage::Error::CapabilityMissing(
                    "cell queue"
                )))
            ));
            return Ok(json!([
                command,
                path,
                "PayloadTooLarge",
                after_refusal.pending,
                exact.body.len(),
                "CapabilityMissing"
            ]));
        }
        // A second execution, even with identical input, must be detectable.
        ensure!(tx.get_json(&format!("accepted/{path}"))?.is_none());
        let id = manual.enqueue_json(&json!(path))?;
        ensure!(matches!(
            manual.enqueue(path.as_bytes()),
            Err(Error::Capacity)
        ));
        let aborted: Result<()> = tx.tx(|nested| {
            let popped = nested.queue("manual")?.pop()?.context("missing job")?;
            ensure!(popped.id == id);
            nested.queue("jobs")?.enqueue(b"aborted")?;
            nested.put_json("aborted", &json!(true))?;
            bail!("rollback both queues")
        });
        ensure!(
            aborted.err().context("nested pop committed")?.to_string() == "rollback both queues"
        );
        let restored = manual.pop()?.context("missing restored job")?;
        ensure!(restored.id == id && restored.body == serde_json::to_vec(path)?);
        ensure!(manual.pop()?.is_none());
        let deferred = matches!(cut, "redeploy" | "idle" | "movement" | "disaster");
        let at = cellule::asyncrt::wall_ms()
            + match cut {
                "clock" => 8_000,
                "redeploy" => 30_000,
                // The idle cut includes a leader kill, re-election and a
                // retained restart before all three voters can park.
                "idle" => 90_000,
                "movement" => 210_000,
                // Three namespace restores and a retained boot must finish
                // before the cold-state observation on every voter.
                "disaster" => 360_000,
                _ => 0,
            };
        let job = tx
            .queue(if deferred { path } else { "jobs" })?
            .enqueue_at(path.as_bytes(), at)?;
        if cut == "archive" {
            tx.storage().sql("CREATE TABLE IF NOT EXISTS queue_audit(path TEXT PRIMARY KEY, command TEXT UNIQUE NOT NULL, attempts TEXT)", &[])?;
            tx.storage().sql("INSERT INTO queue_audit(path,command) VALUES(?,?)",&[json!(path),json!(command)])?;
        }
        tx.put_json(&format!("cut/{path}"), &json!(cut))?;
        tx.put_json(&format!("due/{path}"), &json!(at))?;
        tx.put_json(&format!("id/{path}"), &json!(job))?;
        tx.put_json(&format!("accepted/{path}"), &json!(command))?;
        Ok(json!([command, path]))
    })?;
    Ok(serde_json::to_vec(&receipt)?)
}

pub async fn deliver(
    ctx: &Context,
    job: Delivery,
    successor: bool,
    gate: &crate::queue_callback::Gate,
) -> Result<Output> {
    let mut completed = None;
    let path = std::str::from_utf8(&job.message.body)?;
    ensure!(PATHS.contains(&path));
    let handle = ctx.cell_queue(&job.queue)?;
    ensure!(handle.stats()?.leased == 1);
    let storage = ctx.storage()?;
    storage.tx(|tx| {
        let queue = tx.queue(&job.queue)?;
        let key = format!("attempts/{path}");
        let mut attempts: Vec<u32> =
            serde_json::from_value(tx.get_json(&key)?.unwrap_or(json!([])))?;
        let id = format!("id/{path}");
        ensure!(tx.get_json(&id)? == Some(json!(job.message.id)));
        let cut = tx
            .get_json(&format!("cut/{path}"))?
            .context("missing cut")?;
        if cut == "redeploy" || cut == "idle" || cut == "movement" || cut == "disaster" {
            ensure!(job.queue == path);
            ensure!(
                successor == (cut == "redeploy"),
                "unexpected worker generation"
            );
        } else {
            ensure!(job.queue == "jobs");
        }
        let due = tx
            .get_json(&format!("due/{path}"))?
            .context("missing deadline")?;
        ensure!(cellule::asyncrt::wall_ms() >= due.as_i64().context("invalid deadline")?);
        match (attempts.as_slice(), job.attempt) {
            ([], 1) if cut == "leader" => {
                // Leave the job leased across physical owner loss.
                tx.put_json(&format!("due/{path}"), &json!(job.leased_until_ms))?;
            }
            ([], 1) => {
                queue.retry(&job.receipt, 100)?;
                ensure!(matches!(queue.ack(&job.receipt), Err(Error::StaleReceipt)));
            }
            ([1], 2) => {
                queue.retry(&job.receipt, 0)?;
                ensure!(queue.oldest_dead_letter()?.as_ref() == Some(&job.message));
                queue.redrive(job.message.id)?;
            }
            ([1, 2], 1) => {
                queue.ack(&job.receipt)?;
                let next = queue.enqueue(job.message.body.as_slice())?;
                ensure!(next != job.message.id);
                tx.put_json(&id, &json!(next))?;
            }
            ([1, 2, 1], 1) => {
                queue.dead_letter(&job.receipt)?;
                ensure!(queue.stats()?.dead == 1);
                queue.discard_dead_letter(job.message.id)?;
                let accepted = tx
                    .get_json(&format!("accepted/{path}"))?
                    .context("missing command")?;
                tx.put_json(&format!("completed/{path}"), &accepted)?;
                if cut == "idle" || cut == "movement" || cut == "disaster" {
                    completed = Some(accepted.as_str().context("command ID")?.to_owned());
                }
            }
            _ => bail!(
                "unexpected delivery sequence {attempts:?} then {}",
                job.attempt
            ),
        }
        attempts.push(job.attempt);
        if cut == "archive" {
            tx.storage().sql(
                "UPDATE queue_audit SET attempts=? WHERE path=?",
                &[json!(serde_json::to_string(&attempts)?), json!(path)],
            )?;
        }
        tx.put_json(&key, &json!(attempts))?;
        Ok(())
    })?;
    if let Some(id) = completed {
        storage.sync().await?;
        gate.completed(id)?;
    }
    Ok(Output::Done)
}

fn state(ctx: &QueryContext<'_>, _: &[u8]) -> Result<Vec<u8>> {
    let storage = ctx.storage();
    let queue: cell_queue::CellQueue = storage.cell_queue("jobs")?;
    ensure!(matches!(
        queue.enqueue(b"forbidden"),
        Err(Error::Access(cell_storage::Error::ReadOnly))
    ));
    let Stats {
        mut pending,
        mut leased,
        mut dead,
    } = queue.stats()?;
    ensure!(storage.cell_queue("manual")?.stats()? == Stats::default());
    ensure!(storage.get_json("aborted")?.is_none());
    for name in PATHS {
        let stats = storage.cell_queue(name)?.stats()?;
        pending += stats.pending;
        leased += stats.leased;
        dead += stats.dead;
    }
    let mut state = json!({"jobs": [pending, leased, dead]});
    if let Some(id) = storage.get_json(crate::queue_callback::CHECKPOINT)? {
        state["checkpoint"] = id;
    }
    for path in PATHS {
        if let Some(command) = storage.get_json(&format!("accepted/{path}"))? {
            state[path] = json!([
                command,
                storage.get_json(&format!("attempts/{path}"))?,
                storage.get_json(&format!("completed/{path}"))?
            ]);
        }
    }
    Ok(serde_json::to_vec(&state)?)
}

/// Read the exact live root before attempting an incompatible declaration.
/// A missing namespace or a store failure is never an acceptable rejection.
pub async fn deployment(
    config: &crate::configuration::Config,
    domain: &cellule::sdk::ExecutionDomain,
    effects: &crate::events::Effects,
) -> Result<serde_json::Value> {
    use crate::configuration::{Mode, Namespace, PROBE};
    use cellule::raft::hosting::{Catalog, CatalogError};
    use cellule::sdk::consensus::RegistrationError;
    let current = effects.queue_class()?;
    let candidate = register(RaftClass::new(PROBE, 2, digest("changed-queue-schema"))?)?;
    let mut stale = current.contract(SUBMIT).context("queue contract")?;
    stale.digest = digest("stale-queue-executor");
    ensure!(matches!(
        current.validate_operation(&stale),
        Err(RegistrationError::ContractMismatch)
    ));
    let active = current.schema_digest();
    let changed = candidate.schema_digest();
    ensure!(active != changed);
    domain
        .run(async {
            let catalog = Catalog::new(config.store()?, config.catalog())?;
            let namespace = |schema| -> Result<_> {
                let name = config.namespace(Namespace::Probe.id()?, schema)?;
                Ok(match config.mode {
                    Mode::Managed => config.fleet(domain)?.bind_namespace(name)?,
                    Mode::Unmanaged => name,
                })
            };
            catalog.existing_namespace(namespace(active)?).await?;
            ensure!(matches!(
                catalog.existing_namespace(namespace(changed)?).await,
                Err(CatalogError::Conflict("immutable namespace root"))
            ));
            Ok::<_, anyhow::Error>(())
        })
        .await??;
    Ok(
        json!({"active":hex::encode(active),"changed":hex::encode(changed),
              "candidate":"Conflict","executor":"ContractMismatch","successor":effects.queue_successor}),
    )
}
