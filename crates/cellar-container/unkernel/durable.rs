// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! One SQLite receipt per application key, scoped to the calling root cell.
use super::{Job, Unkernel, MAX_BYTES};
use crate::{Cancelled, Validation};
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellar::sdk::{containers::ExecOutput, Context, Storage};
use serde_json::Value;

/// Durable observation of one job. An unresolved attempt might still be running.
#[derive(Debug)]
pub enum JobState {
    /// Includes nonzero Linux exit codes.
    Completed(ExecOutput),
    /// The caller aborted the job. Previously issued effects may have completed.
    Cancelled,
    /// A reservation exists without an acknowledged outcome. Never replay implicitly.
    Unresolved,
}

fn open(context: &Context, key: &str) -> Result<Storage> {
    ensure!(
        (1..=256).contains(&key.len()) && !key.contains('\0'),
        Validation
    );
    context.container_provider_authority()?;
    let db = context.storage()?;
    db.sql(
        "CREATE TABLE IF NOT EXISTS unkernel_jobs (
        job_key TEXT PRIMARY KEY, digest TEXT NOT NULL,
        state TEXT NOT NULL CHECK(state IN ('reserved','completed','cancelled')),
        exit_code INTEGER, stdout TEXT, stderr TEXT
    )",
        &[],
    )?;
    Ok(db)
}

fn state(db: &Storage, key: &str, digest: Option<&str>) -> Result<Option<JobState>> {
    let (_, rows, _) = db.sql(
        "SELECT digest,state,exit_code,stdout,stderr FROM unkernel_jobs WHERE job_key=?",
        &[key.into()],
    )?;
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    let [stored, status, code, stdout, stderr] = row.as_slice() else {
        anyhow::bail!("invalid job receipt")
    };
    if let Some(expected) = digest {
        ensure!(
            stored.as_str() == Some(expected),
            "job key already reserved with different inputs"
        );
    }
    let decode = |v: &Value| -> Result<Vec<u8>> {
        let data = v.as_str().context("missing job output")?;
        ensure!(data.len() <= MAX_BYTES * 2, "invalid job output");
        Ok(STANDARD.decode(data)?)
    };
    Ok(Some(match status.as_str() {
        Some("completed") => JobState::Completed(ExecOutput {
            exit_code: code.as_i64().context("missing job exit code")?,
            stdout: decode(stdout)?,
            stderr: decode(stderr)?,
        }),
        Some("cancelled") => JobState::Cancelled,
        Some("reserved") => JobState::Unresolved,
        _ => anyhow::bail!("invalid job state"),
    }))
}

impl Unkernel {
    /// Read a previous result without starting a guest or loading a kernel.
    pub fn job_state(context: &Context, key: &str) -> Result<Option<JobState>> {
        state(&open(context, key)?, key, None)
    }

    /// Reserve a key durably before starting one attempt. Matching callers receive
    /// the recorded state. A different request for the same key is rejected.
    /// Storage sync also commits preceding writes. Do not call inside a transaction.
    /// Lost acknowledgements require reconciliation, never automatic replay.
    pub async fn run_once(&self, context: &Context, key: &str, job: Job) -> Result<JobState> {
        let digest = self.digest(context, &job)?;
        let db = open(context, key)?;
        let (_, rows, _) = db.sql(
            "INSERT INTO unkernel_jobs (job_key,digest,state) VALUES (?,?,'reserved')
             ON CONFLICT(job_key) DO NOTHING RETURNING job_key",
            &[key.into(), digest.clone().into()],
        )?;
        if rows.is_empty() {
            let old = state(&db, key, Some(&digest))?.context("missing job receipt")?;
            db.sync().await?;
            return Ok(old);
        }
        db.sync().await?;
        let outcome = match Box::pin(self.execute_job(context, job, super::job::Mode::Fresh)).await
        {
            Ok(done) => {
                let outcome = JobState::Completed(done.output);
                db.transaction_sync(|tx| {
                    #[cfg(feature = "unkernel-wasmtime")]
                    if let Some(volume) = done.volume {
                        volume.publish(tx.storage())?;
                    }
                    save(tx.storage(), key, digest, &outcome)
                })?;
                db.sync().await?;
                return Ok(outcome);
            }
            Err(error) if error.is::<Cancelled>() => JobState::Cancelled,
            Err(error) => return Err(error.context("job outcome unresolved")),
        };
        save(&db, key, digest, &outcome)?;
        db.sync().await?;
        Ok(outcome)
    }

    /// Settle a previously unresolved reservation using an independently
    /// verified command result. The caller must first establish that the old
    /// worker is stopped and confirm the outcome outside this API. A different
    /// job, an absent reservation, or any terminal receipt is rejected.
    pub async fn reconcile_job(
        &self,
        context: &Context,
        key: &str,
        job: &Job,
        output: ExecOutput,
    ) -> Result<()> {
        let digest = self.digest(context, job)?;
        #[cfg(feature = "unkernel-wasmtime")]
        ensure!(
            job.volume.is_none() || output.exit_code != 0,
            "a successful volume job requires an atomic disk and receipt commit"
        );
        ensure!(
            output.stdout.len().saturating_add(output.stderr.len()) <= job.output_limit(),
            Validation
        );
        let db = open(context, key)?;
        save(&db, key, digest, &JobState::Completed(output))?;
        db.sync().await
    }
}

fn save(db: &Storage, key: &str, digest: String, outcome: &JobState) -> Result<()> {
    let (status, code, stdout, stderr) = match outcome {
        JobState::Completed(out) => (
            "completed",
            Value::from(out.exit_code),
            Value::from(STANDARD.encode(&out.stdout)),
            Value::from(STANDARD.encode(&out.stderr)),
        ),
        JobState::Cancelled => ("cancelled", Value::Null, Value::Null, Value::Null),
        JobState::Unresolved => anyhow::bail!("unresolved job"),
    };
    let (_, saved, _) = db.sql(
        "UPDATE unkernel_jobs SET state=?, exit_code=?, stdout=?, stderr=?
             WHERE job_key=? AND digest=? AND state='reserved' RETURNING job_key",
        &[
            status.into(),
            code,
            stdout,
            stderr,
            key.into(),
            digest.into(),
        ],
    )?;
    ensure!(saved.len() == 1, "lost job reservation");
    Ok(())
}
