// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Private, single-backend PGlite process. It has no public listener.
//! A protocol or control error closes the pipe and fences this activation.
#![allow(clippy::disallowed_methods)]

mod budget;
mod native;
mod pager;
mod protocol;
mod sql;
mod stream;

use anyhow::{bail, ensure, Context, Result};
use budget::Budget;
use cellar_pglite::limits::StorageLimits;
use cellar_pglite::{
    receive, send,
    wal::{Cluster, Lsn, SEGMENT_SIZE},
    Command, Outcome, Position, Reply, Request, Value, PROTOCOL,
};
use native::Backend;
use std::{
    env,
    fs::{self, File},
    io::{self, BufReader, BufWriter},
    os::fd::AsFd,
    path::Path,
    process::{Command as Process, Stdio},
};

const RUNTIME: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/pglite-runtime.tar"));
const BUILD: &str = concat!("pglite-0.2.7-pg17.5-", env!("CELLAR_PGLITE_TARGET"));

fn position(db: &mut Backend) -> Result<Position> {
    let result=db.text("SELECT ticket::text || '/' || pg_current_wal_flush_lsn()::text FROM cellar_private.boundary")?;
    let (ticket, end) = result
        .split_once('/')
        .context("missing PostgreSQL position")?;
    Ok(Position {
        ticket: ticket.parse()?,
        flushed: end.parse()?,
    })
}

fn identify(db: &mut Backend) -> Result<Cluster> {
    for (key, value) in [
        ("server_version_num", "170005"),
        ("fsync", "on"),
        ("full_page_writes", "on"),
        ("wal_compression", "pglz"),
        ("synchronous_commit", "on"),
        ("wal_level", "replica"),
        ("block_size", "8192"),
        ("wal_segment_size", "16MB"),
        ("max_slot_wal_keep_size", "-1"),
    ] {
        ensure!(
            db.text(&format!("SHOW {key}"))? == value,
            "PGlite setting {key} does not match"
        );
    }
    ensure!(
        db.text("SELECT pg_is_in_recovery()::text")? == "false",
        "PGlite is still in recovery"
    );
    let system_id = db
        .text("SELECT system_identifier::text FROM pg_control_system()")?
        .parse()?;
    let timeline = db
        .text("SELECT timeline_id::text FROM pg_control_checkpoint()")?
        .parse()?;
    Ok(Cluster {
        system_id,
        timeline,
        build: BUILD.into(),
        block_size: 8192,
        segment_size: SEGMENT_SIZE as u32,
    })
}

fn reserve(db: &mut Backend) -> Result<Lsn> {
    let count = db
        .text("SELECT count(*)::text FROM pg_replication_slots WHERE slot_name='cellar_capture'")?;
    if count == "0" {
        db.control("SELECT slot_name::text FROM pg_create_physical_replication_slot('cellar_capture',true,false)")?;
    }
    db.text("SELECT restart_lsn::text FROM pg_replication_slots WHERE slot_name='cellar_capture' AND slot_type='physical' AND NOT temporary AND NOT active AND invalidation_reason IS NULL")?.parse()
}

fn dispatch(
    db: &mut Backend,
    budget: &mut Budget,
    cmd: Command,
    backup: &mut Option<Lsn>,
) -> Result<Outcome> {
    if backup.is_some() && !matches!(cmd, Command::FinishBackup | Command::Shutdown) {
        bail!("PGlite base copy still in progress");
    }
    Ok(match cmd {
        Command::Query(q) => sql::transaction(db, budget, q, None)?,
        Command::Script { migration, sql } => sql::script(db, budget, migration, &sql)?,
        Command::Migrations => {
            let rows = db
                .control("SELECT name FROM cellar_private.history ORDER BY seq")?
                .rows;
            let mut names = Vec::with_capacity(rows.len());
            for mut row in rows {
                let Some(Value::Text(s)) = row.pop() else {
                    bail!("invalid migration ledger")
                };
                names.push(s);
            }
            Outcome::History(names)
        }
        Command::StartBackup => {
            let start = db
                .text("SELECT pg_backup_start('cellar',true)::text")?
                .parse()?;
            *backup = Some(start);
            Outcome::BackupStarted { start }
        }
        Command::FinishBackup => {
            let start = backup.take().context("no base copy in progress")?;
            let row =
                db.control("SELECT lsn::text, labelfile, spcmapfile FROM pg_backup_stop(false)")?;
            let [row] = row.rows.as_slice() else {
                bail!("invalid backup response")
            };
            let [Value::Text(lsn), Value::Text(label), Value::Text(map)] = row.as_slice() else {
                bail!("invalid backup label")
            };
            let stop = lsn.parse()?;
            let position = position(db)?;
            ensure!(
                start < stop
                    && stop <= position.flushed
                    && map.is_empty()
                    && label.starts_with(&format!("START WAL LOCATION: {start} (")),
                "unsupported PostgreSQL backup"
            );
            Outcome::BackupFinished {
                label: label.clone(),
                stop,
                position,
            }
        }
        Command::Advance { through } => {
            ensure!(
                through <= position(db)?.flushed,
                "retention request exceeds flushed WAL"
            );
            let actual=db.text(&format!("SELECT end_lsn::text FROM pg_replication_slot_advance('cellar_capture','{through}')"))?.parse()?;
            ensure!(
                actual <= through,
                "retention advanced past durable position"
            );
            ensure!(actual >= budget.retained, "physical slot moved backwards");
            budget.retained = actual;
            Outcome::Advanced { through: actual }
        }
        Command::FlushBuffers { pages, budget_us } => {
            let (pages, remaining) = db.flush_buffers(pages, budget_us)?;
            Outcome::Flushed { pages, remaining }
        }
        Command::Materialize => {
            pager::finish()?;
            Outcome::Materialized
        }
        Command::Checkpoint => {
            db.control("CHECKPOINT")?;
            Outcome::Checkpointed
        }
        Command::Shutdown => Outcome::Closed,
    })
}

fn serve(root: &Path, create: bool, lazy: bool, limits: StorageLimits) -> Result<()> {
    let data = root.join("data");
    let runtime = root.join("runtime");
    ensure!(
        !runtime.try_exists()?,
        "PGlite runtime staging directory exists"
    );
    if create {
        ensure!(
            !data.try_exists()?,
            "refusing to initialize over an existing cluster"
        );
    } else {
        ensure!(data.join("PG_VERSION").is_file(), "missing PGlite cluster");
    }
    fs::create_dir(&runtime)?;
    tar::Archive::new(RUNTIME).unpack(&runtime)?;
    if create {
        let rc = Process::new(runtime.join("bin/initdb"))
            .args([
                "--encoding=UTF8",
                "--locale=C",
                "--locale-provider=libc",
                "--auth=trust",
                "-U",
                "postgres",
                "-D",
            ])
            .arg(&data)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .status()?;
        ensure!(rc.success(), "PGlite initdb failed ({rc})");
    }
    let mut input = BufReader::new(File::from(io::stdin().as_fd().try_clone_to_owned()?));
    let mut output = BufWriter::new(File::from(io::stdin().as_fd().try_clone_to_owned()?));
    ensure!(
        root.join("lazy.json").try_exists()? == lazy,
        "missing or unexpected lazy restore plan"
    );
    if lazy {
        pager::install(root)?;
    }
    let mut db = Backend::boot(&runtime.join("bin/postgres"), &data)?;
    let cluster = identify(&mut db)?;
    if create {
        sql::bootstrap(&mut db)?;
    }
    sql::verify_role(&mut db)?;
    let mut budget = Budget::new(reserve(&mut db)?, limits);
    budget.check_database(&mut db)?;
    let position = position(&mut db)?;
    send(
        &mut output,
        &Reply {
            sequence: 0,
            timing: Default::default(),
            result: Outcome::Ready {
                protocol: PROTOCOL,
                cluster,
                position,
            },
        },
    )?;
    let mut backup = None;
    let mut sequence = 0u64;
    loop {
        let requests: Vec<Request> = receive(&mut input)?;
        ensure!(
            (1..=cellar_pglite::MAX_GROUP).contains(&requests.len()),
            "invalid helper group"
        );
        ensure!(
            requests.len() == 1
                || requests
                    .iter()
                    .all(|r| matches!(r.command, Command::Query(_))),
            "grouped control request"
        );
        for request in requests {
            sequence = sequence
                .checked_add(1)
                .context("PGlite request sequence exhausted")?;
            ensure!(
                request.sequence == sequence,
                "unexpected PGlite request sequence"
            );
            let start = std::time::Instant::now();
            budget.timing = Default::default();
            let result = dispatch(&mut db, &mut budget, request.command, &mut backup)?;
            let closed = matches!(result, Outcome::Closed);
            let stop = matches!(result, Outcome::Refused { rebuild: true, .. });
            if closed {
                db.close()?;
                env::set_current_dir(root)?;
                fs::remove_dir_all(runtime)?;
                return send(
                    &mut output,
                    &Reply {
                        sequence,
                        result,
                        timing: budget.timing,
                    },
                );
            }
            let mut timing = budget.timing;
            timing.helper_us = start.elapsed().as_micros() as u64;
            send(
                &mut output,
                &Reply {
                    sequence,
                    result,
                    timing,
                },
            )?;
            if stop {
                return Ok(());
            }
        }
    }
}

fn main() -> Result<()> {
    let mut args = env::args_os().skip(1);
    let command = args.next().context("expected helper command")?;
    if command == "standby" {
        let postgres = args.next().context("missing standby executable")?;
        let id = args
            .next()
            .context("missing system identifier")?
            .to_string_lossy()
            .parse()?;
        let timeline = args
            .next()
            .context("missing timeline")?
            .to_string_lossy()
            .parse()?;
        ensure!(args.next().is_none(), "unexpected standby argument");
        return stream::run(Path::new(&postgres), id, timeline);
    }
    if command == "version" {
        use std::io::Write;
        writeln!(io::stdout().lock(), "cellar-pglite {PROTOCOL} {BUILD}")?;
        return Ok(());
    }
    ensure!(
        command == "init" || command == "open" || command == "lazy",
        "expected init or open"
    );
    let root = fs::canonicalize(args.next().context("expected private directory")?)?;
    if command == "open" || command == "lazy" {
        ensure!(
            args.next().as_deref() == Some(std::ffi::OsStr::new(BUILD)),
            "incompatible PostgreSQL archive build"
        );
    }
    let encoded = args.next().context("missing PostgreSQL storage limits")?;
    let limits = serde_json::from_slice::<StorageLimits>(encoded.as_encoded_bytes())?.validate()?;
    ensure!(args.next().is_none(), "unexpected argument");
    for (key, value) in [
        ("PGUSER", "postgres"),
        ("PGDATABASE", "postgres"),
        ("PGCLIENTENCODING", "UTF8"),
        ("TZ", "UTC"),
        ("PGTZ", "UTC"),
        ("LANG", "C"),
    ] {
        env::set_var(key, value);
    }
    serve(&root, command == "init", command == "lazy", limits)
}
