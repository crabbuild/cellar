// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Built only in the independent, pinned WasmKernel checkout by compare.py.
use serde_json::json;
use std::{error::Error, path::PathBuf, time::Instant};
use wasmkernel_sandbox::{Config, Exit, KernelSet, Kernels, Limits, Sandbox, Sandboxes};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

fn check(machine: &Sandbox, command: &str, expected: &[u8]) -> Result<()> {
    let result = machine.run(command, Limits::default())?;
    if result.exit != Exit::Status(0) || result.stdout != expected || !result.stderr.is_empty() {
        return Err(format!("failed command {command}: {:?}", result.exit).into());
    }
    Ok(())
}

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let set = PathBuf::from(args.next().ok_or("kernel set")?);
    let directory = PathBuf::from(args.next().ok_or("scratch")?);
    let rounds: usize = args.next().ok_or("rounds")?.parse()?;
    let cpus: u32 = args.next().ok_or("cpus")?.parse()?;
    let runtime = Sandboxes::new(Config {
        kernels: Kernels::Set(KernelSet::from_dir(&set)?),
        memory_mib: 256,
        cpus,
        prepare: "true".into(),
        save_dir: Some(directory.join("saved")),
        cache_dir: Some(directory.join("cache")),
        ..Default::default()
    })?;
    let session = runtime.open("session")?;
    let mut timings = Vec::new();
    for _ in 0..rounds {
        let start = Instant::now();
        check(&session, "uname -s", b"Linux\n")?;
        let warm = start.elapsed().as_micros();
        let start = Instant::now();
        check(
            &session,
            "sh -ec 'i=0; while [ $i -lt 1000 ]; do i=$((i+1)); done; echo $i'",
            b"1000\n",
        )?;
        timings.push((warm, start.elapsed().as_micros()));
    }
    session.close()?;
    let parent = runtime.open("parent")?;
    check(&parent, "echo parent >/tmp/id", b"")?;
    parent.save()?;
    let mut samples = Vec::new();
    for (warm, shell_us) in timings {
        let start = Instant::now();
        let fresh = runtime.open("fresh")?;
        check(&fresh, "uname -s", b"Linux\n")?;
        fresh.close()?;
        let prepared = start.elapsed().as_micros();
        let start = Instant::now();
        let child = parent.fork("child")?;
        let handle = start.elapsed().as_micros();
        check(&child, "cat /tmp/id && echo child >/tmp/id", b"parent\n")?;
        child.save()?;
        let fork_commit = start.elapsed().as_micros();
        child.close()?;
        let start = Instant::now();
        let saved = runtime.open("child")?;
        check(&saved, "cat /tmp/id", b"child\n")?;
        saved.save()?;
        let restore_commit = start.elapsed().as_micros();
        saved.close()?;
        runtime.delete_saved("child")?;
        check(&parent, "cat /tmp/id", b"parent\n")?;
        samples.push(json!([
            warm,
            prepared,
            handle,
            fork_commit,
            restore_commit,
            shell_us
        ]));
    }
    parent.close()?;
    runtime.shutdown();
    println!("{}", json!(samples));
    Ok(())
}
