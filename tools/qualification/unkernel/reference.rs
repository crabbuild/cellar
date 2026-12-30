// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Built only in the independent, pinned WasmKernel checkout by compare.py.
use serde_json::json;
use std::{error::Error, path::PathBuf, time::Instant};
use wasmkernel_sandbox::{Config, Exit, KernelSet, Kernels, Limits, Sandbox, Sandboxes, Who};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

const WORKLOADS: [&str; 3] = ["head -c 65536 /dev/zero >/tmp/bench && [ \"$(wc -c </tmp/bench)\" -eq 65536 ] && echo ok", "sha256sum /tmp/bench | grep -q ^de2f256064a0af797747c2b97505dc0b9f3df0de4f489eac731c23ae9ca9cc31 && echo ok", "gzip -c /tmp/bench >/tmp/bench.gz && gzip -dc /tmp/bench.gz >/tmp/unpacked && cmp /tmp/bench /tmp/unpacked && echo ok"];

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
    let transfer_bytes = args
        .next()
        .map(|s| s.parse::<usize>())
        .transpose()?
        .unwrap_or(65553);
    if !(1..=1 << 20).contains(&transfer_bytes) || args.next().is_some() {
        return Err("invalid transfer size or extra arguments".into());
    }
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
    for round in 1..=rounds {
        let start = Instant::now();
        check(&session, "uname -s", b"Linux\n")?;
        let warm = start.elapsed().as_micros();
        let start = Instant::now();
        check(
            &session,
            "sh -ec 'i=0; while [ $i -lt 1000 ]; do i=$((i+1)); done; echo $i'",
            b"1000\n",
        )?;
        let shell = start.elapsed().as_micros();
        let mut times = [0; 3];
        for (time, script) in times.iter_mut().zip(WORKLOADS) {
            let command = format!("sh -ec '{script}'");
            let start = Instant::now();
            check(&session, &command, b"ok\n")?;
            *time = start.elapsed().as_micros();
        }
        let payload: Vec<u8> = (0..transfer_bytes)
            .map(|i| {
                let page = if transfer_bytes > 65553 { i >> 12 } else { 0 };
                (i ^ page ^ round) as u8
            })
            .collect();
        let start = Instant::now();
        session.write_file("/tmp/transfer", &payload, Who::Root)?;
        let upload = start.elapsed().as_micros();
        let start = Instant::now();
        let data = session.read_file("/tmp/transfer", Who::Root)?;
        let download = start.elapsed().as_micros();
        if data != payload {
            return Err("binary transfer mismatch".into());
        }
        timings.push((warm, shell, times, upload, download));
    }
    session.close()?;
    let parent = runtime.open("parent")?;
    check(&parent, "echo parent >/tmp/id", b"")?;
    parent.save()?;
    let mut samples = Vec::new();
    for (warm, shell_us, [file, hash, compression], upload, download) in timings {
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
            shell_us,
            file,
            hash,
            compression,
            upload,
            download
        ]));
    }
    parent.close()?;
    runtime.shutdown();
    println!(
        "{}",
        json!({"transfer_bytes": transfer_bytes, "samples": samples})
    );
    Ok(())
}
