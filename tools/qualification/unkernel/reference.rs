// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Built only in the independent, pinned WasmKernel checkout by compare.py.
use serde_json::json;
use std::{error::Error, path::PathBuf, time::Instant};
use wasmkernel_sandbox::{
    Cmd, Config, Exit, KernelSet, Kernels, Limits, Sandbox, Sandboxes, Stream, Who,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

// The sandbox wrapper does not enable kwshm. Boot the same initramfs as
// the managed session and measure only named file operations in the VM.
fn shared_files(kernel: PathBuf, cache: PathBuf, rounds: usize, size: usize) -> Result<()> {
    use wasmkernel::{Command, Control, CpuEngine, End, Machine, Options, Shm, User, Vsock};
    let options = Options {
        kernel: Some(kernel),
        cache_dir: Some(cache),
        mem_mib: 256,
        cpus: 1,
        jit: false,
        cpu_engine: CpuEngine::Kwemu,
        vsock: Some(Vsock::closed()),
        shm: Some(Shm::closed()),
        net: None,
        ..Default::default()
    };
    let vm = Machine::start(
        options,
        Control::new(),
        Box::new(std::io::sink()),
        Box::new(std::io::stderr()),
    )
    .map_err(|error| format!("shared file boot failed: {error:?}"))?;
    let run = || -> Result<Vec<[u128; 2]>> {
        let ready = vm
            .exec(
                &Command::new("/bin/sh")
                    .args(["-ec", "test -d /dev/shm"])
                    .user(User::Name("root".into())),
            )
            .map_err(|error| format!("guest startup failed: {error:?}"))?;
        if !matches!(ready.status, End::Exited(0)) {
            return Err("missing /dev/shm".into());
        }
        vm.shm_create("transfer", size as u64, 0o600)?.close()?;
        let mut samples = Vec::new();
        for round in 0..=rounds {
            let bytes = payload(size, round);
            let start = Instant::now();
            let file = vm.shm_open("transfer")?;
            file.write(0, &bytes)?;
            if file.is_stale()? {
                return Err("stale shared file after write".into());
            }
            file.close()?;
            let upload = start.elapsed().as_micros();
            let start = Instant::now();
            let file = vm.shm_open("transfer")?;
            let copy = file.read(0, size as u64)?;
            if file.is_stale()? {
                return Err("stale shared file after read".into());
            }
            file.close()?;
            let download = start.elapsed().as_micros();
            if copy != bytes {
                return Err("shared file content mismatch".into());
            }
            if round > 0 {
                samples.push([upload, download]);
            }
        }
        Ok(samples)
    };
    let result = run();
    let exit = vm.stop(wasmkernel::Exit {
        code: 0,
        reason: "finished measurement".into(),
    });
    let samples = result?;
    if exit.code != 0 {
        return Err("shared file guest failed to stop".into());
    }
    println!(
        "{}",
        json!({"samples":samples, "transfer_bytes": size, "profile":"kwshm"})
    );
    Ok(())
}

// Match run_prepared: start before restoring a fresh guest and stop after
// closing it. The probe and one fully verified warmup precede the samples.
fn pipes(runtime: &Sandboxes, rounds: usize, size: usize) -> Result<Vec<[u128; 3]>> {
    let mut samples = Vec::with_capacity(rounds);
    for round in 0..=rounds {
        let expected = payload(size, round);
        let command = Cmd::new("exec cat").root().stdin(expected.clone());
        let mut received = Vec::with_capacity(size);
        let mut first = None;
        let mut last = None;
        let mut invalid = false;
        let start = Instant::now();
        let fresh = runtime.open("fresh")?;
        let result = fresh.run_with(command, Limits::default(), |stream, bytes| {
            if stream != Stream::Stdout || bytes.is_empty() || bytes.len() > size - received.len() {
                invalid = true;
                return;
            }
            if received.is_empty() || bytes.len() == size - received.len() {
                let elapsed = start.elapsed().as_micros();
                first.get_or_insert(elapsed);
                if bytes.len() == size - received.len() {
                    last = Some(elapsed);
                }
            }
            received.extend_from_slice(bytes);
        });
        fresh.close()?;
        let total = start.elapsed().as_micros();
        if result? != Exit::Status(0) || invalid || received != expected {
            return Err(format!("invalid pipe echo in round {round}").into());
        }
        let first = first.ok_or("missing pipe output")?;
        let last = last.ok_or("incomplete pipe output")?;
        if round != 0 {
            samples.push([first, last, total]);
        }
    }
    Ok(samples)
}

fn payload(size: usize, round: usize) -> Vec<u8> {
    (0..size)
        .map(|i| {
            let page = if size > 65553 { i >> 12 } else { 0 };
            (i ^ page ^ round) as u8
        })
        .collect()
}

const WORKLOADS: [&str; 3] = ["head -c 65536 /dev/zero >/tmp/bench && [ \"$(wc -c </tmp/bench)\" -eq 65536 ] && echo ok", "sha256sum /tmp/bench | grep -q ^de2f256064a0af797747c2b97505dc0b9f3df0de4f489eac731c23ae9ca9cc31 && echo ok", "gzip -c /tmp/bench >/tmp/bench.gz && gzip -dc /tmp/bench.gz >/tmp/unpacked && cmp /tmp/bench /tmp/unpacked && echo ok"];

fn run(machine: &Sandbox, command: &str, root: bool) -> Result<Vec<u8>> {
    let cmd = Cmd::new(command);
    let result = machine.run(if root { cmd.root() } else { cmd }, Limits::default())?;
    if result.exit != Exit::Status(0) || !result.stderr.is_empty() {
        return Err(format!("failed command {command}: {:?}", result.exit).into());
    }
    Ok(result.stdout)
}

// In the pinned peer, running.rs publishes the exit before dismissing the
// job. save.rs::begin_op can still see it and refuses admission before any
// snapshot or write. Wait only for that refusal, inside the measured save.
// Never replay a command, a fork, or an admitted save with an uncertain result.
fn save_after_exit(
    mut save: impl FnMut() -> std::result::Result<u64, wasmkernel_sandbox::Error>,
    waits: &mut u32,
) -> Result<()> {
    let mut delay_ms = 1;
    loop {
        match save() {
            Err(wasmkernel_sandbox::Error::Busy(reason))
                if reason == "a command is running" && delay_ms <= 16 =>
            {
                *waits += 1;
                std::thread::sleep(std::time::Duration::from_millis(delay_ms));
                delay_ms *= 2;
            }
            result => return result.map(|_| ()).map_err(Into::into),
        }
    }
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
    if !(1..=1 << 20).contains(&transfer_bytes) {
        return Err("invalid transfer size".into());
    }
    let mode = args.next();
    if args.next().is_some() || !(1..=100).contains(&rounds) {
        return Err("invalid transfer size or extra arguments".into());
    }
    let matched = match mode.as_deref() {
        Some("kwshm") if cpus == 1 => {
            return shared_files(set, directory.join("cache"), rounds, transfer_bytes);
        }
        Some("matched" | "pipe") if cpus == 1 => true,
        None => false,
        _ => return Err("invalid comparison mode".into()),
    };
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
    // The product comparison keeps WasmKernel's default user. In the
    // matched pair, run as guest root on both hosts and prove which
    // kernel and userspace actually booted before starting any timers.
    let mut report = json!({"transfer_bytes": transfer_bytes});
    if matched {
        let probe = "uname -r && cat /etc/alpine-release && id -u && sha256sum /bin/busybox";
        report["guest"] = json!(String::from_utf8(run(&session, probe, true)?)?);
    }
    if mode.as_deref() == Some("pipe") {
        session.close()?;
        let samples = pipes(&runtime, rounds, transfer_bytes);
        runtime.shutdown();
        report["samples"] = json!(samples?);
        report["profile"] = json!("pipe");
        println!("{report}");
        return Ok(());
    }
    let check = |machine: &Sandbox, command: &str, expected: &[u8]| -> Result<()> {
        if run(machine, command, matched)? != expected {
            return Err(format!("wrong output from {command}").into());
        }
        Ok(())
    };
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
        let payload = payload(transfer_bytes, round);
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
    let mut save_waits = 0;
    save_after_exit(|| parent.save(), &mut save_waits)?;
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
        save_after_exit(|| child.save(), &mut save_waits)?;
        let fork_commit = start.elapsed().as_micros();
        child.close()?;
        let start = Instant::now();
        let saved = runtime.open("child")?;
        check(&saved, "cat /tmp/id", b"child\n")?;
        save_after_exit(|| saved.save(), &mut save_waits)?;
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
    report["samples"] = json!(samples);
    report["save_admission_waits"] = json!(save_waits);
    println!("{report}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use wasmkernel_sandbox::Error as PeerError;

    #[test]
    fn wait_for_job_dismissal_only_before_save_admission() {
        let busy = || PeerError::Busy("a command is running".into());
        let mut waits = 0;
        let mut replies = [Err(busy()), Ok(100)].into_iter();
        save_after_exit(|| replies.next().unwrap(), &mut waits).unwrap();
        assert_eq!(waits, 1);
        for err in [
            PeerError::Busy("slot occupied".into()),
            PeerError::Other("lost reply".into()),
        ] {
            let mut reply = Some(err);
            assert!(save_after_exit(|| Err(reply.take().unwrap()), &mut waits).is_err());
            assert_eq!(waits, 1);
        }
        let mut calls = 0;
        assert!(save_after_exit(
            || {
                calls += 1;
                Err(busy())
            },
            &mut waits
        )
        .is_err());
        assert_eq!((calls, waits), (6, 6));
    }
}
