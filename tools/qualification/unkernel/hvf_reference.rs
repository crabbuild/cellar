// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Compile only in the standalone WasmKernel sandbox checkout.
use serde_json::json;
use std::{error::Error, io, path::PathBuf, time::Instant};
use wasmkernel::{Command, Control, CpuEngine, End, Exit, Machine, Options, User, Vsock};

fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args_os().skip(1);
    let kernel = PathBuf::from(args.next().ok_or("kernel")?);
    let cache = PathBuf::from(args.next().ok_or("cache")?);
    let rounds: usize = args.next().ok_or("rounds")?.to_string_lossy().parse()?;
    let mut elapsed = Vec::new();
    // The first VM primes WasmKernel's code cache, just as Cellule compiles
    // its image before starting the measured guests.
    for n in 0..=rounds {
        let options = Options {
            kernel: Some(kernel.clone()),
            cache_dir: Some(cache.clone()),
            mem_mib: 256,
            cpus: 1,
            cpu_engine: CpuEngine::Native,
            vsock: Some(Vsock::closed()),
            net: None,
            ..Default::default()
        };
        let start = Instant::now();
        let vm = Machine::start(
            options,
            Control::new(),
            Box::new(io::sink()),
            Box::new(io::stderr()),
        )
        .map_err(|error| format!("native boot: {error:?}"))?;
        let script = "test ! -e /tmp/prior; echo x >/tmp/prior; uname -s; \
                      i=0; while [ $i -lt 1000 ]; do i=$((i+1)); done; echo $i";
        let result = vm.exec(
            &Command::new("/bin/sh")
                .args(["-ec", script])
                .user(User::Name("root".into())),
        );
        let exit = vm.stop(Exit {
            code: 0,
            reason: "finished measurement".into(),
        });
        let sample = start.elapsed().as_micros();
        let output = result.map_err(|error| format!("native command: {error:?}"))?;
        if exit.code != 0
            || !matches!(output.status, End::Exited(0))
            || output.stdout != b"Linux\n1000\n"
            || !output.stderr.is_empty()
        {
            return Err("wrong Linux response".into());
        }
        if n != 0 {
            elapsed.push(sample);
        }
    }
    println!("{}", json!(elapsed));
    Ok(())
}
