// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Execute a guest WASI module with the normal Cellule command lifecycle.
#![recursion_limit = "256"]
mod host;

use anyhow::{ensure, Context as _, Result};
use base64::Engine as _;
use bytes::Bytes;
use cellule::sdk::{http::Response, Cell, Context, HandlerFuture, Invocation, Output};
use cellule_container::{
    unkernel::{Config, Image, Unkernel, WasiProgram, WasiRuntime},
    Ownership,
};
use host::{Host, CLASS};
use serde_json::json;
use std::{io::Read, path::Path, sync::Arc};

enum Command {
    Interpreter(WasiRuntime, Bytes),
    Inputs(WasiProgram),
    Scratch(WasiProgram),
}

struct Worker {
    compute: Unkernel,
    command: Command,
    argv: Vec<String>,
}

impl Cell for Worker {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(_) = event else {
                return Ok(Output::Done);
            };
            let output = match &self.command {
                Command::Interpreter(runtime, module) => {
                    let job = runtime.command(module.clone(), self.argv.clone())?;
                    self.compute.run(&context, job).await?
                }
                Command::Inputs(program) | Command::Scratch(program) => {
                    let inputs = [
                        ("a/b".into(), Bytes::from_static(b"one\0")),
                        ("a/cd".into(), Bytes::from_static(b"two\n")),
                    ];
                    if matches!(&self.command, Command::Scratch(_)) {
                        self.compute
                            .run_wasi_with_scratch(
                                &context,
                                program,
                                self.argv.clone(),
                                vec![],
                                inputs,
                                16,
                            )
                            .await?
                    } else {
                        self.compute
                            .run_wasi_with_inputs(
                                &context,
                                program,
                                self.argv.clone(),
                                vec![],
                                inputs,
                            )
                            .await?
                    }
                }
            };
            let base64 = base64::engine::general_purpose::STANDARD;
            let result = json!({"exit":output.exit_code, "stdout":base64.encode(&output.stdout),
                                 "stderr":base64.encode(&output.stderr)});
            Ok(Output::Http(
                Response::from_json(&result)?.into_http(&context)?,
            ))
        })
    }
}

#[allow(clippy::disallowed_methods)] // Bounded CLI inputs before starting the node.
fn read(path: impl AsRef<Path>, limit: usize) -> Result<Bytes> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= limit, "oversized input");
    Ok(bytes.into())
}

fn main() -> Result<()> {
    const USAGE: &str =
        "unkernel-wasi KERNEL (--inputs | --scratch | IWASM IWASM_SHA256) PROGRAM [ARG ...]";
    let mut args = std::env::args().skip(1);
    let kernel = read(args.next().context(USAGE)?, 16 << 20)?;
    let mode = args.next().context(USAGE)?;
    let command = if mode == "--inputs" {
        let wasm = read(args.next().context(USAGE)?, 512 << 10)?;
        Command::Inputs(WasiProgram::compile_with_inputs(&wasm)?)
    } else if mode == "--scratch" {
        let wasm = read(args.next().context(USAGE)?, 512 << 10)?;
        Command::Scratch(WasiProgram::compile_with_scratch(&wasm)?)
    } else {
        let binary = read(mode, 16 << 20)?;
        let mut digest = [0; 32];
        hex::decode_to_slice(args.next().context(USAGE)?, &mut digest)?;
        Command::Interpreter(
            WasiRuntime::iwasm(binary, digest)?,
            read(args.next().context(USAGE)?, 32 << 20)?,
        )
    };
    let image = Arc::new(Image::compile(&kernel)?);
    drop(kernel);
    let compute = Unkernel::new(Config::wasmtime(
        CLASS,
        image,
        Ownership::LocalChecksAndExpiry,
    )?);
    let worker = Arc::new(Worker {
        compute,
        command,
        argv: args.collect(),
    });
    let dir = tempfile::tempdir()?;
    let result = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?
        .block_on(async {
            let host = Host::start(dir.path().to_owned(), 1, 60, move || worker.clone()).await?;
            let result = host.call("wasi", "POST", Default::default()).await;
            host.shutdown().await?;
            result
        })?;
    cellule::cli_output::Output::new(cellule::cli_output::Format::Text)
        .line(format_args!("{result}"))
}
