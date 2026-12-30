// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Single-command WASI Preview 1 guest service. The Linux process is the
//! only peer for descriptors. The invocation owns both futures, so dropping
//! it cannot leave a detached program running after the VM is retired.
mod directory;
mod files;
mod protocol;
mod runtime;
mod scratch;
mod threads;
pub use runtime::WasiProgram;

use super::Guest;
use crate::unkernel::{job::Mode, Job, Unkernel};
use anyhow::{ensure, Context as _, Result};
use cellule::{
    asyncrt,
    sdk::{containers::ExecOutput, Context},
};
use serde_json::Value;
use std::{future::Future, time::Duration};

// Linear memory plus the protocol buffers and table. The precompiled image,
// like the kernel module, is owned by the application across invocations.
pub(super) const RESERVED_MIB: u32 = 18;
const PATH: &str = "/tmp/cellule-guest.wasm";

impl Unkernel {
    /// Run a command approved by `WasiProgram::compile_with_inputs`.
    /// Provide immutable relative paths below the guest preopen /mnt/input.
    /// Up to 128 entries (including directories) and 64 MiB in total.
    /// Only this invocation receives the file grant.
    pub async fn run_wasi_with_inputs(
        &self,
        context: &Context,
        program: &WasiProgram,
        args: impl IntoIterator<Item = impl Into<String>>,
        stdin: impl Into<Vec<u8>>,
        inputs: impl IntoIterator<Item = (String, bytes::Bytes)>,
    ) -> Result<ExecOutput> {
        ensure!(
            program.access == runtime::Access::Inputs,
            "WASI command was not approved for inputs"
        );
        let mut invocation = program.clone();
        invocation.inputs = Some(super::Input::new(inputs)?);
        self.run_wasi(context, &invocation, args, stdin).await
    }

    /// Run a program approved with `WasiProgram::compile_with_scratch` in a
    /// fresh Linux guest. Grant a private writable /tmp with a logical size
    /// budget of 1 byte to 8 MiB and up to 128 live entries. Open files keep
    /// their charge after removal. An empty input list omits /mnt/input.
    /// Nothing under /tmp survives this call. Return results through stdout.
    pub async fn run_wasi_with_scratch(
        &self,
        context: &Context,
        program: &WasiProgram,
        args: impl IntoIterator<Item = impl Into<String>>,
        stdin: impl Into<Vec<u8>>,
        inputs: impl IntoIterator<Item = (String, bytes::Bytes)>,
        scratch_bytes: usize,
    ) -> Result<ExecOutput> {
        ensure!(
            program.access == runtime::Access::Scratch,
            "WASI command was not approved for scratch"
        );
        ensure!(
            (1..=8 << 20).contains(&scratch_bytes),
            "invalid WASI scratch budget"
        );
        let mut invocation = program.clone();
        let mut inputs = inputs.into_iter().peekable();
        if inputs.peek().is_some() {
            invocation.inputs = Some(super::Input::new(inputs)?);
        }
        invocation.scratch_bytes = Some(scratch_bytes as u64);
        self.run_wasi(context, &invocation, args, stdin).await
    }

    /// Run a pre-approved WASI command through the base guest's kwwasi.
    /// Arguments follow argv[0]. Binary stdin shares the 1 MiB staging
    /// budget with the module. Output is bounded to 64 KiB. Linux supplies
    /// the descriptors and observes the exit status. The command deadline
    /// is 30 seconds in addition to the guest lifetime and Wasmtime fuel.
    pub async fn run_wasi(
        &self,
        context: &Context,
        program: &WasiProgram,
        args: impl IntoIterator<Item = impl Into<String>>,
        stdin: impl Into<Vec<u8>>,
    ) -> Result<ExecOutput> {
        program.check_grant()?;
        let image = self
            .host
            .config
            .runtime
            .image()
            .context("WASI requires Wasmtime")?;
        ensure!(
            !image.hardware() && image.root_id() == "base",
            "WASI requires the base Wasmtime kernel"
        );
        let argv = ["/usr/lib/kw/kwwasi", PATH, PATH]
            .into_iter()
            .map(str::to_owned)
            .chain(args.into_iter().map(Into::into));
        let mut job = Job::new(argv)
            .file(PATH, program.bytes.to_vec())
            .stdin(stdin)
            .timeout(Duration::from_secs(30));
        job.input = program.inputs.clone();
        Ok(
            Box::pin(self.execute_job(context, job, Mode::Wasi(program.clone())))
                .await?
                .output,
        )
    }
}

impl Guest {
    pub(in crate::unkernel) async fn with_wasi(
        &self,
        program: &WasiProgram,
        command: impl Future<Output = Result<Value>>,
    ) -> Result<Value> {
        // Linux CPU samples do not include host-side Wasm execution.
        ensure!(
            self.cpu.is_none(),
            "WASI cannot use a per-thread Linux CPU budget"
        );
        let listener = self.client.listen_wasi()?;
        let service = async { program.serve(listener.await?).await };
        let mut command = std::pin::pin!(command);
        let code = asyncrt::select_biased! {
            "observe the WASI exit acknowledgement before the Linux process exits";
            result = service => result?,
            result = &mut command => {
                let out = result?;
                anyhow::bail!("kwwasi exited before protocol completion (status {})",out["exit_code"]);
            },
        };
        let output = command.await?;
        ensure!(
            output["exit_code"].as_u64() == Some(code as u64),
            "WASI exit status mismatch"
        );
        Ok(output)
    }
}

#[cfg(test)]
#[path = "runtime_tests.rs"]
mod tests;
