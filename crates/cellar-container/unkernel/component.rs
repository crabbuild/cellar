// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Component-model import scoped to an existing, host-authorized workspace.
//! The component never supplies a token, endpoint, epoch or workspace name.
use anyhow::{ensure, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellar::sdk::linux_sandbox::{Client, Command, Outcome, Request};

wasmtime::component::bindgen!({
    path: "unkernel/commands.wit",
    world: "linux-commands",
    imports: { default: async },
});

/// Grant one component a bounded number of command attempts. Install an
/// independent Wasmtime store limiter and execution deadline in the embedder.
pub struct Commands {
    client: Client,
    name: String,
    epoch: u64,
    remaining: u32,
}

impl Commands {
    pub fn new(client: Client, name: String, epoch: u64, attempts: u32) -> Result<Self> {
        ensure!(
            !name.is_empty() && attempts != 0,
            "missing sandbox or command budget"
        );
        Ok(Self {
            client,
            name,
            epoch,
            remaining: attempts,
        })
    }
}

impl LinuxCommandsImports for Commands {
    async fn execute(
        &mut self,
        argv: Vec<String>,
    ) -> std::result::Result<(i64, Vec<u8>, Vec<u8>), String> {
        self.remaining = self
            .remaining
            .checked_sub(1)
            .ok_or("command budget exhausted")?;
        if argv.is_empty()
            || argv.len() > 128
            || argv.iter().map(String::len).sum::<usize>() > 65536
        {
            return Err("invalid command".into());
        }
        let request = Request {
            name: self.name.clone(),
            expected_epoch: Some(self.epoch),
            command: Command::Exec { argv },
        };
        // Do not forward URLs, credentials or transport diagnostics to a guest.
        let reply = self
            .client
            .execute(&request)
            .await
            .map_err(|_| "unknown command outcome; inspect the workspace")?;
        let Outcome::Executed {
            exit_code,
            stdout_base64,
            stderr_base64,
        } = reply.result
        else {
            return Err("invalid acknowledgement".into());
        };
        Ok((
            exit_code,
            STANDARD
                .decode(stdout_base64)
                .map_err(|_| "invalid stdout")?,
            STANDARD
                .decode(stderr_base64)
                .map_err(|_| "invalid stderr")?,
        ))
    }
}
