// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Component-model import scoped to an existing, host-authorized workspace.
//! The component never supplies a token, endpoint, epoch or workspace name.
use anyhow::{ensure, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellule::sdk::linux_sandbox::{Client, Command, Outcome, Reply, Request, MAX_PAYLOAD};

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
    lifecycle: bool,
    destination: Option<String>,
    destroy: bool,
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
            lifecycle: false,
            destination: None,
            destroy: false,
        })
    }

    /// Grant file operations, inspection and hibernation on this workspace.
    pub fn with_lifecycle(mut self) -> Self {
        self.lifecycle = true;
        self
    }

    /// Allow one fork attempt into a specific, host-selected workspace.
    pub fn with_fork(mut self, destination: String) -> Result<Self> {
        super::volume::validate(&destination)?;
        ensure!(destination != self.name, "fork requires another workspace");
        self.destination = Some(destination);
        Ok(self)
    }

    /// Allow one deletion attempt. A lost response consumes the grant.
    pub fn with_destroy(mut self) -> Self {
        self.destroy = true;
        self
    }

    fn charge(&mut self) -> Result<(), String> {
        self.remaining = self
            .remaining
            .checked_sub(1)
            .ok_or("command budget exhausted")?;
        Ok(())
    }

    async fn send(&self, command: Command) -> Result<Reply, String> {
        let request = Request {
            name: self.name.clone(),
            expected_epoch: Some(self.epoch),
            command,
        };
        // The client validates the acknowledgement. Never forward transport details.
        self.client
            .execute(&request)
            .await
            .map_err(|_| "unknown outcome, inspect the workspace".to_owned())
    }

    fn lifecycle(&mut self) -> Result<(), String> {
        self.charge()?;
        if !self.lifecycle {
            return Err("lifecycle denied".into());
        }
        Ok(())
    }
}

impl LinuxCommandsImports for Commands {
    async fn execute(
        &mut self,
        argv: Vec<String>,
    ) -> std::result::Result<(i64, Vec<u8>, Vec<u8>), String> {
        self.charge()?;
        if argv.is_empty()
            || argv.len() > 128
            || argv.iter().map(String::len).sum::<usize>() > 65536
        {
            return Err("invalid command".into());
        }
        let reply = self.send(Command::Exec { argv }).await?;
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

    async fn inspect(&mut self) -> Result<(i64, bool), String> {
        self.lifecycle()?;
        let head = self.send(Command::Inspect).await?;
        Ok((head.generation, head.resident))
    }

    async fn upload(&mut self, path: String, contents: Vec<u8>) -> Result<i64, String> {
        self.lifecycle()?;
        if path.len() > 4096 || contents.len() > MAX_PAYLOAD {
            return Err("oversized file".into());
        }
        Ok(self
            .send(Command::Upload {
                path,
                base64: STANDARD.encode(contents),
            })
            .await?
            .generation)
    }

    async fn download(&mut self, path: String) -> Result<Vec<u8>, String> {
        self.lifecycle()?;
        if path.len() > 4096 {
            return Err("oversized path".into());
        }
        let Outcome::File { base64 } = self.send(Command::Download { path }).await?.result else {
            return Err("invalid acknowledgement".into());
        };
        STANDARD.decode(base64).map_err(|_| "invalid file".into())
    }

    async fn hibernate(&mut self) -> Result<i64, String> {
        self.lifecycle()?;
        let reply = self.send(Command::Hibernate).await?;
        if reply.resident {
            return Err("workspace still resident".into());
        }
        Ok(reply.generation)
    }

    async fn fork(&mut self) -> Result<i64, String> {
        self.charge()?;
        let destination = self.destination.take().ok_or("fork denied")?;
        Ok(self.send(Command::Fork { destination }).await?.generation)
    }

    async fn destroy(&mut self) -> Result<(), String> {
        self.charge()?;
        if !std::mem::take(&mut self.destroy) {
            return Err("destroy denied".into());
        }
        self.send(Command::Destroy).await?;
        Ok(())
    }
}
