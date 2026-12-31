// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One private file process per managed session. File descriptors are opened
//! anew for every request. No helper or host pipe may enter a checkpoint.
use super::{tty::Pipe, Guest};
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde_json::json;
use tokio::sync::{Mutex, OwnedSemaphorePermit};

// The pinned guest provides BusyBox on both roots. Unlink the temporary
// executable before entering it. Paths and file data travel only on stdin.
const START: &str = r#"umask 077
f=$("$0" mktemp /tmp/.cellule.XXXXXX)
trap '"$0" rm -f "$f"' EXIT
printf %s "$1" | "$0" base64 -d >"$f"
"$0" chmod 700 "$f"
exec 3<"$f"
"$0" rm "$f"
trap - EXIT
exec /proc/self/fd/3"#;
const AGENT: &[u8] = include_bytes!("session_files.elf");
const BLOCK: usize = 32768;

#[derive(Default)]
pub(in crate::unkernel) struct SessionFiles(Mutex<Option<Channel>>);

struct Channel {
    pipe: Pipe,
    _slot: OwnedSemaphorePermit,
}

impl Channel {
    async fn open(vm: &Guest) -> Result<Self> {
        let slot = vm
            .capacity
            .clone()
            .try_acquire_owned()
            .context("guest process limit")?;
        let tool = if vm.verify_root {
            "/run/kw-lower/bin/busybox"
        } else {
            "/bin/busybox"
        };
        let options = json!({"cmd":[tool, "sh", "-ec", START, tool, STANDARD.encode(AGENT)]});
        let pipe = Pipe::open(&vm.client, &options).await?;
        Ok(Self { pipe, _slot: slot })
    }
}

impl SessionFiles {
    pub(in crate::unkernel) async fn write(
        &self,
        vm: &Guest,
        path: &str,
        data: &[u8],
    ) -> Result<()> {
        self.transfer(vm, path, Some(data), 0).await?;
        Ok(())
    }

    pub(in crate::unkernel) async fn read(
        &self,
        vm: &Guest,
        path: &str,
        max: usize,
    ) -> Result<Vec<u8>> {
        self.transfer(vm, path, None, max).await
    }

    async fn transfer(
        &self,
        vm: &Guest,
        path: &str,
        input: Option<&[u8]>,
        max: usize,
    ) -> Result<Vec<u8>> {
        let _pending = vm.pending.try_acquire().context("guest busy")?;
        vm.env.get().context("guest not started")?;
        let mut slot = self.0.lock().await;
        // Live::checked retires the VM if the operation is interrupted.
        // Only return the channel to the session after a complete reply.
        let mut channel = match slot.take() {
            Some(channel) => channel,
            None => Channel::open(vm).await?,
        };
        let pipe = &mut channel.pipe;
        // Send a small file and its request in one kwtty batch. Keep large
        // transfers streaming without making a second payload-sized copy.
        let inline = input
            .is_some_and(|data| data.len() + 12 + path.len() <= super::super::command::STDIN_BATCH);
        let mut header = Vec::with_capacity(
            12 + path.len()
                + if inline {
                    input.map_or(0, <[u8]>::len)
                } else {
                    0
                },
        );
        let op: u32 = if input.is_some() { 2 } else { 1 };
        header.extend_from_slice(&op.to_le_bytes());
        header.extend_from_slice(&u32::try_from(input.map_or(max, <[u8]>::len))?.to_le_bytes());
        header.extend_from_slice(&u32::try_from(path.len())?.to_le_bytes());
        header.extend_from_slice(path.as_bytes());
        if let Some(data) = input.filter(|_| inline) {
            header.extend_from_slice(data);
        }
        pipe.send(&header).await?;
        if let Some(data) = input.filter(|_| !inline) {
            pipe.send(data).await?;
        }
        let mut out = Vec::new();
        loop {
            header.clear();
            pipe.append(4, &mut header).await?;
            let len = u32::from_le_bytes(header[..].try_into()?) as usize;
            if len == 0 {
                ensure!(pipe.at_boundary(), "unexpected trailing file data");
                break;
            }
            ensure!(
                len <= BLOCK && len <= max - out.len(),
                "invalid guest file length"
            );
            pipe.append(len, &mut out).await?;
        }
        *slot = Some(channel);
        Ok(out)
    }

    pub(in crate::unkernel) async fn close(&self) -> Result<()> {
        if let Some(channel) = self.0.lock().await.take() {
            channel.pipe.send(&[0; 12]).await?;
            channel.pipe.finish().await?;
        }
        Ok(())
    }
}
