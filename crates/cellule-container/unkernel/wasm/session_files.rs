// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One private file process per managed session. File descriptors are opened
//! anew for every request. No helper or host pipe may enter a checkpoint.
use super::{super::command::STDIN_BATCH, tty::Pipe, Guest};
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

fn request(buf: &mut Vec<u8>, op: u32, path: &str, size: usize) -> Result<()> {
    buf.extend_from_slice(&op.to_le_bytes());
    buf.extend_from_slice(&u32::try_from(size)?.to_le_bytes());
    buf.extend_from_slice(&u32::try_from(path.len())?.to_le_bytes());
    buf.extend_from_slice(path.as_bytes());
    Ok(())
}

impl SessionFiles {
    // Keep each staged group within one bounded kwtty send. An oversized
    // first file goes through the ordinary streaming path by itself.
    pub(in crate::unkernel) fn batch_len(files: &[(String, Vec<u8>)]) -> usize {
        let mut remaining = STDIN_BATCH;
        for (i, (path, data)) in files.iter().enumerate() {
            let Some(left) = remaining.checked_sub(12 + path.len() + data.len()) else {
                return i.max(1);
            };
            remaining = left;
        }
        files.len()
    }

    pub(in crate::unkernel) async fn stage(
        &self,
        vm: &Guest,
        files: &[(String, Vec<u8>)],
    ) -> Result<()> {
        if let [(path, data)] = files {
            return self.write(vm, path, data).await;
        }
        ensure!(
            !files.is_empty() && Self::batch_len(files) == files.len(),
            "invalid file batch"
        );
        let mut packet = Vec::with_capacity(
            files
                .iter()
                .map(|(path, data)| 12 + path.len() + data.len())
                .sum(),
        );
        for (path, data) in files {
            request(&mut packet, 2, path, data.len())?;
            packet.extend_from_slice(data);
        }
        self.exchange(vm, packet, None, files.len(), 0).await?;
        Ok(())
    }

    pub(in crate::unkernel) async fn write(
        &self,
        vm: &Guest,
        path: &str,
        data: &[u8],
    ) -> Result<()> {
        let inline = 12 + path.len() + data.len() <= STDIN_BATCH;
        let mut packet = Vec::with_capacity(12 + path.len() + if inline { data.len() } else { 0 });
        request(&mut packet, 2, path, data.len())?;
        if inline {
            packet.extend_from_slice(data);
        }
        self.exchange(vm, packet, (!inline).then_some(data), 1, 0)
            .await?;
        Ok(())
    }

    pub(in crate::unkernel) async fn read(
        &self,
        vm: &Guest,
        path: &str,
        max: usize,
    ) -> Result<Vec<u8>> {
        let mut packet = Vec::with_capacity(12 + path.len());
        request(&mut packet, 1, path, max)?;
        self.exchange(vm, packet, None, 0, max).await
    }

    async fn exchange(
        &self,
        vm: &Guest,
        mut packet: Vec<u8>,
        payload: Option<&[u8]>,
        writes: usize,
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
        pipe.send(&packet).await?;
        if let Some(data) = payload {
            pipe.send(data).await?;
        }
        // Every successful write returns one zero u32. The helper exits
        // on the first failure. Replies can share or split kwtty frames.
        if writes != 0 {
            packet.clear();
            pipe.append(writes * 4, &mut packet).await?;
            ensure!(
                packet.iter().all(|&b| b == 0) && pipe.at_boundary(),
                "invalid guest write acknowledgements"
            );
            *slot = Some(channel);
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        loop {
            packet.clear();
            pipe.append(4, &mut packet).await?;
            let len = u32::from_le_bytes(packet[..].try_into()?) as usize;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn staging_counts_headers_paths_and_empty_files() {
        let mut files = vec![
            ("/a".to_owned(), vec![]),
            ("/b".to_owned(), vec![42; STDIN_BATCH - 28]),
            ("/c".to_owned(), vec![1; STDIN_BATCH + 1]),
        ];
        assert_eq!(SessionFiles::batch_len(&files), 2);
        assert_eq!(SessionFiles::batch_len(&files[2..]), 1);
        files[1].1.push(42);
        assert_eq!(SessionFiles::batch_len(&files), 1);
    }
}
