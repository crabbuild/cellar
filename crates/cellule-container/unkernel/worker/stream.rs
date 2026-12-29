// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A private duplex pipe. The bootstrap and final checkpoint are bounded
//! separately from live output. Stdin is raw after the length-prefixed
//! bootstrap. A zero tag ends output records and starts the final reply.
use super::{wire::Profile, CommandIo};
use crate::{
    unkernel::{OutputChunk, MAX_BYTES},
    Validation,
};
use anyhow::{ensure, Context as _, Result};
use serde::{Deserialize, Serialize};
use std::future::Future;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::mpsc,
};

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Spec {
    upload: Option<usize>,
    pub output: bool,
    download: Option<usize>,
}

pub(super) struct Pipes {
    profile: Profile,
    input: Option<(usize, mpsc::Receiver<Vec<u8>>)>,
    output: Option<mpsc::Sender<OutputChunk>>,
    download: Option<(usize, mpsc::Sender<Vec<u8>>)>,
    limit: usize,
}

impl Pipes {
    pub fn take(io: &mut CommandIo, profile: Profile, limit: usize) -> Result<Self> {
        ensure!(io.output.is_none() || io.download.is_none(), Validation);
        Ok(Self {
            profile,
            input: io.take_upload()?,
            output: io.output.take(),
            download: io.download.take(),
            limit,
        })
    }

    pub fn spec(&self) -> Spec {
        Spec {
            upload: self.input.as_ref().map(|(n, _)| *n),
            output: self.output.is_some() || self.download.is_some(),
            download: self.download.as_ref().map(|(n, _)| *n),
        }
    }

    pub async fn transfer(
        self,
        mut stdin: impl AsyncWrite + Unpin,
        mut stdout: impl AsyncRead + Unpin,
        frame: Vec<u8>,
        max_reply: usize,
    ) -> Result<Vec<u8>> {
        let send = async move {
            stdin.write_u32_le(self.profile.cpus).await?;
            stdin.write_u32_le(self.profile.mib).await?;
            stdin.write_u32_le(u32::try_from(frame.len())?).await?;
            stdin.write_all(&frame).await?;
            drop(frame);
            if let Some((mut left, mut source)) = self.input {
                while let Some(bytes) = source.recv().await {
                    ensure!(
                        (1..=MAX_BYTES).contains(&bytes.len()),
                        "invalid worker chunk size"
                    );
                    left = left
                        .checked_sub(bytes.len())
                        .context("stdin longer than declared")?;
                    stdin.write_all(&bytes).await?;
                }
                ensure!(left == 0, "incomplete worker stdin");
            }
            stdin.shutdown().await?;
            Ok::<_, anyhow::Error>(())
        };
        let receive = async move {
            let mut remaining = self.download.as_ref().map_or(self.limit, |(n, _)| *n);
            loop {
                let tag = stdout
                    .read_u8()
                    .await
                    .context("Linux worker disconnected before completing its output")?;
                if tag == 0 {
                    break;
                }
                ensure!(matches!(tag, 1 | 2), "invalid worker stream tag");
                let n = stdout.read_u32_le().await? as usize;
                ensure!((1..=MAX_BYTES).contains(&n), "invalid worker output size");
                remaining = remaining
                    .checked_sub(n)
                    .context("worker stream exceeds limit")?;
                let mut bytes = vec![0; n];
                stdout.read_exact(&mut bytes).await?;
                if let Some((_, sink)) = &self.download {
                    ensure!(tag == 1, "worker download failed");
                    sink.send(bytes)
                        .await
                        .map_err(|_| anyhow::anyhow!("download closed"))?;
                } else {
                    let chunk = if tag == 1 {
                        OutputChunk::Stdout(bytes)
                    } else {
                        OutputChunk::Stderr(bytes)
                    };
                    self.output
                        .as_ref()
                        .context("unexpected worker stream")?
                        .send(chunk)
                        .await
                        .map_err(|_| anyhow::anyhow!("output closed"))?;
                }
            }
            let mut bytes = Vec::new();
            stdout
                .take((max_reply + 1) as u64)
                .read_to_end(&mut bytes)
                .await?;
            ensure!(bytes.len() <= max_reply, "worker reply exceeds limit");
            Ok(bytes)
        };
        Ok(futures_util::future::try_join(send, receive).await?.1)
    }
}

enum Drain {
    Pipes(mpsc::Receiver<OutputChunk>),
    File(mpsc::Receiver<Vec<u8>>),
    None,
}

pub(super) struct Channels {
    input: Option<(usize, mpsc::Sender<Vec<u8>>)>,
    drain: Drain,
}

impl Spec {
    pub fn attach(self, io: &mut CommandIo) -> Result<Channels> {
        let input = if let Some(length) = self.upload {
            let (tx, rx) = mpsc::channel(2);
            io.upload(length, rx)?;
            Some((length, tx))
        } else {
            None
        };
        let drain = if let Some(max) = self.download {
            ensure!(self.output, Validation);
            let (tx, rx) = mpsc::channel(2);
            io.download(max, tx)?;
            Drain::File(rx)
        } else if self.output {
            let (tx, rx) = mpsc::channel(2);
            io.output = Some(tx);
            Drain::Pipes(rx)
        } else {
            Drain::None
        };
        Ok(Channels { input, drain })
    }
}

impl Channels {
    pub async fn drive<T>(
        self,
        mut stdin: impl AsyncRead + Unpin,
        mut stdout: impl AsyncWrite + Unpin,
        job: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let feed = async move {
            if let Some((mut left, tx)) = self.input {
                let mut buf = vec![0; 64 << 10];
                loop {
                    let n = stdin.read(&mut buf).await?;
                    if n == 0 {
                        break;
                    }
                    left = left.checked_sub(n).context("long worker input")?;
                    tx.send(buf[..n].to_vec())
                        .await
                        .map_err(|_| anyhow::anyhow!("stdin closed"))?;
                }
                ensure!(left == 0, "short worker input");
            }
            Ok::<_, anyhow::Error>(())
        };
        let drain = async {
            let mut rx = self.drain;
            loop {
                let chunk = match &mut rx {
                    Drain::Pipes(chunks) => chunks.recv().await,
                    Drain::File(chunks) => chunks.recv().await.map(OutputChunk::Stdout),
                    Drain::None => None,
                };
                let (tag, bytes) = match chunk {
                    Some(OutputChunk::Stdout(bytes)) => (1, bytes),
                    Some(OutputChunk::Stderr(bytes)) => (2, bytes),
                    None => break,
                };
                ensure!(
                    (1..=MAX_BYTES).contains(&bytes.len()),
                    "invalid worker chunk size"
                );
                stdout.write_u8(tag).await?;
                stdout.write_u32_le(bytes.len() as u32).await?;
                stdout.write_all(&bytes).await?;
                stdout.flush().await?;
            }
            Ok::<_, anyhow::Error>(())
        };
        let (result, (), ()) = futures_util::future::try_join3(job, feed, drain).await?;
        stdout.write_u8(0).await?;
        stdout.flush().await?;
        Ok(result)
    }
}

#[cfg(test)]
#[path = "stream_tests.rs"]
mod tests;
