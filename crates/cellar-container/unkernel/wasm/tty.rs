// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! kwtty v1 multiplexes pipes, terminals and guest loopback connections on
//! vsock port 1022. All lengths and fields are little-endian.
use super::vsock::{Client, Stream, Writer};
use anyhow::{ensure, Context as _, Result};
use bytes::Bytes;
use cellar::asyncrt;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    sync::atomic::{AtomicBool, Ordering},
};
use tokio::sync::{mpsc, watch, Mutex};

use tokio_util::sync::CancellationToken;

pub(super) type Env = BTreeMap<String, String>;

// kwtty frames are bidirectional. OPEN and DATA carry OPENED and
// stdout respectively on the return path.
const OPEN: u8 = 1;
const DATA: u8 = 2;
const RESIZE: u8 = 3;
const EXIT: u8 = 4;
const ERROR: u8 = 5;
const SIGNAL: u8 = 6;
const STDERR: u8 = 8;

fn frame(kind: u8, data: &[u8]) -> Result<Bytes> {
    let size = u16::try_from(data.len())?;
    let mut buf = Vec::with_capacity(4 + data.len());
    buf.extend_from_slice(&[kind, u8::from(kind == SIGNAL)]);
    buf.extend_from_slice(&size.to_le_bytes());
    buf.extend_from_slice(data);
    Ok(buf.into())
}

async fn receive(s: &mut Stream) -> Result<(u8, Bytes)> {
    let h = s.read(4).await?;
    let len = u16::from_le_bytes([h[2], h[3]]) as usize;
    let data = s.read(len).await?;
    if h[0] == ERROR {
        if data.starts_with(b"ECONNREFUSED:") {
            return Err(std::io::Error::from(std::io::ErrorKind::ConnectionRefused).into());
        }
        anyhow::bail!("guest refused kwtty request");
    }
    Ok((h[0], data))
}

fn size(input: &Value) -> [u8; 8] {
    let mut data = [0; 8];
    for (i, field) in ["rows", "cols", "xpixel", "ypixel"].iter().enumerate() {
        data[2 * i..2 * i + 2]
            .copy_from_slice(&(input[*field].as_u64().unwrap_or_default() as u16).to_le_bytes());
    }
    data
}

fn option(buf: &mut Vec<u8>, kind: u8, data: &[u8]) -> Result<()> {
    buf.push(kind);
    buf.extend_from_slice(&u16::try_from(data.len())?.to_le_bytes());
    buf.extend_from_slice(data);
    Ok(())
}

async fn open(client: &Client, buf: Vec<u8>) -> Result<(Stream, u32, u32)> {
    let mut s = client.connect().await?;
    s.writer().send(frame(OPEN, &buf)?).await?;
    let (kind, msg) = receive(&mut s).await?;
    ensure!(
        kind == OPEN && msg.len() >= 14 && msg[..2] == [1, 0],
        "invalid kwtty OPENED"
    );
    Ok((
        s,
        u32::from_le_bytes(msg[2..6].try_into()?),
        u32::from_le_bytes(msg[6..10].try_into()?),
    ))
}

pub(super) async fn connect(client: &Client, port: u16) -> Result<Stream> {
    let mut buf = vec![1, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    option(&mut buf, 134, &port.to_le_bytes())?;
    let (stream, features, _) = open(client, buf).await?;
    ensure!(features & 2 != 0, "guest does not support CONNECT");
    Ok(stream.into_tcp())
}

pub(super) fn env(options: &Value) -> Result<Env> {
    let mut env = Env::new();
    if let Some(pairs) = options["env"].as_array() {
        for pair in pairs {
            env.insert(
                pair[0].as_str().context("missing env key")?.into(),
                pair[1].as_str().context("missing env value")?.into(),
            );
        }
    }
    Ok(env)
}

// OPEN options use one-byte type and two-byte length. The high bit
// marks required extensions (argv, cwd, pipe mode, port and user).
async fn launch(client: &Client, base: &Env, opts: &Value) -> Result<(Stream, u32)> {
    let mut buf = vec![1, 0];
    buf.extend_from_slice(&size(&opts["pty"]));
    let mut vars = base.clone();
    vars.extend(env(opts)?);
    for (key, value) in vars {
        option(&mut buf, 2, format!("{key}={value}").as_bytes())?;
    }
    let pty = !opts["pty"].is_null();
    if opts["combined"] == true && !pty {
        for arg in ["/bin/sh", "-c", r#"exec "$@" 2>&1"#, "exec"] {
            option(&mut buf, 131, arg.as_bytes())?;
        }
    }
    for arg in opts["cmd"].as_array().context("missing command")? {
        option(
            &mut buf,
            131,
            arg.as_str().context("invalid argument")?.as_bytes(),
        )?;
    }
    if let Some(cwd) = opts["cwd"].as_str() {
        option(&mut buf, 132, cwd.as_bytes())?;
    }
    if pty {
        let term = opts["pty"]["term"].as_str().unwrap_or("xterm");
        option(&mut buf, 1, term.as_bytes())?;
    } else {
        option(&mut buf, 133, &[])?;
    }
    option(
        &mut buf,
        135,
        opts["user"].as_str().unwrap_or("root").as_bytes(),
    )?;
    let (stream, features, pid) = open(client, buf).await?;
    ensure!(pty || features & 1 != 0, "missing guest pipe support");
    Ok((stream, pid))
}

fn exit(data: &[u8]) -> Result<i64> {
    ensure!(data.len() >= 3 && data[0] <= 1, "invalid process exit");
    Ok(i64::from(data[1]) + 128 * i64::from(data[0]))
}

// Keep the kernel's 4 KiB frame boundary while amortizing the channel
// round trip. The vsock driver still fragments on credit and packet size.
// Bound each outstanding write to less than one third of a receive window.
const FRAME_BYTES: usize = 4096;
const BATCH_BYTES: usize = 8 * FRAME_BYTES;

fn input_batch(data: &[u8]) -> Bytes {
    let mut bytes = Vec::with_capacity(data.len() + 4 * data.len().div_ceil(FRAME_BYTES));
    for chunk in data.chunks(FRAME_BYTES) {
        bytes.extend_from_slice(&[DATA, 0]);
        bytes.extend_from_slice(&(chunk.len() as u16).to_le_bytes());
        bytes.extend_from_slice(chunk);
    }
    bytes.into()
}

async fn write(writer: &Writer, data: &[u8]) -> Result<()> {
    for bytes in data.chunks(BATCH_BYTES) {
        writer.send(input_batch(bytes)).await?;
    }
    Ok(())
}

pub(super) async fn output(
    client: &Client,
    base: &Env,
    opts: &Value,
    input: &[u8],
    limit: usize,
) -> Result<(Vec<u8>, Vec<u8>, i64)> {
    let (mut stream, _) = launch(client, base, opts).await?;
    let writer = stream.writer();
    let send = async {
        write(&writer, input).await?;
        writer.finish();
        Ok::<_, anyhow::Error>(())
    };
    let drain = async {
        let mut out = Vec::new();
        let mut err = Vec::new();
        loop {
            let (kind, data) = receive(&mut stream).await?;
            match kind {
                DATA | STDERR => {
                    if out.len() + err.len() + data.len() > limit {
                        let _ = writer.send(frame(SIGNAL, b"KILL")?).await;
                        anyhow::bail!("guest output exceeds limit");
                    }
                    if kind == DATA {
                        out.extend_from_slice(&data);
                    } else {
                        err.extend_from_slice(&data);
                    }
                }
                EXIT => return Ok((out, err, exit(&data)?)),
                _ => anyhow::bail!("invalid process frame"),
            }
        }
    };
    let (_, result) = futures_util::future::try_join(send, drain).await?;
    Ok(result)
}

pub(in crate::unkernel) struct Process {
    pub pid: u32,
    pub tty: bool,
    writer: Writer,
    closed: AtomicBool,
    released: CancellationToken,
    out: Mutex<mpsc::Receiver<Bytes>>,
    err: Mutex<mpsc::Receiver<Bytes>>,
    end: watch::Receiver<Option<i64>>,
}

impl Process {
    pub(super) async fn spawn(
        client: &Client,
        base: &Env,
        opts: &Value,
        main: bool,
    ) -> Result<Self> {
        let (mut stream, pid) = launch(client, base, opts).await?;
        let writer = stream.writer();
        let (stdout, out) = mpsc::channel(8);
        let (stderr, err) = mpsc::channel(8);
        let (exit_tx, end) = watch::channel(None);
        let tty = !opts["pty"].is_null();
        if main {
            writer.finish();
        }
        asyncrt::try_spawn(async move {
            while let Ok((kind, data)) = receive(&mut stream).await {
                match kind {
                    DATA | STDERR if main => {}
                    DATA => {
                        let _ = stdout.send(data).await;
                    }
                    STDERR => {
                        let _ = stderr.send(data).await;
                    }
                    EXIT => {
                        if let Ok(status) = exit(&data) {
                            exit_tx.send_replace(Some(status));
                        }
                        break;
                    }
                    _ => break,
                }
            }
        })?
        .detach();
        Ok(Self {
            pid,
            tty,
            writer,
            closed: AtomicBool::new(main),
            released: CancellationToken::new(),
            out: Mutex::new(out),
            err: Mutex::new(err),
            end,
        })
    }

    pub fn release(&self) {
        self.released.cancel();
    }

    pub async fn read(&self, stderr: bool, limit: usize) -> Result<Vec<u8>> {
        if self.tty && stderr {
            return Ok(Vec::new());
        }
        let rx = if stderr { &self.err } else { &self.out };
        let buf = self
            .released
            .run_until_cancelled(async { rx.lock().await.recv().await })
            .await
            .context("process handle released")?
            .unwrap_or_default();
        ensure!(buf.len() <= limit, "pipe read exceeds limit");
        ensure!(
            !buf.is_empty() || self.end.borrow().is_some(),
            "guest process lost"
        );
        Ok(buf.into())
    }

    pub async fn wait(&self) -> Result<i64> {
        let mut end = self.end.clone();
        let code = *self
            .released
            .run_until_cancelled(end.wait_for(Option::is_some))
            .await
            .context("process handle released")??;
        code.context("guest process lost")
    }

    pub async fn write(&self, data: &[u8]) -> Result<()> {
        ensure!(!self.closed.load(Ordering::Acquire), "stdin closed");
        write(&self.writer, data).await
    }

    pub async fn close(&self) -> Result<()> {
        if !self.closed.swap(true, Ordering::AcqRel) {
            if self.tty {
                write(&self.writer, &[4]).await?;
            } else {
                self.writer.finish();
            }
        }
        Ok(())
    }

    pub async fn signal(&self, signal: u64) -> Result<()> {
        let name = match signal {
            1 => "HUP",
            2 => "INT",
            9 => "KILL",
            15 => "TERM",
            _ => anyhow::bail!("unsupported signal"),
        };
        self.send_signal(name).await
    }

    // kwtty accepts symbolic Linux signal names. Keep the provider-wide
    // signal API above restricted to its existing portable subset.
    pub(in crate::unkernel) async fn send_signal(&self, name: &'static str) -> Result<()> {
        self.writer.send(frame(SIGNAL, name.as_bytes())?).await
    }

    pub async fn resize(&self, input: &Value) -> Result<()> {
        ensure!(self.tty, "not a terminal");
        self.writer.send(frame(RESIZE, &size(input))?).await
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if !self.tty && !self.closed.load(Ordering::Acquire) {
            self.writer.finish();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stdin_batch_preserves_frames_across_partial_writes() -> Result<()> {
        for len in [
            0,
            1,
            FRAME_BYTES - 1,
            FRAME_BYTES,
            FRAME_BYTES + 1,
            BATCH_BYTES - 1,
            BATCH_BYTES,
            BATCH_BYTES + 1,
            BATCH_BYTES * 3 + 7,
        ] {
            let input: Vec<u8> = (0..len).map(|i| i as u8).collect();
            let mut previous = Vec::new();
            for bytes in input.chunks(FRAME_BYTES) {
                previous.extend_from_slice(&frame(DATA, bytes)?);
            }
            let mut actual = Vec::new();
            for bytes in input.chunks(BATCH_BYTES) {
                let batch = input_batch(bytes);
                assert!(batch.len() < super::super::vsock::WINDOW as usize / 3);
                actual.extend_from_slice(&batch);
            }
            assert_eq!(previous, actual);
        }
        Ok(())
    }
}
