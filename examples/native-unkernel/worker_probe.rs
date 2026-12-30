// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The child must boot all configured CPUs, stream before input EOF, and
//! restore a checkpoint produced by a different worker process.
use super::*;
use cellule_container::unkernel::OutputChunk;
use tokio::sync::mpsc;

const FILE: &str = "/tmp/binary";

pub(super) struct Parallel {
    pub worker: Arc<IsolatedWorker>,
    pub provider: Arc<Unkernel>,
    pub cpus: u32,
    pub memory: u32,
    pub port: u16,
}

impl Cell for Parallel {
    fn invoke(self: Arc<Self>, ctx: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            if !matches!(event, Invocation::Fetch(_)) {
                return Ok(Output::Done);
            }
            self.exercise(&ctx).await?;
            Ok(Output::Http(
                Response::from_json(&json!("passed"))?.into_http(&ctx)?,
            ))
        })
    }
}

impl Parallel {
    async fn exercise(&self, ctx: &Context) -> Result<()> {
        let worker = &self.worker;
        let provider = &self.provider;
        let (tx, rx) = mpsc::channel(1);
        let (events, mut output) = mpsc::channel(1);
        let script = format!(
            "test \"$(grep -c ^processor /proc/cpuinfo)\" = {}; printf GO; cat; printf ERR >&2; wget -T 10 -qO- http://worker.test:{}/",
            self.cpus, self.port
        );
        let job = Job::new(["sh", "-ec", &script])
            .stdin_stream(4, rx)?
            .stream_to(events);
        let interact = async move {
            let mut out = Vec::new();
            let mut err = Vec::new();
            let mut sender = Some(tx);
            while let Some(chunk) = output.recv().await {
                match chunk {
                    OutputChunk::Stdout(bytes) => out.extend(bytes),
                    OutputChunk::Stderr(bytes) => err.extend(bytes),
                }
                // A buffered implementation would deadlock here.
                if out == b"GO" {
                    if let Some(input) = sender.take() {
                        input.send(vec![0, 1, 255, 0]).await?;
                    }
                }
            }
            ensure!(out == b"GO\0\x01\xff\0ready" && err == b"ERR");
            Ok::<_, anyhow::Error>(())
        };
        let (result, ()) = futures_util::future::try_join(
            provider.run_isolated(ctx, worker, job.gateway()),
            interact,
        )
        .await?;
        ensure!(result.exit_code == 0 && result.stdout.is_empty() && result.stderr.is_empty());
        ensure!(provider.network_stats(ctx)?.tcp_connections == 1);

        let size = if self.memory == 1024 {
            256 << 20
        } else {
            2 << 20
        };
        let chunk = size / 256;
        let mut sandbox = provider.sandbox(ctx, "parallel").await?;
        let (_, oversized) = mpsc::channel(1);
        ensure!(sandbox
            .write_file_stream_isolated(worker, FILE, (256 << 20) + 1, oversized)
            .await
            .is_err());
        ensure!(sandbox.generation() == 0 && provider.active_guests() == 0);
        let (tx, rx) = mpsc::channel(1);
        let produce = async move {
            for i in 0..=u8::MAX {
                tx.send(vec![i; chunk]).await?;
            }
            Ok::<_, anyhow::Error>(())
        };
        futures_util::future::try_join(
            sandbox.write_file_stream_isolated(worker, FILE, size, rx),
            produce,
        )
        .await?;
        ensure!(sandbox.generation() == 1);
        // Short input and a disconnected output consumer must both fail
        // without moving the durable head or retaining a child.
        let (tx, rx) = mpsc::channel(1);
        tx.send(vec![0]).await?;
        drop(tx);
        ensure!(sandbox
            .write_file_stream_isolated(worker, FILE, 2, rx)
            .await
            .is_err());
        ensure!(sandbox.generation() == 1 && provider.active_guests() == 0);
        let (tx, rx) = mpsc::channel(1);
        drop(rx);
        ensure!(sandbox
            .read_file_stream_isolated(worker, FILE, size, tx)
            .await
            .is_err());
        ensure!(sandbox.generation() == 1 && provider.active_guests() == 0);
        drop(sandbox);
        let mut sandbox = provider.sandbox(ctx, "parallel").await?;
        let (tx, mut rx) = mpsc::channel::<Vec<u8>>(1);
        let consume = async move {
            let mut offset = 0;
            while let Some(bytes) = rx.recv().await {
                for byte in bytes {
                    ensure!(byte as usize == offset / chunk);
                    offset += 1;
                }
            }
            ensure!(offset == size);
            Ok::<_, anyhow::Error>(())
        };
        futures_util::future::try_join(
            sandbox.read_file_stream_isolated(worker, FILE, size, tx),
            consume,
        )
        .await?;
        ensure!(sandbox.generation() == 1);
        let mut ws = sandbox.into_workspace();
        let out = ws
            .run_isolated(
                ctx,
                worker,
                Job::new(["cat", "/sys/devices/system/cpu/online"]),
            )
            .await?;
        ensure!(out.exit_code == 0 && out.stdout == format!("0-{}\n", self.cpus - 1).as_bytes());
        ensure!(ws.generation() == 2 && !ws.resident());
        ws.delete(ctx).await?;
        cellule::note!("streamed and restored {size} bytes on {} CPUs", self.cpus);
        let usage = provider.resource_usage().context("missing accounting")?;
        ensure!(
            usage.peak_vcpus == self.cpus as usize
                && usage.peak_memory_bytes >= (self.memory as usize) << 20
                && usage.guests == 0
                && usage.vcpus == 0
                && usage.memory_bytes == 0
                && usage.sampled_cpu_ns > 0
                && provider.network_stats(ctx)?.active_flows == 0,
            "{usage:?}"
        );
        Ok(())
    }
}
