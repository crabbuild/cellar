// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Noninteractive exec owned by the native child, independent of RPC lifetimes.
use super::{exec_stream, CellContainer, ContainerEngine, ContainerId, Docker, Stream};
use crate::asyncrt;
use anyhow::{ensure, Context as _, Result};
use cellule_native::crypto::aes_gcm;
use parking_lot::Mutex;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{collections::VecDeque, sync::Arc};
use tokio::{
    io::AsyncWriteExt,
    sync::{OwnedSemaphorePermit, Semaphore},
};

const MAX_BYTES: usize = 8 * 1024 * 1024;
const MAX_FRAMES: usize = 4096;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Target {
    pub container_id: String,
    pub exec_id: String,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    Running,
    Exited(i64),
    Unknown,
}

struct Frame {
    sequence: u64,
    channel: u8,
    ciphertext: Vec<u8>,
}

// Running containers and retained execution output have different lifetimes.
// Limit each independently to the configured number of host slots.
pub(super) fn output_slots(limits: Option<super::CapacityLimits>) -> Option<Arc<Semaphore>> {
    limits.map(|limits| {
        let count = limits.max_instances().min(Semaphore::MAX_PERMITS as u64);
        Arc::new(Semaphore::new(count as usize))
    })
}

pub(crate) struct Spool {
    key: [u8; 32],
    frames: VecDeque<Frame>,
    bytes: usize,
    pub position: u64,
    pub outcome: Outcome,
    // Field order releases the reservation after the encrypted frames. A
    // reader can hold the final Arc long after container retirement.
    _slot: Option<OwnedSemaphorePermit>,
}

fn nonce(sequence: u64) -> [u8; 12] {
    let mut iv = [0; 12];
    iv[4..].copy_from_slice(&sequence.to_be_bytes());
    iv
}

impl Spool {
    fn new(slots: Option<&Arc<Semaphore>>) -> Result<Self> {
        let slot = slots
            .map(|pool| {
                pool.clone()
                    .try_acquire_owned()
                    .map_err(|_| super::CapacityExceeded)
            })
            .transpose()?;
        let mut key = [0; 32];
        asyncrt::rng("sandbox-execution-spool").try_fill_bytes(&mut key)?;
        Ok(Self {
            key,
            frames: VecDeque::new(),
            bytes: 0,
            position: 0,
            outcome: Outcome::Running,
            _slot: slot,
        })
    }

    fn push(&mut self, channel: u8, bytes: &[u8]) -> Result<()> {
        ensure!(
            self.frames.len() < MAX_FRAMES && self.bytes + bytes.len() + 16 <= MAX_BYTES,
            "execution spool full"
        );
        let sequence = self
            .position
            .checked_add(1)
            .context("execution cursor exhausted")?;
        let ciphertext = aes_gcm(&self.key, &nonce(sequence), &[channel], bytes, 16, true)
            .context("execution spool encryption failed")?;
        self.frames.push_back(Frame {
            sequence,
            channel,
            ciphertext,
        });
        self.bytes += bytes.len() + 16;
        self.position = sequence;
        Ok(())
    }

    pub fn read(&self, cursor: u64) -> Result<Option<(u8, Vec<u8>)>> {
        let Some(frame) = self.frames.front() else {
            ensure!(cursor == self.position, "missing execution output");
            return Ok(None);
        };
        ensure!(
            cursor.checked_add(1) == Some(frame.sequence),
            "execution cursor mismatch"
        );
        let bytes = aes_gcm(
            &self.key,
            &nonce(frame.sequence),
            &[frame.channel],
            &frame.ciphertext,
            16,
            false,
        )
        .context("execution spool authentication failed")?;
        Ok(Some((frame.channel, bytes)))
    }

    // A caller can disappear between the durable cursor write and this eviction.
    pub fn discard_through(&mut self, cursor: u64) {
        while self.frames.front().is_some_and(|f| f.sequence <= cursor) {
            if let Some(frame) = self.frames.pop_front() {
                self.bytes -= frame.ciphertext.len();
            }
        }
    }
}

pub(super) struct Collector {
    target: Target,
    spool: Arc<Mutex<Spool>>,
    task: Option<asyncrt::TaskHandle<()>>,
}

impl Drop for Collector {
    fn drop(&mut self) {
        // Forced host close drains the domain before reaping containers.
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

impl CellContainer {
    pub(crate) fn spool(&self, target: &Target) -> Option<Arc<Mutex<Spool>>> {
        self.managed
            .lock()
            .as_ref()
            .filter(|collector| &collector.target == target)
            .map(|collector| collector.spool.clone())
    }

    pub(super) async fn stop_collector(&self) -> Result<()> {
        let collector = self.managed.lock().take();
        if let Some(task) = collector.and_then(|mut c| c.task.take()) {
            task.abort();
            let mut task = task;
            if let Err(error) = (&mut task).await {
                if !task.was_cancelled() {
                    return Err(error.into());
                }
            }
        }
        Ok(())
    }
}

async fn collect(
    mut stream: Box<dyn Stream>,
    docker: &Docker,
    target: &Target,
    spool: &Mutex<Spool>,
) -> Result<i64> {
    stream.shutdown().await?;
    exec_stream::frames(stream, |channel, bytes| {
        std::future::ready(spool.lock().push(channel, &bytes))
    })
    .await?;
    super::exec_exit(docker, &target.exec_id).await
}

impl ContainerEngine {
    pub(crate) fn reserve_output(&self) -> Result<Spool> {
        Spool::new(self.output_slots.as_ref())
    }

    pub(crate) async fn create_execution(
        &self,
        cell: &Arc<CellContainer>,
        cmd: Vec<String>,
    ) -> Result<Target> {
        self.check_cell(cell)?;
        ensure!(cell.managed.lock().is_none(), "execution already attached");
        let id = cell.engine_id(cell.current_run())?;
        let body = json!({"AttachStdin":false,"AttachStdout":true,"AttachStderr":true,"Tty":false,"Cmd":cmd});
        let exec_id = self.create_exec(&id, body).await?;
        Ok(Target {
            container_id: id.to_string(),
            exec_id,
        })
    }

    pub(crate) async fn start_execution(
        &self,
        cell: &CellContainer,
        target: Target,
        spool: Spool,
    ) -> Result<()> {
        self.check_cell(cell)?;
        let id = cell.engine_id(cell.current_run())?;
        ensure!(
            id.as_str() == target.container_id,
            "execution container changed"
        );
        ensure!(cell.managed.lock().is_none(), "execution already attached");
        let spool = Arc::new(Mutex::new(spool));
        let stream = self.start_exec(&target.exec_id, None).await?;
        let observed = target.clone();
        let output = spool.clone();
        let docker = self.docker.clone();
        let task = asyncrt::try_spawn(async move {
            match collect(stream, &docker, &observed, &output).await {
                Ok(code) => output.lock().outcome = Outcome::Exited(code),
                Err(error) => {
                    output.lock().outcome = Outcome::Unknown;
                    tracing::warn!(%error, "sandbox execution collection failed");
                    // The generation is dedicated to this execution. Never signal
                    // by reusable name, and leave final deletion to the catalog.
                    if let Err(error) = stop(&docker, &id).await {
                        tracing::warn!(%error, "sandbox execution requires retirement");
                    }
                }
            }
        })?;
        *cell.managed.lock() = Some(Collector {
            target,
            spool,
            task: Some(task),
        });
        Ok(())
    }

    pub(crate) async fn cancel_execution(
        &self,
        cell: &CellContainer,
        target: &Target,
    ) -> Result<()> {
        self.check_cell(cell)?;
        let id = cell.engine_id(cell.current_run())?;
        ensure!(
            id.as_str() == target.container_id,
            "execution container changed"
        );
        stop(&self.docker, &id).await
    }
}

async fn stop(docker: &Docker, id: &ContainerId) -> Result<()> {
    docker
        .expect(
            "POST",
            &format!("/containers/{id}/kill?signal=9"),
            None,
            "stop execution",
        )
        .await?;
    Ok(())
}

#[cfg(test)]
#[path = "managed_tests.rs"]
mod tests;
