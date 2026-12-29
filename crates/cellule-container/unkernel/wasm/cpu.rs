// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The boot CPU alone starts secondary schedulers and serves devices. The VM
//! supervisor joins every execution-domain worker before releasing capacity.
use super::{host::Host, Image};
use anyhow::{ensure, Result};
use cellule::asyncrt;
use std::sync::{Arc, Mutex};
use wasmtime::SharedMemory;

pub(super) const MAX_WAIT_NS: i64 = 10_000_000;

type Worker = (u32, asyncrt::TaskHandle<Result<()>>);

#[derive(Default, Clone)]
pub(super) struct Workers(Arc<Mutex<Vec<Worker>>>);

impl Workers {
    pub fn start(
        &self,
        image: Arc<Image>,
        memory: SharedMemory,
        host: &Host,
        cpu: u32,
        idle: i64,
        resume: bool,
    ) -> Result<()> {
        let mut workers = self.0.lock().unwrap();
        ensure!(
            cpu > 0 && cpu < image.virtual_cpus() && !workers.iter().any(|(n, _)| *n == cpu),
            "invalid secondary CPU"
        );
        let secondary = host.secondary(&memory);
        let worker = asyncrt::try_blocking(move || {
            let _cancel = secondary.stop.clone().drop_guard();
            image.schedule(memory, secondary, None, Some((idle, resume)), None)
        })?;
        workers.push((cpu, worker));
        Ok(())
    }

    pub async fn join(&self) -> bool {
        let jobs = std::mem::take(&mut *self.0.lock().unwrap());
        let mut joined = true;
        for (_, worker) in jobs {
            joined &= worker.await.is_ok();
        }
        joined
    }
}
