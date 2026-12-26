// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! The boot CPU alone starts secondary schedulers and serves devices. The VM
//! supervisor joins every execution-domain worker before releasing capacity.
use super::{host::Host, Image};
use anyhow::{ensure, Result};
use cellar::asyncrt;
use std::sync::{Arc, Mutex};
use wasmtime::SharedMemory;

const MAX_WAIT_NS: i64 = 10_000_000;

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
        let secondary = host.secondary();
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

// Epoch interrupts cannot wake Wasmtime inside memory.atomic.wait32. The
// pinned SMP kernel drops the return code and rechecks its condition (idle,
// IPI and snapshot rendezvous). Bound each such sleep, preserving shorter
// deadlines. Leave the one-time memory initializer untouched. A private
// scratch global belongs to each Store and never crosses a suspension.
pub(super) fn interruptible_body(
    body: wasmparser::FunctionBody<'_>,
    scratch: u32,
    code: &mut wasm_encoder::CodeSection,
) -> Result<()> {
    use wasm_encoder::{Encode, Instruction::*};
    use wasmparser::Operator;
    let original = body.as_bytes();
    if !original.windows(2).any(|pair| pair == [0xfe, 1]) {
        code.raw(original);
        return Ok(());
    }
    let mut reader = body.get_operators_reader()?;
    let mut rewritten = Vec::new();
    let mut start = 0;
    while !reader.eof() {
        let at = (reader.original_position() - body.range().start) as usize;
        if let Operator::MemoryAtomicWait32 { .. } = reader.read()? {
            ensure!(
                matches!(reader.read()?, Operator::Drop),
                "unexpected SMP wait"
            );
            rewritten.extend_from_slice(&original[start..at]);
            for op in [
                GlobalSet(scratch),
                GlobalGet(scratch),
                I64Const(MAX_WAIT_NS),
                GlobalGet(scratch),
                I64Const(MAX_WAIT_NS),
                I64LtU,
                Select,
            ] {
                op.encode(&mut rewritten);
            }
            start = at;
        }
    }
    rewritten.extend_from_slice(&original[start..]);
    code.raw(&rewritten);
    Ok(())
}
