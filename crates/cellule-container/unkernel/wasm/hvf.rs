// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Hypervisor.framework user CPU for the pinned wkcpu ABI. The Wasmtime
//! scheduler polls every task for this guest on one blocking domain worker.
use super::host::Host;
use anyhow::{bail, ensure, Context as _, Result};
use std::{
    cell::RefCell,
    marker::PhantomData,
    rc::Rc,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};
use wasmkernel_lane::{contract, Kicker, Lane, LaneCpu, LaneOptions, RUN_FATAL};
use wasmtime::{SharedMemory, Val};

// Hypervisor.framework owns one VM per process. Refuse a second launch
// before allocating guest RAM, including launches from another provider.
static SLOT: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
pub(super) const SHADOW_MIB: u32 = 32;

pub(super) fn reserve() -> Result<tokio::sync::SemaphorePermit<'static>> {
    SLOT.try_acquire()
        .map_err(|_| crate::unkernel::ResourceLimit::Guests.into())
}

#[derive(Default)]
pub(super) struct Control {
    pub syscalls: AtomicU64,
    active: Mutex<Option<Kicker>>,
}

impl Control {
    pub fn interrupt(&self) {
        if let Some(handle) = self.active.lock().unwrap().as_ref() {
            handle.kick(0);
        }
    }
}

// Field order is significant. Destroy the thread-affine CPU, then its VM,
// before releasing the last handle to the Wasmtime mapping.
struct Machine {
    cpu: Option<LaneCpu>,
    lane: Arc<Lane>,
    _memory: SharedMemory,
    control: Arc<Control>,
}

thread_local! {
    static CURRENT: RefCell<Option<Machine>> = const { RefCell::new(None) };
}

// Never move cleanup to another thread, including on trap or cancellation.
pub(super) struct Guard(PhantomData<Rc<()>>);

impl Drop for Guard {
    fn drop(&mut self) {
        CURRENT.with(|slot| {
            if let Some(machine) = slot.take() {
                let exits = machine.lane.stats().exits_syscall;
                machine.control.active.lock().unwrap().take();
                machine.control.syscalls.fetch_add(exits, Ordering::Release);
            }
        });
    }
}

pub(super) fn enter(memory: SharedMemory, control: Arc<Control>) -> Result<Guard> {
    CURRENT.with(|slot| {
        ensure!(slot.borrow().is_none(), "nested native guest");
        let len = memory.data_size();
        let base = memory.data().as_ptr().cast_mut().cast::<u8>();
        ensure!(
            base.addr().is_multiple_of(16384) && len.is_multiple_of(16384),
            "unaligned guest memory"
        );
        let options = LaneOptions {
            pool_bytes: (SHADOW_MIB as usize) << 20,
            ..LaneOptions::default()
        };
        // SAFETY: the guest owns one fixed-size shared allocation. Machine
        // keeps it mapped through CPU and VM destruction. This profile has
        // one vCPU, no host-backed checkpoint remaps and no retained slices.
        let lane = unsafe { Lane::open(base, len, 1, options) }
            .map_err(|reason| anyhow::anyhow!("cannot open native guest: {reason}"))?;
        *control.active.lock().unwrap() = Some(lane.kicker());
        slot.replace(Some(Machine {
            cpu: None,
            lane,
            _memory: memory,
            control,
        }));
        Ok(Guard(PhantomData))
    })
}

pub(super) fn call(host: &mut Host, name: &str, args: &[Val]) -> Result<i32> {
    CURRENT.with(|slot| {
        let mut state = slot.borrow_mut();
        let machine = state.as_mut().context("missing native CPU")?;
        // Only the pinned kernel can supply these import signatures.
        let arg = |i: usize| args[i].unwrap_i64() as u64;
        let cpu = machine
            .cpu
            .get_or_insert_with(|| LaneCpu::new(machine.lane.clone(), 0));
        match name {
            contract::PROBE => {
                return Ok(contract::probe_answer(
                    contract::WKCPU_VERSION,
                    contract::WKCPU_VERSION,
                ))
            }
            "select" => {
                let result = cpu.select(args[0].unwrap_i32() as u32, arg(1));
                ensure!(result == 0, "incompatible native CPU ABI");
            }
            "run" => {
                host.check_cpu()?;
                ensure!(!host.stop.is_cancelled(), "native CPU stopped");
                // SAFETY: this is the owning CPU thread, between Wasm
                // instructions. No other CPU or guest RAM borrow is live.
                let event = unsafe { cpu.run(arg(0), arg(1)) };
                if event == RUN_FATAL {
                    bail!(
                        "native CPU stopped: {}",
                        cpu.fatal().unwrap_or("unknown exit")
                    );
                }
                host.check_cpu()?;
                return Ok(event as i32);
            }
            "set-pgd" => cpu.set_pgd(arg(0), arg(1)),
            "flush" => cpu.flush(arg(0), arg(1), arg(2)),
            "time-map" => return Ok(cpu.time_map(arg(0), &|| host.now(1))),
            "kick" => machine.lane.kicker().kick(args[0].unwrap_i32() as u32),
            "reset" => machine.cpu = None,
            _ => bail!("unknown CPU import {name}"),
        }
        Ok(0)
    })
}

#[cfg(test)]
#[test]
fn hardware_reservation_is_exclusive_and_released() -> Result<()> {
    let first = reserve()?;
    let second = reserve()
        .err()
        .context("admitted concurrent hardware guests")?;
    assert_eq!(
        second.downcast_ref::<crate::unkernel::ResourceLimit>(),
        Some(&crate::unkernel::ResourceLimit::Guests)
    );
    drop(first);
    drop(reserve()?);
    Ok(())
}
