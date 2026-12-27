// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Experimental set R accelerator for bounded ARM64 register reductions.
//! Unsupported instructions take the kernel's defined single-step path.
//! Re-read the instruction page on every entry, including after a flush.
#[cfg(all(target_os = "linux", target_arch = "aarch64"))]
mod driver;

use super::host::{get, put, Host};
use anyhow::{ensure, Context as _, Result};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use wasmkernel_lane::contract::{self, cpu, regs, Event};
use wasmtime::{SharedMemory, Val};

const SLICE: u64 = 16_384;

// ADD, SUB, EOR, ORR, AND, MUL. Only unshifted 64-bit register forms.
const OPS: [u32; 6] = [
    0x8b00_0000,
    0xcb00_0000,
    0xca00_0000,
    0xaa00_0000,
    0x8a00_0000,
    0x9b00_7c00,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Loop {
    op: usize,
    acc: usize,
    counter: usize,
    rhs: usize,
}

fn decode([first, decrement, branch]: [u32; 3]) -> Option<Loop> {
    // op xA, xA, xB; subs xC, xC, #1; b.ne .-8
    let acc = first & 31;
    let rhs = (first >> 16) & 31;
    let counter = decrement & 31;
    if branch != 0x54ff_ffc1
        || decrement != (0xf100_0400 | (counter << 5) | counter)
        || [acc, rhs, counter].contains(&31)
        || acc == counter
        || acc == rhs
    {
        return None;
    }
    let op = OPS
        .iter()
        .position(|base| first == (*base | (rhs << 16) | (acc << 5) | acc))?;
    Some(Loop {
        op,
        acc: acc as usize,
        counter: counter as usize,
        rhs: rhs as usize,
    })
}

fn word(m: &SharedMemory, address: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(get(m, address)?))
}

// The pinned ABI uses four levels of Sv48 page tables. Leave faults,
// misalignment, reserved encodings and cross-page loops to the kernel.
fn lookup(m: &SharedMemory, mut table: u64, pc: u64) -> Option<Loop> {
    if pc >> 48 != 0 || pc & 3 != 0 || pc & 4095 > 4084 || table & 4095 != 0 {
        return None;
    }
    for shift in [39, 30, 21, 12] {
        let index = (pc >> shift) & 511;
        let addr = table.checked_add(index * 8)?;
        let pte = word(m, usize::try_from(addr).ok()?).ok()?;
        table = ((pte >> 10) & ((1 << 44) - 1)) << 12;
        if table + 4096 > m.data_size() as u64 {
            return None;
        }
        if shift != 12 {
            if pte & 15 != 1 {
                return None;
            }
        } else if pte & 0x59 != 0x59 || pte & 6 == 4 {
            return None;
        }
    }
    let p = (table + (pc & 4095)) as usize;
    let op = |i: usize| Some(u32::from_le_bytes(get(m, p + i).ok()?));
    decode([op(0)?, op(4)?, op(8)?])
}

pub(super) struct Machine {
    #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
    driver: driver::Driver,
    iterations: Arc<AtomicU64>,
}

impl Machine {
    pub(super) fn open(iterations: Arc<AtomicU64>) -> Result<Self> {
        #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
        {
            Ok(Self {
                driver: driver::Driver::open()?,
                iterations,
            })
        }
        #[cfg(not(all(target_os = "linux", target_arch = "aarch64")))]
        {
            let _ = iterations;
            anyhow::bail!("KVM loops require Linux ARM64")
        }
    }

    pub(super) fn call(
        &mut self,
        host: &mut Host,
        m: &SharedMemory,
        name: &str,
        args: &[Val],
    ) -> Result<i32> {
        match name {
            contract::PROBE => Ok(contract::probe_answer(
                contract::WKCPU_VERSION,
                contract::WKCPU_VERSION,
            )),
            "select" => {
                ensure!(
                    args[0].unwrap_i32() as u32 == contract::WKCPU_VERSION,
                    "unsupported wkcpu version"
                );
                Ok(0)
            }
            "run" => {
                host.check_cpu()?;
                ensure!(!host.stop.is_cancelled(), "KVM guest stopped");
                let cpu = args[0].unwrap_i64() as usize;
                let regs = args[1].unwrap_i64() as usize;
                ensure!(
                    cpu.checked_add(72).is_some_and(|n| n <= m.data_size())
                        && regs
                            .checked_add(regs::SIZE)
                            .is_some_and(|n| n <= m.data_size()),
                    "invalid wkcpu state"
                );
                self.step(host, m, cpu, regs)
            }
            "time-map" => Ok(-libc::ENOSYS),
            // No TLB, virtual counter or outstanding requests. The kernel
            // owns irq_pending, checked at least once per bounded slice.
            "set-pgd" | "flush" | "kick" | "reset" => Ok(0),
            _ => anyhow::bail!("unexpected KVM import {name}"),
        }
    }

    fn step(&mut self, host: &mut Host, m: &SharedMemory, c: usize, r: usize) -> Result<i32> {
        let started = host.now(1);
        let budget = word(m, c + cpu::BUDGET)?;
        let irq = usize::try_from(word(m, c + cpu::IRQ_PENDING)?)?;
        let event = |kind: Event| {
            let mut ev = [0u8; 24];
            ev[..4].copy_from_slice(&(kind as u32).to_le_bytes());
            put(m, c + cpu::EV_KIND, &ev)?;
            Ok(kind as i32)
        };
        if budget == 0 {
            return event(Event::Budget);
        }
        if irq != 0 && u32::from_le_bytes(get(m, irq)?) != 0 {
            return event(Event::Interrupt);
        }
        let pc = word(m, r + regs::PC)?;
        let Some(body) = lookup(m, word(m, c + cpu::PGD)?, pc) else {
            return Ok(contract::EMULATE as i32);
        };
        let reg = |i: usize| r + regs::X0 + 8 * i;
        let count = word(m, reg(body.counter))?;
        if count == 0 {
            return Ok(contract::EMULATE as i32);
        }
        let steps = count.min(SLICE);
        let acc = word(m, reg(body.acc))?;
        let rhs = word(m, reg(body.rhs))?;
        let result = self.execute(body, acc, count, rhs, steps)?;
        let left = count - steps;
        put(m, reg(body.acc), &result.to_le_bytes())?;
        put(m, reg(body.counter), &left.to_le_bytes())?;
        // Last SUBS was (left+1)-1. Its nonzero minuend always sets C.
        let nzcv = 0x2000_0000u32
            | ((left >> 63) as u32) << 31
            | u32::from(left == 0) << 30
            | u32::from(left == i64::MAX as u64) << 28;
        put(m, r + regs::NZCV, &nzcv.to_le_bytes())?;
        if left == 0 {
            put(m, r + regs::PC, &(pc + 12).to_le_bytes())?;
        }
        let elapsed = host.now(1).saturating_sub(started).max(1);
        let charged = word(m, c + cpu::ICOUNT)?.wrapping_add(elapsed);
        put(m, c + cpu::ICOUNT, &charged.to_le_bytes())?;
        put(
            m,
            c + cpu::BUDGET,
            &budget.saturating_sub(elapsed).to_le_bytes(),
        )?;
        self.iterations.fetch_add(steps, Ordering::Release);
        // Yield to the Linux scheduler between slices, even for an
        // arbitrarily large guest-supplied counter.
        event(Event::Budget)
    }

    fn execute(&mut self, body: Loop, acc: u64, count: u64, rhs: u64, steps: u64) -> Result<u64> {
        #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
        {
            self.driver.run(body, acc, count, rhs, steps)
        }
        #[cfg(not(all(target_os = "linux", target_arch = "aarch64")))]
        {
            let _ = (body, acc, count, rhs, steps);
            anyhow::bail!("KVM loops require Linux ARM64")
        }
    }
}

#[cfg(test)]
#[test]
fn only_exact_independent_reductions_are_eligible() {
    let code = [0x8b02_0021, 0xf100_0442, 0x54ff_ffc1];
    assert_eq!(
        decode(code),
        Some(Loop {
            op: 0,
            acc: 1,
            rhs: 2,
            counter: 2
        })
    );
    for bad in [
        0x8b02_0042,
        0x8b01_0021,
        0x8b02_0421,
        0xd400_0001,
        0xf900_0001,
    ] {
        assert_eq!(decode([bad, code[1], code[2]]), None);
    }
    for i in [1, 2] {
        let mut invalid = code;
        invalid[i] ^= 1;
        assert_eq!(decode(invalid), None);
    }
}
