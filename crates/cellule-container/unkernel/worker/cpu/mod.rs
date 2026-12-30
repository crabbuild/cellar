// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Account a child from process creation through wait4. The parent owns
//! both clocks and the provider's shared token bucket.
mod usage;

use super::Guard;
use crate::unkernel::governor::{Cpu, Lease};
use anyhow::{ensure, Result};
use std::sync::Arc;

pub(super) struct Meter {
    lease: Arc<Lease>,
    cpu: Arc<Cpu>,
    charged: u64,
}

impl Meter {
    pub(super) fn new(lease: &Arc<Lease>) -> Option<Self> {
        Some(Self {
            lease: lease.clone(),
            cpu: Cpu::new(lease)?,
            charged: 0,
        })
    }

    fn sample(&mut self, nanos: u64) -> Result<()> {
        // Final rusage has microsecond precision. Do not refund a more
        // precise live sample, or charge it again after rounding.
        if nanos > self.charged {
            self.cpu.debit(nanos - self.charged, &self.lease.account);
            self.charged = nanos;
        }
        self.cpu.check()
    }
}

impl Guard {
    pub(super) fn poll_metered(&mut self, blocking: bool) -> Result<bool> {
        let meter = self.meter.as_mut().expect("metered child");
        let pid = libc::pid_t::try_from(self.process.id())?;
        let (nanos, status) = match usage::sample(pid, blocking) {
            Ok(sample) => sample,
            Err(error) => {
                self.reaped = error.raw_os_error() == Some(libc::ECHILD);
                return Err(error.into());
            }
        };
        // Never signal a recycled PID on drop, even on a final CPU refusal.
        self.reaped = status.is_some();
        meter.sample(nanos)?;
        if let Some(status) = status {
            ensure!(status.success(), "Linux worker failed ({status})");
        }
        Ok(self.reaped)
    }
}

#[cfg(test)]
#[test]
fn process_meter_charges_deltas_and_rejects_a_final_overrun() -> Result<()> {
    use crate::unkernel::{governor::test_account, ResourceLimit, RuntimeLimits};
    let account = test_account(
        RuntimeLimits::default().cpu_time_per_guest(std::time::Duration::from_nanos(100)),
    )?;
    let mut meter = Meter::new(&account.admit_process(96, 1)?).unwrap();
    for nanos in [50, 50, 49, 99] {
        meter.sample(nanos)?;
    }
    assert_eq!(
        meter.sample(100).unwrap_err().downcast_ref(),
        Some(&ResourceLimit::CpuTime)
    );
    assert!(meter.sample(100).is_err());
    Ok(())
}
