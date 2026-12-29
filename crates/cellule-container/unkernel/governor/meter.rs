// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Each Linux scheduler is pinned to one blocking worker. Account its CPU
//! clock rather than wall time so host scheduling and blocking I/O are free.
use super::{Account, Lease, ResourceLimit};
use anyhow::{ensure, Result};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use std::time::{Duration, Instant};

#[cfg(unix)]
pub(super) fn now() -> Result<u64> {
    let mut t = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: t is writable for the entire call and clock_gettime retains no pointer.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut t) };
    ensure!(rc == 0, "thread CPU clock unavailable");
    Ok(u64::try_from(t.tv_sec)?
        .saturating_mul(1_000_000_000)
        .saturating_add(u64::try_from(t.tv_nsec)?))
}

#[cfg(not(unix))]
pub(super) fn now() -> Result<u64> {
    anyhow::bail!("thread CPU clock unavailable")
}

// Keep fractional CPU nanoseconds so frequent small samples do not lose
// refill credit to rounding. A late sample cannot turn the clock backwards.
pub(super) struct Bucket {
    at: Instant,
    credit: u128,
}

impl Bucket {
    fn consume(slot: &mut Option<Self>, rate: Duration, at: Instant, nanos: u64) -> bool {
        const SECOND: u128 = 1_000_000_000;
        let rate = rate.as_nanos();
        let capacity = rate * SECOND;
        let bucket = slot.get_or_insert(Self {
            at,
            credit: capacity,
        });
        let elapsed = at
            .saturating_duration_since(bucket.at)
            .min(Duration::from_secs(1));
        bucket.at = bucket.at.max(at);
        let available = (bucket.credit + elapsed.as_nanos() * rate).min(capacity);
        let cost = u128::from(nanos) * SECOND;
        bucket.credit = available.saturating_sub(cost);
        cost <= available
    }
}

// Shared by every vCPU in one guest. The signal remains readable by Run
// after the worker has exited, without retaining the admission lease.
pub(in crate::unkernel) struct Cpu {
    remaining: AtomicU64,
}

impl Cpu {
    pub(in crate::unkernel) fn new(lease: &Lease) -> Option<Arc<Self>> {
        let limits = lease.account.host.limits;
        limits.cpu.or(limits.rate)?;
        Some(Arc::new(Self {
            remaining: AtomicU64::new(limits.cpu.map_or(u64::MAX, |d| d.as_nanos() as u64)),
        }))
    }

    pub(in crate::unkernel) fn check(&self) -> Result<()> {
        ensure!(
            self.remaining.load(Ordering::Acquire) != 0,
            ResourceLimit::CpuTime
        );
        Ok(())
    }

    pub(in crate::unkernel) fn debit(&self, elapsed: u64, account: &Account) -> bool {
        let rate = account.host.limits.rate;
        let at = rate.map(|_| cellule::asyncrt::instant());
        // The provider lock serializes charges from every scheduler. Only
        // terminal status needs to be readable without it by the async client.
        let mut state = account.host.state.lock().unwrap();
        let prior = self.remaining.load(Ordering::Acquire);
        if prior == 0 {
            return false;
        }
        state.usage.sampled_cpu_ns = state.usage.sampled_cpu_ns.saturating_add(elapsed);
        let fits = rate
            .zip(at)
            .is_none_or(|(rate, at)| Bucket::consume(&mut state.bucket, rate, at, elapsed));
        let left = if fits {
            prior.saturating_sub(elapsed)
        } else {
            0
        };
        self.remaining.store(left, Ordering::Release);
        if left == 0 {
            state.usage.cpu_interruptions = state.usage.cpu_interruptions.saturating_add(1);
            account.host.report(state.usage);
        }
        left > 0
    }
}

#[derive(Default)]
pub(in crate::unkernel) struct Worker {
    pub(in crate::unkernel) lease: Option<Arc<Lease>>,
    cpu: Option<Arc<Cpu>>,
    last: Option<u64>,
}

impl Worker {
    pub(in crate::unkernel) fn new(lease: Option<Arc<Lease>>, cpu: Option<Arc<Cpu>>) -> Self {
        Self {
            lease,
            cpu,
            last: None,
        }
    }

    pub(in crate::unkernel) fn secondary(&self) -> Self {
        Self::new(self.lease.clone(), self.cpu.clone())
    }

    pub(in crate::unkernel) fn sample(&mut self) -> bool {
        let (Some(cpu), Some(lease)) = (&self.cpu, &self.lease) else {
            return true;
        };
        let Ok(current) = now() else {
            return cpu.debit(u64::MAX, &lease.account);
        };
        let elapsed = self
            .last
            .replace(current)
            .map_or(0, |last| current.checked_sub(last).unwrap_or(u64::MAX));
        cpu.debit(elapsed, &lease.account)
    }
}

#[cfg(all(test, unix))]
#[test]
fn workers_share_one_budget_and_interrupt_once() -> Result<()> {
    use super::{Governor, RuntimeLimits};
    let limits = RuntimeLimits::default().cpu_time_per_guest(std::time::Duration::from_nanos(10));
    let account = Account {
        host: Arc::new(Governor::new(limits)?),
        scope: "cell".into(),
    };
    let lease = account.clone().admit(96, 2)?;
    let cpu = Cpu::new(&lease).unwrap();
    let other = cpu.clone();
    assert!(cpu.debit(6, &account));
    assert!(!other.debit(4, &account));
    assert!(!cpu.debit(1, &account));
    assert!(cpu.check().unwrap_err().is::<ResourceLimit>());
    assert_eq!(
        account.host.state.lock().unwrap().usage.cpu_interruptions,
        1
    );
    Ok(())
}

#[test]
#[allow(clippy::disallowed_methods)] // Fixed epoch for deterministic samples.
fn cpu_credit_is_shared_and_refills_at_the_configured_rate() {
    let origin = Instant::now();
    let mut bucket = None;
    let mut sample = |ms, used| {
        Bucket::consume(
            &mut bucket,
            Duration::from_millis(500),
            origin + Duration::from_millis(ms),
            used,
        )
    };
    assert!(sample(0, 400_000_000));
    assert!(!sample(0, 100_000_001));
    assert!(sample(100, 50_000_000));
    assert!(!sample(50, 1));
    assert!(!sample(100, 1));
    assert!(sample(5000, 500_000_000));
    assert!(!sample(5000, 1));
}
