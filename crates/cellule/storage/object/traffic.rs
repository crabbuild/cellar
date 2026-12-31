// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Per-catalog adapter counters. No object keys, node IDs or credentials.
use crate::asyncrt::DomainToken;
use parking_lot::Mutex;
use std::sync::Arc;

/// Totals for calls submitted to the object-store adapter. SDK retries
/// and HTTP framing require separate provider-side accounting.
#[derive(Clone, Copy, Debug, Default, serde::Serialize)]
pub struct ObjectTraffic {
    pub gets: u64,
    pub historical_gets: u64,
    pub heads: u64,
    pub lists: u64,
    pub puts: u64,
    pub conditional_puts: u64,
    pub conflicts: u64,
    pub failures: u64,
    pub cancelled: u64,
    pub attempted_write_bytes: u64,
    pub read_bytes: u64,
    pub elapsed_us: u64,
    pub slowest_us: u64,
}

/// Counters since the catalog was opened, shared with its owned clients.
#[derive(Clone, Copy, Debug, Default, serde::Serialize)]
pub struct CatalogTraffic {
    pub individual: ObjectTraffic,
    pub batches: ObjectTraffic,
    pub authority: ObjectTraffic,
}

pub(super) enum Operation {
    Get(bool),
    Head,
    List,
    Put(usize, bool),
}

pub(super) struct Meter {
    // Keep the execution domain's service graph outside Bucket's type.
    now: Box<dyn Fn() -> Option<u64> + Send + Sync>,
    totals: Mutex<CatalogTraffic>,
}

impl Meter {
    pub(super) fn new(domain: DomainToken) -> Arc<Self> {
        Arc::new(Self {
            now: Box::new(move || domain.mono_us().ok()),
            totals: Mutex::default(),
        })
    }

    pub(super) fn snapshot(&self) -> CatalogTraffic {
        *self.totals.lock()
    }
}

#[derive(Clone, Copy)]
enum Group {
    Individual,
    Batches,
    Authority,
}

impl Group {
    fn select(self, all: &mut CatalogTraffic) -> &mut ObjectTraffic {
        match self {
            Self::Individual => &mut all.individual,
            Self::Batches => &mut all.batches,
            Self::Authority => &mut all.authority,
        }
    }
}

pub(super) struct Attempt<'a> {
    meter: Option<&'a Meter>,
    group: Group,
    start: Option<u64>,
    done: bool,
    failed: bool,
    conflict: bool,
    bytes: u64,
}

impl<'a> Attempt<'a> {
    pub(super) fn new(meter: Option<&'a Meter>, key: &str, op: Operation) -> Self {
        let group = match key.rsplit_once("/fleet/").map(|(_, tail)| tail) {
            Some(tail) if tail.starts_with("availability/") => Group::Individual,
            Some(tail) if tail.starts_with("availability-batches/") => Group::Batches,
            _ => Group::Authority,
        };
        if let Some(m) = meter {
            let mut totals = m.totals.lock();
            let counter = group.select(&mut totals);
            match op {
                Operation::Get(history) => {
                    counter.gets += 1;
                    counter.historical_gets += u64::from(history);
                }
                Operation::Put(size, conditional) => {
                    counter.puts += 1;
                    counter.conditional_puts += u64::from(conditional);
                    counter.attempted_write_bytes =
                        counter.attempted_write_bytes.saturating_add(size as u64);
                }
                Operation::Head => counter.heads += 1,
                Operation::List => counter.lists += 1,
            }
        }
        Self {
            meter,
            group,
            start: meter.and_then(|m| (m.now)()),
            done: false,
            failed: false,
            conflict: false,
            bytes: 0,
        }
    }

    pub(super) fn finish<T>(&mut self, result: &anyhow::Result<T>) {
        self.done = true;
        self.failed = result.is_err();
    }

    pub(super) fn read(&mut self, bytes: usize) {
        self.bytes = self.bytes.saturating_add(bytes as u64);
    }

    pub(super) fn conflict(&mut self) {
        self.conflict = true;
    }
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        let Some(meter) = self.meter else { return };
        let elapsed = self
            .start
            .zip((meter.now)())
            .map_or(0, |(a, b)| b.saturating_sub(a));
        let mut totals = meter.totals.lock();
        let row = self.group.select(&mut totals);
        row.cancelled += u64::from(!self.done);
        row.failures += u64::from(self.failed);
        row.conflicts += u64::from(self.conflict);
        row.read_bytes = row.read_bytes.saturating_add(self.bytes);
        row.elapsed_us = row.elapsed_us.saturating_add(elapsed);
        row.slowest_us = row.slowest_us.max(elapsed);
    }
}

#[test]
fn meters_distinguish_contention_from_failure_and_cancellation() {
    let meter = Meter {
        now: Box::new(|| Some(10)),
        totals: Mutex::default(),
    };
    let submit = |key, op| Attempt::new(Some(&meter), key, op);
    {
        let mut put = submit("root/fleet/availability/node", Operation::Put(35, true));
        put.conflict();
        put.finish(&Ok(()));
        let mut history = submit(
            "root/fleet/availability-batches/shard",
            Operation::Get(true),
        );
        history.read(99);
        history.finish(&Err::<(), _>(anyhow::anyhow!("truncated")));
        let _cancelled = submit("root/fleet/head", Operation::Get(false));
    }
    let totals = meter.snapshot();
    let individual = totals.individual;
    assert_eq!(
        (
            individual.conditional_puts,
            individual.conflicts,
            individual.failures
        ),
        (1, 1, 0)
    );
    assert_eq!(individual.attempted_write_bytes, 35);
    let batch = totals.batches;
    assert_eq!(
        (batch.gets, batch.historical_gets, batch.read_bytes),
        (1, 1, 99)
    );
    assert_eq!((batch.failures, batch.cancelled), (1, 0));
    assert_eq!((totals.authority.gets, totals.authority.cancelled), (1, 1));
}
