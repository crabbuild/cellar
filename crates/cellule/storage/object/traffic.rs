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
    /// Subset of HEADs that checked one immutable version.
    pub historical_heads: u64,
    pub lists: u64,
    pub puts: u64,
    pub conditional_puts: u64,
    pub conflicts: u64,
    pub failures: u64,
    pub cancelled: u64,
    pub attempted_write_bytes: u64,
    /// Completed PUTs with a successful adapter response. A lost reply
    /// can leave a stored version outside this count.
    pub confirmed_puts: u64,
    pub confirmed_write_bytes: u64,
    /// Only definite conditional rejections count here. A cancellation
    /// or a storage error gives no proof that a version was not created.
    pub rejected_write_bytes: u64,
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
    /// A second breakdown of the same attempts. Do not add these counts to
    /// the object families above.
    pub activity: CatalogActivity,
}

/// Adapter work by the operation that submitted it. Unscoped work, including
/// independent spawned jobs, is counted as other. No endpoint or key labels.
#[derive(Clone, Copy, Debug, Default, serde::Serialize)]
pub struct CatalogActivity {
    pub client_resolve: ObjectTraffic,
    pub client_confirm: ObjectTraffic,
    pub server_admit: ObjectTraffic,
    pub managed_trust: ObjectTraffic,
    /// Authority work for managed and service Foca generation changes,
    /// including checks of the receipt for an uncertain previous commit.
    pub discovery_renewal: ObjectTraffic,
    pub heartbeat: ObjectTraffic,
    pub registration: ObjectTraffic,
    pub movement: ObjectTraffic,
    pub other: ObjectTraffic,
}

tokio::task_local! {
    static PURPOSE: CatalogPurpose;
}

#[derive(Clone, Copy, Default, Eq, PartialEq)]
pub(crate) enum CatalogPurpose {
    ClientResolve,
    ClientConfirm,
    ServerAdmit,
    ManagedTrust,
    DiscoveryRenewal,
    Heartbeat,
    Registration,
    Movement,
    #[default]
    Other,
}

impl CatalogPurpose {
    #[cfg(test)]
    pub(crate) fn is_managed_trust() -> bool {
        PURPOSE
            .try_with(|purpose| *purpose == Self::ManagedTrust)
            .unwrap_or(false)
    }

    /// Applies only while polling this future. The innermost scope owns
    /// the attempt even when another waiter polls or cancels the future.
    pub(crate) fn during<F: std::future::Future>(
        self,
        work: F,
    ) -> impl std::future::Future<Output = F::Output> {
        PURPOSE.scope(self, work)
    }
}

pub(super) enum Operation {
    Get(bool),
    Head(bool),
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

impl CatalogTraffic {
    fn counters(&mut self, group: Group, purpose: CatalogPurpose) -> [&mut ObjectTraffic; 2] {
        let family = match group {
            Group::Individual => &mut self.individual,
            Group::Batches => &mut self.batches,
            Group::Authority => &mut self.authority,
        };
        let activity = match purpose {
            CatalogPurpose::ClientResolve => &mut self.activity.client_resolve,
            CatalogPurpose::ClientConfirm => &mut self.activity.client_confirm,
            CatalogPurpose::ServerAdmit => &mut self.activity.server_admit,
            CatalogPurpose::ManagedTrust => &mut self.activity.managed_trust,
            CatalogPurpose::DiscoveryRenewal => &mut self.activity.discovery_renewal,
            CatalogPurpose::Heartbeat => &mut self.activity.heartbeat,
            CatalogPurpose::Registration => &mut self.activity.registration,
            CatalogPurpose::Movement => &mut self.activity.movement,
            CatalogPurpose::Other => &mut self.activity.other,
        };
        [family, activity]
    }
}

pub(super) struct Attempt<'a> {
    meter: Option<&'a Meter>,
    group: Group,
    purpose: CatalogPurpose,
    start: Option<u64>,
    done: bool,
    failed: bool,
    conflict: bool,
    write_bytes: Option<u64>,
    bytes: u64,
}

impl<'a> Attempt<'a> {
    pub(super) fn new(meter: Option<&'a Meter>, key: &str, op: Operation) -> Self {
        let group = match key.rsplit_once("/fleet/").map(|(_, tail)| tail) {
            Some(tail) if tail.starts_with("availability/") => Group::Individual,
            Some(tail) if tail.starts_with("availability-batches/") => Group::Batches,
            _ => Group::Authority,
        };
        let mut purpose = CatalogPurpose::Other;
        if let Some(m) = meter {
            purpose = PURPOSE.try_with(|p| *p).unwrap_or_default();
            let mut totals = m.totals.lock();
            for counter in totals.counters(group, purpose) {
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
                    Operation::Head(history) => {
                        counter.heads += 1;
                        counter.historical_heads += u64::from(history);
                    }
                    Operation::List => counter.lists += 1,
                }
            }
        }
        Self {
            meter,
            group,
            purpose,
            start: meter.and_then(|m| (m.now)()),
            done: false,
            failed: false,
            conflict: false,
            write_bytes: match op {
                Operation::Put(size, _) => Some(size as u64),
                _ => None,
            },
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
        for row in totals.counters(self.group, self.purpose) {
            row.cancelled += u64::from(!self.done);
            row.failures += u64::from(self.failed);
            row.conflicts += u64::from(self.conflict);
            if let Some(bytes) = self.write_bytes {
                if self.conflict {
                    row.rejected_write_bytes = row.rejected_write_bytes.saturating_add(bytes);
                } else if self.done && !self.failed {
                    row.confirmed_puts += 1;
                    row.confirmed_write_bytes = row.confirmed_write_bytes.saturating_add(bytes);
                }
            }
            row.read_bytes = row.read_bytes.saturating_add(self.bytes);
            row.elapsed_us = row.elapsed_us.saturating_add(elapsed);
            row.slowest_us = row.slowest_us.max(elapsed);
        }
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
        let mut uncertain = submit(
            "root/fleet/availability-batches/shard",
            Operation::Put(27, true),
        );
        uncertain.finish(&Err::<(), _>(anyhow::anyhow!("lost reply")));
        let _pending = submit(
            "root/fleet/availability-batches/shard",
            Operation::Put(39, true),
        );
        let mut history = submit(
            "root/fleet/availability-batches/shard",
            Operation::Get(true),
        );
        history.read(99);
        for historical in [true, false] {
            submit(
                "root/fleet/availability-batches/shard",
                Operation::Head(historical),
            )
            .finish(&Ok(()));
        }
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
    assert_eq!(individual.rejected_write_bytes, 35);
    assert_eq!(individual.confirmed_puts, 0);
    let batch = totals.batches;
    assert_eq!((batch.heads, batch.historical_heads), (2, 1));
    assert_eq!(
        (batch.gets, batch.historical_gets, batch.read_bytes),
        (1, 1, 99)
    );
    assert_eq!((batch.failures, batch.cancelled), (2, 1));
    assert_eq!(batch.attempted_write_bytes, 66);
    assert_eq!((batch.confirmed_puts, batch.conflicts), (0, 0));
    assert_eq!(
        (batch.confirmed_write_bytes, batch.rejected_write_bytes),
        (0, 0)
    );
    assert_eq!((totals.authority.gets, totals.authority.cancelled), (1, 1));
}

#[tokio::test]
async fn rejected_heartbeat_keeps_attempt_cost_without_a_version() -> anyhow::Result<()> {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let directory = tempfile::tempdir()?;
    let result = domain
        .run(CatalogPurpose::Heartbeat.during(async {
            let bucket = super::Bucket::open_dev(&directory.path().join("heartbeat.sqlite"))?
                .metered(domain.services().domain_token().unwrap());
            let key = "root/fleet/availability-batches/shard";
            let original = bucket.put_cas(key, vec![1; 31], None).await?.unwrap();
            assert!(bucket
                .put_cas(key, vec![2; 17], Some(&original))
                .await?
                .is_some());
            assert!(bucket
                .put_cas(key, vec![3; 29], Some(&original))
                .await?
                .is_none());
            assert_eq!(bucket.get(key).await?.unwrap().0.as_ref(), &[2; 17]);
            let totals = bucket.traffic();
            for row in [totals.batches, totals.activity.heartbeat] {
                assert_eq!((row.puts, row.conditional_puts, row.conflicts), (3, 3, 1));
                assert_eq!((row.failures, row.cancelled), (0, 0));
                assert_eq!((row.confirmed_puts, row.confirmed_write_bytes), (2, 48));
                assert_eq!(
                    (row.attempted_write_bytes, row.rejected_write_bytes),
                    (77, 29)
                );
            }
            Ok::<_, anyhow::Error>(())
        }))
        .await?;
    domain.shutdown().await;
    result
}

#[test]
fn poll_scope_survives_nested_verification_and_cancellation_outside_the_task() {
    use futures_util::FutureExt;
    let meter = Meter {
        now: Box::new(|| Some(10)),
        totals: Mutex::default(),
    };
    let submit = || Attempt::new(Some(&meter), "root/fleet/head", Operation::Get(false));
    let attempt = CatalogPurpose::Movement
        .during(async {
            let confirm = CatalogPurpose::ClientConfirm
                .during(async { submit() })
                .await;
            let mut outer = submit();
            outer.finish(&Ok(()));
            confirm
        })
        .now_or_never()
        .unwrap();
    drop(attempt);
    drop(submit());
    let totals = meter.snapshot();
    assert_eq!((totals.authority.gets, totals.authority.cancelled), (3, 2));
    assert_eq!(totals.activity.client_confirm.gets, 1);
    assert_eq!(totals.activity.client_confirm.cancelled, 1);
    assert_eq!(totals.activity.movement.gets, 1);
    assert_eq!(totals.activity.movement.cancelled, 0);
    assert_eq!(totals.activity.other.cancelled, 1);
}
