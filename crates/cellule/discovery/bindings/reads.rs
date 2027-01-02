// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Only raw bounded reads can be shared. A generation owns its queues.
//! All callers parse, verify and enforce their own deadlines independently.
use super::*;
use crate::discovery::routing::{FleetAssignmentTraffic, ServiceRouting};
use futures_util::{
    future::{BoxFuture, Shared, WeakShared},
    FutureExt,
};
use parking_lot::Mutex;

#[derive(Clone, Copy, Eq, PartialEq, Ord, PartialOrd)]
pub(super) enum Phase {
    Selection,
    BeforeDial,
    Challenge,
    Confirmation,
    Admission,
}

type Object = Option<(bytes::Bytes, String)>;
type Work = BoxFuture<'static, Result<Object, Arc<dyn std::error::Error + Send + Sync>>>;
type Key = (Phase, Pin, String);
type Pending = Arc<Mutex<BTreeMap<Key, WeakShared<Work>>>>;

pub(super) struct Pool {
    pub(super) policy: ServiceRouting,
    pending: Pending,
}

impl Pool {
    pub(super) fn new(policy: ServiceRouting) -> Self {
        Self {
            policy,
            pending: Default::default(),
        }
    }

    fn join(&self, bucket: &Bucket, key: Key, collect: bool) -> Option<Shared<Work>> {
        let mut queue = self.pending.lock();
        if let Some(work) = queue.get(&key).and_then(WeakShared::upgrade) {
            if work.strong_count()? > 64 {
                return None;
            }
            self.policy.traffic.lock().shared_waiters += 1;
            return Some(work);
        }
        if queue.len() >= 256 {
            queue.retain(|_, batch| batch.upgrade().is_some());
            if queue.len() >= 256 {
                return None;
            }
        }
        let pending = self.pending.clone();
        let traffic = self.policy.traffic.clone();
        let bucket = bucket.clone();
        let batch = key.clone();
        // A weak queue leaves cancellation with the waiters. Seal the
        // batch before submitting I/O, even if the first waiter cancelled.
        let work = async move {
            if collect {
                asyncrt::sleep(Duration::from_millis(1)).await;
            } else {
                // A single call never pays one timer per metadata object.
                tokio::task::yield_now().await;
            }
            pending.lock().remove(&batch);
            measured(&bucket, &traffic, batch.0, &batch.2)
                .await
                .map_err(|error| {
                    Arc::<dyn std::error::Error + Send + Sync>::from(error.into_boxed_dyn_error())
                })
        }
        .boxed()
        .shared();
        queue.insert(key, work.downgrade()?);
        Some(work)
    }
}

#[derive(Clone, Copy)]
pub(super) struct Read<'a> {
    pub(super) bucket: &'a Bucket,
    group: Option<(&'a Pool, Phase, Pin, bool)>,
}

impl<'a> From<&'a Bucket> for Read<'a> {
    fn from(bucket: &'a Bucket) -> Self {
        Self {
            bucket,
            group: None,
        }
    }
}

impl Directory {
    pub(super) fn reader(&self, phase: Phase, scope: Pin) -> Read<'_> {
        self.phase_reader(phase, scope, &self.calls)
    }

    pub(super) fn phase_reader(&self, phase: Phase, scope: Pin, slots: &Semaphore) -> Read<'_> {
        let collect = slots.available_permits() + 1 < self.limit;
        Read {
            bucket: &self.bucket,
            group: Some((&self.reads, phase, scope, collect)),
        }
    }
}

impl Read<'_> {
    pub(super) async fn get(self, key: &str) -> Result<Object> {
        let Some((pool, phase, scope, collect)) = self.group else {
            return self.bucket.get_bounded(key, authority::BYTES).await;
        };
        if pool.policy.coalesce {
            if let Some(work) = pool.join(self.bucket, (phase, scope, key.to_owned()), collect) {
                return work.await.map_err(anyhow::Error::from);
            }
        }
        measured(self.bucket, &pool.policy.traffic, phase, key).await
    }
}

struct Attempt<'a> {
    traffic: &'a Mutex<FleetAssignmentTraffic>,
    start: std::time::Instant,
    done: bool,
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        let mut counters = self.traffic.lock();
        counters.elapsed_us += self.start.elapsed().as_micros() as u64;
        counters.cancelled_gets += u64::from(!self.done);
    }
}

async fn measured(
    bucket: &Bucket,
    traffic: &Mutex<FleetAssignmentTraffic>,
    phase: Phase,
    key: &str,
) -> Result<Object> {
    let mut attempt = Attempt {
        traffic,
        start: asyncrt::instant(),
        done: false,
    };
    {
        let mut counters = traffic.lock();
        if phase == Phase::Selection {
            counters.selection_gets += 1;
        } else if key.starts_with("nodes/") {
            counters.lease_gets += 1;
        } else {
            counters.publication_gets += 1;
        }
    }
    let result = bucket.get_bounded(key, authority::BYTES).await;
    attempt.done = true;
    match &result {
        Ok(Some((bytes, _))) => traffic.lock().read_bytes += bytes.len() as u64,
        Ok(None) => {}
        Err(_) => traffic.lock().failed_gets += 1,
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn waiters_share_only_until_sealed_and_cancel_without_owning_work() -> Result<()> {
        let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        let result = domain
            .run(async {
                let root = tempfile::tempdir()?;
                let bucket = Bucket::open_dev(&root.path().join("reads.sqlite"))?;
                let pool = Pool::new(ServiceRouting::default().coalesce_fleet_reads(true));
                let read = |phase, scope| {
                    pool.join(&bucket, (phase, scope, "key".into()), false)
                        .unwrap()
                };
                let scope = [1; 32];
                let first = read(Phase::Challenge, scope);
                let waiter = read(Phase::Challenge, scope);
                assert!(first.ptr_eq(&waiter));
                assert!(!first.ptr_eq(&read(Phase::Admission, scope)));
                assert!(!first.ptr_eq(&read(Phase::Challenge, [2; 32])));
                drop(first);
                let retained = waiter.clone();
                assert!(waiter.await.unwrap().is_none());
                bucket.put("key", bytes::Bytes::from_static(b"new")).await?;
                let late = read(Phase::Challenge, scope);
                assert!(!late.ptr_eq(&retained));
                assert_eq!(late.await.unwrap().unwrap().0.as_ref(), b"new");
                assert!(retained.await.unwrap().is_none());
                let cancelled = read(Phase::BeforeDial, scope);
                let weak = cancelled.downgrade().unwrap();
                drop(cancelled);
                assert!(weak.upgrade().is_none());
                let stats = pool.policy.fleet_assignment_traffic();
                assert_eq!(stats.publication_gets, 2);
                assert_eq!(stats.shared_waiters, 1);
                Ok::<_, anyhow::Error>(())
            })
            .await;
        domain.shutdown().await;
        result?
    }
}
