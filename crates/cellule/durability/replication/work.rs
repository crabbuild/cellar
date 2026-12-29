// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Node-local, non-queuing byte admission. A lease can grow as a spool
//! grows. Only its last physical owner refunds it, even after cancellation.
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct Usage {
    bytes: u64,
    peak: u64,
    jobs: u64,
    peak_jobs: u64,
}

pub(crate) struct Pool {
    limit: u64,
    usage: Mutex<Usage>,
}

pub(crate) struct Lease {
    pool: Arc<Pool>,
    bytes: Mutex<u64>,
}

impl Pool {
    pub(crate) fn new(limit: u64) -> Arc<Self> {
        Arc::new(Self {
            limit,
            usage: Mutex::default(),
        })
    }

    pub(crate) fn reserve(self: &Arc<Self>, bytes: u64) -> Option<Arc<Lease>> {
        let mut used = self.usage.lock().unwrap();
        if bytes > self.limit - used.bytes {
            return None;
        }
        used.jobs += 1;
        used.peak_jobs = used.peak_jobs.max(used.jobs);
        used.bytes += bytes;
        used.peak = used.peak.max(used.bytes);
        Some(Arc::new(Lease {
            pool: self.clone(),
            bytes: Mutex::new(bytes),
        }))
    }

    pub(crate) fn sample(&self) -> serde_json::Value {
        let used = self.usage.lock().unwrap();
        serde_json::json!({"limit": self.limit, "bytes": used.bytes, "peak": used.peak, "jobs":used.jobs, "peak_jobs":used.peak_jobs})
    }
}

impl Lease {
    pub(crate) fn grow(&self, bytes: u64) -> bool {
        let mut used = self.pool.usage.lock().unwrap();
        if bytes > self.pool.limit - used.bytes {
            return false;
        }
        used.bytes += bytes;
        used.peak = used.peak.max(used.bytes);
        *self.bytes.lock().unwrap() += bytes;
        true
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut used = self.pool.usage.lock().unwrap();
        used.bytes -= *self.bytes.get_mut().unwrap();
        used.jobs -= 1;
    }
}
