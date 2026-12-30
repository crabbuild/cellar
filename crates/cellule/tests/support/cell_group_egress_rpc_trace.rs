// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Diagnostic only: capture existing proof phases without terminal I/O in calls.
use super::*;
use cellule::raft::hosting::{RaftCellsOperator, RaftPerformanceSnapshot};
use std::io::{self, Write};

const MAX_TRACE_BYTES: usize = 8 * 1024 * 1024;
static OBSERVE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

pub(super) fn before(
    cluster: &ManagedCluster,
    sequence: u64,
) -> Option<Vec<RaftPerformanceSnapshot>> {
    (OBSERVE.load(Ordering::Acquire) && matches!(sequence, 6 | 7)).then(|| {
        cluster
            .hosts
            .iter()
            .map(|host| RaftCellsOperator::new(host).performance())
            .collect()
    })
}

pub(super) fn after(
    cluster: &ManagedCluster,
    sequence: u64,
    before: Option<Vec<RaftPerformanceSnapshot>>,
) {
    let Some(before) = before else { return };
    for (node, (host, before)) in cluster.hosts.iter().zip(before).enumerate() {
        let after = RaftCellsOperator::new(host).performance();
        let valid = before.available
            && after.available
            && !before.saturated
            && !after.saturated
            && before.source == after.source
            && before.operations.len() == after.operations.len()
            && before
                .operations
                .iter()
                .zip(&after.operations)
                .all(|(a, b)| a.name == b.name);
        let operations = if valid {
            before.operations.iter().zip(&after.operations)
                .filter(|(a,b)| a.started != b.started || a.count != b.count || a.abandoned != b.abandoned)
                .map(|(a,b)| json!({"name":b.name,"started":b.started.saturating_sub(a.started),
                    "completed":b.count.saturating_sub(a.count),"sum_us":b.sum_us.saturating_sub(a.sum_us),
                    "failed":b.failed.saturating_sub(a.failed),"abandoned":b.abandoned.saturating_sub(a.abandoned),
                    "timing_unavailable":b.timing_unavailable.saturating_sub(a.timing_unavailable)}))
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        let counters = if valid {
            before
                .counters
                .iter()
                .zip(&after.counters)
                .filter(|(a, b)| a.name == b.name && a.value != b.value)
                .map(|(a, b)| json!({"name":b.name,"value":b.value.saturating_sub(a.value)}))
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        tracing::debug!(target: "cellule::raft::binding", phase = "request-observations", sequence, node,
            valid, observations = %json!({"operations":operations,"counters":counters}));
    }
}

#[derive(Default)]
struct Trace {
    bytes: Vec<u8>,
    discarded: usize,
}

#[derive(Clone)]
struct Writer(Arc<Mutex<Trace>>);

impl Write for Writer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let mut trace = self.0.lock().unwrap();
        if bytes.len() <= MAX_TRACE_BYTES - trace.bytes.len() {
            trace.bytes.extend_from_slice(bytes);
        } else {
            trace.discarded = trace.discarded.saturating_add(bytes.len());
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(crate) async fn qualify(real_rustfs: bool) -> Result<()> {
    let trace = Arc::new(Mutex::new(Trace::default()));
    let writer = Writer(trace.clone());
    tracing_subscriber::fmt()
        .with_ansi(false)
        .with_env_filter("cellule::raft::binding=debug,cellule::raft::group_archive=debug,cellule::raft::checkpoint=debug")
        .with_writer(move || writer.clone())
        .try_init()
        .map_err(|error| anyhow::anyhow!("install proof diagnostic subscriber: {error}"))?;
    OBSERVE.store(true, Ordering::Release);
    // The original ordered cohort, requests and five-second budgets are used.
    // Store-per-operation logging remains disabled to avoid perturbing I/O.
    let result = super::qualify(real_rustfs).await;
    OBSERVE.store(false, Ordering::Release);
    let (bytes, discarded) = {
        let mut trace = trace.lock().unwrap();
        (std::mem::take(&mut trace.bytes), trace.discarded)
    };
    eprintln!(
        "CG17_PROOF_TRACE_BEGIN bytes={} discarded={discarded}",
        bytes.len()
    );
    std::io::stderr().write_all(&bytes)?;
    eprintln!("CG17_PROOF_TRACE_END");
    result?;
    anyhow::ensure!(
        discarded == 0,
        "proof diagnostic exceeded its bounded buffer"
    );
    Ok(())
}
