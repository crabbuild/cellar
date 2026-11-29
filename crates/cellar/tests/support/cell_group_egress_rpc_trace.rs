// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Diagnostic only: capture existing proof phases without terminal I/O in calls.
use super::*;
use std::io::{self, Write};

const MAX_TRACE_BYTES: usize = 8 * 1024 * 1024;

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
        .with_env_filter("cellar::raft::binding=debug,cellar::raft::group_archive=debug")
        .with_writer(move || writer.clone())
        .try_init()
        .map_err(|error| anyhow::anyhow!("install proof diagnostic subscriber: {error}"))?;
    // The original ordered cohort, requests and five-second budgets are used.
    // Store-per-operation logging remains disabled to avoid perturbing I/O.
    let result = super::qualify(real_rustfs).await;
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
