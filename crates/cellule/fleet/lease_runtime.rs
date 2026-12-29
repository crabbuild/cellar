// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A dedicated thread for node-lease storage requests.
//!
//! A renewal must return within part of the lease TTL even when every host
//! worker is busy. A pooled storage connection is driven by the runtime that
//! opened it, so a request polled elsewhere still waits for that runtime.
//! Running every request on this lease pool's own runtime, from the first,
//! keeps both the polling and the connections off the host and core workers.

/// The name of the thread that drives a node's lease storage requests.
pub(crate) const THREAD_NAME: &str = "cellule-lease";

/// One current-thread runtime on its own named thread. Work spawned here
/// belongs to the node's execution domain, which joins it at shutdown; the
/// node drops this runtime only after that shutdown finishes.
pub(crate) struct LeaseRuntime {
    handle: tokio::runtime::Handle,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl LeaseRuntime {
    pub(crate) fn start() -> std::io::Result<Self> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let handle = runtime.handle().clone();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let thread = std::thread::Builder::new()
            .name(THREAD_NAME.into())
            .spawn(move || {
                // Spawned requests run while this thread waits for its stop.
                // Dropping the runtime afterwards closes the pool's idle
                // connections, whose drivers live here.
                let _ = runtime.block_on(stopped);
            })?;
        Ok(Self {
            handle,
            stop: Some(stop),
            thread: Some(thread),
        })
    }

    pub(crate) fn handle(&self) -> &tokio::runtime::Handle {
        &self.handle
    }
}

impl Drop for LeaseRuntime {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(thread) = self.thread.take() {
            // The domain joined its requests first, so the thread only drops
            // the runtime and its idle connections before it exits.
            let _ = thread.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    #[allow(clippy::disallowed_methods)]
    fn spawned_work_runs_on_the_named_thread_until_dropped() {
        let runtime = LeaseRuntime::start().expect("lease runtime");
        let (sent, received) = std::sync::mpsc::channel();
        runtime.handle().spawn(async move {
            let _ = sent.send(std::thread::current().name().map(str::to_owned));
        });
        let name = received
            .recv_timeout(Duration::from_secs(5))
            .expect("lease work ran");
        assert_eq!(name.as_deref(), Some(THREAD_NAME));
        // Pending work does not keep the thread alive past the node's stop.
        runtime.handle().spawn(std::future::pending::<()>());
        drop(runtime);
    }
}
