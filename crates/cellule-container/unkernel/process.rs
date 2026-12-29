// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
use super::{Config, Runtime};
use crate::Operation;
use anyhow::{Context as _, Result};
use serde_json::Value;
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc,
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

enum Driver {
    #[cfg(feature = "unkernel")]
    Node(super::node::Node),
    #[cfg(feature = "unkernel-wasmtime")]
    Wasmtime(Box<super::wasm::Guest>),
}

pub(super) struct Run {
    pub id: String,
    driver: Driver,
    stop: CancellationToken,
    exit: watch::Receiver<Option<i64>>,
    ready: AtomicBool,
    next: AtomicU64,
}

impl Drop for Run {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

impl Run {
    pub async fn spawn(
        config: &Config,
        id: String,
        #[cfg(feature = "unkernel-wasmtime")] scope: &str,
        #[cfg(feature = "unkernel-wasmtime")] boot: super::wasm::Boot,
    ) -> Result<Arc<Self>> {
        let (exit, observed) = watch::channel(None);
        let stop = CancellationToken::new();
        let driver = match &config.runtime {
            #[cfg(feature = "unkernel")]
            Runtime::Node { node, package } => Driver::Node(
                super::node::Node::spawn(config, node, package, stop.clone(), exit).await?,
            ),
            #[cfg(feature = "unkernel-wasmtime")]
            Runtime::Wasmtime(image) => Driver::Wasmtime(Box::new(super::wasm::Guest::boot(
                config,
                image.clone(),
                config.account(scope),
                boot,
                stop.clone(),
                exit,
            )?)),
        };
        Ok(Arc::new(Self {
            id,
            driver,
            stop,
            exit: observed,
            ready: AtomicBool::new(false),
            next: AtomicU64::new(1),
        }))
    }

    #[cfg(feature = "unkernel-wasmtime")]
    pub(super) fn wasm(&self) -> Result<&super::wasm::Guest> {
        match &self.driver {
            Driver::Wasmtime(guest) => Ok(guest),
            #[cfg(feature = "unkernel")]
            Driver::Node(_) => anyhow::bail!("HTTP jobs require Wasmtime"),
        }
    }

    pub fn live(&self) -> bool {
        self.exit.has_changed().is_ok() && self.exit.borrow().is_none()
    }

    pub fn running(&self) -> bool {
        self.ready.load(Ordering::Acquire) && !self.stop.is_cancelled() && self.live()
    }

    pub async fn start(&self, input: Value) -> Result<()> {
        let guard = self.stop.clone().drop_guard();
        self.call(Operation::Start, 0, input, 0).await?;
        self.ready.store(true, Ordering::Release);
        guard.disarm();
        Ok(())
    }

    pub fn cancel(&self) {
        self.stop.cancel();
    }

    pub async fn stop(&self) -> Result<()> {
        self.cancel();
        self.wait().await.map(|_| ())
    }

    pub async fn wait(&self) -> Result<i64> {
        let mut exit = self.exit.clone();
        let code = *exit.wait_for(Option::is_some).await?;
        #[cfg(feature = "unkernel-wasmtime")]
        if let Ok(guest) = self.wasm() {
            guest.check_cpu()?;
        }
        code.filter(|value| *value >= 0)
            .context("unkernel guest lost")
    }

    pub fn retire(&self, session: u64) {
        if self.running() {
            match &self.driver {
                #[cfg(feature = "unkernel")]
                Driver::Node(node) => node.retire(session),
                #[cfg(feature = "unkernel-wasmtime")]
                Driver::Wasmtime(guest) => guest.retire(session),
            }
        }
    }

    pub async fn call(
        &self,
        op: Operation,
        session: u64,
        input: Value,
        limit: usize,
    ) -> Result<Value> {
        let id = format!("{}-{}", self.id, self.next.fetch_add(1, Ordering::Relaxed));
        let observation = matches!(
            op,
            Operation::WaitExec | Operation::ReadStdout | Operation::ReadStderr
        );
        let guard = (!observation).then(|| self.stop.clone().drop_guard());
        let result = match &self.driver {
            #[cfg(feature = "unkernel")]
            Driver::Node(node) => node.call(id, op.name(), session, input, limit).await,
            #[cfg(feature = "unkernel-wasmtime")]
            Driver::Wasmtime(guest) => guest.call(id, op, session, input, limit).await,
        };
        if let Some(guard) = guard {
            guard.disarm();
        }
        #[cfg(feature = "unkernel-wasmtime")]
        if let Ok(guest) = self.wasm() {
            guest.check_cpu()?;
        }
        result.with_context(|| format!("unkernel failed to execute {}", op.name()))
    }
}
