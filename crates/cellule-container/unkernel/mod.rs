// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Show the guide for either backend. Its Rust example uses the Wasmtime API.
#![cfg_attr(
    any(not(doctest), feature = "unkernel-wasmtime"),
    doc = include_str!("../unkernel.md")
)]
#[cfg(feature = "unkernel-wasmtime")]
mod command;
#[cfg(feature = "unkernel-component")]
pub mod component;
#[cfg(feature = "unkernel-wasmtime")]
pub use command::{CommandTimeout, OutputChunk};
mod durable;
#[cfg(feature = "unkernel-wasmtime")]
mod gateway;
#[cfg(feature = "unkernel-wasmtime")]
pub use gateway::{Gateway, NetworkStats};
#[cfg(feature = "unkernel-wasmtime")]
mod governor;
#[cfg(feature = "unkernel-wasmtime")]
pub use governor::{ResourceLimit, ResourceUsage, RuntimeLimits};
#[cfg(feature = "unkernel-wasmtime")]
mod wasi;
#[cfg(feature = "unkernel-wasmtime")]
pub use wasi::WasiRuntime;
mod job;
#[cfg(feature = "unkernel-wasmtime")]
mod kwsnap;
#[cfg(feature = "unkernel-wasmtime")]
mod network;
#[cfg(feature = "unkernel-wasmtime")]
pub use network::{EthernetPort, Network};
#[cfg(feature = "unkernel")]
mod node;
#[cfg(feature = "unkernel-wasmtime")]
mod portable;
mod process;
#[cfg(feature = "unkernel-wasmtime")]
mod template;
#[cfg(feature = "unkernel-wasmtime")]
pub use template::Template;
#[cfg(feature = "unkernel-wasmtime")]
mod template_memory;
#[cfg(feature = "unkernel-wasmtime")]
pub use template_memory::TemplateMemoryLimit;
#[cfg(feature = "unkernel-wasmtime")]
mod share_rows;
#[cfg(feature = "unkernel-wasmtime")]
mod shares;
#[cfg(feature = "unkernel-wasmtime")]
pub use shares::ShareLimits;
#[cfg(feature = "unkernel-wasmtime")]
mod volume;
#[cfg(feature = "unkernel-wasmtime")]
pub use volume::VolumeUsage;
#[cfg(feature = "unkernel-wasmtime")]
mod wasm;
#[cfg(feature = "unkernel-wasmtime")]
mod worker;
#[cfg(feature = "unkernel-wasmtime")]
mod workspace;
#[cfg(feature = "unkernel-wasmtime")]
pub use worker::IsolatedWorker;
#[cfg(feature = "unkernel-wasmtime")]
pub use workspace::{
    CheckpointPublication, CheckpointStats, GuestConsole, GuestProcess, GuestTcp, ManagedSession,
    Sandbox, SandboxManager, Terminal, WindowSize, Workspace, WorkspaceFenced,
};

use crate::{
    Environment, Fencing, Limits, Operation, Ownership, Provider, ProviderFuture, ProviderSession,
    Reconciliation, ReconciliationState, Validation,
};
use anyhow::{ensure, Context as _, Result};
use cellule::{asyncrt, sdk::Context};
pub use durable::JobState;
pub use job::Job;
use job::JobGuest;
#[cfg(feature = "unkernel-wasmtime")]
pub use job::Snapshot;
use process::Run;
use serde_json::{json, Value};
#[cfg(feature = "unkernel-wasmtime")]
use std::collections::BTreeMap;
#[cfg(feature = "unkernel")]
use std::path::PathBuf;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, Weak,
    },
    time::Duration,
};
#[cfg(feature = "unkernel-wasmtime")]
pub use wasm::{Distro, GuestJitStats, Image, WasiProgram};

enum Runtime {
    #[cfg(feature = "unkernel")]
    Node { node: PathBuf, package: PathBuf },
    #[cfg(feature = "unkernel-wasmtime")]
    Wasmtime(Arc<Image>),
}

#[cfg(feature = "unkernel-wasmtime")]
impl Runtime {
    fn image(&self) -> Option<&Image> {
        match self {
            Self::Wasmtime(image) => Some(image),
            #[cfg(feature = "unkernel")]
            Self::Node { .. } => None,
        }
    }
}

// Keep GET-only receipt digests stable. A POST grant is a distinct JSON object.
#[cfg(feature = "unkernel-wasmtime")]
#[derive(Clone, serde::Serialize)]
#[serde(untagged)]
enum Endpoint {
    Get(String),
    Post { url: String },
    Tcp { address: std::net::SocketAddr },
}

/// Host-only settings. Select a backend explicitly before serving requests.
pub struct Config {
    class: String,
    runtime: Runtime,
    #[cfg(feature = "unkernel-wasmtime")]
    routes: BTreeMap<String, Endpoint>,
    #[cfg(feature = "unkernel-wasmtime")]
    networks: BTreeMap<String, Network>,
    #[cfg(feature = "unkernel-wasmtime")]
    gateways: BTreeMap<String, gateway::Grant>,
    #[cfg(feature = "unkernel-wasmtime")]
    checkpoint_key: Option<[u8; 32]>,
    #[cfg(feature = "unkernel-wasmtime")]
    template_exchange: Option<String>,
    #[cfg(feature = "unkernel-wasmtime")]
    kwsnap: Option<(String, Option<[u8; 32]>)>,
    #[cfg(feature = "unkernel-wasmtime")]
    workspace_idle: Duration,
    #[cfg(feature = "unkernel-wasmtime")]
    interactive_console: bool,
    #[cfg(feature = "unkernel-wasmtime")]
    template_memory: Arc<template_memory::Budget>,
    #[cfg(feature = "unkernel-wasmtime")]
    governor: Option<Arc<governor::Governor>>,
    #[cfg(feature = "unkernel-wasmtime")]
    volume_mib: usize,
    #[cfg(feature = "unkernel-wasmtime")]
    volume_retained_bytes: Option<u64>,
    #[cfg(feature = "unkernel-wasmtime")]
    retention: Option<workspace::Retention>,
    memory_mib: u32,
    max_guests: usize,
    lifetime: Duration,
}

impl Config {
    /// Use an operator-controlled Node executable and installed package directory.
    #[cfg(feature = "unkernel")]
    pub fn new(
        class: impl Into<String>,
        node: impl Into<PathBuf>,
        package: impl Into<PathBuf>,
        ownership: Ownership,
    ) -> Result<Self> {
        let class = class.into();
        let node = node.into();
        let package = package.into();
        ensure!(
            node.is_absolute() && package.is_absolute(),
            "unkernel requires absolute host paths"
        );
        Self::configured(class, Runtime::Node { node, package }, ownership)
    }

    /// Run a compiled kernel in this process without a Node executable or SDK.
    #[cfg(feature = "unkernel-wasmtime")]
    pub fn wasmtime(
        class: impl Into<String>,
        image: Arc<Image>,
        ownership: Ownership,
    ) -> Result<Self> {
        let large_smp = image.virtual_cpus() > 8;
        let mut config = Self::configured(class.into(), Runtime::Wasmtime(image), ownership)?;
        // The pinned kernel needs a larger contiguous per-CPU allocation
        // during early boot for large profiles. Explicit limits still win.
        if large_smp {
            config.memory_mib = 256;
        }
        Ok(config)
    }

    fn configured(class: String, runtime: Runtime, ownership: Ownership) -> Result<Self> {
        ensure!(
            ownership == Ownership::LocalChecksAndExpiry,
            "unkernel cannot fence a former fleet owner"
        );
        ensure!(!class.is_empty(), "unkernel requires a class");
        Ok(Self {
            class,
            runtime,
            #[cfg(feature = "unkernel-wasmtime")]
            routes: BTreeMap::new(),
            #[cfg(feature = "unkernel-wasmtime")]
            networks: BTreeMap::new(),
            #[cfg(feature = "unkernel-wasmtime")]
            gateways: BTreeMap::new(),
            #[cfg(feature = "unkernel-wasmtime")]
            checkpoint_key: None,
            #[cfg(feature = "unkernel-wasmtime")]
            template_exchange: None,
            #[cfg(feature = "unkernel-wasmtime")]
            kwsnap: None,
            #[cfg(feature = "unkernel-wasmtime")]
            workspace_idle: Duration::from_secs(30),
            #[cfg(feature = "unkernel-wasmtime")]
            interactive_console: false,
            #[cfg(feature = "unkernel-wasmtime")]
            template_memory: Arc::new(template_memory::Budget::new(usize::MAX, usize::MAX)),
            #[cfg(feature = "unkernel-wasmtime")]
            governor: None,
            #[cfg(feature = "unkernel-wasmtime")]
            volume_mib: 8,
            #[cfg(feature = "unkernel-wasmtime")]
            volume_retained_bytes: None,
            #[cfg(feature = "unkernel-wasmtime")]
            retention: None,
            memory_mib: 96,
            max_guests: 4,
            lifetime: Duration::from_secs(600),
        })
    }

    /// Allow individual jobs to opt into a named private Ethernet segment.
    /// Jobs on the same segment can communicate across cells.
    #[cfg(feature = "unkernel-wasmtime")]
    pub fn allow_network(mut self, name: &str, network: Network) -> Result<Self> {
        ensure!(
            (1..=64).contains(&name.len())
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')),
            Validation
        );
        ensure!(
            self.networks.insert(name.into(), network).is_none(),
            Validation
        );
        Ok(self)
    }

    /// Permit a single request/response over TCP to a host-pinned IP and port.
    /// Jobs must separately request this grant. No DNS resolution or forwarding.
    #[cfg(feature = "unkernel-wasmtime")]
    pub fn allow_tcp(self, name: &str, address: std::net::SocketAddr) -> Result<Self> {
        ensure!(
            address.port() != 0 && !address.ip().is_unspecified() && !address.ip().is_multicast(),
            "invalid TCP destination"
        );
        self.add_route(name, Endpoint::Tcp { address })
    }

    /// Grant an exact HTTP(S) GET endpoint to Wasmtime jobs that explicitly
    /// request this alias. Configure only trusted destinations, never guest URLs.
    #[cfg(feature = "unkernel-wasmtime")]
    pub fn allow_get(self, name: &str, endpoint: &str) -> Result<Self> {
        self.grant(name, endpoint, Endpoint::Get)
    }

    /// Grant one binary POST per job to this exact host-controlled URL.
    #[cfg(feature = "unkernel-wasmtime")]
    pub fn allow_post(self, name: &str, endpoint: &str) -> Result<Self> {
        self.grant(name, endpoint, |url| Endpoint::Post { url })
    }

    #[cfg(feature = "unkernel-wasmtime")]
    fn grant(
        self,
        name: &str,
        endpoint: &str,
        route: impl FnOnce(String) -> Endpoint,
    ) -> Result<Self> {
        let url = url::Url::parse(endpoint)?;
        ensure!(
            matches!(url.scheme(), "http" | "https")
                && url.has_host()
                && url.username().is_empty()
                && url.password().is_none()
                && url.fragment().is_none()
                && endpoint.len() <= 8192,
            "invalid HTTP endpoint"
        );
        self.add_route(name, route(url.into()))
    }

    #[cfg(feature = "unkernel-wasmtime")]
    fn add_route(mut self, name: &str, endpoint: Endpoint) -> Result<Self> {
        ensure!(
            (1..=64).contains(&name.len())
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
            "invalid egress alias"
        );
        ensure!(
            self.routes.insert(name.to_owned(), endpoint).is_none(),
            "duplicate egress alias"
        );
        Ok(self)
    }

    /// Maximum materialized 4 KiB blocks per durable data disk, measured
    /// in MiB (1–32768). Defaults to 8. Larger quotas use private sparse
    /// scratch storage for writes and cache one immutable region at a time.
    #[cfg(feature = "unkernel-wasmtime")]
    pub fn volume_limit_mib(mut self, mib: usize) -> Result<Self> {
        ensure!((1..=wasm::MAX_VOLUME_MIB).contains(&mib), Validation);
        self.volume_mib = mib;
        Ok(self)
    }

    /// The memory setting sizes guest RAM only. Budget runtime overhead separately.
    pub fn limits(
        mut self,
        max_guests: usize,
        memory_mib: u32,
        lifetime: Duration,
    ) -> Result<Self> {
        ensure!(
            max_guests > 0
                && (64..=2048).contains(&memory_mib)
                && (Duration::from_secs(1)..=Duration::from_secs(3600)).contains(&lifetime),
            "invalid unkernel limits"
        );
        self.max_guests = max_guests;
        self.memory_mib = memory_mib;
        self.lifetime = lifetime;
        Ok(self)
    }
}

struct Slot {
    #[cfg(feature = "unkernel-wasmtime")]
    workspace: Option<String>,
    // Keep the domain allocation unique even after its last strong reference.
    _domain: Weak<dyn Send + Sync>,
    lifecycle: tokio::sync::Mutex<()>,
    run: Mutex<Option<Arc<Run>>>,
}

impl Slot {
    fn current(&self) -> Option<Arc<Run>> {
        self.run.lock().unwrap().clone()
    }
}

#[derive(Hash, PartialEq, Eq)]
struct Key {
    domain: usize,
    scope: String,
    epoch: u64,
    job: Option<u64>,
}

struct Host {
    config: Config,
    slots: Mutex<HashMap<Key, Arc<Slot>>>,
    processes: std::sync::atomic::AtomicUsize,
    next: AtomicU64,
}

impl Host {
    // Embedded boots and supervised children share the same admission lock.
    // A retiring child decrements the count only after it has been reaped.
    fn check_capacity(&self, slots: &mut HashMap<Key, Arc<Slot>>) -> Result<()> {
        slots.retain(|_, slot| {
            Arc::strong_count(slot) > 1 || slot.current().is_some_and(|r| r.live())
        });
        if slots.len() + self.processes.load(Ordering::Acquire) >= self.config.max_guests {
            #[cfg(feature = "unkernel-wasmtime")]
            if let Some(governor) = &self.config.governor {
                return Err(governor.guests_full().into());
            }
            return Err(Validation.into());
        }
        Ok(())
    }
}

/// A process-local provider. Share one instance across invocations of the configured class.
#[derive(Clone)]
pub struct Unkernel {
    host: Arc<Host>,
    job: Option<Arc<JobGuest>>,
}

impl Unkernel {
    pub fn new(config: Config) -> Self {
        Self {
            job: None,
            host: Arc::new(Host {
                config,
                slots: Mutex::default(),
                processes: Default::default(),
                next: AtomicU64::new(1),
            }),
        }
    }

    /// Number of unreaped guests, including boots and shutdowns.
    pub fn active_guests(&self) -> usize {
        self.host
            .slots
            .lock()
            .unwrap()
            .values()
            .filter(|s| s.current().is_some_and(|r| r.live()))
            .count()
            + self.host.processes.load(Ordering::Acquire)
    }
}

const MAX_BYTES: usize = 1024 * 1024;

impl Provider for Unkernel {
    fn name(&self) -> &str {
        "unkernel"
    }

    fn environment(&self) -> Environment {
        Environment::Linux
    }

    fn fencing(&self) -> Fencing {
        Fencing::LocalChecksAndExpiry
    }

    fn max_resources(&self) -> Option<usize> {
        Some(32)
    }

    fn max_body_bytes(&self) -> usize {
        MAX_BYTES
    }

    fn synchronous_running(&self) -> bool {
        true
    }

    fn queued_lifecycle(&self) -> bool {
        true
    }

    fn exec_pty(&self) -> bool {
        true
    }

    fn operations(&self) -> &[Operation] {
        use Operation::*;
        &[
            Running,
            Reconcile,
            Start,
            Monitor,
            Signal,
            Destroy,
            ExecOutput,
            ReadFile,
            WriteFile,
            StatFile,
            ListFiles,
            WaitPort,
            Fetch,
            FetchStream,
            Exec,
            ReadStdout,
            ReadStderr,
            WriteStdin,
            CloseStdin,
            WaitExec,
            KillExec,
            ExecInfo,
            ResizeExec,
            Release,
        ]
    }

    fn open(&self) -> Box<dyn ProviderSession> {
        Box::new(Session {
            host: self.host.clone(),
            job: self.job.clone(),
            id: self.host.next.fetch_add(1, Ordering::Relaxed),
            handles: Mutex::default(),
        })
    }
}

struct Session {
    job: Option<Arc<JobGuest>>,
    host: Arc<Host>,
    id: u64,
    handles: Mutex<Option<Weak<Run>>>,
}

impl Drop for Session {
    fn drop(&mut self) {
        if let Some(run) = self
            .handles
            .get_mut()
            .unwrap()
            .take()
            .and_then(|r| r.upgrade())
        {
            run.retire(self.id);
        }
    }
}

impl Session {
    fn key(&self, context: &Context) -> Result<Key> {
        let cell = context.identity().context(Validation)?;
        ensure!(cell.class == self.host.config.class, Validation);
        Ok(Key {
            domain: Arc::as_ptr(&asyncrt::services()) as usize,
            scope: cell.scope.clone(),
            epoch: cell.epoch,
            // A workspace keeps its private VM across events. Each event
            // still has its own Session and invocation authority.
            job: self
                .job
                .as_ref()
                .map(|job| *job.slot.get_or_init(|| self.id)),
        })
    }

    fn slot(&self, context: &Context, create: bool) -> Result<Option<Arc<Slot>>> {
        let key = self.key(context)?;
        let mut slots = self.host.slots.lock().unwrap();
        if !create || slots.contains_key(&key) {
            return Ok(slots.get(&key).cloned());
        }
        self.host.check_capacity(&mut slots)?;
        let domain = Arc::downgrade(&asyncrt::services());
        let slot = Arc::new(Slot {
            #[cfg(feature = "unkernel-wasmtime")]
            workspace: self.job.as_ref().and_then(|job| job.workspace.clone()),
            _domain: domain,
            lifecycle: Default::default(),
            run: Mutex::default(),
        });
        slots.insert(key, slot.clone());
        Ok(Some(slot))
    }

    async fn perform(
        &self,
        context: &Context,
        op: Operation,
        input: Value,
        limit: usize,
    ) -> Result<Value> {
        use Operation::*;
        self.preflight(context, op, &input)?;
        #[cfg(feature = "unkernel-wasmtime")]
        if op == Start {
            self.reclaim_idle(context).await?;
        }
        let slot = self.slot(context, op == Start)?;
        let current = slot.as_ref().and_then(|slot| slot.current());
        match op {
            Running => Ok(json!(current.is_some_and(|run| run.running()))),
            Reconcile => {
                let state = if current.is_some_and(|run| run.running()) {
                    ReconciliationState::Running
                } else {
                    ReconciliationState::Stopped
                };
                Ok(Reconciliation::value(state, None))
            }
            Monitor => Ok(json!(current.context(Validation)?.wait().await?)),
            Start | Destroy => {
                let Some(slot) = slot else {
                    return Ok(Value::Null);
                };
                let _control = slot.lifecycle.lock().await;
                context.container_provider_authority()?;
                if let Some(old) = slot.current().filter(|run| run.live()) {
                    old.stop().await?;
                }
                if op == Destroy {
                    return Ok(Value::Null);
                }
                context.container_provider_authority()?;
                let id = self.host.next.fetch_add(1, Ordering::Relaxed).to_string();
                let run = Run::spawn(
                    &self.host.config,
                    id,
                    #[cfg(feature = "unkernel-wasmtime")]
                    &context.identity().context(Validation)?.scope,
                    #[cfg(feature = "unkernel-wasmtime")]
                    self.job
                        .as_ref()
                        .map(|j| std::mem::take(&mut *j.boot.lock().unwrap()))
                        .unwrap_or_default(),
                )
                .await?;
                // Keep private jobs accounted for through cancellation and reaping,
                // even if authority is lost while the guest is starting.
                if let Some(job) = &self.job {
                    job.attach(run.clone())?;
                }
                *slot.run.lock().unwrap() = Some(run.clone());
                context
                    .container_provider_authority()
                    .inspect_err(|_| run.cancel())?;
                run.start(input).await?;
                Ok(json!(run.id))
            }
            _ => {
                let run = current.filter(|run| run.running()).context(Validation)?;
                if op == Exec {
                    *self.handles.lock().unwrap() = Some(Arc::downgrade(&run));
                }
                let value = run.call(op, self.id, input, limit).await?;
                if op == Fetch {
                    // Both port APIs return a complete response in the first frame.
                    crate::results::validate(FetchStream, &value, limit)?;
                }
                Ok(value)
            }
        }
    }
}

impl ProviderSession for Session {
    fn running_snapshot(&self, context: &Context) -> Result<bool> {
        Ok(self
            .slot(context, false)?
            .and_then(|s| s.current())
            .is_some_and(|r| r.running()))
    }

    fn preflight(&self, context: &Context, op: Operation, input: &Value) -> Result<()> {
        self.key(context)?;
        validate(op, input).context(Validation)
    }

    fn execute<'a>(
        &'a self,
        context: &'a Context,
        op: Operation,
        input: Value,
        limits: &'a Limits,
    ) -> ProviderFuture<'a> {
        Box::pin(self.perform(context, op, input, limits.max_body_bytes))
    }
}

fn validate(op: Operation, input: &Value) -> Result<()> {
    use Operation::*;
    let options = &input["options"];
    if matches!(op, Start | Exec | ExecOutput) {
        ensure!(
            serde_json::to_vec(options)?.len() <= 65536,
            "guest options too large"
        );
        if let Some(env) = options["env"].as_array() {
            for pair in env {
                ensure!(
                    pair[0]
                        .as_str()
                        .is_some_and(|s| !s.is_empty() && !s.contains(['=', '\0']))
                        && pair[1].as_str().is_some_and(|s| !s.contains('\0')),
                    "invalid guest environment"
                );
            }
        }
    }
    match op {
        Start => {
            crate::queued::validate(op, input)?;
            ensure!(
                options["enable_internet"] != true
                    && options["snapshot"].is_null()
                    && options["labels"].as_array().is_none_or(Vec::is_empty),
                "unsupported unkernel start options"
            );
            if let Some(args) = options["entrypoint"].as_array() {
                ensure!(
                    args.first()
                        .and_then(Value::as_str)
                        .is_some_and(|s| !s.is_empty()),
                    "invalid guest entrypoint"
                );
            }
        }
        Exec | ExecOutput => {
            ensure!(
                op != ExecOutput || options["pty"].is_null(),
                "bounded terminals unsupported"
            );
            ensure!(
                options["user"]
                    .as_str()
                    .is_none_or(|u| !u.is_empty() && !u.contains([':', '\0']))
                    && options["cwd"].as_str().is_none_or(|s| !s.contains('\0')),
                "invalid guest user or directory"
            );
        }
        Signal | KillExec => ensure!(
            matches!(input["signal"].as_u64(), Some(1 | 2 | 9 | 15)),
            "unsupported guest signal"
        ),
        Fetch | FetchStream => {
            let url = url::Url::parse(crate::values::field(&input["request"], "url")?)?;
            ensure!(
                matches!(url.scheme(), "http" | "https") && url.as_str().len() <= 8192,
                "invalid port URL"
            );
        }
        _ => {}
    }
    Ok(())
}
