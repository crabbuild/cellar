// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Modified for Cellule.

//! Host services owned by one execution domain.
//!
//! The process runner installs its service set once. Library execution domains
//! and deterministic domains each install their own set, so routing authority
//! and resource registries follow their owner.

pub use crate::inbound_rpc::Usage as InboundRpcUsage;
pub use crate::native_rpc_decode::Usage as NativeRpcDecodeUsage;
pub use crate::outbound_rpc::Usage as OutboundRpcUsage;
use crate::ownership_store::LiveLoad;
pub use crate::rpc_response::Usage as RpcResponseUsage;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

pub(crate) type ServiceGenerationResolver =
    dyn Fn(&str, &str, [u8; 32]) -> anyhow::Result<crate::generation::GenerationId> + Send + Sync;

pub(crate) type AssetResolver = dyn Fn(
        crate::generation::GenerationId,
        &str,
        &str,
        [u8; 32],
        &str,
    ) -> anyhow::Result<crate::assets::AssetResolver>
    + Send
    + Sync;

/// Complete application event lifetimes, including post-response background
/// work. Maintenance tasks and idle resident cells do not hold these counts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ApplicationWorkSnapshot {
    /// Event drivers whose full lifetime has not ended, even if their handler
    /// already replied. Counts belong to this host across its generations.
    pub pending_events: usize,
    /// Events which have ended, including failure or cancellation. This is a
    /// progress counter; it does not by itself assert a durability proof.
    pub retired_events: u64,
}

/// The work that a stop of the node waits for.
///
/// Events are in two cohorts, of which one is open to new events. A stopping
/// node still serves its peers, so it may never see an instant without events.
/// It closes a cohort and waits for that one to end.
#[derive(Default)]
pub(crate) struct ApplicationWork {
    pending: [AtomicUsize; 2],
    /// How many cohorts were closed. New events join the one that this number
    /// names modulo two.
    closed: AtomicUsize,
    retired: AtomicU64,
    /// Requests from peers that came after a stop began. They are not events,
    /// because one can still wait for its body when all cells have left.
    late_requests: Arc<AtomicUsize>,
    /// Set once a stop takes no more of them.
    peers_refused: AtomicBool,
}

impl ApplicationWork {
    pub(crate) fn enter(self: &Arc<Self>) -> ApplicationWorkGuard {
        loop {
            let closed = self.closed.load(Ordering::SeqCst);
            let cohort = closed % 2;
            self.pending[cohort].fetch_add(1, Ordering::SeqCst);
            // If the cohort closed in between, a stop may have seen it empty
            // already. Join the open one, so a closed cohort never grows.
            if self.closed.load(Ordering::SeqCst) == closed {
                return ApplicationWorkGuard {
                    work: self.clone(),
                    cohort,
                };
            }
            self.pending[cohort].fetch_sub(1, Ordering::SeqCst);
        }
    }

    /// Close the open cohort and return it. Later events join the other one,
    /// so the cohort that was closed before must have ended.
    pub(crate) fn close_cohort(&self) -> usize {
        self.closed.fetch_add(1, Ordering::SeqCst) % 2
    }

    /// Events of one cohort that have not ended.
    pub(crate) fn cohort_pending(&self, cohort: usize) -> usize {
        self.pending[cohort].load(Ordering::SeqCst)
    }

    pub(crate) fn snapshot(&self) -> ApplicationWorkSnapshot {
        loop {
            // An event of the closed cohort can start one in the open cohort
            // and end between the two reads. This order still sees one of them,
            // as long as no cohort closes in between.
            let closed = self.closed.load(Ordering::SeqCst);
            let pending_events =
                self.cohort_pending((closed + 1) % 2) + self.cohort_pending(closed % 2);
            if self.closed.load(Ordering::SeqCst) == closed {
                return ApplicationWorkSnapshot {
                    pending_events,
                    retired_events: self.retired.load(Ordering::SeqCst),
                };
            }
        }
    }

    /// What counts a request from a peer that comes after a stop began.
    pub(crate) fn late_request_counter(&self) -> Arc<AtomicUsize> {
        self.late_requests.clone()
    }

    pub(crate) fn late_requests(&self) -> usize {
        self.late_requests.load(Ordering::SeqCst)
    }

    /// Admit no more requests from peers. A stop does this once.
    pub(crate) fn refuse_peers(&self) {
        self.peers_refused.store(true, Ordering::SeqCst);
    }

    pub(crate) fn peers_refused(&self) -> bool {
        self.peers_refused.load(Ordering::SeqCst)
    }
}

pub(crate) struct ApplicationWorkGuard {
    work: Arc<ApplicationWork>,
    cohort: usize,
}

impl Drop for ApplicationWorkGuard {
    fn drop(&mut self) {
        self.work.retired.fetch_add(1, Ordering::SeqCst);
        self.work.pending[self.cohort].fetch_sub(1, Ordering::SeqCst);
    }
}

/// One resource observation shared by pressure decisions and node leases.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HostMetricsSample {
    pub cpu_percent_x100: u64,
    pub rss_bytes: u64,
    pub in_use_bytes: u64,
    pub cgroup_working_set_bytes: Option<u64>,
    pub cgroup_current_bytes: Option<u64>,
    pub open_fds: u64,
    pub fd_limit: u64,
}

/// Caller-owned observation source for one embedded node.
pub type MetricsSampler = dyn Fn() -> HostMetricsSample + Send + Sync;

enum MetricsBackend {
    Production(Mutex<ProcessLoadSampler>),
    #[cfg(cellule_internal_tests)]
    Scripted(Mutex<HostMetricsSample>),
}

/// Services and resource registries owned by one execution domain.
pub struct HostServices {
    domain: OnceLock<crate::asyncrt::DomainToken>,
    application_work: Arc<ApplicationWork>,
    channels: crate::host_channels::HostChannels,
    gates: Arc<crate::host_gates::GateService>,
    tcp: Arc<crate::host_tcp::TcpService>,
    loader: Arc<dyn crate::host_loader::LoaderService>,
    facets: Arc<dyn crate::host_facets::FacetService>,
    containers: Arc<crate::container::ContainerService>,
    service_generations: Mutex<Option<Arc<ServiceGenerationResolver>>>,
    asset_resolver: Mutex<Option<Arc<AssetResolver>>>,
    node_load: OnceLock<Arc<LiveLoad>>,
    node_operations: OnceLock<Arc<crate::daemon::operations::NodeOperations>>,
    raft_lifecycle: Arc<crate::raft::operations::NodeLifecycle>,
    /// The latest expiry of any node-lease write issued here; zero before one.
    node_lease_expiry: AtomicU64,
    peer_probe: OnceLock<Arc<crate::peer_probe::PeerProbeSigner>>,
    metrics_override: OnceLock<Option<Arc<MetricsSampler>>>,
    actor_options: OnceLock<crate::actor::ActorOptions>,
    operation_deadline_ms: OnceLock<u64>,
    runtime_policy: OnceLock<crate::runtime_policy::RuntimePolicy>,
    outbound_rpc: OnceLock<crate::outbound_rpc::Budget>,
    inbound_rpc: OnceLock<crate::inbound_rpc::Budget>,
    native_rpc_decode: OnceLock<crate::native_rpc_decode::Budget>,
    rpc_response: OnceLock<crate::rpc_response::Budget>,
    http: OnceLock<crate::http_policy::HttpService>,
    cell_limits: OnceLock<crate::application::limits::CellLimits>,
    filesystem_handles: crate::application::filesystem::HostRegistry,
    blob_spool: Arc<crate::application::blob::part::Budget>,
    events: Arc<crate::application::event_stream::service::Service>,
    wake_entry: crate::wake_entry::WakeEntryService,
    websockets: crate::ws_registry::WebSocketService,
    websocket_prober: Arc<crate::application::websocket_shared::Prober>,
    http_streams: Arc<crate::http_streams::HttpStreamService>,
    metrics: MetricsBackend,
    #[cfg(all(test, cellule_internal_tests))]
    handoff_transport: Mutex<Option<Arc<dyn crate::actor::HandoffTransportForTest>>>,
}

impl HostServices {
    pub(crate) fn install_service_generations(&self, resolver: Arc<ServiceGenerationResolver>) {
        *self.service_generations.lock().unwrap() = Some(resolver);
    }

    pub(crate) fn raft_service_generation(
        &self,
        script: &str,
        class: &str,
        schema: [u8; 32],
    ) -> anyhow::Result<crate::generation::GenerationId> {
        let resolver = self
            .service_generations
            .lock()
            .unwrap()
            .clone()
            .ok_or(crate::application::consensus::CommandFailure::Unavailable)?;
        resolver(script, class, schema)
    }

    pub(crate) fn install_asset_resolver(&self, resolver: Arc<AssetResolver>) {
        *self.asset_resolver.lock().unwrap() = Some(resolver);
    }

    pub(crate) fn asset_resolver(&self) -> anyhow::Result<Arc<AssetResolver>> {
        anyhow::ensure!(
            self.accepts_work(),
            crate::application::consensus::CommandFailure::Unavailable
        );
        self.asset_resolver
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| crate::application::consensus::CommandFailure::Unavailable.into())
    }

    pub(crate) fn raft_assets(
        &self,
        authority: &Arc<AssetResolver>,
        generation: crate::generation::GenerationId,
        script: &str,
        class: &str,
        schema: [u8; 32],
        binding: &str,
    ) -> anyhow::Result<crate::assets::AssetResolver> {
        let resolver = self.asset_resolver()?;
        // Generation counters belong to one runtime graph. Reinstalling a
        // manager in this domain must not reinterpret a saved graph capability.
        anyhow::ensure!(
            Arc::ptr_eq(&resolver, authority),
            crate::application::consensus::CommandFailure::Unavailable
        );
        resolver(generation, script, class, schema, binding)
    }

    pub(crate) fn production() -> Self {
        Self {
            domain: OnceLock::new(),
            application_work: Arc::new(ApplicationWork::default()),
            channels: crate::host_channels::HostChannels::default(),
            gates: Arc::new(crate::host_gates::GateService::default()),
            tcp: Arc::new(crate::host_tcp::TcpService::default()),
            loader: Arc::new(crate::host_loader::LoaderRegistry::default()),
            facets: Arc::new(crate::host_facets::FacetRegistry::default()),
            containers: Arc::new(crate::container::ContainerService::default()),
            service_generations: Mutex::new(None),
            asset_resolver: Mutex::new(None),
            node_load: OnceLock::new(),
            node_operations: OnceLock::new(),
            raft_lifecycle: Arc::new(crate::raft::operations::NodeLifecycle::default()),
            node_lease_expiry: AtomicU64::new(0),
            peer_probe: OnceLock::new(),
            metrics_override: OnceLock::new(),
            actor_options: OnceLock::new(),
            operation_deadline_ms: OnceLock::new(),
            runtime_policy: OnceLock::new(),
            outbound_rpc: OnceLock::new(),
            inbound_rpc: OnceLock::new(),
            native_rpc_decode: OnceLock::new(),
            rpc_response: OnceLock::new(),
            http: OnceLock::new(),
            cell_limits: OnceLock::new(),
            filesystem_handles: crate::application::filesystem::HostRegistry::default(),
            blob_spool: Arc::new(crate::application::blob::part::Budget::default()),
            events: Arc::new(crate::application::event_stream::service::Service::default()),
            wake_entry: crate::wake_entry::WakeEntryService::default(),
            websockets: crate::ws_registry::WebSocketService::default(),
            websocket_prober: Arc::default(),
            http_streams: Arc::new(crate::http_streams::HttpStreamService::default()),
            metrics: MetricsBackend::Production(Mutex::new(ProcessLoadSampler::default())),
            #[cfg(all(test, cellule_internal_tests))]
            handoff_transport: Mutex::new(None),
        }
    }

    #[cfg(cellule_internal_tests)]
    pub fn scripted() -> Self {
        Self {
            domain: OnceLock::new(),
            application_work: Arc::new(ApplicationWork::default()),
            channels: crate::host_channels::HostChannels::default(),
            gates: Arc::new(crate::host_gates::GateService::default()),
            tcp: Arc::new(crate::host_tcp::TcpService::default()),
            loader: Arc::new(crate::host_loader::LoaderRegistry::default()),
            facets: Arc::new(crate::host_facets::FacetRegistry::default()),
            containers: Arc::new(crate::container::ContainerService::default()),
            service_generations: Mutex::new(None),
            asset_resolver: Mutex::new(None),
            node_load: OnceLock::new(),
            node_operations: OnceLock::new(),
            raft_lifecycle: Arc::new(crate::raft::operations::NodeLifecycle::default()),
            node_lease_expiry: AtomicU64::new(0),
            peer_probe: OnceLock::new(),
            metrics_override: OnceLock::new(),
            actor_options: OnceLock::new(),
            operation_deadline_ms: OnceLock::new(),
            runtime_policy: OnceLock::new(),
            outbound_rpc: OnceLock::new(),
            inbound_rpc: OnceLock::new(),
            native_rpc_decode: OnceLock::new(),
            rpc_response: OnceLock::new(),
            http: OnceLock::new(),
            cell_limits: OnceLock::new(),
            filesystem_handles: crate::application::filesystem::HostRegistry::default(),
            blob_spool: Arc::new(crate::application::blob::part::Budget::default()),
            events: Arc::new(crate::application::event_stream::service::Service::default()),
            wake_entry: crate::wake_entry::WakeEntryService::default(),
            websockets: crate::ws_registry::WebSocketService::default(),
            websocket_prober: Arc::default(),
            http_streams: Arc::new(crate::http_streams::HttpStreamService::default()),
            metrics: MetricsBackend::Scripted(Mutex::new(HostMetricsSample::default())),
            #[cfg(all(test, cellule_internal_tests))]
            handoff_transport: Mutex::new(None),
        }
    }

    /// Observe this host's complete event drivers across all generations,
    /// services, cell pools, loaded workers and facets.
    pub fn application_work(&self) -> ApplicationWorkSnapshot {
        self.application_work.snapshot()
    }

    /// Fixed-cardinality event observations for this host across generations.
    /// These counters are not a backlog census or durability receipt ledger.
    pub fn event_metrics(&self) -> crate::event_metrics::EventMetricsSnapshot {
        self.events.metrics_snapshot()
    }

    pub(crate) fn application_work_registry(&self) -> Arc<ApplicationWork> {
        self.application_work.clone()
    }

    pub(crate) fn configure_node_operations(
        &self,
        operations: Arc<crate::daemon::operations::NodeOperations>,
    ) -> anyhow::Result<()> {
        self.node_operations
            .set(operations)
            .map_err(|_| anyhow::anyhow!("node operation reporter is already configured"))
    }

    pub(crate) fn node_operations(&self) -> Option<Arc<crate::daemon::operations::NodeOperations>> {
        self.node_operations.get().cloned()
    }

    pub(crate) fn public_maintenance_closed(&self) -> bool {
        self.raft_lifecycle.public_maintenance_closed()
    }

    pub(crate) fn raft_lifecycle(&self) -> Arc<crate::raft::operations::NodeLifecycle> {
        self.raft_lifecycle.clone()
    }

    /// Record a node-lease write as it is issued: one that times out or ends
    /// ambiguously may still land, so completed writes alone give no bound.
    pub(crate) fn record_node_lease_write(&self, expires_ms: u64) {
        self.node_lease_expiry
            .fetch_max(expires_ms, Ordering::SeqCst);
    }

    /// Fill a `Preserve` stop's node-lease bound. Call only after this domain
    /// has joined: until then the core keeps renewing its lease.
    pub(crate) fn report_node_lease(
        &self,
        outcome: &mut anyhow::Result<crate::node_lifecycle::NodeOutcome>,
    ) {
        if let Ok(crate::node_lifecycle::NodeOutcome::Stopped(report)) = outcome {
            if report.mode == crate::actor::ShutdownMode::Preserve {
                let expires_ms = self.node_lease_expiry.load(Ordering::SeqCst);
                report.node_lease_expires_ms = (expires_ms != 0).then_some(expires_ms);
            }
        }
    }

    pub(crate) fn channels(&self) -> &crate::host_channels::HostChannels {
        &self.channels
    }

    pub(crate) fn gates(&self) -> Arc<crate::host_gates::GateService> {
        self.gates.clone()
    }

    pub(crate) fn events(&self) -> Arc<crate::application::event_stream::service::Service> {
        self.events.clone()
    }

    pub(crate) fn tcp(&self) -> Arc<crate::host_tcp::TcpService> {
        self.tcp.clone()
    }

    pub(crate) fn loader(&self) -> Arc<dyn crate::host_loader::LoaderService> {
        self.loader.clone()
    }

    pub(crate) fn facets(&self) -> Arc<dyn crate::host_facets::FacetService> {
        self.facets.clone()
    }

    pub(crate) fn containers(&self) -> Arc<crate::container::ContainerService> {
        self.containers.clone()
    }

    /// Select this host's container infrastructure before starting its runtime.
    /// Hosts sharing a daemon must use distinct namespaces; the same namespace
    /// identifies resources to recover after a restart.
    pub fn configure_containers(
        &self,
        options: crate::container::EngineOptions,
    ) -> anyhow::Result<()> {
        self.containers.configure_options(options)
    }

    /// Bind this host's Blob provider before admitting application work.
    /// This does not enable Fleet ownership or supply a SQLite durability proof.
    /// A second binding or a closed host refuses; providers are never replaced.
    /// Entered multipart maintenance belongs to this host's execution domain.
    pub async fn configure_blob_store(&self, bucket: crate::bucket::Bucket) -> anyhow::Result<()> {
        let domain = self.domain_token().ok_or(crate::asyncrt::DomainClosed)?;
        domain
            .run(async move {
                crate::host_channels::try_set_blob_store(bucket).map_err(anyhow::Error::msg)
            })
            .await?
    }

    /// Install this node's policy before building application generations.
    /// SDK queue settlement and actor effects share its operation deadline.
    /// Once a generation has used a deadline it cannot be changed underneath
    /// queued work. Repeating an identical configuration is harmless.
    pub fn configure_actor(&self, options: &crate::actor::ActorOptions) -> anyhow::Result<()> {
        anyhow::ensure!(self.accepts_work(), "actor execution domain is closed");
        options.validate_policy()?;
        if let Some(existing) = self.actor_options.get() {
            anyhow::ensure!(
                existing == options,
                "actor policy is already configured for this host"
            );
            return Ok(());
        }
        self.pin_operation_deadline(options.core.operation_deadline_ms.unwrap())?;
        if self.actor_options.set(options.clone()).is_err() {
            anyhow::ensure!(
                self.actor_options.get() == Some(options),
                "actor policy is already configured for this host"
            );
        }
        Ok(())
    }

    pub(crate) fn actor_process_generation(&self) -> Option<&str> {
        self.actor_options
            .get()
            .map(|options| options.generation.as_str())
    }

    /// Install this host's signing key; another host may use a different key.
    pub fn configure_peer_probe(
        &self,
        signer: Arc<crate::peer_probe::PeerProbeSigner>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(self.accepts_work(), "peer probe execution domain is closed");
        if let Some(existing) = self.peer_probe.get() {
            anyhow::ensure!(
                Arc::ptr_eq(existing, &signer),
                "peer probe signer is already configured for this host"
            );
            return Ok(());
        }
        if let Err(candidate) = self.peer_probe.set(signer) {
            anyhow::ensure!(
                self.peer_probe
                    .get()
                    .is_some_and(|existing| Arc::ptr_eq(existing, &candidate)),
                "peer probe signer is already configured for this host"
            );
        }
        Ok(())
    }

    pub(crate) fn peer_probe_signer(
        &self,
    ) -> anyhow::Result<Arc<crate::peer_probe::PeerProbeSigner>> {
        anyhow::ensure!(self.accepts_work(), "peer probe execution domain is closed");
        self.peer_probe
            .get()
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("peer probe signer is not configured for this host"))
    }

    /// Pin the application's metrics source before this node starts sampling.
    pub fn configure_metrics(&self, sampler: Arc<MetricsSampler>) -> anyhow::Result<()> {
        anyhow::ensure!(self.accepts_work(), "metrics execution domain is closed");
        if let Some(existing) = self.metrics_override.get() {
            anyhow::ensure!(
                existing
                    .as_ref()
                    .is_some_and(|existing| Arc::ptr_eq(existing, &sampler)),
                "metrics source is already configured for this host"
            );
            return Ok(());
        }
        if let Err(candidate) = self.metrics_override.set(Some(sampler)) {
            anyhow::ensure!(
                self.metrics_override
                    .get()
                    .and_then(Option::as_ref)
                    .zip(candidate.as_ref())
                    .is_some_and(|(existing, candidate)| Arc::ptr_eq(existing, candidate)),
                "metrics source is already configured for this host"
            );
        }
        Ok(())
    }

    /// Fix loader admission and copied-value budgets before building a generation.
    /// Repeating the same policy is harmless; a live policy cannot be replaced.
    pub fn configure_loader(
        &self,
        policy: crate::loader_policy::LoaderPolicy,
    ) -> anyhow::Result<()> {
        self.loader.configure_policy(policy)
    }

    /// This host's immutable loader policy, including environment-free defaults.
    pub fn loader_policy(&self) -> crate::loader_policy::LoaderPolicy {
        self.loader.policy()
    }

    /// Fix this host's runtime limits before building application generations.
    /// Reading the policy or building a pool pins the library defaults if no
    /// policy was supplied. A different policy cannot replace a live one.
    pub fn configure_runtime(
        &self,
        policy: crate::runtime_policy::RuntimePolicy,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(self.accepts_work(), "runtime execution domain is closed");
        policy.validate()?;
        if self.runtime_policy.set(policy).is_err() {
            anyhow::ensure!(self.runtime_policy.get() == Some(&policy),
                "runtime policy is already in use; configure runtime policy before building the generation");
        }
        Ok(())
    }

    /// This host's immutable runtime policy, including library defaults when
    /// the application did not configure it. No environment is read here.
    pub fn runtime_policy(&self) -> crate::runtime_policy::RuntimePolicy {
        *self.runtime_policy.get_or_init(Default::default)
    }

    pub(crate) fn admit_outbound_rpc(
        &self,
        scope: &str,
        name: Option<&str>,
        method: &str,
        args: &crate::engine_api::RpcData,
    ) -> Option<crate::outbound_rpc::Admitted> {
        if !self.accepts_work() {
            return None;
        }
        self.outbound_rpc
            .get_or_init(|| crate::outbound_rpc::Budget::new(self.runtime_policy()))
            .admit(scope, name, method, args)
    }

    pub(crate) fn admit_outbound_fetch(
        &self,
        scope: &str,
        name: Option<&str>,
        request: &crate::application::Request,
    ) -> Option<crate::outbound_rpc::AdmittedFetch> {
        if !self.accepts_work() {
            return None;
        }
        self.outbound_rpc
            .get_or_init(|| crate::outbound_rpc::Budget::new(self.runtime_policy()))
            .admit_fetch(scope, name, request)
    }

    /// Shared cell RPC and buffered Fetch reservations, sampled independently.
    /// Counts include
    /// gate/queue/routing waits, retained local native drivers and undelivered
    /// replies and aliases of dense structured inputs. Bytes cover normalized
    /// request/copy/control allowances, not allocator usable size, guest heaps,
    /// responses or receiving-peer transport buffers.
    pub fn outbound_rpc_usage(&self) -> OutboundRpcUsage {
        self.outbound_rpc
            .get()
            .map_or_else(Default::default, crate::outbound_rpc::Budget::usage)
    }

    pub(crate) fn reserve_native_rpc_decode(
        &self,
        weight: usize,
    ) -> Option<crate::native_rpc_decode::Admission> {
        if !self.accepts_work() {
            return None;
        }
        self.native_rpc_decode
            .get_or_init(|| {
                crate::native_rpc_decode::Budget::new(
                    self.runtime_policy().max_native_rpc_decode_bytes,
                )
            })
            .reserve(weight)
    }

    /// Shared native codec allowances, sampled separately from transport bytes.
    /// Application-owned retained messages and whole-process RSS are not counted.
    pub fn native_rpc_decode_usage(&self) -> NativeRpcDecodeUsage {
        self.native_rpc_decode
            .get()
            .map_or_else(Default::default, crate::native_rpc_decode::Budget::usage)
    }

    pub(crate) fn reserve_rpc_response(
        &self,
        weight: usize,
    ) -> Result<crate::rpc_response::Admission, crate::application::rpc::Failure> {
        if !self.accepts_work() {
            return Err(crate::application::rpc::Failure::new(
                crate::application::rpc::Code::Unavailable,
            ));
        }
        self.rpc_response
            .get_or_init(|| {
                crate::rpc_response::Budget::new(self.runtime_policy().max_rpc_response_bytes)
            })
            .reserve(weight)
    }

    /// Shared host response encoding/collection capacity, including proof waits
    /// and retained byte aliases. Guest heaps and application-created graphs are
    /// separate; this is neither allocator usable size nor whole-process RSS.
    pub fn rpc_response_usage(&self) -> RpcResponseUsage {
        self.rpc_response
            .get()
            .map_or_else(Default::default, crate::rpc_response::Budget::usage)
    }

    pub(crate) fn admit_rpc_tunnel(&self, peer: &str) -> Option<crate::inbound_rpc::Connection> {
        if !self.accepts_work() {
            return None;
        }
        let domain = self.domain_token()?;
        self.inbound_rpc
            .get_or_init(|| crate::inbound_rpc::Budget::new(self.runtime_policy(), domain))
            .connect(peer)
    }

    /// Receiving tunnel/request reservations, including input upload, native
    /// drivers and transport-owned reply buffers. Byte counts cover input/control
    /// allowances; responses, decoded graphs and guest heaps have other limits.
    pub fn inbound_rpc_usage(&self) -> InboundRpcUsage {
        self.inbound_rpc
            .get()
            .map_or_else(Default::default, crate::inbound_rpc::Budget::usage)
    }

    /// Fix outbound HTTP configuration before the first fetch. Factory identity
    /// and deadline remain pinned across application generations and workers.
    pub fn configure_http(
        &self,
        policy: crate::http_policy::HttpPolicy,
        factory: Option<crate::http_policy::HttpClientFactory>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(self.accepts_work(), "HTTP execution domain is closed");
        policy.validate()?;
        if let Err(candidate) = self
            .http
            .set(crate::http_policy::HttpService::new(policy, factory))
        {
            anyhow::ensure!(
                self.http
                    .get()
                    .unwrap()
                    .matches(candidate.policy, candidate.factory()),
                "HTTP policy is already in use; configure HTTP before the first fetch"
            );
        }
        if !self.accepts_work() {
            self.http.get().unwrap().close();
            anyhow::bail!("HTTP execution domain is closed");
        }
        Ok(())
    }

    pub(crate) fn http(&self) -> &crate::http_policy::HttpService {
        let http = self.http.get_or_init(Default::default);
        // Closure can race OnceLock publication, when close_resources cannot
        // yet see the service. A retained host may never recreate open pools.
        if !self.accepts_work() {
            http.close();
        }
        http
    }

    /// Inspect this host's HTTP deadline. Reading it pins library defaults if
    /// no explicit HTTP configuration was installed.
    pub fn http_policy(&self) -> crate::http_policy::HttpPolicy {
        self.http().policy
    }

    /// Capture API budgets before constructing generations or opening storage.
    /// An identical repeated configuration is harmless; live budgets are fixed.
    pub fn configure_cell_limits(
        &self,
        limits: crate::application::limits::CellLimits,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(self.accepts_work(), "cell execution domain is closed");
        limits.validate()?;
        if self.cell_limits.set(limits).is_err() {
            anyhow::ensure!(
                self.cell_limits.get() == Some(&limits),
                "cell limits are already in use; configure them before building the generation"
            );
        }
        Ok(())
    }

    pub fn cell_limits(&self) -> crate::application::limits::CellLimits {
        *self.cell_limits.get_or_init(Default::default)
    }

    pub(crate) fn filesystem_handles(&self) -> &crate::application::filesystem::HostRegistry {
        &self.filesystem_handles
    }

    pub(crate) fn reserve_blob_spool(&self, bytes: usize) -> anyhow::Result<Arc<dyn Send + Sync>> {
        let limits = self.cell_limits().blob;
        self.blob_spool.reserve(
            bytes,
            limits.max_streamed_spool_bytes,
            limits.max_streamed_parts,
        )
    }

    pub(crate) fn pin_operation_deadline(&self, deadline: u64) -> anyhow::Result<u64> {
        if self.operation_deadline_ms.set(deadline).is_err() {
            anyhow::ensure!(self.operation_deadline_ms.get() == Some(&deadline),
                "application generation and actor must use the same operation deadline; configure actor policy before building the generation");
        }
        Ok(deadline)
    }

    pub(crate) fn operation_deadline_ms(&self) -> anyhow::Result<u64> {
        if let Some(deadline) = self.operation_deadline_ms.get() {
            return Ok(*deadline);
        }
        self.pin_operation_deadline(crate::actor::DEFAULT_OPERATION_DEADLINE_MS)
    }

    pub(crate) fn pinned_operation_deadline_ms(&self) -> Option<u64> {
        self.operation_deadline_ms.get().copied()
    }

    pub(crate) fn close_resources(&self) {
        if let Some(http) = self.http.get() {
            http.close();
        }
        self.tcp.close();
        self.facets.close();
        self.loader.close();
        self.containers.close();
    }

    pub(crate) fn accepts_work(&self) -> bool {
        self.domain_token()
            .is_none_or(|domain| domain.mono_ms().is_ok())
    }

    /// Whether these captured services have no live execution domain. Resource
    /// adapters use this observation after forwarding a stream; another host's
    /// ambient domain never authorizes delivery of this host's buffered bytes.
    pub fn is_closed(&self) -> bool {
        self.domain_token()
            .is_none_or(|domain| domain.mono_ms().is_err())
    }

    pub fn set_node_load(&self, load: Arc<LiveLoad>) {
        let _ = self.node_load.set(load);
    }

    #[cfg(all(test, cellule_internal_tests))]
    pub(crate) fn set_handoff_transport_for_test(
        &self,
        transport: Arc<dyn crate::actor::HandoffTransportForTest>,
    ) {
        let mut slot = self.handoff_transport.lock().unwrap();
        assert!(slot.is_none(), "the handoff transport is already installed");
        *slot = Some(transport);
    }

    #[cfg(all(test, cellule_internal_tests))]
    pub(crate) fn handoff_transport_for_test(
        &self,
    ) -> Option<Arc<dyn crate::actor::HandoffTransportForTest>> {
        self.handoff_transport.lock().unwrap().clone()
    }

    pub(crate) fn bind_domain(&self, domain: crate::asyncrt::DomainToken) {
        if let Err(candidate) = self.domain.set(domain) {
            assert!(
                self.domain
                    .get()
                    .is_some_and(|bound| bound.same_owner(&candidate)),
                "HostServices cannot belong to more than one execution domain"
            );
        }
        self.loader.bind_domain(self.domain.get().unwrap().clone());
        self.facets.bind_domain(self.domain.get().unwrap().clone());
        self.containers
            .bind_domain(self.domain.get().unwrap().clone());
        self.http_streams.bind_domain(
            self.domain
                .get()
                .expect("a HostServices domain was just installed")
                .clone(),
        );
    }

    pub(crate) fn domain_token(&self) -> Option<crate::asyncrt::DomainToken> {
        self.domain.get().cloned()
    }

    pub fn node_load(&self) -> Option<Arc<LiveLoad>> {
        self.node_load.get().cloned()
    }

    pub(crate) fn wake_entry(&self) -> &crate::wake_entry::WakeEntryService {
        &self.wake_entry
    }

    pub(crate) fn websockets(&self) -> &crate::ws_registry::WebSocketService {
        &self.websockets
    }

    /// This execution domain's renewal index for the shared-group sessions
    /// of the cells it leads.
    pub(crate) fn websocket_prober(&self) -> Arc<crate::application::websocket_shared::Prober> {
        self.websocket_prober.clone()
    }

    pub(crate) fn http_streams(&self) -> Arc<crate::http_streams::HttpStreamService> {
        if let Some(domain) = self.domain_token() {
            self.http_streams.bind_domain(domain);
        }
        self.http_streams.clone()
    }

    #[cfg(all(test, cellule_internal_tests))]
    pub(crate) fn quarantine_http_streams(&self) {
        self.http_streams.quarantine();
    }

    #[cfg(all(test, cellule_internal_tests))]
    pub(crate) fn close_http_streams(&self) {
        self.http_streams.close();
    }

    /// Collect off the core so filesystem reads cannot delay a lease.
    #[allow(clippy::disallowed_methods)] // `/proc` is host telemetry, not node storage.
    pub fn sample_metrics(&self) -> HostMetricsSample {
        if let Some(sample) = self.metrics_override.get_or_init(|| None) {
            return sample();
        }
        match &self.metrics {
            MetricsBackend::Production(sampler) => {
                let mut sampler = sampler.lock().unwrap();
                let memory = crate::memory::sample();
                #[cfg(target_os = "linux")]
                let open_fds = std::fs::read_dir("/proc/self/fd")
                    .map(|entries| entries.count() as u64)
                    .unwrap_or_default();
                #[cfg(not(target_os = "linux"))]
                let open_fds = 0;

                #[cfg(unix)]
                let fd_limit = {
                    let mut limit = libc::rlimit {
                        rlim_cur: 0,
                        rlim_max: 0,
                    };
                    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } == 0 {
                        limit.rlim_cur
                    } else {
                        0
                    }
                };
                #[cfg(not(unix))]
                let fd_limit = 0;

                HostMetricsSample {
                    cpu_percent_x100: sampler.sample_cpu_percent_x100(),
                    rss_bytes: memory.rss_bytes,
                    in_use_bytes: memory.in_use_bytes,
                    cgroup_working_set_bytes: memory.cgroup_working_set_bytes,
                    cgroup_current_bytes: memory.cgroup_current_bytes,
                    open_fds,
                    fd_limit,
                }
            }
            #[cfg(cellule_internal_tests)]
            MetricsBackend::Scripted(sample) => *sample.lock().unwrap(),
        }
    }

    #[cfg(cellule_internal_tests)]
    pub fn set_scripted_metrics(&self, sample: HostMetricsSample) {
        let MetricsBackend::Scripted(current) = &self.metrics else {
            panic!("scripted metrics require a simulation HostServices instance");
        };
        *current.lock().unwrap() = sample;
    }
}

#[derive(Default)]
struct ProcessLoadSampler {
    previous_cpu_ticks: Option<u64>,
    previous_sample: Option<std::time::Instant>,
}

impl ProcessLoadSampler {
    // This is the production metrics arm. A simulation HostServices returns a
    // scripted sample and never calls this host-clock sampler.
    #[allow(clippy::disallowed_methods)]
    fn sample_cpu_percent_x100(&mut self) -> u64 {
        let Some(ticks) = process_cpu_ticks() else {
            return 0;
        };
        let now = std::time::Instant::now();
        let value = match (self.previous_cpu_ticks, self.previous_sample) {
            (Some(previous_ticks), Some(previous_sample)) => {
                let elapsed = previous_sample.elapsed().as_secs_f64();
                let ticks_per_second = clock_ticks_per_second() as f64;
                if elapsed > 0.0 && ticks_per_second > 0.0 {
                    (((ticks.saturating_sub(previous_ticks)) as f64 / ticks_per_second / elapsed)
                        * 10_000.0) as u64
                } else {
                    0
                }
            }
            _ => 0,
        };
        self.previous_cpu_ticks = Some(ticks);
        self.previous_sample = Some(now);
        value
    }
}

#[cfg(target_os = "linux")]
#[allow(clippy::disallowed_methods)] // `/proc` is host telemetry, not node storage.
fn process_cpu_ticks() -> Option<u64> {
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    let fields = stat
        .get(stat.rfind(')')? + 2..)?
        .split_whitespace()
        .collect::<Vec<_>>();
    Some(fields.get(11)?.parse::<u64>().ok()? + fields.get(12)?.parse::<u64>().ok()?)
}

#[cfg(not(target_os = "linux"))]
fn process_cpu_ticks() -> Option<u64> {
    None
}

#[cfg(unix)]
fn clock_ticks_per_second() -> u64 {
    let ticks = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    u64::try_from(ticks)
        .ok()
        .filter(|ticks| *ticks > 0)
        .unwrap_or(100)
}

#[cfg(not(unix))]
fn clock_ticks_per_second() -> u64 {
    100
}

#[cfg(test)]
mod application_work_tests {
    use super::{ApplicationWork, ApplicationWorkSnapshot, Arc, AtomicBool, Ordering};

    #[test]
    fn a_closed_cohort_ends_while_newer_events_run() {
        let work = Arc::new(ApplicationWork::default());
        let accepted = work.enter();
        let first = work.close_cohort();
        let meanwhile = work.enter();
        assert_eq!(work.cohort_pending(first), 1);
        assert_eq!(work.snapshot().pending_events, 2);
        drop(accepted);
        assert_eq!(work.cohort_pending(first), 0);

        let second = work.close_cohort();
        let newest = work.enter();
        assert_eq!(work.cohort_pending(second), 1);
        drop(meanwhile);
        assert_eq!(work.cohort_pending(second), 0);
        assert_eq!(
            work.snapshot(),
            ApplicationWorkSnapshot {
                pending_events: 1,
                retired_events: 2,
            }
        );
        drop(newest);
        assert_eq!(work.snapshot().pending_events, 0);
    }

    /// An event that starts on another thread while a cohort closes joins the
    /// open one, so a stop that saw the closed cohort empty can rely on it.
    #[test]
    fn no_event_joins_a_cohort_after_it_was_seen_empty() {
        for _ in 0..200 {
            let work = Arc::new(ApplicationWork::default());
            let seen_empty = AtomicBool::new(false);
            std::thread::scope(|scope| {
                for _ in 0..3 {
                    scope.spawn(|| {
                        for _ in 0..200 {
                            let event = work.enter();
                            let ended = event.cohort == 0 && seen_empty.load(Ordering::SeqCst);
                            assert!(!ended, "joined a cohort that had ended");
                        }
                    });
                }
                assert_eq!(work.close_cohort(), 0);
                while work.cohort_pending(0) != 0 {
                    std::hint::spin_loop();
                }
                seen_empty.store(true, Ordering::SeqCst);
            });
            assert_eq!((work.cohort_pending(0), work.cohort_pending(1)), (0, 0));
            assert_eq!(work.snapshot().retired_events, 600);
        }
    }
}

#[cfg(all(test, not(cellule_internal_tests)))]
mod runtime_policy_tests {
    use crate::asyncrt::ExecutionDomain;
    use crate::engine_api::WorkerConfigOptions;
    use crate::runtime_policy::RuntimePolicy;
    use crate::worker_config::WorkerConfig;
    use std::time::Duration;

    // A queue claim must outlive this host's admission, handler, and output
    // settlement windows; borrowing another host's budget can redeliver work
    // while its original consumer still runs.
    #[tokio::test]
    async fn queue_lease_uses_its_own_host_runtime_and_settlement_policy() -> anyhow::Result<()> {
        let config = WorkerConfig::new(WorkerConfigOptions {
            stream_bindings: Vec::new(),
            src: String::new(),
            script_name: "queue-policy".into(),
            do_classes: Vec::new(),
            bindings: Vec::new(),
            blob_bindings: Vec::new(),
            sql_bindings: Vec::new(),
            kv_bindings: Vec::new(),
            queue_bindings: Vec::new(),
            queue_consumers: Vec::new(),
            workflow_bindings: Vec::new(),
            vars: Vec::new(),
            node: "test".into(),
            modules: Vec::new(),
            compat: Default::default(),
        });
        let a = ExecutionDomain::new(tokio::runtime::Handle::current());
        let b = ExecutionDomain::new(tokio::runtime::Handle::current());
        a.services().configure_runtime(RuntimePolicy {
            admission_wait: Duration::from_millis(100),
            handler_budget: Duration::from_millis(2_000),
            ..Default::default()
        })?;
        a.services().pin_operation_deadline(3_000)?;
        b.services().configure_runtime(RuntimePolicy {
            admission_wait: Duration::ZERO,
            handler_budget: Duration::from_millis(7_000),
            ..Default::default()
        })?;
        b.services().pin_operation_deadline(4_000)?;
        for (domain, expected) in [(&a, 5_100), (&b, 11_000), (&a, 5_100)] {
            let policy = domain
                .run(async { crate::queue_policy::consumer_config(&config) })
                .await??;
            assert_eq!(policy["leaseDurationMs"], expected);
        }
        a.shutdown().await;
        b.shutdown().await;
        Ok(())
    }
}
