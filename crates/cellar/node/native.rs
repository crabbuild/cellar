// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::application::{
    consensus::{ClusterId, GroupHistory, NamespaceId, RaftCells},
    Application,
};
use crate::fleet::LoadedDeployment;
use crate::generation::GenerationId;
use crate::raft::hosting::RaftCellsOperator;
use std::collections::{BTreeSet, HashMap};

type ApplicationFactory = dyn Fn() -> anyhow::Result<Arc<dyn Application>> + Send + Sync;

pub(super) fn print_help() -> anyhow::Result<()> {
    crate::cli_output::Output::new(crate::cli_output::Format::Text).line(format_args!(
        "Compiled Rust cell application\n\n\
         USAGE:\n\
           APPLICATION [NODE OPTIONS]\n\
           APPLICATION cell|sql|kv|queue|outbox|blob [COMMAND OPTIONS]\n\
           APPLICATION --provision-sql-namespace PLAN.json --bucket NAME [OPTIONS]\n\n\
           APPLICATION diagnose --bucket NAME [OPTIONS]\n\n\
         NODE OPTIONS:\n\
           --bucket [s3://|gs://|az://]NAME[/PREFIX]  Fleet storage\n\
           --endpoint URL                          S3-compatible endpoint\n\
           --region REGION                         Storage region\n\
           --listen IP:PORT                        Public application listener\n\
           --internal-listen IP:PORT               Peer and operator listener\n\
           --advertise HOST:PORT                   Address reachable by peers\n\
           --data-dir PATH                         Persistent absolute node directory\n\
           --control-plane                         Use enrolled fleet configuration\n\
           --trust-forwarded-headers               Trust proxy scheme/host headers\n\
           --expose-errors                         Send handler error text to clients\n\n\
         Embedded graphs serve the code and configuration compiled into this\n\
         application. Fleet graphs watch the deployment pointer and accept only\n\
         registered script versions. Use the application's Rust delivery workflow\n\
         to build and publish code. The source deploy/dev commands are unavailable.\n\n\
         FLEET DURABILITY:\n\
           CELLAR_DURABILITY                        fleet (default) or bucket\n\
           CELLAR_FLEET_POLICY                      Experimental protected profile JSON.\n\
                                                   Provision the bucket policy and local fleet-disk first.\n\n\
         COMPILED LOADER BUDGETS:\n\
           CELLAR_LOADER_MAX_WORKERS                Workers per host (default: 256)\n\
           CELLAR_LOADER_MAX_WORKERS_PER_PRINCIPAL  Workers per script and generation\n\
                                                   (default: host limit minus one, minimum 1)\n\
           CELLAR_LOADER_MAX_ENV_BYTES              Copied values and routes (default: 1 MiB)\n\
           CELLAR_LOADER_MAX_PROPS_BYTES            Entrypoint and class props (default: 1 MiB)\n\n\
         Node environment and operator options are documented in the cellar docs."
    ))
}

/// A compiled application's production host. Uses the same command-line node
/// settings, routing, replication, operator endpoints and shutdown as `cellar`.
///
/// Every script/code version in a deployment must have a compiled registration.
/// Factories are called anew at boot and each reload. A
/// deployment naming code absent from this executable fails before adoption.
/// Use [`Self::local`] for an embedded graph or [`Self::fleet`] to watch the
/// fleet deployment pointer. Publishing native artifacts remains a separate
/// delivery concern; this runner does not compile or download Rust code.
///
/// Call once from `main`, outside a Tokio runtime. The runner owns process
/// signals and can exit the process after shutdown. Use [`super::Node`] to embed
/// an engine while retaining control of the process and infrastructure.
/// Production applications should install jemalloc as their global allocator
/// so the existing allocator pressure metrics measure application allocations.
pub struct NativeDaemon {
    local_graph: Option<DeploymentGraph>,
    applications: CompiledApplications,
    raft: Option<super::native_raft::Startup>,
}

/// Installs one node-owned Raft cell host in a compiled application's host
/// before it runs.
///
/// The view owns the host because the host's builder steps take it by value:
/// each step consumes it and returns it, so call sites stay chains.
/// [`NodeRaft`](crate::raft::hosting::NodeRaft) borrows instead, because a
/// node's methods take `&self`. Keep the two receivers as they are.
pub struct HostRaft {
    recovery: Option<
        Arc<
            dyn crate::raft::hosting::DisasterFenceAuthority<
                crate::raft::hosting::CellGroupDisasterFenceRequest,
            >,
        >,
    >,
    host: NativeDaemon,
}

impl HostRaft {
    pub fn new(host: NativeDaemon) -> Self {
        Self {
            host,
            recovery: None,
        }
    }

    /// Resume a seeded, unmanaged recovery with an explicit infrastructure
    /// verifier. The embedded startup checks the log mode, replica bindings
    /// and archived evidence before issuing any activation authority.
    pub fn with_recovery_authority(
        mut self,
        authority: Arc<
            dyn crate::raft::hosting::DisasterFenceAuthority<
                crate::raft::hosting::CellGroupDisasterFenceRequest,
            >,
        >,
    ) -> Self {
        self.recovery = Some(authority);
        self
    }
}

impl NativeDaemon {
    /// Serve an embedded deployment graph. With a fleet bucket configured,
    /// this retains bucket ownership, replication, durable wakes and fencing.
    /// The embedded graph has no deployment pointer to reload automatically.
    /// `CELLAR_NATIVE_FLEET=1` selects the published fleet graph instead, as does
    /// the private local development supervisor.
    pub fn local(graph: DeploymentGraph) -> Self {
        Self {
            local_graph: Some(graph),
            applications: CompiledApplications::default(),
            raft: None,
        }
    }

    /// Load and reload deployment configuration from the fleet bucket using
    /// compiled registrations. All requested script/code-version pairs must exist,
    /// and native manifests must declare this executable's target and digest.
    pub fn fleet() -> Self {
        Self {
            local_graph: None,
            applications: CompiledApplications::default(),
            raft: None,
        }
    }

    /// Register one immutable application code version. Register additional versions
    /// to admit transitions within the same executable. Native deployment revisions
    /// include configuration and artifact identity independently of this version.
    pub fn register(
        mut self,
        script: impl Into<String>,
        version: impl Into<String>,
        factory: impl Fn() -> anyhow::Result<Arc<dyn Application>> + Send + Sync + 'static,
    ) -> anyhow::Result<Self> {
        self.applications = self.applications.register(script, version, factory)?;
        Ok(self)
    }

    /// Bind an external runtime inventory to this process. Every admitted
    /// deployment must declare the same inventory for the running executable.
    pub fn runtime_inventory(
        mut self,
        feature: impl Into<String>,
        sha256: impl Into<String>,
    ) -> anyhow::Result<Self> {
        self.applications = self.applications.runtime_inventory(feature, sha256)?;
        Ok(self)
    }

    /// Run the production node, without initializing a JavaScript engine.
    pub fn run(self) -> anyhow::Result<()> {
        self.run_inner(None, None)
    }

    /// Run until a process signal or the supplied stop future completes, then
    /// return after joining the host. Unlike `run`, this leaves process exit to
    /// the caller so embedded runtimes can finish their own shutdown.
    /// Call outside a Tokio runtime, once per process.
    pub fn run_until(
        self,
        stop: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> anyhow::Result<()> {
        self.run_inner(Some(Box::pin(stop)), None)
    }

    /// Observe the actual joined node outcome, including incomplete drain phases.
    /// CLI commands which do not start a node do not invoke the observer.
    pub fn run_until_observed(
        self,
        stop: impl std::future::Future<Output = ()> + Send + 'static,
        observer: impl FnOnce(crate::node_lifecycle::NodeOutcome) + Send + 'static,
    ) -> anyhow::Result<()> {
        self.run_inner(Some(Box::pin(stop)), Some(Box::new(observer)))
    }

    fn run_inner(
        self,
        stop: Option<super::HostStop>,
        observer: Option<super::HostObserver>,
    ) -> anyhow::Result<()> {
        let arguments: Vec<_> = std::env::args_os().skip(1).collect();
        if arguments
            .first()
            .is_some_and(|arg| arg == super::native_namespace::FLAG)
        {
            return super::native_namespace::run(self.applications, arguments.into_iter().skip(1));
        }
        if arguments
            .first()
            .is_some_and(|arg| arg == crate::native_deploy::candidate::FLAG)
        {
            anyhow::ensure!(arguments.len() == 2, "candidate check requires one package");
            let (package, digest) =
                crate::native_deploy::candidate::read_package(std::path::Path::new(&arguments[1]))?;
            package.validate()?;
            self.applications.check_registrations(&package)?;
            return crate::cli_output::Output::new(crate::cli_output::Format::Text)
                .line(format_args!("cellar-candidate-v1 {digest}"));
        }
        if arguments
            .first()
            .is_some_and(|arg| arg == "--check-native-package")
        {
            anyhow::ensure!(
                arguments.len() == 2,
                "--check-native-package requires one package.json path"
            );
            let package: crate::native_deploy::Package =
                serde_json::from_slice(&std::fs::read(std::path::Path::new(&arguments[1]))?)?;
            package.validate()?;
            rustls::crypto::ring::default_provider()
                .install_default()
                .ok();
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?;
            return runtime.block_on(async {
                crate::asyncrt::set_host_handle(tokio::runtime::Handle::current());
                self.applications.check_package(&package)
            });
        }
        let supervised = crate::env_vars::flag("CELLAR_NATIVE_DEV", false)?;
        anyhow::ensure!(
            !supervised || std::env::var_os("CELLAR_INTERNAL_DEV_STORE").is_some(),
            "native dev supervision requires its private local storage"
        );
        let local_graph = if supervised || crate::env_vars::flag("CELLAR_NATIVE_FLEET", false)? {
            None
        } else {
            self.local_graph
        };
        super::run_host(
            Backend::Native(Arc::new(self.applications)),
            local_graph,
            stop,
            observer,
            self.raft,
        )
    }
}

impl HostRaft {
    /// Start one node-owned Raft cell host before public ingress opens. The
    /// script must belong to the active compiled deployment. Preparation runs
    /// on the node executor; `bind` installs the resulting SDK handles in the
    /// application's ingress. A failed preparation or binding refuses startup
    /// and joins acquired work. Require `--data-dir` with a persistent absolute
    /// directory. Remote peer routes require a fleet bucket for shared peer
    /// authentication. Raft-enabled daemons pin their deployment until process restart;
    /// live deployment reload does not yet rebind Raft definitions safely.
    pub fn raft_cells<F, Fut>(
        self,
        script: impl Into<String>,
        prepare: F,
        bind: impl FnOnce(crate::application::consensus::RaftCells) -> anyhow::Result<()>
            + Send
            + 'static,
    ) -> anyhow::Result<NativeDaemon>
    where
        F: FnOnce(super::NativeRaftNode) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = anyhow::Result<super::NativeRaftCells>> + Send + 'static,
    {
        self.raft_cells_with_startup(script, prepare, move |cells| {
            std::future::ready(bind(cells))
        })
    }

    /// Serve a newly provisioned managed SQL namespace from an initial voter.
    /// The daemon discovers the first full-range group, checks its rooted archive,
    /// and establishes a fresh quorum before handing the selected history to
    /// `bind`. The same path can reopen a retained initial voter while that
    /// first group and membership remain selected.
    ///
    /// Use the operator workflow to admit capacity and provision the group.
    /// `timeout` bounds archive observation, local attachment and quorum together.
    /// A failed or interrupted barrier closes the installed host before exit.
    pub fn managed_sql_namespace<F, Fut, Bind, Bound>(
        self,
        script: impl Into<String>,
        namespace: (ClusterId, NamespaceId),
        timeout: std::time::Duration,
        prepare: F,
        bind: Bind,
    ) -> anyhow::Result<NativeDaemon>
    where
        F: FnOnce(super::NativeRaftNode) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = anyhow::Result<super::NativeRaftCells>> + Send + 'static,
        Bind: FnOnce(RaftCells, GroupHistory) -> Bound + Send + 'static,
        Bound: std::future::Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        self.raft_cells_with_startup(script, prepare, move |cells| async move {
            let (cluster, namespace) = namespace;
            let history = RaftCellsOperator::new(&cells)
                .start_managed_namespace_first_group(cluster, namespace, timeout)
                .await?;
            bind(cells, history).await
        })
    }

    /// Run asynchronous application readiness after starting the node-owned
    /// Raft transport and before opening public ingress. For the first managed
    /// group, call [`RaftCellsOperator::start_managed_first_group`](crate::raft::hosting::RaftCellsOperator::start_managed_first_group)
    /// with the planned history. It can wait while the operator provisions the
    /// group. Failure or cancellation closes the installed Raft owner and joins
    /// its work. Node-lease renewal and log maintenance continue while readiness
    /// waits; public ingress remains closed.
    pub fn raft_cells_with_startup<F, Fut, Bind, Bound>(
        mut self,
        script: impl Into<String>,
        prepare: F,
        bind: Bind,
    ) -> anyhow::Result<NativeDaemon>
    where
        F: FnOnce(super::NativeRaftNode) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = anyhow::Result<super::NativeRaftCells>> + Send + 'static,
        Bind: FnOnce(crate::application::consensus::RaftCells) -> Bound + Send + 'static,
        Bound: std::future::Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        anyhow::ensure!(
            self.host.raft.is_none(),
            "only one Raft cell host may own a node directory"
        );
        let script = script.into();
        anyhow::ensure!(
            !script.is_empty(),
            "Raft application script must not be empty"
        );
        self.host.raft = Some(super::native_raft::Startup {
            recovery: self.recovery,
            script,
            prepare: Box::new(move |node| Box::pin(prepare(node))),
            bind: Box::new(move |cells| Box::pin(bind(cells))),
        });
        Ok(self.host)
    }
}

/// Immutable compiled code registrations shared by library nodes and the CLI.
#[derive(Clone, Default)]
pub struct CompiledApplications {
    #[cfg(all(test, feature = "pglite", unix))]
    pub(super) qualification: Option<(
        std::path::PathBuf,
        Option<cellar_pglite::standby::StandbyOptions>,
        cellar_pglite::limits::StorageLimits,
    )>,
    factories: HashMap<(String, String), Arc<ApplicationFactory>>,
    runtime_inventories: HashMap<String, String>,
}

impl CompiledApplications {
    /// Register the immutable runtime identity captured before node startup.
    /// This is process metadata, not a dynamic runtime loader or an SDK grant.
    pub fn runtime_inventory(
        mut self,
        feature: impl Into<String>,
        sha256: impl Into<String>,
    ) -> anyhow::Result<Self> {
        let feature = feature.into();
        let sha256 = sha256.into();
        anyhow::ensure!(
            matches!(
                feature.as_str(),
                crate::protocol::FEATURE_EMBEDDED_PYTHON_V1 | crate::protocol::FEATURE_NODE_V1
            ),
            "unsupported process runtime inventory"
        );
        anyhow::ensure!(
            sha256.len() == 64
                && sha256
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "invalid process runtime inventory SHA-256"
        );
        anyhow::ensure!(
            !self.runtime_inventories.contains_key(&feature),
            "duplicate process runtime inventory"
        );
        self.runtime_inventories.insert(feature, sha256);
        Ok(self)
    }

    fn validate_runtime_inventory(
        &self,
        native: &crate::protocol::NativeDeployment,
        executable: &crate::protocol::NativeArtifact,
    ) -> anyhow::Result<()> {
        let declared_node = native.node.iter().find(|environment| {
            environment.target == executable.target
                && environment.executable_sha256 == executable.sha256
        });
        let expected_node = self
            .runtime_inventories
            .get(crate::protocol::FEATURE_NODE_V1);
        anyhow::ensure!(
            declared_node.map(|environment| &environment.inventory_sha256) == expected_node,
            "deployment Node inventory differs from the compiled process; replace the process before admission"
        );
        let declared = native.python.iter().find(|environment| {
            environment.target == executable.target
                && environment.executable_sha256 == executable.sha256
        });
        let expected = self
            .runtime_inventories
            .get(crate::protocol::FEATURE_EMBEDDED_PYTHON_V1);
        anyhow::ensure!(declared.map(|environment| &environment.inventory_sha256) == expected, "deployment Python inventory differs from the compiled process; replace the process before admission");
        Ok(())
    }

    /// Register one script and code version before constructing a generation.
    pub fn register(
        mut self,
        script: impl Into<String>,
        version: impl Into<String>,
        factory: impl Fn() -> anyhow::Result<Arc<dyn Application>> + Send + Sync + 'static,
    ) -> anyhow::Result<Self> {
        let script = script.into();
        let version = version.into();
        anyhow::ensure!(
            !script.is_empty(),
            "native application script must not be empty"
        );
        anyhow::ensure!(
            !version.is_empty(),
            "native application version must not be empty"
        );
        let key = (script, version);
        anyhow::ensure!(
            !self.factories.contains_key(&key),
            "duplicate compiled application {} at version {}",
            key.0,
            key.1
        );
        self.factories.insert(key, Arc::new(factory));
        Ok(self)
    }

    pub(super) fn namespace_class(
        &self,
        script: &str,
        version: &str,
        class: &str,
        configuration: &crate::application::consensus::NativeCellConfiguration,
    ) -> anyhow::Result<Arc<crate::application::consensus::RaftClass>> {
        let factory = self
            .factories
            .get(&(script.to_owned(), version.to_owned()))
            .ok_or_else(|| {
                anyhow::anyhow!("no compiled application registered for {script} at {version}")
            })?;
        let application = factory()?;
        if configuration.crons.is_empty()
            && configuration.services.is_empty()
            && configuration.asset_binding.is_none()
        {
            anyhow::ensure!(
                configuration.cron_history.is_none(),
                "cron history requires a schedule"
            );
            application.validate_configuration(&configuration.options(script))?;
        } else {
            let history = configuration.cron_history.as_ref();
            anyhow::ensure!(
                configuration.crons.is_empty() || history.is_some(),
                "cron provisioning requires deployment metadata"
            );
            if let Some(history) = history {
                anyhow::ensure!(
                    !configuration.crons.is_empty() && history.deployment_version == version,
                    "cron provisioning code version differs"
                );
            }
            application.validate_deployment(&LoadedDeployment {
                script_name: script.into(),
                version: version.into(),
                prefix: history.map_or_else(String::new, |history| history.prefix.clone()),
                options: configuration.options(script),
                native: None,
                event_streams: Vec::new(),
                asset_binding: configuration.asset_binding.clone(),
                loader_bindings: Vec::new(),
                assets: None,
                services: configuration.services.clone(),
                crons: configuration.crons.clone(),
                cron_revision: history.and_then(|history| history.schedule_revision.clone()),
                containers: Vec::new(),
                fence_image: None,
                container_images: Vec::new(),
            })?;
        }
        anyhow::ensure!(
            !application.supports_cell(class) && !application.supports_workflow(class),
            crate::application::consensus::RegistrationError::UnsupportedFactory(class.into())
        );
        let definition = application.resolve_raft_class(class)?;
        definition.validate_cell_factory()?;
        anyhow::ensure!(
            definition.name() == class,
            "compiled Raft class differs from the plan"
        );
        Ok(definition)
    }

    fn check_registrations(&self, package: &crate::native_deploy::Package) -> anyhow::Result<()> {
        let executable = crate::native_deploy::current_executable_identity()?;
        // Validate every registration before invoking any application factory.
        for manifest in std::iter::once(&package.primary).chain(&package.cohosted) {
            let native = manifest.native.as_ref().unwrap();
            self.validate_runtime_inventory(native, executable)?;
            anyhow::ensure!(
                native
                    .artifacts
                    .iter()
                    .any(|artifact| artifact == executable),
                "running executable is not declared for native application {}",
                manifest.script_name
            );
            anyhow::ensure!(
                self.factories.contains_key(&(
                    manifest.script_name.clone(),
                    native.application_version.clone()
                )),
                "no compiled application registered for script {} at version {}",
                manifest.script_name,
                native.application_version
            );
        }
        Ok(())
    }

    fn check_package(&self, package: &crate::native_deploy::Package) -> anyhow::Result<()> {
        self.check_registrations(package)?;
        for manifest in std::iter::once(&package.primary).chain(&package.cohosted) {
            let native = manifest.native.as_ref().unwrap();
            let application = self.factories[&(
                manifest.script_name.clone(),
                native.application_version.clone(),
            )]()?;
            let workflows = manifest
                .raw_metadata
                .get("bindings")
                .and_then(serde_json::Value::as_array)
                .into_iter()
                .flatten()
                .filter(|binding| binding["type"] == "workflow")
                .filter_map(|binding| binding["class_name"].as_str());
            crate::native_worker::validate_application_classes(
                application.as_ref(),
                &manifest.script_name,
                manifest.do_classes.iter().map(String::as_str),
                workflows,
            )?;
        }
        Ok(())
    }

    fn build(
        &self,
        graph: &DeploymentGraph,
    ) -> anyhow::Result<HashMap<String, Arc<dyn Application>>> {
        // Validate the entire graph before invoking application factories.
        let deployments = || std::iter::once(&graph.primary).chain(&graph.cohosted);
        let mut scripts = BTreeSet::new();
        for deployment in deployments() {
            anyhow::ensure!(
                scripts.insert(&deployment.script_name),
                "duplicate native application script {}",
                deployment.script_name
            );
            anyhow::ensure!(
                deployment.options.script_name == deployment.script_name,
                "native application script disagrees with its Worker configuration"
            );
            let version = registration_version(deployment);
            anyhow::ensure!(
                self.factories.contains_key(&(deployment.script_name.clone(), version.to_string())),
                "no compiled application registered for script {} at version {}; deploy an executable containing this version",
                deployment.script_name,
                version
            );
            if let Some(native) = &deployment.native {
                native.validate()?;
                let executable = crate::native_deploy::current_executable_identity()?;
                self.validate_runtime_inventory(native, executable)?;
                anyhow::ensure!(native.artifacts.iter().any(|a| a == executable),
                    "running executable is not declared for native application {} at code version {} on target {}; install a declared artifact before serving",
                    deployment.script_name, version, executable.target);
            }
        }
        deployments()
            .map(|deployment| {
                let factory = &self.factories[&(
                    deployment.script_name.clone(),
                    registration_version(deployment).to_string(),
                )];
                let application = factory().with_context(|| {
                    format!(
                        "construct compiled application {} at version {}",
                        deployment.script_name, deployment.version
                    )
                })?;
                application
                    .validate_deployment(deployment)
                    .with_context(|| {
                        format!(
                            "validate compiled application {} configuration",
                            deployment.script_name
                        )
                    })?;
                Ok((deployment.script_name.clone(), application))
            })
            .collect()
    }
}

fn registration_version(deployment: &crate::fleet::LoadedDeployment) -> &str {
    deployment
        .native
        .as_ref()
        .map(|native| native.application_version.as_str())
        .unwrap_or(&deployment.version)
}

#[derive(Clone)]
pub(super) enum Backend {
    Native(Arc<CompiledApplications>),
}

impl Backend {
    pub(super) fn is_native(&self) -> bool {
        matches!(self, Self::Native(_))
    }

    pub(super) fn build(
        &self,
        id: GenerationId,
        graph: DeploymentGraph,
        options: GenerationOptions,
    ) -> anyhow::Result<Generation> {
        match self {
            Self::Native(applications) => {
                let registered = applications.build(&graph)?;
                let generation = Generation::build_native(id, graph, options, registered)?;
                #[cfg(all(test, feature = "pglite", unix))]
                if let Some((helper, standby, limits)) = &applications.qualification {
                    let configured = generation
                        .with_pglite_helper(helper.clone())?
                        .with_pglite_limits(*limits)?;
                    return match standby {
                        Some(options) => configured.with_pglite_standby(options.clone()),
                        None => Ok(configured),
                    };
                }
                Ok(generation)
            }
        }
    }
}

#[cfg(test)]
#[path = "native_tests.rs"]
mod tests;
