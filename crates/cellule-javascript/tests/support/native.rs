// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![allow(clippy::disallowed_methods)]
use anyhow::Result;
use cellule::sdk::*;
use std::{path::Path, sync::Arc, time::Duration};
#[path = "../../../cellule/tests/support/html.rs"]
#[allow(dead_code)]
pub(super) mod fixture;

pub(super) const SCRIPT: &str = "javascript-test";
pub(super) const OPERATION_DEADLINE_MS: u64 = 5_000;

#[allow(dead_code)] // Shared tests select either the default or mixed-class host.
pub async fn start(path: &Path, application: Arc<dyn Application>) -> Result<(Node, String)> {
    start_configured(path, application, |_, _, _| {}).await
}

#[allow(dead_code)]
pub async fn start_with(
    path: &Path,
    application: Arc<dyn Application>,
    classes: Vec<String>,
    bindings: Vec<(String, String)>,
) -> Result<(Node, String)> {
    start_with_configuration(path, application, classes, bindings, |_, _, _| {}).await
}

/// Select a host policy, services and deployment for a focused boundary test
/// while preserving defaults for existing language-adapter tests.
#[allow(dead_code)]
pub async fn start_configured(
    path: &Path,
    application: Arc<dyn Application>,
    configure: impl FnOnce(
        &mut NodeConfig,
        &mut NodeServices,
        &mut cellule::generation::DeploymentGraph,
    ),
) -> Result<(Node, String)> {
    start_with_configuration(
        path,
        application,
        vec!["Counter".into()],
        vec![("COUNTERS".into(), "Counter".into())],
        configure,
    )
    .await
}

pub async fn start_with_configuration(
    path: &Path,
    application: Arc<dyn Application>,
    classes: Vec<String>,
    bindings: Vec<(String, String)>,
    configure: impl FnOnce(
        &mut NodeConfig,
        &mut NodeServices,
        &mut cellule::generation::DeploymentGraph,
    ),
) -> Result<(Node, String)> {
    start_named_configuration(path, application, SCRIPT, classes, bindings, configure).await
}

/// Distinct authenticated identities for a real multi-node adapter fixture.
#[allow(dead_code)]
pub async fn start_named(
    path: &Path,
    application: Arc<dyn Application>,
    name: &str,
    configure: impl FnOnce(
        &mut NodeConfig,
        &mut NodeServices,
        &mut cellule::generation::DeploymentGraph,
    ),
) -> Result<(Node, String)> {
    start_named_configuration(
        path,
        application,
        name,
        vec!["Counter".into()],
        vec![("COUNTERS".into(), "Counter".into())],
        configure,
    )
    .await
}

async fn start_named_configuration(
    path: &Path,
    application: Arc<dyn Application>,
    name: &str,
    classes: Vec<String>,
    bindings: Vec<(String, String)>,
    configure: impl FnOnce(
        &mut NodeConfig,
        &mut NodeServices,
        &mut cellule::generation::DeploymentGraph,
    ),
) -> Result<(Node, String)> {
    let Prepared {
        mut config,
        mut services,
        mut graph,
        applications,
        url,
    } = prepare_named(path, application, name, classes, bindings).await?;
    configure(&mut config, &mut services, &mut graph);
    Ok((
        Node::start(config, services, graph, applications).await?,
        url,
    ))
}

/// One named host's configuration, services and deployment before it starts.
#[allow(dead_code)]
pub struct Prepared {
    pub config: NodeConfig,
    pub services: NodeServices,
    pub graph: cellule::generation::DeploymentGraph,
    pub applications: CompiledApplications,
    pub url: String,
}

/// Prepare a named host for a caller that chooses how its ingress starts.
#[allow(dead_code)]
pub async fn prepare_named(
    path: &Path,
    application: Arc<dyn Application>,
    name: &str,
    classes: Vec<String>,
    bindings: Vec<(String, String)>,
) -> Result<Prepared> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let internal_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let internal = internal_listener.local_addr()?;
    let signer = Arc::new(PeerProbeSigner::generate());
    let actor = ActorOptions {
        core: ActorPolicy {
            max_resident: 16,
            max_cached_routes: 16,
            max_activations: 8,
            max_evictions: 4,
            max_releases: 4,
            max_outbound_websockets: 8,
            ownership_on_evict: OwnershipOnEvict::Sticky,
            require_node_lease: true,
            peer_protocol: cellule::peer_auth::PROTOCOL_VERSION,
            operation_deadline_ms: Some(OPERATION_DEADLINE_MS),
            owner_log_recovery_backoff_ms: 50,
            owner_log_recovery_attempts: 3,
            alarm_resident_ms: 100,
            idle_evict_ms: None,
            pressure: Default::default(),
        },
        lease_ttl_ms: 1_000,
        placement_weight: 1,
        generation: signer.public_key_hex(),
        resume_generation: None,
    };
    let mut config = NodeConfig::new(
        ActorIdentity {
            node: name.into(),
            region: "test".into(),
            advertise: internal.to_string(),
        },
        actor,
        path.to_path_buf(),
    );
    config.maintenance.rebalance = false;
    // The deadline cases check the text that the adapter lets out of a guest.
    config.expose_errors = true;
    config.runtime.handler_budget = Duration::from_millis(250);
    let executor = tokio::runtime::Handle::current();
    let peer_http = reqwest::Client::new();
    let peer_auth = Arc::new(PeerAuth::new([31; 32], name)?);
    let services = NodeServices {
        wall_clock: None,
        http_client: None,
        host_executor: executor.clone(),
        core_executor: executor,
        listener,
        internal_listener,
        peer_http,
        peer_auth,
        probe_signer: signer,
        fleet: None,
        containers: None,
        metrics: None,
    };
    let mut graph = fixture::graph(SCRIPT, "", classes);
    graph.primary.options.bindings = bindings;
    graph.primary.options.vars = vec![("DOMAIN_MARKER".into(), name.into())];
    let applications = CompiledApplications::default()
        .register(SCRIPT, "test", move || Ok(application.clone()))?;
    Ok(Prepared {
        config,
        services,
        graph,
        applications,
        url: format!("http://{address}"),
    })
}
