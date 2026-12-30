// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! In-process requests through the production embedded node.

use anyhow::{ensure, Result};
use bytes::Bytes;
use cellule::sdk::*;
#[path = "../../crates/cellule-container/sandboxd/deployment.rs"]
mod deployment;
pub use deployment::CLASS;
pub(super) use deployment::NAME;
use http_body_util::{BodyExt, Full};
use rand::RngCore;
use serde_json::Value;
use std::{path::PathBuf, sync::Arc, time::Duration};

pub struct Host {
    node: Node,
    ingress: IngressHandle,
    _listener: tokio::net::TcpListener,
}

impl Host {
    pub async fn start(
        directory: PathBuf,
        capacity: usize,
        handler_seconds: u64,
        create: impl Fn() -> Arc<dyn Cell> + Send + Sync + 'static,
    ) -> Result<Self> {
        let create = Arc::new(create);
        let applications = CompiledApplications::default().register(NAME, "v1", move || {
            let create = create.clone();
            let app = Registry::new(|context, event| {
                Box::pin(async move {
                    let Invocation::Fetch(request) = event else {
                        return Ok(Output::Done);
                    };
                    let name = request.url.rsplit('/').next().unwrap_or_default();
                    ensure!(!name.is_empty(), "missing cell name");
                    let cell = context.namespace("JOBS")?.get_by_name(name);
                    Ok(Output::Http(cell.fetch(&context, request).await?))
                })
            })
            .cell(CLASS, move |_, _| Ok(create()))?;
            Ok(Arc::new(app))
        })?;

        // Reserve a loopback address for the host identity. Only this process
        // submits requests, through the ingress handle below.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let public_address = listener.local_addr()?;
        let internal_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let internal_address = internal_listener.local_addr()?;
        let signer = Arc::new(PeerProbeSigner::generate());
        let actor = deployment::actor(&signer, handler_seconds);
        let mut config = NodeConfig::new(
            ActorIdentity {
                node: NAME.into(),
                region: "local".into(),
                advertise: internal_address.to_string(),
            },
            actor,
            directory,
        );
        config.maintenance.rebalance = false;
        config.runtime.handler_budget = Duration::from_secs(handler_seconds);
        config.expose_errors = true;
        let mut key = [0; 32];
        rand::rngs::OsRng.try_fill_bytes(&mut key)?;
        let executor = tokio::runtime::Handle::current();
        let (node, ingress) = Node::start_external(
            config,
            ExternalNodeServices {
                wall_clock: None,
                http_client: None,
                host_executor: executor.clone(),
                core_executor: executor,
                public_address,
                ingress_capacity: capacity,
                internal_listener,
                // Only a local HTTP peer exists in this example. Avoid proxy
                // discovery and OS trust-store loading on every cold launch.
                // This client is separate from application HTTP egress.
                peer_http: reqwest::Client::builder()
                    .no_proxy()
                    .tls_built_in_root_certs(false)
                    .build()?,
                peer_auth: Arc::new(PeerAuth::new(key, NAME)?),
                probe_signer: signer,
                fleet: None,
                containers: None,
                metrics: None,
            },
            deployment::graph(),
            applications,
        )
        .await?;
        Ok(Self {
            node,
            ingress,
            _listener: listener,
        })
    }

    pub async fn call(&self, name: &str, method: &str, body: Bytes) -> Result<Value> {
        let request = hyper::Request::builder()
            .method(method)
            .uri(format!("http://local/{name}"))
            .body(Full::new(body))?;
        let response = self.ingress.call(request).await;
        let status = response.status();
        let bytes = response.into_body().collect().await?.to_bytes();
        ensure!(
            status.is_success(),
            "cell returned {status}: {}",
            String::from_utf8_lossy(&bytes)
        );
        Ok(serde_json::from_slice(&bytes)?)
    }

    pub async fn shutdown(self) -> Result<()> {
        self.ingress.close_admission();
        let outcome = self.node.shutdown(ShutdownMode::Preserve).await?;
        let NodeOutcome::Stopped(report) = outcome else {
            anyhow::bail!("node failed: {outcome:?}");
        };
        ensure!(
            report.ingress_drained
                && report.application_work_drained
                && report.cells_drained
                && report.pending_dispatches == 0
                && !report.drain_timed_out,
            "incomplete shutdown: {report:?}"
        );
        Ok(())
    }
}
