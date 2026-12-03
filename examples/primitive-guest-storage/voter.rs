// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use anyhow::{ensure, Context as _, Result};
use cellar::{
    engine_api::WorkerConfigOptions,
    fleet::LoadedDeployment,
    sdk::{Application, DeploymentGraph, Host},
};
use cellar_primitive_coverage::{
    configuration::{Config, Mode, Namespace},
    guest_storage_observe, unmanaged,
};
use std::{path::PathBuf, sync::Arc};

const SCRIPT: &str = "primitive-guest-storage";
const VERSION: &str = "1";
pub const CLASS: &str = "StorageProbe";
pub const PEER_CLASS: &str = "StoragePeer";
const BINDING: &str = "PROBES";
pub const INITIALIZER: &str = include_str!("schema.sql");
// The shared fixture's second namespace uses the guest class defined here.
const NAMESPACES: [(Namespace, &str); 2] =
    [(Namespace::Probe, CLASS), (Namespace::Sql, PEER_CLASS)];

fn deployment(with_peer: bool) -> DeploymentGraph {
    let mut classes = vec![CLASS.into()];
    let mut bindings = vec![(BINDING.into(), CLASS.into())];
    if with_peer {
        classes.push(PEER_CLASS.into());
        bindings.push(("PEERS".into(), PEER_CLASS.into()));
    }
    DeploymentGraph::single(LoadedDeployment {
        event_streams: vec![],
        native: None,
        options: WorkerConfigOptions {
            src: String::new(),
            script_name: SCRIPT.into(),
            do_classes: classes,
            bindings,
            blob_bindings: vec![],
            sql_bindings: vec![],
            kv_bindings: vec![],
            queue_bindings: vec![],
            stream_bindings: vec![],
            queue_consumers: vec![],
            workflow_bindings: vec![],
            vars: vec![],
            node: SCRIPT.into(),
            modules: vec![],
            compat: Default::default(),
        },
        script_name: SCRIPT.into(),
        version: VERSION.into(),
        prefix: SCRIPT.into(),
        asset_binding: None,
        loader_bindings: vec![],
        assets: None,
        services: vec![],
        crons: vec![],
        cron_revision: None,
        containers: vec![],
        fence_image: None,
        container_images: vec![],
    })
}

fn provision_directory() -> Result<Option<PathBuf>> {
    let mut arguments = std::env::args_os().skip(1);
    if arguments
        .next()
        .is_some_and(|argument| argument == "provision")
    {
        let directory = arguments
            .next()
            .context("provision needs a private directory")?;
        ensure!(arguments.next().is_none(), "provision takes one directory");
        return Ok(Some(directory.into()));
    }
    Ok(None)
}

pub struct Voter {
    config: Arc<Config>,
    provision_directory: Option<PathBuf>,
    with_peer: bool,
}

impl Voter {
    pub fn from_env(backend: &str, with_peer: bool) -> Result<Self> {
        let provision_directory = provision_directory()?;
        let config = Arc::new(Config::from_env()?);
        ensure!(
            config.mode == Mode::Unmanaged,
            "{backend} storage voter requires unmanaged provisioning"
        );
        Ok(Self {
            config,
            provision_directory,
            with_peer,
        })
    }

    pub fn run(
        self,
        application: Arc<dyn Application>,
        start_host: impl FnOnce(Host) -> Result<()>,
    ) -> Result<()> {
        let graph = deployment(self.with_peer);
        let namespaces = if self.with_peer {
            &NAMESPACES[..]
        } else {
            &NAMESPACES[..1]
        };
        let config = self.config;
        if let Some(directory) = self.provision_directory {
            application.validate_deployment(&graph.primary)?;
            return tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()?
                .block_on(unmanaged::provision_namespaces(
                    &config,
                    application,
                    &directory,
                    namespaces,
                ));
        }
        let (server, observer) = if self.with_peer {
            let (server, bind) = guest_storage_observe::Server::prepare(config.clone())?;
            (Some(server), Some(bind))
        } else {
            (None, None)
        };
        let host = Host::local(graph)
            .register(SCRIPT, VERSION, move || Ok(application.clone()))?
            .raft_cells(
                SCRIPT,
                move |native| async move {
                    unmanaged::prepare_namespaces(config, native, namespaces).await
                },
                move |service| {
                    if let Some(bind) = observer {
                        bind.send(service).map_err(|_| {
                            anyhow::anyhow!("guest storage observer stopped during startup")
                        })?;
                    }
                    Ok(())
                },
            )?;
        let result = start_host(host);
        if let Some(server) = server {
            return result.and(server.shutdown());
        }
        result
    }
}
