// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use anyhow::{ensure, Context as _, Result};
use cellar::{
    engine_api::WorkerConfigOptions,
    fleet::LoadedDeployment,
    sdk::{consensus::Durability, Application, DeploymentGraph, Host},
};
use cellar_primitive_coverage::{
    configuration::{Config, Mode, Namespace},
    guest_storage_observe, unmanaged,
};
use std::{
    path::PathBuf,
    sync::{Arc, OnceLock},
};

const SCRIPT: &str = "primitive-guest-storage";
const VERSION: &str = "1";
pub const CLASS: &str = "StorageProbe";
pub const PEER_CLASS: &str = "StoragePeer";
const BINDING: &str = "PROBES";
pub const INITIALIZER: &str = include_str!("schema.sql");
// The shared fixture's second namespace uses the guest class defined here.
const NAMESPACES: [(Namespace, &str); 2] =
    [(Namespace::Probe, CLASS), (Namespace::Sql, PEER_CLASS)];

fn deployment() -> DeploymentGraph {
    DeploymentGraph::single(LoadedDeployment {
        event_streams: vec![],
        native: None,
        options: WorkerConfigOptions {
            src: String::new(),
            script_name: SCRIPT.into(),
            do_classes: vec![CLASS.into(), PEER_CLASS.into()],
            bindings: vec![
                (BINDING.into(), CLASS.into()),
                ("PEERS".into(), PEER_CLASS.into()),
            ],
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
}

impl Voter {
    pub fn from_env(backend: &str) -> Result<Self> {
        let provision_directory = provision_directory()?;
        let config = Arc::new(Config::from_env()?);
        ensure!(
            config.mode == Mode::Unmanaged,
            "{backend} storage voter requires unmanaged provisioning"
        );
        Ok(Self {
            config,
            provision_directory,
        })
    }

    pub fn run(
        self,
        application: Arc<dyn Application>,
        start_host: impl FnOnce(Host) -> Result<()>,
    ) -> Result<()> {
        let graph = deployment();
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
                    &NAMESPACES,
                ));
        }
        let (server, bind) = guest_storage_observe::Server::prepare(config.clone())?;
        let archive = Arc::new(OnceLock::new());
        let prepare_archive = archive.clone();
        let host = Host::local(graph)
            .register(SCRIPT, VERSION, move || Ok(application.clone()))?
            .raft_cells(
                SCRIPT,
                move |native| async move {
                    if config.durability()? == Durability::S3 {
                        let location = guest_storage_observe::ArchiveLocation::new(
                            native.data_dir.clone(),
                            SCRIPT,
                            CLASS,
                        )?;
                        ensure!(
                            prepare_archive.set(location).is_ok(),
                            "guest archive observer already prepared"
                        );
                    }
                    unmanaged::prepare_namespaces(config, native, &NAMESPACES).await
                },
                move |service| {
                    bind.send(guest_storage_observe::Ready {
                        service,
                        archive: archive.get().cloned(),
                    })
                    .map_err(|_| anyhow::anyhow!("guest storage observer stopped during startup"))
                },
            )?;
        let result = start_host(host);
        result.and(server.shutdown())
    }
}
