// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use anyhow::{ensure, Context as _, Result};
use cellar::{
    engine_api::WorkerConfigOptions,
    fleet::LoadedDeployment,
    sdk::{
        consensus::{Durability, RaftImageStorage, RaftNamespaceRegistration},
        Application, DeploymentGraph, Host,
    },
};
use cellar_primitive_coverage::{
    configuration::{Config, Mode, Namespace, Target, INITIAL_VOTERS},
    guest_storage_observe, managed, unmanaged,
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

struct Prepared {
    archive: Option<guest_storage_observe::ArchiveLocation>,
    declarations: Option<Vec<RaftNamespaceRegistration>>,
}

pub struct Voter {
    config: Arc<Config>,
    provision_directory: Option<PathBuf>,
}

impl Voter {
    pub fn from_env(backend: &str) -> Result<Self> {
        let provision_directory = provision_directory()?;
        let config = Arc::new(Config::from_env()?);
        if config.mode == Mode::Managed {
            ensure!(
                config.target == Target::Sql
                    && config.voters.len() == INITIAL_VOTERS
                    && config.image_storage()? == RaftImageStorage::Materialized
                    && config.durability()? == Durability::Quorum
                    && config.admin.is_some() == (config.slot == 0),
                "{backend} managed storage voter requires the materialized Quorum retry deployment"
            );
        }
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
                .block_on(async {
                    match config.mode {
                        Mode::Managed => {
                            managed::provision_namespaces(&config, application, &NAMESPACES).await
                        }
                        Mode::Unmanaged => {
                            unmanaged::provision_namespaces(
                                &config,
                                application,
                                &directory,
                                &NAMESPACES,
                            )
                            .await
                        }
                    }
                });
        }
        let (server, bind) = guest_storage_observe::Server::prepare(config.clone())?;
        let domain = server.domain();
        let prepared = Arc::new(OnceLock::new());
        let result = (|| {
            let host = Host::local(graph)
                .register(SCRIPT, VERSION, move || Ok(application.clone()))?
                .raft_cells_with_startup(
                    SCRIPT,
                    {
                        let (config, domain, prepared) =
                            (config.clone(), domain.clone(), prepared.clone());
                        move |native| async move {
                            let archive = if config.durability()? == Durability::S3 {
                                Some(guest_storage_observe::ArchiveLocation::new(
                                    native.data_dir.clone(),
                                    SCRIPT,
                                    CLASS,
                                )?)
                            } else {
                                None
                            };
                            let (cells, declarations) = match config.mode {
                                Mode::Managed => {
                                    let (cells, declarations) = managed::prepare_namespaces(
                                        config,
                                        domain,
                                        native,
                                        &NAMESPACES,
                                    )
                                    .await?;
                                    (cells, Some(declarations))
                                }
                                Mode::Unmanaged => (
                                    unmanaged::prepare_namespaces(config, native, &NAMESPACES)
                                        .await?,
                                    None,
                                ),
                            };
                            ensure!(
                                prepared
                                    .set(Prepared {
                                        archive,
                                        declarations
                                    })
                                    .is_ok(),
                                "guest storage observer already prepared"
                            );
                            Ok(cells)
                        }
                    },
                    move |service| async move {
                        let prepared = prepared
                            .get()
                            .context("guest storage observer was not prepared")?;
                        bind.send(guest_storage_observe::Ready {
                            service: service.clone(),
                            archive: prepared.archive.clone(),
                            declarations: prepared.declarations.clone(),
                        })
                        .map_err(|_| {
                            anyhow::anyhow!("guest storage observer stopped during startup")
                        })?;
                        if config.mode == Mode::Managed {
                            managed::start(&config, &domain, &service).await?;
                        }
                        Ok(())
                    },
                )?;
            start_host(host)
        })();
        result.and(server.shutdown())
    }
}
