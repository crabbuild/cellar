// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use anyhow::{ensure, Context as _, Result};
use cellar::{
    engine_api::WorkerConfigOptions,
    fleet::LoadedDeployment,
    sdk::{Application, DeploymentGraph, Host},
};
use cellar_javascript::{EventKind, JavaScriptApplication, Options, SharedCell, Source};
use cellar_primitive_coverage::{
    configuration::{Config, Mode, Namespace},
    unmanaged,
};
use sha2::{Digest, Sha256};
use std::{path::PathBuf, sync::Arc, time::Duration};

const SCRIPT: &str = "primitive-guest-storage";
const VERSION: &str = "1";
const CLASS: &str = "StorageProbe";
const BINDING: &str = "PROBES";
const INITIALIZER: &str = include_str!("schema.sql");
const NAMESPACES: [(Namespace, &str); 1] = [(Namespace::Probe, CLASS)];

pub fn register(source: Source) -> Result<Source> {
    source
        .events([EventKind::Fetch])
        .cell_events(CLASS, [EventKind::Fetch])
        .shared_cell(
            CLASS,
            SharedCell {
                schema_version: 1,
                schema_digest: Sha256::digest(INITIALIZER.as_bytes()).into(),
                initializer: INITIALIZER.into(),
            },
        )
}

pub fn options() -> Options {
    Options {
        turn_timeout: Duration::from_secs(2),
        ..Options::default()
    }
}

fn deployment() -> DeploymentGraph {
    DeploymentGraph::single(LoadedDeployment {
        event_streams: vec![],
        native: None,
        options: WorkerConfigOptions {
            src: String::new(),
            script_name: SCRIPT.into(),
            do_classes: vec![CLASS.into()],
            bindings: vec![(BINDING.into(), CLASS.into())],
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
        application: Arc<JavaScriptApplication>,
        configure_host: impl FnOnce(Host) -> Result<Host>,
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
        let stop = application.clone();
        configure_host(Host::local(graph))?
            .register(SCRIPT, VERSION, move || Ok(application.clone()))?
            .raft_cells(
                SCRIPT,
                move |native| async move {
                    unmanaged::prepare_namespaces(config, native, &NAMESPACES).await
                },
                |_| Ok(()),
            )?
            .run_until(async move { stop.stopped().await })
    }
}
