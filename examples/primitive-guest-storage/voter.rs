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
    guest_storage_observe::{self, AdmissionProbe, AdmissionUsage, BindingObservation},
    managed, unmanaged,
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
const ADMISSION_PROBE_LIMIT: usize = 3;
pub const INITIALIZER: &str = include_str!("schema.sql");

fn deployment(peer_class: &str, sql_binding: bool, vars: Vec<(String, String)>) -> DeploymentGraph {
    let (bindings, sql_bindings) = if sql_binding {
        (
            vec![(BINDING.into(), CLASS.into())],
            vec![
                ("DB".into(), "guest-db".into()),
                ("DB_NEIGHBOR".into(), "guest-db-neighbor".into()),
            ],
        )
    } else {
        (
            vec![
                (BINDING.into(), CLASS.into()),
                ("PEERS".into(), peer_class.into()),
            ],
            vec![],
        )
    };
    DeploymentGraph::single(LoadedDeployment {
        event_streams: vec![],
        native: None,
        options: WorkerConfigOptions {
            src: String::new(),
            script_name: SCRIPT.into(),
            do_classes: vec![CLASS.into(), peer_class.into()],
            bindings,
            blob_bindings: vec![],
            sql_bindings,
            kv_bindings: vec![],
            queue_bindings: vec![],
            stream_bindings: vec![],
            queue_consumers: vec![],
            workflow_bindings: vec![],
            vars,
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

fn probe_enabled(name: &str) -> Result<bool> {
    match std::env::var(name) {
        Err(std::env::VarError::NotPresent) => Ok(false),
        Ok(value) if value == "1" => Ok(true),
        _ => anyhow::bail!("{name} must be 1"),
    }
}

pub struct Voter {
    config: Arc<Config>,
    provision_directory: Option<PathBuf>,
    sql_binding: bool,
    named_binding: bool,
    alarm: bool,
    admission_probe: bool,
}

impl Voter {
    pub fn from_env(backend: &str) -> Result<Self> {
        let provision_directory = provision_directory()?;
        let config = Arc::new(Config::from_env()?);
        let sql_binding = probe_enabled("CELLAR_PRIMITIVE_GUEST_SQL_BINDING")?;
        let named_binding = probe_enabled("CELLAR_PRIMITIVE_GUEST_NAMED_BINDING")?;
        let alarm = probe_enabled("CELLAR_PRIMITIVE_GUEST_ALARM")?;
        let admission_probe = probe_enabled("CELLAR_PRIMITIVE_GUEST_ADMISSION_PROBE")?;
        ensure!(
            !admission_probe || named_binding,
            "the guest admission probe requires the named binding diagnostic"
        );
        ensure!(
            [sql_binding, named_binding, alarm]
                .into_iter()
                .filter(|enabled| *enabled)
                .count()
                <= 1,
            "select one guest diagnostic"
        );
        if sql_binding || alarm {
            ensure!(
                config.target == Target::Sql
                    && config.voters.len() == INITIAL_VOTERS
                    && config.admin.is_some() == (config.mode == Mode::Managed && config.slot == 0),
                "the guest SQL and alarm diagnostics require RF3 SQL placement"
            );
        }
        ensure!(
            !alarm
                || (config.mode == Mode::Unmanaged
                    && config.image_storage()? == RaftImageStorage::Materialized
                    && config.durability()? == Durability::Quorum),
            "the guest alarm diagnostic requires unmanaged materialized Quorum"
        );
        if config.mode == Mode::Managed {
            ensure!(
                config.target == Target::Sql && config.admin.is_some() == (config.slot == 0),
                "{backend} managed storage voter requires the RF3 storage deployment"
            );
        }
        ensure!(
            config.voters.len() == INITIAL_VOTERS
                || (config.mode == Mode::Managed && !sql_binding && !named_binding && !alarm),
            "only managed guest storage can configure a standby"
        );
        Ok(Self {
            config,
            provision_directory,
            sql_binding,
            named_binding,
            alarm,
            admission_probe,
        })
    }

    pub fn admission_limit(&self) -> Option<usize> {
        self.admission_probe.then_some(ADMISSION_PROBE_LIMIT)
    }

    pub fn run<A: Application>(
        self,
        application: Arc<A>,
        admission_usage: fn(&A) -> AdmissionUsage,
        start_host: impl FnOnce(Host) -> Result<()>,
    ) -> Result<()> {
        let admission = self.admission_limit().map(|limit| {
            let application = application.clone();
            AdmissionProbe::new(limit, move || admission_usage(&application))
        });
        let application: Arc<dyn Application> = application;
        let peer = if self.sql_binding {
            Namespace::Sql.class()
        } else {
            PEER_CLASS
        };
        let namespaces = [(Namespace::Probe, CLASS), (Namespace::Sql, peer)];
        let config = self.config;
        let vars = if self.alarm {
            vec![
                (
                    "ALARM_OBSERVER".into(),
                    guest_storage_observe::alarm_observer_url(&config)?,
                ),
                ("ALARM_OBSERVER_TOKEN".into(), config.token()?),
            ]
        } else {
            Vec::new()
        };
        let graph = deployment(peer, self.sql_binding, vars);
        if let Some(directory) = self.provision_directory {
            application.validate_deployment(&graph.primary)?;
            return tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()?
                .block_on(async {
                    match config.mode {
                        Mode::Managed => {
                            managed::provision_namespaces(&config, application, &namespaces).await
                        }
                        Mode::Unmanaged => {
                            unmanaged::provision_namespaces(
                                &config,
                                application,
                                &directory,
                                &namespaces,
                            )
                            .await
                        }
                    }
                });
        }
        let binding = if self.sql_binding {
            Some(BindingObservation::Sql {
                script: SCRIPT,
                source: CLASS,
            })
        } else if self.named_binding {
            Some(BindingObservation::Named {
                script: SCRIPT,
                source: CLASS,
                peer: PEER_CLASS,
            })
        } else if self.alarm {
            Some(BindingObservation::Alarm)
        } else {
            None
        };
        let (server, bind) =
            guest_storage_observe::Server::prepare(config.clone(), binding, admission)?;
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
                                        &namespaces,
                                    )
                                    .await?;
                                    (cells, Some(declarations))
                                }
                                Mode::Unmanaged => (
                                    unmanaged::prepare_namespaces(config, native, &namespaces)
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
