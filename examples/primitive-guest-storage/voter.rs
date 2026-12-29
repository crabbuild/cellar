// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use anyhow::{ensure, Context as _, Result};
use cellule::raft::hosting::{HostRaft, RaftNamespaceRegistration};
use cellule::{
    engine_api::WorkerConfigOptions,
    fleet::LoadedDeployment,
    sdk::{
        consensus::{Durability, RaftImageStorage},
        Application, DeploymentGraph, Host,
    },
};
use cellule_primitive_coverage::{
    configuration::{self, Config, Mode, Namespace, Target, INITIAL_VOTERS},
    guest_storage_observe::{self, AdmissionProbe, AdmissionUsage, BindingObservation},
    managed, queue, unmanaged,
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

/// The guest diagnostic a voter serves. Each selects the namespaces beside the
/// probe group and the guest bindings that reach them.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Diagnostic {
    Sql,
    Queue,
    Named,
    Alarm,
}

const DIAGNOSTICS: [(&str, Diagnostic); 4] = [
    ("CELLULE_PRIMITIVE_GUEST_SQL_BINDING", Diagnostic::Sql),
    ("CELLULE_PRIMITIVE_GUEST_QUEUE_BINDING", Diagnostic::Queue),
    ("CELLULE_PRIMITIVE_GUEST_NAMED_BINDING", Diagnostic::Named),
    ("CELLULE_PRIMITIVE_GUEST_ALARM", Diagnostic::Alarm),
];

/// Every namespace the voter opens and the class that serves it.
fn service_namespaces(diagnostic: Option<Diagnostic>) -> Vec<(Namespace, &'static str)> {
    let mut namespaces = vec![(Namespace::Probe, CLASS)];
    match diagnostic {
        // The guest consumes the queue. The cohosted native broker owns the DLQ.
        Some(Diagnostic::Queue) => namespaces.extend([
            (Namespace::GuestQueue, Namespace::GuestQueue.class()),
            (Namespace::DeadLetter, Namespace::DeadLetter.class()),
        ]),
        Some(Diagnostic::Sql) => namespaces.push((Namespace::Sql, Namespace::Sql.class())),
        _ => namespaces.push((Namespace::Sql, PEER_CLASS)),
    }
    namespaces
}

fn deployment(diagnostic: Option<Diagnostic>, vars: Vec<(String, String)>) -> DeploymentGraph {
    let (_, service) = service_namespaces(diagnostic)[1];
    let mut graph = DeploymentGraph::single(LoadedDeployment {
        event_streams: vec![],
        native: None,
        options: WorkerConfigOptions {
            src: String::new(),
            script_name: SCRIPT.into(),
            do_classes: vec![CLASS.into(), service.into()],
            bindings: vec![(BINDING.into(), CLASS.into())],
            blob_bindings: vec![],
            sql_bindings: vec![],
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
    });
    let options = &mut graph.primary.options;
    match diagnostic {
        Some(Diagnostic::Sql) => {
            options.sql_bindings = vec![
                ("DB".into(), "guest-db".into()),
                ("DB_NEIGHBOR".into(), "guest-db-neighbor".into()),
            ];
        }
        Some(Diagnostic::Queue) => {
            options.queue_bindings = queue::guest_bindings();
            options.queue_consumers = queue::guest_consumers();
            graph.cohosted = vec![queue::deployment(Namespace::DeadLetter)];
        }
        _ => options.bindings.push(("PEERS".into(), PEER_CLASS.into())),
    }
    graph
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
    diagnostic: Option<Diagnostic>,
    admission_probe: bool,
}

impl Voter {
    pub fn from_env(backend: &str) -> Result<Self> {
        let provision_directory = provision_directory()?;
        let config = Arc::new(Config::from_env()?);
        let mut diagnostic = None;
        for (name, selected) in DIAGNOSTICS {
            if probe_enabled(name)? {
                ensure!(
                    diagnostic.replace(selected).is_none(),
                    "select one guest diagnostic"
                );
            }
        }
        let admission_probe = probe_enabled("CELLULE_PRIMITIVE_GUEST_ADMISSION_PROBE")?;
        ensure!(
            !admission_probe || diagnostic == Some(Diagnostic::Named),
            "the guest admission probe requires the named binding diagnostic"
        );
        // The observer reports exactly the groups of the configured target.
        let target = if diagnostic == Some(Diagnostic::Queue) {
            Target::Queue
        } else {
            Target::Sql
        };
        ensure!(
            config.target == target,
            "{backend} storage voter requires the {target:?} target"
        );
        if matches!(
            diagnostic,
            Some(Diagnostic::Sql | Diagnostic::Queue | Diagnostic::Alarm)
        ) {
            ensure!(
                config.voters.len() == INITIAL_VOTERS
                    && config.admin.is_some() == (config.mode == Mode::Managed && config.slot == 0),
                "the guest SQL, Queue and alarm diagnostics require RF3 placement"
            );
        }
        ensure!(
            diagnostic != Some(Diagnostic::Alarm)
                || (config.mode == Mode::Unmanaged
                    && config.image_storage()? == RaftImageStorage::Materialized
                    && config.durability()? == Durability::Quorum),
            "the guest alarm diagnostic requires unmanaged materialized Quorum"
        );
        if config.mode == Mode::Managed {
            ensure!(
                config.admin.is_some() == (config.slot == 0),
                "{backend} managed storage voter requires the RF3 storage deployment"
            );
        }
        ensure!(
            config.voters.len() == INITIAL_VOTERS
                || (config.mode == Mode::Managed && diagnostic.is_none()),
            "only managed guest storage can configure a standby"
        );
        Ok(Self {
            config,
            provision_directory,
            diagnostic,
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
        let diagnostic = self.diagnostic;
        let namespaces = service_namespaces(diagnostic);
        let config = self.config;
        let vars = if diagnostic == Some(Diagnostic::Alarm) {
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
        let graph = deployment(diagnostic, vars);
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
        let binding = match diagnostic {
            Some(Diagnostic::Sql) => Some(BindingObservation::Sql {
                script: SCRIPT,
                source: CLASS,
            }),
            Some(Diagnostic::Queue) => Some(BindingObservation::Queue {
                script: SCRIPT,
                source: CLASS,
            }),
            Some(Diagnostic::Named) => Some(BindingObservation::Named {
                script: SCRIPT,
                source: CLASS,
                peer: PEER_CLASS,
            }),
            Some(Diagnostic::Alarm) => Some(BindingObservation::Alarm),
            None => None,
        };
        let (server, bind) =
            guest_storage_observe::Server::prepare(config.clone(), binding, admission)?;
        let domain = server.domain();
        let prepared = Arc::new(OnceLock::new());
        let result = (|| {
            let mut host =
                Host::local(graph).register(SCRIPT, VERSION, move || Ok(application.clone()))?;
            if diagnostic == Some(Diagnostic::Queue) {
                host = host.register(queue::DESTINATION_SCRIPT, configuration::VERSION, || {
                    Ok(Arc::new(queue::broker(Arc::default())?))
                })?;
            }
            let host = HostRaft::new(host).raft_cells_with_startup(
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
                                unmanaged::prepare_namespaces(config, native, &namespaces).await?,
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
