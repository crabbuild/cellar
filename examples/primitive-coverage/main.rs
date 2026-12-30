// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The representative application for CG-17 primitive coverage: an ordinary
//! compiled daemon that serves the selected binding on every public path.
//!
//! Usage, with `CELLULE_PRIMITIVE_COVERAGE` naming the runner's configuration:
//!
//! ```text
//! cellule-primitive-coverage provision PRIVATE_DIRECTORY
//! cellule-primitive-coverage --data-dir DIR --listen ADDR --bucket s3://... [NODE OPTIONS]
//! ```
// The runner's configuration and private files live on the host filesystem.
#![allow(clippy::disallowed_methods)]
mod application;
mod binding_capacity;
mod case12;
mod cell_queue;
mod container_outbound;
mod container_port;
mod event_log;
mod events;
mod ingress;
mod kv;
mod queue_callback;
mod queue_movement;
mod replacement_diagnostic;
mod sql;
mod static_repair;
mod storage_retry;
mod streams;

use anyhow::{Context as _, Result};
use cellule::raft::hosting::{CatalogError, FleetCatalogError, HostRaft};
use cellule::sdk::{
    containers::{ContainerAdapter, ContainerOutboundProtocol},
    ExecutionDomain, Host,
};
use cellule_primitive_coverage::{configuration, managed, queue, replacement, unmanaged};
use configuration::{Config, Mode, Target, SCRIPT, VERSION};
use std::{
    path::PathBuf,
    process::ExitCode,
    sync::{Arc, Mutex},
};

#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

fn main() -> Result<ExitCode> {
    let mut arguments = std::env::args_os().skip(1);
    let action = arguments.next();
    if let Some(command @ ("queue-seed" | "queue-publish")) =
        action.as_deref().and_then(|value| value.to_str())
    {
        let path = PathBuf::from(arguments.next().context("missing private directory")?);
        anyhow::ensure!(arguments.next().is_none() && path.is_absolute());
        let config = Config::from_env()?;
        let plans = serde_json::from_slice(&std::fs::read(path.join("restore.json"))?)?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;
        runtime.block_on(async {
            let domain = ExecutionDomain::new(runtime.handle().clone());
            let result = domain
                .run(Box::pin(
                    cellule_primitive_coverage::queue_disaster::restore(
                        &config,
                        &domain,
                        &path.join("node"),
                        plans,
                        command == "queue-publish",
                    ),
                ))
                .await;
            domain.shutdown().await;
            result?
        })?;
        return Ok(ExitCode::SUCCESS);
    }
    if action.is_some_and(|argument| argument == "provision") {
        let directory = arguments
            .next()
            .context("provision needs a private directory")?;
        anyhow::ensure!(arguments.next().is_none(), "provision takes one directory");
        provision(PathBuf::from(directory))?;
        return Ok(ExitCode::SUCCESS);
    }
    let config = Config::from_env()?;
    let replacement = config.mode == Mode::Managed && config.restored();
    match serve(config) {
        Ok(()) => Ok(ExitCode::SUCCESS),
        Err(error) if replacement && unconfirmed_catalog(&error) => {
            // The launcher may restart only the same retained container
            // during bootstrap. Fencing and corruption stay terminal.
            eprintln!("managed recovery catalog unconfirmed: {error:#}");
            Ok(ExitCode::from(75))
        }
        Err(error) => Err(error),
    }
}

fn unconfirmed_catalog(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<FleetCatalogError>(),
        Some(FleetCatalogError::Unconfirmed)
    ) || match error.downcast_ref::<CatalogError>() {
        Some(CatalogError::Unconfirmed) => true,
        Some(CatalogError::FleetAuthority(inner)) => {
            matches!(**inner, FleetCatalogError::Unconfirmed)
        }
        _ => false,
    }
}

/// Create the deployment's namespaces once, before any voter starts.
fn provision(directory: PathBuf) -> Result<()> {
    let config = Config::from_env()?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let domain = Arc::new(ExecutionDomain::new(runtime.handle().clone()));
        let result = async {
            let ports = config
                .container_controller
                .as_deref()
                .map(|path| {
                    container_port::fixture(
                        domain.clone(),
                        path,
                        config.container_port_supervision,
                        config.holds_port_maintenance(),
                    )
                })
                .transpose()?;
            let outbound = ports.as_ref().is_some_and(|ports| {
                ports
                    .adapter
                    .outbound_authority(ContainerOutboundProtocol::Http)
                    .is_some()
            });
            let cut = config.binding_capacity.then(|| {
                Arc::new(binding_capacity::Cut::new(
                    config.binding_capacity_forwarded,
                ))
            });
            let effects = (config.target == Target::Events)
                .then(|| events::Effects::new(&config))
                .transpose()?;
            let application = application::application(
                config.token()?.into(),
                config.target,
                ports,
                cut,
                config.case12_peer,
                effects,
            )?;
            if config.case12_peer.is_some() {
                case12::publish_assets(&config.bucket()?).await?;
            }
            application
                .validate_deployment(&application::deployment(&config, outbound, None).primary)?;
            match config.mode {
                Mode::Managed => managed::provision(&config, application).await,
                Mode::Unmanaged => unmanaged::provision(&config, application, &directory).await,
            }
        }
        .await;
        domain.shutdown().await;
        result
    })
}

fn serve(config: Config) -> Result<()> {
    let config = Arc::new(config);
    let token: Arc<str> = config.token()?.into();
    let observed =
        (config.target == Target::Queue).then(|| Arc::new(queue::Observations::default()));
    // Fleet operator work and the ingress server outlive the daemon's own
    // runtime, which `run_until` owns, so they run on this one.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()?;
    let domain = Arc::new(ExecutionDomain::new(runtime.handle().clone()));
    let ports = config
        .container_controller
        .as_deref()
        .map(|path| {
            container_port::fixture(
                domain.clone(),
                path,
                config.container_port_supervision,
                config.holds_port_maintenance(),
            )
        })
        .transpose()?;
    let outbound = ports.as_ref().is_some_and(|ports| {
        ports
            .adapter
            .outbound_authority(ContainerOutboundProtocol::Http)
            .is_some()
    });
    let cut = config.binding_capacity.then(|| {
        Arc::new(binding_capacity::Cut::new(
            config.binding_capacity_forwarded,
        ))
    });
    let effects = (config.target == Target::Events)
        .then(|| events::Effects::new(&config))
        .transpose()?;
    let ingress = ingress::Ingress::new(
        &config,
        &domain,
        token.clone(),
        observed.clone(),
        cut.clone(),
        effects.clone(),
    )?;
    let (stop, stopping) = tokio::sync::watch::channel(false);
    let servers = Arc::new(Mutex::new(Vec::new()));
    let declarations = Arc::new(Mutex::new(Vec::new()));
    let factory = token.clone();
    let target = config.target;
    let case12_peer = config.case12_peer;
    let assets = if case12_peer.is_some() {
        Some(runtime.block_on(case12::load_assets(&config))?)
    } else {
        None
    };
    let factory_effects = effects.clone();
    let mut host = Host::local(application::deployment(&config, outbound, assets)).register(
        SCRIPT,
        VERSION,
        move || {
            application::application(
                factory.clone(),
                target,
                ports.clone(),
                cut.clone(),
                case12_peer,
                factory_effects.clone(),
            )
        },
    )?;
    if outbound {
        host = host.register(container_outbound::SERVICE, VERSION, || {
            Ok(container_outbound::application())
        })?;
    }
    if let Some(observed) = observed {
        for script in [queue::SOURCE_SCRIPT, queue::DESTINATION_SCRIPT] {
            let observed = observed.clone();
            host = host.register(script, VERSION, move || {
                Ok(Arc::new(queue::broker(observed.clone())?))
            })?;
        }
    }
    let prepare = {
        let (config, domain, declarations) = (config.clone(), domain.clone(), declarations.clone());
        move |native| async move {
            match config.mode {
                Mode::Managed => {
                    let (cells, bound) = managed::prepare(config, domain, native).await?;
                    *declarations
                        .lock()
                        .map_err(|_| anyhow::anyhow!("startup state poisoned"))? = bound;
                    Ok(cells)
                }
                Mode::Unmanaged => unmanaged::prepare(config, native).await,
            }
        }
    };
    let bind = {
        let (config, domain, servers) = (config.clone(), domain.clone(), servers.clone());
        let handle = runtime.handle().clone();
        move |service: cellule::sdk::consensus::RaftCells| async move {
            if let Some(effects) = &effects {
                effects.install(&service)?;
            }
            // The host has started and rooted this boot. The ingress answers
            // 503 until every group is served, which tells the runner it may
            // start the next voter without racing this boot's catalog update.
            let serve = |address, router: axum::Router| -> Result<()> {
                let listener = std::net::TcpListener::bind(address)?;
                listener.set_nonblocking(true)?;
                let mut stopping = stopping.clone();
                let task = handle.spawn(async move {
                    let listener = tokio::net::TcpListener::from_std(listener)?;
                    axum::serve(listener, router)
                        .with_graceful_shutdown(async move {
                            let _ = stopping.changed().await;
                        })
                        .await
                });
                servers
                    .lock()
                    .map_err(|_| anyhow::anyhow!("server state poisoned"))?
                    .push(task);
                Ok(())
            };
            serve(config.ingress, ingress::router(ingress.clone()))?;
            if config.mode == Mode::Managed {
                *ingress
                    .startup
                    .lock()
                    .map_err(|_| anyhow::anyhow!("ingress state poisoned"))? =
                    Some(service.clone());
                let declarations = declarations
                    .lock()
                    .map_err(|_| anyhow::anyhow!("startup state poisoned"))?
                    .clone();
                if config.queue_movement || config.queue_disaster.is_some() {
                    ingress
                        .movement
                        .lock()
                        .await
                        .configure(declarations.clone());
                }
                if let Some(admin) = &config.admin {
                    let mut operator =
                        managed::operator(&config, admin, &domain, &service, &declarations).await?;
                    operator = operator.merge(
                        replacement::router(
                            &config,
                            config.token()?,
                            &domain,
                            &service,
                            &declarations,
                        )
                        .await?,
                    );
                    if config.voters.len() > configuration::INITIAL_VOTERS {
                        operator = operator.merge(
                            replacement_diagnostic::router(
                                &config,
                                &domain,
                                &service,
                                &declarations,
                            )
                            .await?,
                        );
                    }
                    serve(admin.listen, operator)?;
                }
                if config.restored() {
                    let ready = config
                        .token
                        .parent()
                        .context("recovery path")?
                        .join("released");
                    tokio::time::timeout(std::time::Duration::from_secs(300), async {
                        while !tokio::fs::try_exists(&ready).await? {
                            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                        }
                        Ok::<_, anyhow::Error>(())
                    })
                    .await??;
                }
                managed::start(&config, &domain, &service).await?;
            }
            *ingress
                .cells
                .lock()
                .map_err(|_| anyhow::anyhow!("ingress state poisoned"))? = Some(service);
            Ok(())
        }
    };
    let mut host = HostRaft::new(host);
    if let Some(setup) = config
        .queue_disaster
        .as_ref()
        .filter(|d| d.replacement && config.mode == Mode::Unmanaged)
    {
        host = host.with_recovery_authority(Arc::new(
            cellule::raft::hosting::CellGroupPermanentFenceAuthority::new(setup.public)?,
        ));
    }
    let result = host
        .raft_cells_with_startup(SCRIPT, prepare, bind)?
        .run_until(std::future::pending());
    let _ = stop.send(true);
    let tasks = std::mem::take(
        &mut *servers
            .lock()
            .map_err(|_| anyhow::anyhow!("server state poisoned"))?,
    );
    let joined = runtime.block_on(async {
        let mut joined = Ok(());
        for task in tasks {
            let served = task
                .await
                .map_err(anyhow::Error::from)
                .and_then(|served| served.map_err(anyhow::Error::from));
            joined = joined.and(served);
        }
        domain.shutdown().await;
        joined
    });
    result.and(joined)
}
