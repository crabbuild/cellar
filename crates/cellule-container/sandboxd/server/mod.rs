// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Private loopback endpoint for the sandbox CLI. Never expose this demo as
//! a public shell. A production application authorizes each cell separately.
#![allow(clippy::disallowed_methods)] // Standalone process startup and environment.
mod access;
mod tls;
use super::deployment::{self, CLASS, NAME};
use access::{audit, identifier, Access};
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::linux_sandbox::{Request as SandboxRequest, MAX_MESSAGE};
use cellule::sdk::*;
use cellule_container::{
    unkernel::{Config, Image, IsolatedWorker, RuntimeLimits, SandboxManager, Unkernel},
    Ownership,
};
use futures_util::StreamExt;
use rand::RngCore;
use std::{path::PathBuf, sync::Arc, time::Duration};

fn secret(name: &str) -> Result<String> {
    match (
        std::env::var_os(name),
        std::env::var_os(format!("{name}_FILE")),
    ) {
        (None, Some(path)) => Ok(std::fs::read_to_string(path)?
            .trim_end_matches(['\r', '\n'])
            .to_owned()),
        (Some(value), None) => value
            .into_string()
            .map_err(|_| anyhow::anyhow!("invalid {name}")),
        _ => anyhow::bail!("set exactly one of {name} or {name}_FILE"),
    }
}

pub(super) async fn serve(grants: Option<PathBuf>) -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let directory = PathBuf::from(
        args.next()
            .context("usage: unkernel-sandbox DATA_DIRECTORY")?,
    );
    ensure!(args.next().is_none(), "unexpected arguments");
    let service = grants.is_some();
    let expected = Arc::new(match grants {
        Some(path) => Access::scoped(path)?,
        None => {
            let token = secret("CELLULE_SANDBOX_TOKEN")?;
            ensure!(
                (32..=512).contains(&token.len()) && token.bytes().all(|b| b.is_ascii_graphic()),
                "set a private random bearer token"
            );
            Access::Demo(token)
        }
    });
    let front = if service {
        tls::Front::from_env().await?
    } else {
        None
    };
    let mut checkpoint_key = [0u8; 32];
    hex::decode_to_slice(secret("CELLULE_SANDBOX_KEY")?, &mut checkpoint_key)?;
    let kernel_path = std::env::var_os("CELLULE_SANDBOX_KERNEL")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("tools/qualification/unkernel/unkernel.wasm"));
    let kernel_path = kernel_path.canonicalize()?;
    let kernel = std::fs::read(&kernel_path)?;
    let port = std::env::var_os("CELLULE_SANDBOX_PORT")
        .map(|s| s.to_string_lossy().parse::<u16>())
        .transpose()?
        .unwrap_or(0);
    let cache = std::env::var_os("CELLULE_UNKERNEL_CACHE").map(PathBuf::from);
    let worker = match std::env::var_os("CELLULE_SANDBOX_WORKER") {
        Some(executable) => Some(Arc::new(IsolatedWorker::new(
            CLASS,
            PathBuf::from(executable),
            kernel_path,
            cache
                .clone()
                .context("set CELLULE_UNKERNEL_CACHE for supervised workers")?,
            4,
            Duration::from_secs(45),
        )?)),
        None => None,
    };
    ensure!(
        !service || worker.is_some(),
        "cellule-sandboxd requires CELLULE_SANDBOX_WORKER"
    );
    let image = match cache {
        Some(path) => Image::compile_cached(&kernel, &path)?,
        None => Image::compile(&kernel)?,
    };
    drop(kernel);
    let limits = RuntimeLimits::default()
        .total_memory_mib(768)
        .checkpoint_memory_mib(384)
        .max_vcpus(4)
        .max_guests_per_cell(2)
        .cpu_time_per_guest(Duration::from_secs(30))
        .cpu_time_per_second(Duration::from_secs(4));
    let provider = Unkernel::new(
        Config::wasmtime(CLASS, Arc::new(image), Ownership::LocalChecksAndExpiry)?
            .checkpoint_key(checkpoint_key)
            .resource_limits(limits)?
            .workspace_idle_timeout(Duration::from_secs(20))?,
    );
    let signer = Arc::new(PeerProbeSigner::generate());
    let handler_seconds = 60;
    let mut actor = deployment::actor(&signer, handler_seconds);
    provider.configure_sandbox_placement(&mut actor, 384)?;
    let applications = CompiledApplications::default().register(NAME, "v1", move || {
        let expected = expected.clone();
        let provider = provider.clone();
        let worker = worker.clone();
        let app = Registry::new(move |context, event| {
            let expected = expected.clone();
            Box::pin(async move {
                let Invocation::Fetch(mut request) = event else {
                    return Ok(Output::Done);
                };
                let url = url::Url::parse(&request.url)?;
                let empty = |status| -> Result<Output> {
                    Ok(Output::Http(
                        http::Response::empty(status, Vec::new()).into_http(&context)?,
                    ))
                };
                if service && request.method == "GET" && url.path() == "/healthz" {
                    return empty(204);
                }
                if request.method != "POST" {
                    return empty(405);
                }
                let Some(name) = url
                    .path()
                    .strip_prefix(if service { "/v1/" } else { "/" })
                    .filter(|n| identifier(n))
                else {
                    return empty(404);
                };
                let grant = match expected.authorize(&request.headers, name).await {
                    Ok(Some(grant)) => grant,
                    Ok(None) => {
                        if service {
                            audit(None, name, "authentication", 401);
                        }
                        return empty(401);
                    }
                    Err(_) => {
                        audit(None, name, "policy", 503);
                        return empty(503);
                    }
                };
                let mut body = context.take_body(request.body)?;
                let mut data = Vec::new();
                while let Some(chunk) = body.next().await {
                    let bytes = chunk.map_err(anyhow::Error::msg)?;
                    if bytes.len() > MAX_MESSAGE - data.len() {
                        if service {
                            audit(Some(&grant), name, "payload", 413);
                        }
                        return empty(413);
                    }
                    data.extend_from_slice(&bytes);
                }
                let Ok(command) = serde_json::from_slice::<SandboxRequest>(&data) else {
                    if service {
                        audit(Some(&grant), name, "payload", 400);
                    }
                    return empty(400);
                };
                let op = serde_json::to_value(&command.command)?;
                let operation = op["op"].as_str().context("missing operation")?;
                if !grant.permits(&command.command) {
                    audit(Some(&grant), name, operation, 403);
                    return empty(403);
                }
                // Forward a single canonical command. No credentials cross
                // the namespace boundary and no failed mutation is replayed.
                request.headers = vec![("content-type".to_owned(), "application/json".to_owned())];
                request.body =
                    cellule::engine_api::RequestBody::Bytes(serde_json::to_vec(&command)?.into());
                let cell = context.namespace("JOBS")?.get_by_name(name);
                let reply = cell.fetch(&context, request).await;
                if service {
                    audit(
                        Some(&grant),
                        name,
                        operation,
                        reply.as_ref().map_or(500, |r| r.status),
                    );
                }
                Ok(Output::Http(reply?))
            })
        })
        .cell(CLASS, move |_, _| {
            let manager = match &worker {
                Some(worker) => SandboxManager::isolated(provider.clone(), worker.clone())?,
                None => SandboxManager::new(provider.clone()),
            };
            Ok(Arc::new(manager))
        })?;
        Ok(Arc::new(app))
    })?;
    let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, port)).await?;
    let addr = listener.local_addr()?;
    let internal_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let mut config = NodeConfig::new(
        ActorIdentity {
            node: NAME.into(),
            region: "local".into(),
            advertise: internal_listener.local_addr()?.to_string(),
        },
        actor,
        directory,
    );
    config.maintenance.rebalance = false;
    config.runtime.handler_budget = Duration::from_secs(handler_seconds);
    let mut key = [0; 32];
    rand::rngs::OsRng.try_fill_bytes(&mut key)?;
    let executor = tokio::runtime::Handle::current();
    let node = Node::start(
        config,
        NodeServices {
            listener,
            internal_listener,
            wall_clock: None,
            http_client: None,
            host_executor: executor.clone(),
            core_executor: executor,
            peer_http: reqwest::Client::builder().no_proxy().build()?,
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
    let url = match &front {
        Some(proxy) => format!("https://{}/v1/project", proxy.address()?),
        None if service => format!("http://{addr}/v1/project"),
        None => format!("http://{addr}/project"),
    };
    cellule::cli_output::Output::new(cellule::cli_output::Format::Text)
        .line(format_args!("{url}"))?;
    #[cfg(unix)]
    let mut termination =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let shutdown = async move {
        #[cfg(unix)]
        cellule::asyncrt::select_biased! { "either shutdown signal requests the same graceful drain";
            _=termination.recv()=>(),
            _=tokio::signal::ctrl_c()=>(),
        };
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
    };
    // Poll both futures until the node has drained AND the proxy has
    // forwarded its final responses. Neither future owns the other's lifetime.
    let stop = tokio_util::sync::CancellationToken::new();
    let supervise = async {
        let outcome = node.run_until(async {
            cellule::asyncrt::select_biased! { "a failed TLS listener must shut down the private node";
                _=stop.cancelled()=>(),
                _=shutdown=>stop.cancel(),
            }
            ShutdownMode::Preserve
        }).await;
        // The node may finish independently, including on failure.
        stop.cancel();
        outcome
    };
    let proxy = async {
        match front {
            Some(front) => front.run(addr, &stop).await,
            None => Ok(()),
        }
    };
    let (outcome, forwarded) = futures_util::future::join(supervise, proxy).await;
    let outcome = outcome?;
    forwarded?;
    ensure!(
        matches!(outcome,NodeOutcome::Stopped(ref report) if report.cells_drained && !report.drain_timed_out),
        "{outcome:?}"
    );
    Ok(())
}
