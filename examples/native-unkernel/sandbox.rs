// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Private loopback endpoint for the sandbox CLI. Never expose this demo as
//! a public shell. A production application authorizes each cell separately.
#![allow(clippy::disallowed_methods)] // Standalone process startup and environment.
mod deployment;
use anyhow::{ensure, Context as _, Result};
use cellar::sdk::*;
use cellar_container::{
    unkernel::{Config, Image, IsolatedWorker, RuntimeLimits, SandboxManager, Unkernel},
    Ownership,
};
use deployment::{CLASS, NAME};
use rand::RngCore;
use std::{path::PathBuf, sync::Arc, time::Duration};
use subtle::ConstantTimeEq;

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

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let directory = PathBuf::from(
        args.next()
            .context("usage: unkernel-sandbox DATA_DIRECTORY")?,
    );
    ensure!(args.next().is_none(), "unexpected arguments");
    let token = secret("CELLAR_SANDBOX_TOKEN")?;
    ensure!(
        token.len() >= 32 && token.bytes().all(|b| b.is_ascii_graphic()),
        "set a private random bearer token"
    );
    let expected = Arc::new(format!("Bearer {token}"));
    let mut checkpoint_key = [0u8; 32];
    hex::decode_to_slice(secret("CELLAR_SANDBOX_KEY")?, &mut checkpoint_key)?;
    let kernel_path = std::env::var_os("CELLAR_SANDBOX_KERNEL")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("tools/qualification/unkernel/unkernel.wasm"));
    let kernel_path = kernel_path.canonicalize()?;
    let kernel = std::fs::read(&kernel_path)?;
    let port = std::env::var_os("CELLAR_SANDBOX_PORT")
        .map(|s| s.to_string_lossy().parse::<u16>())
        .transpose()?
        .unwrap_or(0);
    let cache = std::env::var_os("CELLAR_UNKERNEL_CACHE").map(PathBuf::from);
    let worker = match std::env::var_os("CELLAR_SANDBOX_WORKER") {
        Some(executable) => Some(Arc::new(IsolatedWorker::new(
            CLASS,
            PathBuf::from(executable),
            kernel_path,
            cache
                .clone()
                .context("set CELLAR_UNKERNEL_CACHE for supervised workers")?,
            4,
            Duration::from_secs(45),
        )?)),
        None => None,
    };
    let image = match cache {
        Some(path) => Image::compile_cached(&kernel, &path)?,
        None => Image::compile(&kernel)?,
    };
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
                let Invocation::Fetch(request) = event else {
                    return Ok(Output::Done);
                };
                let allowed = request.headers.iter().any(|(k, v)| {
                    k.eq_ignore_ascii_case("authorization")
                        && bool::from(v.as_bytes().ct_eq(expected.as_bytes()))
                });
                if !allowed {
                    return Ok(Output::Http(
                        http::Response::new(401, "authentication required", Vec::new())
                            .into_http(&context)?,
                    ));
                }
                let url = url::Url::parse(&request.url)?;
                let name = url.path().strip_prefix('/').context("missing cell")?;
                ensure!(
                    (1..=64).contains(&name.len())
                        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'),
                    "invalid cell"
                );
                let cell = context.namespace("JOBS")?.get_by_name(name);
                Ok(Output::Http(cell.fetch(&context, request).await?))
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
    cellar::cli_output::Output::new(cellar::cli_output::Format::Text)
        .line(format_args!("http://{addr}/project"))?;
    #[cfg(unix)]
    let mut termination =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let outcome = node
        .run_until(async {
            #[cfg(unix)]
            cellar::asyncrt::select_biased! { "either shutdown signal requests the same graceful drain";
                _=termination.recv()=>(),
                _=tokio::signal::ctrl_c()=>(),
            };
            #[cfg(not(unix))]
            let _ = tokio::signal::ctrl_c().await;
            ShutdownMode::Preserve
        })
        .await?;
    ensure!(
        matches!(outcome,NodeOutcome::Stopped(ref report) if report.cells_drained && !report.drain_timed_out),
        "{outcome:?}"
    );
    Ok(())
}
