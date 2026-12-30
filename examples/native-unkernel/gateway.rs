// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Send one public, non-sensitive HTTP request through a cell's private gateway.
#![recursion_limit = "256"]

mod host;

use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{http::Response, Cell, Context, HandlerFuture, Invocation, Output};
use cellule_container::{
    unkernel::{Config, Gateway, Image, Job, Unkernel},
    Ownership,
};
use host::{Host, CLASS};
use serde_json::json;
use std::{
    net::{Ipv4Addr, SocketAddrV4},
    sync::Arc,
};

struct Fetch(Unkernel);

impl Cell for Fetch {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(_) = event else {
                return Ok(Output::Done);
            };
            let job = Job::new(["wget", "-T", "5", "-O", "-", "http://example.com/"]).gateway();
            let result = self.0.run(&context, job).await?;
            ensure!(
                result.exit_code == 0,
                "wget failed: {}",
                String::from_utf8_lossy(&result.stderr)
            );
            let text = std::str::from_utf8(&result.stdout)?;
            ensure!(text.contains("Example Domain"), "unexpected response");
            let stats = self.0.network_stats(&context)?;
            ensure!(stats == self.0.flush_network_stats(&context).await?);
            ensure!(stats == self.0.flush_network_stats(&context).await?);
            ensure!(
                stats.leases > 0
                    && stats.dns_queries > 0
                    && stats.tcp_connections > 0
                    && stats.bytes_received > 0
                    && stats.active_flows == 0
            );
            let report = json!({"host":"example.com","response_bytes":text.len(),"network":stats});
            Ok(Output::Http(
                Response::from_json(&report)?.into_http(&context)?,
            ))
        })
    }
}

#[allow(clippy::disallowed_methods)] // CLI input and kernel loading precede the execution domain.
fn main() -> Result<()> {
    let target = std::env::args()
        .nth(1)
        .context("usage: unkernel-gateway EXAMPLE_COM_IPV4|--public-dns")?;
    let bytes = std::fs::read("tools/qualification/unkernel/unkernel.wasm")?;
    let image = Arc::new(Image::compile(&bytes)?);
    drop(bytes);
    let scope = cellule::native::cell_id::Namespace::new(
        CLASS,
        format!("cells:v1:{}:{}:{CLASS}", host::NAME.len(), host::NAME),
    )
    .id_from_name("reader")
    .scope();
    let policy = if target == "--public-dns" {
        Gateway::default().allow_public_tcp("example.com", 80)?
    } else {
        let ip: Ipv4Addr = target.parse()?;
        Gateway::default().allow_tcp("example.com", SocketAddrV4::new(ip, 80))?
    }
    .limits(2, 65536, 65536)?;
    let config = Config::wasmtime(CLASS, image, Ownership::LocalChecksAndExpiry)?
        .allow_gateway(&scope, policy)?;
    let compute = Unkernel::new(config);
    let directory = tempfile::tempdir()?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?;
    let report = runtime.block_on(async {
        let host = Host::start(directory.path().into(), 1, 20, move || {
            Arc::new(Fetch(compute.clone()))
        })
        .await?;
        let outcome = host.call("reader", "GET", Default::default()).await;
        host.shutdown().await?;
        outcome
    })?;
    cellule::cli_output::Output::new(cellule::cli_output::Format::Text)
        .line(format_args!("{}", serde_json::to_string_pretty(&report)?))?;
    Ok(())
}
