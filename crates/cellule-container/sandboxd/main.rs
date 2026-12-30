// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A private, supervised Cellule Linux service. Only trusted workloads.
#![recursion_limit = "256"]

mod deployment;
mod server;

#[allow(clippy::disallowed_methods)]
#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> anyhow::Result<()> {
    use anyhow::Context as _;
    let path = std::env::var_os("CELLULE_SANDBOX_GRANTS_FILE")
        .context("missing CELLULE_SANDBOX_GRANTS_FILE")?;
    server::serve(Some(path.into())).await
}
