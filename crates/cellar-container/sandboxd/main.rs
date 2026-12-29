// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A private, supervised Cellar Linux service. Only trusted workloads.
#![recursion_limit = "256"]

mod deployment;
mod server;

#[allow(clippy::disallowed_methods)]
#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> anyhow::Result<()> {
    use anyhow::Context as _;
    let path = std::env::var_os("CELLAR_SANDBOX_GRANTS_FILE")
        .context("missing CELLAR_SANDBOX_GRANTS_FILE")?;
    server::serve(Some(path.into())).await
}
