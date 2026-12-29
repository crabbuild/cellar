// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Loopback demonstration with a single private token.
#![recursion_limit = "256"]

#[path = "../../crates/cellar-container/sandboxd/deployment.rs"]
mod deployment;
#[path = "../../crates/cellar-container/sandboxd/server/mod.rs"]
mod server;

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> anyhow::Result<()> {
    server::serve(None).await
}
