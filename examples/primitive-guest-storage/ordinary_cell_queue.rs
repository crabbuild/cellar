// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Run the same owner, witness, shutdown and RustFS recovery as the native driver.
use anyhow::{ensure, Context as _, Result};
use cellar::{bucket::Bucket, sdk::*};
use std::{path::Path, sync::Arc, time::Duration};

#[allow(dead_code)]
#[path = "../../crates/cellar/tests/support/html.rs"]
mod fixture;
#[path = "../../crates/cellar/tests/support/node_cell_queue.rs"]
mod node_cell_queue;
#[path = "../../crates/cellar/tests/support/node_fixture.rs"]
mod node_fixture;
use node_fixture::*;

pub fn run(language: &str, guest: Arc<dyn Application>) -> Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?
        .block_on(node_cell_queue::deployment(Some((language, guest))))
}
