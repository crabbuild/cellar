// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Own the collector's real tests without compiling the whole library harness.
//! The source is the production collector, using the normal library's actual
//! HTTP values and failure types; no storage/dispatch contract is substituted.
use cellar::engine_api;

mod application {
    pub use cellar::sdk::consensus;
}

#[path = "../application/http/buffer.rs"]
mod collector;
