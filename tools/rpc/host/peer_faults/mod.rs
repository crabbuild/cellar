// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Generated clients cross real signed tunnels; the relay changes one observed
//! request or loses one proven reply. It never substitutes a business handler.
mod framing;
mod matrix;
mod receiver;
mod relay;
#[path = "../../../qualification/durable_bucket.rs"]
mod storage;

pub use matrix::run;

pub(crate) use storage::open as durable_fixture_bucket;
