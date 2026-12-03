// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use crate::voter::{CLASS, INITIALIZER};
use anyhow::Result;
use cellar_javascript::{EventKind, Options, SharedCell, Source};
use sha2::{Digest, Sha256};
use std::time::Duration;

pub fn register(source: Source) -> Result<Source> {
    source
        .events([EventKind::Fetch])
        .cell_events(CLASS, [EventKind::Fetch])
        .shared_cell(
            CLASS,
            SharedCell {
                schema_version: 1,
                schema_digest: Sha256::digest(INITIALIZER.as_bytes()).into(),
                initializer: INITIALIZER.into(),
            },
        )
}

pub fn options() -> Options {
    Options {
        turn_timeout: Duration::from_secs(2),
        ..Options::default()
    }
}
