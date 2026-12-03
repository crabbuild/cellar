// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use crate::voter::{CLASS, INITIALIZER, PEER_CLASS};
use anyhow::Result;
use cellar_javascript::{EventKind, Options, SharedCell, Source};
use sha2::{Digest, Sha256};
use std::time::Duration;

pub fn register(source: Source) -> Result<Source> {
    let mut source = source.events([EventKind::Fetch]);
    for class in [CLASS, PEER_CLASS] {
        let events: &[EventKind] = if class == CLASS {
            &[EventKind::Fetch, EventKind::Alarm]
        } else {
            &[EventKind::Fetch]
        };
        source = source
            .cell_events(class, events.iter().copied())
            .shared_cell(
                class,
                SharedCell {
                    schema_version: 1,
                    schema_digest: Sha256::digest(INITIALIZER.as_bytes()).into(),
                    initializer: INITIALIZER.into(),
                },
            )?;
    }
    Ok(source)
}

pub fn options() -> Options {
    Options {
        turn_timeout: Duration::from_secs(2),
        ..Options::default()
    }
}
