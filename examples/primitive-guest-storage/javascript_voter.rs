// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use crate::voter::{CLASS, INITIALIZER, PEER_CLASS};
use anyhow::Result;
use cellule_javascript::{EventKind, JavaScriptApplication, Options, SharedCell, Source};
use cellule_primitive_coverage::guest_storage_observe::AdmissionUsage;
use sha2::{Digest, Sha256};
use std::time::Duration;

pub fn register(source: Source) -> Result<Source> {
    let mut source = source.events([EventKind::Fetch, EventKind::Queue]);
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

pub fn options(admission_limit: Option<usize>) -> Options {
    let mut options = Options {
        turn_timeout: Duration::from_secs(2),
        ..Options::default()
    };
    if let Some(limit) = admission_limit {
        options.max_invocations = limit;
    }
    options
}

pub fn admission_usage(application: &JavaScriptApplication) -> AdmissionUsage {
    let usage = application.bridge_usage();
    AdmissionUsage {
        active_invocations: usage.active_invocations,
        retained_bytes: usage.retained_bytes,
    }
}
