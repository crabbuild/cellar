// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Explicit optional native profiles keep default capability claims unchanged.

use crate::{Environment, Fencing, Native, Operation, Provider, ProviderSession};
use std::sync::OnceLock;

pub(super) fn base_operations() -> &'static [Operation] {
    static OPERATIONS: OnceLock<Vec<Operation>> = OnceLock::new();
    OPERATIONS.get_or_init(|| {
        Operation::ALL
            .iter()
            .copied()
            .filter(|operation| {
                !matches!(
                    operation,
                    Operation::InterceptOutboundHttp
                        | Operation::InterceptOutboundHttps
                        | Operation::Snapshot
                )
            })
            .collect()
    })
}

pub(super) struct HttpInterception {
    pub https: bool,
}

impl Provider for HttpInterception {
    fn name(&self) -> &str {
        Native.name()
    }

    fn environment(&self) -> Environment {
        Native.environment()
    }

    fn fencing(&self) -> Fencing {
        Native.fencing()
    }

    fn max_resources(&self) -> Option<usize> {
        Native.max_resources()
    }

    fn exec_pty(&self) -> bool {
        Native.exec_pty()
    }

    fn synchronous_running(&self) -> bool {
        Native.synchronous_running()
    }

    fn queued_lifecycle(&self) -> bool {
        Native.queued_lifecycle()
    }

    fn operations(&self) -> &[Operation] {
        // Native containers do not take snapshots in either profile.
        static HTTPS: OnceLock<Vec<Operation>> = OnceLock::new();
        static HTTP: OnceLock<Vec<Operation>> = OnceLock::new();
        let (operations, https) = if self.https {
            (&HTTPS, true)
        } else {
            (&HTTP, false)
        };
        operations.get_or_init(|| {
            Operation::ALL
                .iter()
                .copied()
                .filter(|operation| {
                    *operation != Operation::Snapshot
                        && (https || *operation != Operation::InterceptOutboundHttps)
                })
                .collect()
        })
    }

    fn open(&self) -> Box<dyn ProviderSession> {
        Native.open()
    }
}
