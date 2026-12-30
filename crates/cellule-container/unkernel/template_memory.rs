// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Account for retained Linux pages, independently of live guest slots.
use super::{Config, Runtime, Unkernel};
use crate::Validation;
use anyhow::{ensure, Result};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

/// A new in-memory template would exceed its retained RAM budget. Setup
/// may already have run. Existing templates remain usable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TemplateMemoryLimit {
    /// The cell scope has insufficient remaining capacity.
    Cell,
    /// The provider has insufficient remaining capacity.
    Provider,
}

impl std::fmt::Display for TemplateMemoryLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Cell => "cell template memory limit exceeded",
            Self::Provider => "provider template memory limit exceeded",
        })
    }
}

impl std::error::Error for TemplateMemoryLimit {}

impl Config {
    /// Cap retained template RAM in bytes across this provider and within
    /// each cell scope, including older epochs. Both limits default to unlimited.
    /// Excludes working memory during capture or decode and running guests.
    pub fn template_memory_limits(mut self, total: usize, per_cell: usize) -> Result<Self> {
        ensure!(matches!(self.runtime, Runtime::Wasmtime(_)), Validation);
        ensure!(per_cell > 0 && per_cell <= total, Validation);
        self.template_memory = Arc::new(Budget::new(total, per_cell));
        Ok(self)
    }
}

impl Unkernel {
    /// Sparse RAM retained by prepared or loaded templates on this provider.
    /// Includes invalidated pages still referenced by an in-flight restore.
    pub fn retained_template_bytes(&self) -> usize {
        self.host.config.template_memory.usage.lock().unwrap().total
    }
}

#[derive(Default)]
struct Usage {
    total: usize,
    cells: HashMap<Arc<str>, usize>,
}

pub(super) struct Budget {
    total: usize,
    per_cell: usize,
    usage: Mutex<Usage>,
}

impl Budget {
    pub(super) fn new(total: usize, per_cell: usize) -> Self {
        Self {
            total,
            per_cell,
            usage: Mutex::default(),
        }
    }

    pub(super) fn reserve(self: &Arc<Self>, scope: &str, bytes: usize) -> Result<Option<Charge>> {
        if bytes == 0 {
            return Ok(None);
        }
        let scope: Arc<str> = scope.into();
        // Check both limits and publish the charge under one lock. Compare
        // against remaining capacity so even unlimited budgets cannot wrap.
        let mut usage = self.usage.lock().unwrap();
        let used = usage.cells.get(&scope).copied().unwrap_or(0);
        ensure!(bytes <= self.per_cell - used, TemplateMemoryLimit::Cell);
        ensure!(
            bytes <= self.total - usage.total,
            TemplateMemoryLimit::Provider
        );
        usage.total += bytes;
        *usage.cells.entry(scope.clone()).or_default() += bytes;
        Ok(Some(Charge {
            budget: self.clone(),
            scope,
            bytes,
        }))
    }
}

// The kernel worker can retain the checkpoint after the caller cancels.
// Keep the charge on the allocation itself until the last reference goes away.
pub(super) struct Charge {
    budget: Arc<Budget>,
    scope: Arc<str>,
    bytes: usize,
}

impl Drop for Charge {
    fn drop(&mut self) {
        let mut usage = self.budget.usage.lock().unwrap();
        usage.total -= self.bytes;
        let used = usage.cells.get_mut(&self.scope).unwrap();
        *used -= self.bytes;
        if *used == 0 {
            usage.cells.remove(&self.scope);
        }
    }
}

#[cfg(test)]
#[path = "template_memory_tests.rs"]
mod tests;
