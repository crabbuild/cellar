// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Invocation-owned names for remote process and response handles.
//!
//! The remote identifier never crosses the language bridge. A guest receives a
//! small local ID that is valid only in the event that opened it, and only for
//! the binding generation that owned the remote handle.
use crate::Validation;
use anyhow::{ensure, Context as _, Result};
use std::{collections::HashMap, sync::Mutex};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HandleKind {
    Process,
    Response,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Handle {
    pub(crate) kind: HandleKind,
    /// Gateway-issued identifier, scoped to one remote sandbox.
    pub(crate) remote: String,
    /// Deterministic remote sandbox name that issued the handle.
    pub(crate) resource: String,
    pub(crate) pty: bool,
}

#[derive(Default)]
pub(crate) struct Handles(Mutex<Table>);

#[derive(Default)]
struct Table {
    next: u64,
    entries: HashMap<String, Handle>,
}

impl Handles {
    /// Refuse before remote effects when the invocation is at its handle limit.
    pub(crate) fn available(&self, limit: usize) -> Result<()> {
        ensure!(
            self.0.lock().unwrap().entries.len() < limit,
            "container resource limit"
        );
        Ok(())
    }

    pub(crate) fn insert(&self, handle: Handle) -> String {
        let mut table = self.0.lock().unwrap();
        table.next += 1;
        let id = table.next.to_string();
        table.entries.insert(id.clone(), handle);
        id
    }

    /// Unknown or mismatched IDs are refusals: no remote request was sent.
    pub(crate) fn get(&self, id: &str, kind: HandleKind, resource: &str) -> Result<Handle> {
        let handle = self
            .0
            .lock()
            .unwrap()
            .entries
            .get(id)
            .cloned()
            .context("unknown invocation resource")
            .context(Validation)?;
        ensure!(handle.kind == kind, Validation);
        ensure!(
            handle.resource == resource,
            "invocation resource belongs to a replaced sandbox"
        );
        Ok(handle)
    }

    pub(crate) fn remove(&self, id: &str) -> Option<Handle> {
        self.0.lock().unwrap().entries.remove(id)
    }

    pub(crate) fn contains(&self, id: &str) -> bool {
        self.0.lock().unwrap().entries.contains_key(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn handle(kind: HandleKind, resource: &str) -> Handle {
        Handle {
            kind,
            remote: "a".repeat(32),
            resource: resource.into(),
            pty: false,
        }
    }

    #[test]
    fn local_ids_are_kind_and_generation_scoped() {
        let handles = Handles::default();
        handles.available(1).unwrap();
        let id = handles.insert(handle(HandleKind::Process, "cellule-1"));
        assert!(handles.available(1).is_err());
        assert_eq!(
            handles.get(&id, HandleKind::Process, "cellule-1").unwrap(),
            handle(HandleKind::Process, "cellule-1")
        );
        let wrong_kind = handles
            .get(&id, HandleKind::Response, "cellule-1")
            .unwrap_err();
        assert!(wrong_kind.is::<Validation>());
        let replaced = handles
            .get(&id, HandleKind::Process, "cellule-2")
            .unwrap_err();
        assert!(!replaced.is::<Validation>());
        assert!(handles
            .get("99", HandleKind::Process, "cellule-1")
            .unwrap_err()
            .is::<Validation>());
        assert!(handles.remove(&id).is_some());
        assert!(!handles.contains(&id));
        assert_ne!(
            handles.insert(handle(HandleKind::Response, "cellule-1")),
            id
        );
    }
}
