// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Select and retire an old generation without collecting its payloads.
use super::{cell::*, journal_key::JournalName, *};
use crate::application::{ListOptions, Storage};

fn visit_steps(
    storage: &Storage,
    ledger: &str,
    mut visit: impl FnMut(&str, &StructuredValue) -> Result<()>,
) -> Result<()> {
    let mut options = ListOptions {
        prefix: Some(format!("{ledger}step.")),
        limit: Some(1),
        ..Default::default()
    };
    while let Some((key, stored)) = storage.list_clone(&options)?.pop() {
        visit(&key, &stored.value)?;
        options.start_after = Some(key);
    }
    Ok(())
}

/// Resolve an occurrence by workflow order, independently of the storage key
/// order or the order in which same-name steps of other kinds were called.
pub(super) fn target(storage: &Storage, generation: &str, from: &StructuredValue) -> Result<f64> {
    let name = property(from, "name")?.ok_or_else(|| error("invalid restart name"))?;
    let CloneValue::String(name) = name.root else {
        return Err(error("invalid restart name"));
    };
    check_step_name(&name)?;
    let name = JournalName::new(&name);
    let count = number(from, "count")?;
    ensure!(
        count >= 1.0 && count.fract() == 0.0,
        "WORKFLOW_ERROR: restart count must be positive integer"
    );
    let kind = text(from, "type")?;
    let kind = if kind == "waitForEvent" {
        "event"
    } else {
        kind.as_str()
    };
    ensure!(
        ["do", "event", "sleep"].contains(&kind),
        "WORKFLOW_ERROR: invalid restart type"
    );

    let ledger = prefix(generation);
    let steps = format!("{ledger}step.");
    let mut candidates = Vec::new();
    visit_steps(storage, &ledger, |key, record| {
        let Some(ordinal) = number(record, "ordinal")
            .ok()
            .filter(|at| at.fract() == 0.0)
        else {
            return Ok(());
        };
        let matches = text(record, "kind").and_then(|stored_kind| {
            let stored_name = key
                .strip_prefix(&steps)
                .and_then(|suffix| suffix.split_once('.'))
                .map(|(_, name)| name)
                .unwrap_or("");
            Ok(stored_kind == kind && name.matches(stored_name)?)
        });
        // Keep possible refusals at their original position in Workflow order.
        if !matches!(matches, Ok(false)) {
            candidates.push((ordinal, matches));
        }
        Ok(())
    })?;
    candidates.sort_by(|left, right| left.0.total_cmp(&right.0));
    let mut occurrence = 0.0;
    for (ordinal, matches) in candidates {
        if matches? {
            occurrence += 1.0;
            if occurrence == count {
                return Ok(ordinal);
            }
        }
    }
    Err(error(
        "restart() could not find the selected step occurrence",
    ))
}

/// The instance transaction owns carry-forward, stream ownership and range
/// deletion together. Retired events are removed by key range.
pub(super) fn retire(
    storage: &Storage,
    old_generation: &str,
    generation: &str,
    target: Option<f64>,
) -> Result<()> {
    let old = prefix(old_generation);
    if let Some(target) = target {
        let new = prefix(generation);
        visit_steps(storage, &old, |key, record| {
            if number(record, "ordinal")
                .is_ok_and(|ordinal| ordinal.fract() == 0.0 && ordinal < target)
            {
                let suffix = key
                    .strip_prefix(&old)
                    .ok_or_else(|| error("restart selected a foreign journal key"))?;
                storage.put_clone(&format!("{new}{suffix}"), record)?;
                super::stream_gc::keep_step(storage, generation, record)?;
            }
            Ok(())
        })?;
    }
    storage.system_delete_range(&old, &format!("__wf.{old_generation}/"))
}

#[cfg(test)]
#[path = "restart_tests.rs"]
mod tests;
