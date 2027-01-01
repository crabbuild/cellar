// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::unkernel::wasm::Memory;

pub(in crate::unkernel) fn account(limits: RuntimeLimits) -> Result<Account> {
    Ok(Account {
        host: Arc::new(Governor::new(limits)?),
        scope: "a".into(),
    })
}

#[test]
fn rejects_invalid_limits() {
    for invalid in [
        RuntimeLimits::default().total_memory_mib(usize::MAX),
        RuntimeLimits::default().cell_memory_mib(0),
        RuntimeLimits::default().checkpoint_memory_mib(0),
        RuntimeLimits::default().max_guests_per_cell(0),
        RuntimeLimits::default().max_vcpus(0),
        RuntimeLimits::default().max_vcpus_per_cell(0),
        RuntimeLimits::default().cpu_time_per_second(Duration::ZERO),
        RuntimeLimits::default().cpu_time_per_guest(Duration::ZERO),
        RuntimeLimits::default().cpu_time_per_guest(Duration::MAX),
    ] {
        assert!(matches!(account(invalid), Err(e) if e.is::<Validation>()));
    }
}

#[test]
fn simultaneous_reservations_and_last_worker_release() -> Result<()> {
    let a = account(
        RuntimeLimits::default()
            .max_vcpus(4)
            .max_vcpus_per_cell(2)
            .total_memory_mib(192),
    )?;
    let barrier = std::sync::Barrier::new(8);
    let results = std::thread::scope(|s| {
        let handles: Vec<_> = (0..8)
            .map(|i| {
                let cell = Account {
                    scope: format!("cell-{i}").into(),
                    ..a.clone()
                };
                let start = &barrier;
                s.spawn(move || {
                    start.wait();
                    cell.admit(96, 2)
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .collect::<Vec<_>>()
    });
    let mut held = Vec::new();
    for result in results {
        match result {
            Ok(v) => held.push(v),
            Err(e) => assert_eq!(e.downcast_ref(), Some(&ResourceLimit::VirtualCpus)),
        }
    }
    assert_eq!(held.len(), 2);
    let worker = held[0].clone();
    drop(held);
    assert_eq!(
        worker.account.pressure(96, 1),
        Some(ResourceLimit::CellVirtualCpus)
    );
    assert_eq!(a.pressure(97, 1), Some(ResourceLimit::Memory));
    assert_eq!(a.pressure(96, 2), None);
    drop(worker);
    let state = a.host.state.lock().unwrap();
    assert!(state.cells.is_empty());
    assert_eq!(state.usage.refusals, 6);
    assert_eq!(state.usage.peak_vcpus, 4);
    assert_eq!(state.usage.peak_memory_bytes, 192 << 20);
    assert_eq!(state.usage.memory_bytes, 0);
    Ok(())
}

#[test]
fn workspace_sealing_reuses_captured_pages_only_within_one_budget() -> Result<()> {
    let a = account(RuntimeLimits::default().checkpoint_memory_mib(1))?;
    let used = || a.host.state.lock().unwrap().usage.checkpoint_bytes;
    // Two captures leave no room to copy the changed pages. A high churn
    // candidate must also return the rebase decision without a reservation.
    let size = 480 << 10;
    let mut data = vec![1; size];
    let base = Memory::decode(&mut data.as_slice(), size, Some(a.clone()))?;
    data[..size / 2].fill(2);
    let current = Memory::decode(&mut data.as_slice(), size, Some(a.clone()))?;
    let delta = base.workspace_delta(&current)?.unwrap();
    assert_eq!(delta.retained(), size / 2);
    assert_eq!(used(), 2 * size);
    drop((current, delta));
    assert_eq!(used(), size);
    data.fill(3);
    let rebase = Memory::decode(&mut data.as_slice(), size, Some(a.clone()))?;
    assert!(base.workspace_delta(&rebase)?.is_none());
    drop(rebase);
    let b = Account {
        host: a.host.clone(),
        scope: "other".into(),
    };
    data.fill(1);
    data[1] = 3;
    let foreign = Memory::decode(&mut data.as_slice(), size, Some(b.clone()))?;
    let patch = base.workspace_delta(&foreign)?.unwrap();
    drop(foreign);
    assert_eq!(used(), size + 4096);
    assert_eq!(
        a.host.state.lock().unwrap().cells[&a.scope].bytes,
        size + 4096
    );
    drop((base, patch));
    assert_eq!(used(), 0);
    Ok(())
}

#[test]
fn pages_follow_copies_across_decode_difference_and_apply() -> Result<()> {
    let a = account(
        RuntimeLimits::default()
            .cell_memory_mib(97)
            .checkpoint_memory_mib(2),
    )?;
    let _guest = a.clone().admit(96, 1)?;
    let saved = || a.host.state.lock().unwrap().usage.checkpoint_bytes;
    let decode = |data: &[u8], len| Memory::decode(&mut &data[..], len, Some(a.clone()));
    let size = 128 << 10;
    let base = Arc::new(decode(&vec![1; size], size)?);
    let shared = base.clone();
    assert_eq!(saved(), size);
    assert!(decode(&vec![1; size], size + 1).is_err());
    assert_eq!(saved(), size);
    let next = decode(&vec![2; size], size)?;
    let delta = base.difference(&next)?;
    let merged = base.apply(&delta)?;
    assert_eq!(merged, next);
    assert_eq!(saved(), 3 * size);
    assert!(
        matches!(decode(&vec![1;1<<20],1<<20), Err(e) if e.downcast_ref()==Some(&ResourceLimit::CellMemory))
    );
    assert_eq!(saved(), 3 * size);
    // The merged view retains the charged delta without another copy.
    drop((base, next, delta));
    assert_eq!(saved(), 2 * size);
    assert_eq!(merged.retained(), size);
    drop(merged);
    assert_eq!(saved(), size);
    drop(shared);
    assert_eq!(saved(), 0);
    Ok(())
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn frozen_base_and_overlays_charge_the_last_backing_reference() -> Result<()> {
    let a = account(RuntimeLimits::default().checkpoint_memory_mib(2))?;
    let saved = || a.host.state.lock().unwrap().usage.checkpoint_bytes;
    let size = 256 << 10;
    let mut data = vec![1; size];
    let decode = |mut bytes: &[u8]| Memory::decode(&mut bytes, size, Some(a.clone()));
    let mut base = decode(&data)?;
    base.freeze()?;
    assert_eq!(saved(), size);
    assert_eq!(
        a.host.state.lock().unwrap().usage.peak_checkpoint_bytes,
        2 * size
    );
    data[4096] = 4;
    let delta = base.difference(&decode(&data)?)?;
    let patched = base.apply(&delta)?;
    let second = base.apply(&delta)?;
    // Both views retain the exact same base and one changed page.
    assert_eq!(saved(), size + 4096);
    drop((base, delta, second));
    assert_eq!(saved(), size + 4096);
    let mut recovered = Vec::new();
    patched.encode(&mut recovered)?;
    assert_eq!(recovered, data);
    drop(patched);
    assert_eq!(saved(), 0);
    Ok(())
}

#[test]
fn refusing_freeze_preserves_the_original_sparse_state() -> Result<()> {
    let a = account(RuntimeLimits::default().checkpoint_memory_mib(1))?;
    let data = vec![1; 768 << 10];
    let mut memory = Memory::decode(&mut data.as_slice(), data.len(), Some(a.clone()))?;
    assert_eq!(
        memory.freeze().unwrap_err().downcast_ref(),
        Some(&ResourceLimit::CheckpointMemory)
    );
    assert_eq!(
        a.host.state.lock().unwrap().usage.checkpoint_bytes,
        data.len()
    );
    let mut recovered = Vec::new();
    memory.encode(&mut recovered)?;
    assert_eq!(recovered, data);
    drop(memory);
    assert!(a.host.state.lock().unwrap().cells.is_empty());
    Ok(())
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn cow_delta_fits_an_exact_budget_and_keeps_zeroes() -> Result<()> {
    let a = account(RuntimeLimits::default().checkpoint_memory_mib(1))?;
    let used = || a.host.state.lock().unwrap().usage.checkpoint_bytes;
    let size = 512 << 10;
    let original = vec![1; size];
    let mut base = Memory::decode(&mut original.as_slice(), size, Some(a.clone()))?;
    base.freeze()?;
    let mut data = vec![7; size];
    data[4096..8192].fill(0);
    // Simulate reopening an authenticated delta. The original and its
    // full-width patch fill the budget before either fork is opened.
    let current = Memory::decode(&mut data.as_slice(), size, None)?;
    let delta = base.difference(&current)?;
    assert_eq!(used(), 2 * size);
    let first = base.apply(&delta)?;
    let second = base.apply(&delta)?;
    assert_eq!(used(), 2 * size);
    drop((delta, base, first));
    assert_eq!(used(), 2 * size);
    let mut recovered = Vec::new();
    second.encode(&mut recovered)?;
    assert_eq!(recovered, data);
    drop(second);
    assert_eq!(used(), 0);
    Ok(())
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn a_foreign_delta_cannot_lend_its_reservation() -> Result<()> {
    let a = account(RuntimeLimits::default().checkpoint_memory_mib(1))?;
    let b = Account {
        host: a.host.clone(),
        scope: "b".into(),
    };
    let size = 4096;
    let mut base = Memory::decode(&mut &[1; 4096][..], size, Some(a.clone()))?;
    base.freeze()?;
    let foreign = Memory::decode(&mut &[2; 4096][..], size, Some(b.clone()))?;
    let merged = base.apply(&foreign)?;
    assert_eq!(merged, foreign);
    drop(foreign);
    let state = a.host.state.lock().unwrap();
    assert_eq!(state.cells[&a.scope].bytes, 2 * size);
    assert!(state.cells.get(&b.scope).is_none_or(|cell| cell.bytes == 0));
    drop(state);
    drop((merged, base));
    assert_eq!(a.host.state.lock().unwrap().usage.checkpoint_bytes, 0);
    Ok(())
}
