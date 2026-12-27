// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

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
    assert_eq!(saved(), 4 * size);
    assert!(
        matches!(decode(&vec![1;1<<20],1<<20), Err(e) if e.downcast_ref()==Some(&ResourceLimit::CellMemory))
    );
    assert_eq!(saved(), 4 * size);
    drop((base, next, merged, delta));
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
    // The base and the encoded delta are shared. Each merged view owns
    // its own changed run, and keeps the original mapping alive.
    assert_eq!(saved(), size + 3 * 4096);
    drop((base, delta, second));
    assert_eq!(saved(), size + 2 * 4096);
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
