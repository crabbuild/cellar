// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use cellule_logic::exposure::{Ledger, Limits, Row, Trip};

fn row(txid: u64) -> Row {
    Row {
        log_epoch: 1,
        cell: "a".into(),
        cell_epoch: 4,
        txid,
    }
}

fn ledger() -> Ledger<u64> {
    Ledger::new(Limits {
        rows: 2,
        bytes: 10,
        age_ms: 10,
    })
    .unwrap()
}

#[test]
fn retries_do_not_refresh_age_or_reuse_grants() {
    let mut l = ledger();
    let original = l.grant(1).unwrap();
    assert!(l.reserve(row(1), 4, 0, 1));
    assert!(l.reserve(row(1), 4, 0, 9));
    assert_eq!((l.rows(), l.bytes(), l.age(9)), (1, 4, 8));
    assert_eq!(l.grant(11), None);
    assert_eq!(l.trip(), Some(Trip::Age));
    l.refresh(12, |_| 0);
    assert_eq!(l.grant(12), None);
    l.refresh(13, |_| 1);
    assert_ne!(l.grant(13).unwrap(), original);
    assert_eq!(l.bytes(), 0);
}

#[test]
fn exact_caps_and_partial_coverage() {
    for (first, second, reason) in [(5, 5, Trip::Rows), (10, 1, Trip::Bytes)] {
        let mut l = ledger();
        assert!(l.reserve(row(1), first, 0, 1));
        if l.reserve(row(2), second, 0, 2) {
            assert!(!l.reserve(row(3), 1, 0, 3));
        }
        assert_eq!(l.trip(), Some(reason));
        l.refresh(4, |_| 1);
        assert_eq!(l.grant(4), None);
        l.refresh(5, |_| 3);
        assert!(l.grant(5).is_some());
    }
}

#[test]
fn oversized_and_conflicting_rows_need_real_progress() {
    let mut l = ledger();
    assert!(!l.reserve(row(1), u64::MAX, 7, 0));
    assert_eq!(l.bytes(), 0);
    l.refresh(2, |_| 0);
    assert_eq!(l.grant(2), None);
    l.refresh(3, |w| *w);
    assert!(l.reserve(row(8), 4, 7, 4));
    assert!(!l.reserve(row(8), 5, 7, 5));
    assert_eq!(l.trip(), Some(Trip::ConflictingLength));
    assert_eq!(l.bytes(), 4);
}

#[test]
fn concurrent_last_reservations_cannot_spend_the_same_capacity() {
    use std::sync::{Arc, Barrier, Mutex};
    for (rows, bytes, reason) in [(2, 100, Trip::Rows), (100, 2, Trip::Bytes)] {
        let mut state = Ledger::new(Limits {
            rows,
            bytes,
            age_ms: 50,
        })
        .unwrap();
        let original = state.grant(1);
        assert!(state.reserve(row(1), 1, 0, 1));
        let ledger = Mutex::new(state);
        let barrier = Arc::new(Barrier::new(2));
        std::thread::scope(|scope| {
            let handles = [2, 3].map(|id| {
                let ledger = &ledger;
                let barrier = barrier.clone();
                scope.spawn(move || {
                    barrier.wait();
                    ledger.lock().unwrap().reserve(row(id), 1, 0, 2)
                })
            });
            let [a, b] = handles.map(|h| h.join().unwrap());
            assert_ne!(a, b);
        });
        let mut ledger = ledger.into_inner().unwrap();
        assert_eq!(
            (ledger.rows(), ledger.bytes(), ledger.trip()),
            (2, 2, Some(reason))
        );
        assert!(ledger.grant(3).is_none());
        ledger.refresh(4, |_| 3);
        ledger.refresh(4, |_| 3);
        assert_eq!((ledger.rows(), ledger.bytes()), (0, 0));
        assert!(ledger.grant(5).is_some());
        assert_ne!(ledger.grant(5), original);
    }
}

#[test]
fn stopped_epoch_requires_its_own_late_coverage() {
    use std::sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    };
    let mut state = Ledger::new(Limits {
        rows: 10,
        bytes: 100,
        age_ms: 10,
    })
    .unwrap();
    let old = Arc::new(AtomicU64::new(0));
    let uploader = old.clone();
    let grant = state.grant(0).unwrap();
    assert!(state.reserve(row(1), 10, old, 0));
    let mut fresh = row(1);
    fresh.cell_epoch += 1;
    fresh.log_epoch += 1;
    assert!(state.reserve(fresh, 10, Arc::new(AtomicU64::new(1)), 3));
    let through = |w: &Arc<AtomicU64>| w.load(Ordering::Acquire);
    state.refresh(9, through);
    assert_eq!(
        (state.rows(), state.bytes(), state.grant(9)),
        (1, 10, Some(grant))
    );
    state.refresh(10, through);
    assert_eq!(state.trip(), Some(Trip::Age));
    assert!(state.grant(11).is_none());
    uploader.store(1, Ordering::Release);
    state.refresh(12, through);
    assert_eq!((state.rows(), state.bytes()), (0, 0));
    assert_ne!(state.grant(12).unwrap(), grant);
}
