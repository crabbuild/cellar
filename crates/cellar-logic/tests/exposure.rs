// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use cellar_logic::exposure::{Ledger, Limits, Row, Trip};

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
