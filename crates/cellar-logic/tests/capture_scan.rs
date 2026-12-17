// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use cellar_logic::log_tier::CaptureScan;
use std::collections::BTreeMap;

fn cells(count: usize) -> BTreeMap<(String, u64), usize> {
    (0..count)
        .map(|i| (("hot".to_owned(), i as u64), i))
        .collect()
}

#[test]
fn hot_keys_do_not_starve_later_work_or_extend_the_pass() {
    let count = CaptureScan::CELLS + 1;
    let mut map = cells(count);
    let mut scan = CaptureScan::default();
    let first = scan.next_page(&map, |_| true);
    assert_eq!(first.len(), CaptureScan::CELLS);
    assert!(scan.pending());
    map.remove(&first.last().unwrap().0);
    map.insert(("later".into(), 1), count);
    assert!(scan.any(&map, |(_, &n)| n == count - 1));
    assert!(!scan.any(&map, |(_, &n)| n == count));
    let last = scan.next_page(&map, |_| true);
    assert_eq!(last.len(), 1);
    assert_eq!(last[0].1, count - 1);
    assert!(!scan.pending());
    assert_eq!(scan.next_page(&map, |&n| n == count)[0].1, count);
}

#[test]
fn sparse_and_disappearing_windows_resume_even_after_an_empty_page() {
    let mut map = cells(CaptureScan::VISITS + 2);
    let mut scan = CaptureScan::default();
    let mut inspected = 0;
    let first = scan.next_page(&map, |&n| {
        inspected += 1;
        n >= CaptureScan::VISITS
    });
    assert!(first.is_empty());
    assert_eq!(inspected, CaptureScan::VISITS);
    assert!(scan.pending());
    assert_eq!(scan.next_page(&map, |_| true).len(), 2);
    assert!(!scan.pending());
    scan.next_page(&map, |_| true);
    map.clear();
    assert!(scan.next_page(&map, |_| true).is_empty());
    assert!(!scan.pending());
}
