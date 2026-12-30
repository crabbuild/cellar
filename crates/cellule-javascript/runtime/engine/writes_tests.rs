// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::runtime::Start;
use std::sync::{atomic::AtomicBool, Arc};
use tokio::sync::Semaphore;

fn invocation(object: u64, owner: &Life) -> (InvocationState, channel::Receiver<Event>) {
    let (sender, receiver) = channel::channel(1);
    let state = InvocationState {
        start: Start {
            budget_source: None,
            id: object,
            payload: crate::runtime::Frame::fixture(format!(r#"{{"object":{object}}}"#)),
            body: None,
            active: Arc::new(AtomicBool::new(true)),
            owner: owner.clone(),
            sender,
            _bytes: Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap(),
            _completion: Default::default(),
        },
        retained: false,
        activation: Some(object),
        promise: None,
        operations: 1,
        pending: 0,
        response: false,
        response_pending: false,
        mutation: false,
        storage_pending: false,
        wrote: true,
    };
    (state, receiver)
}

fn completion(bytes: &Arc<Semaphore>, failed: bool) -> Event {
    Event::Complete {
        payload: "null".into(),
        body: None,
        failed,
        _bytes: bytes.clone().try_acquire_owned().unwrap(),
    }
}

#[test]
fn siblings_release_together_without_holding_reads_failures_or_other_cells() {
    let mut writes = Writes::default();
    let bytes = Arc::new(Semaphore::new(5));
    let owner = Arc::new(AtomicBool::new(true));
    let (first, mut a) = invocation(1, &owner);
    let (mut last, mut b) = invocation(1, &owner);
    let (mut read, mut r) = invocation(1, &owner);
    let (failed, mut f) = invocation(1, &owner);
    let (other, mut c) = invocation(2, &Arc::new(AtomicBool::new(true)));
    read.wrote = false;
    last.storage_pending = true;
    let mut live = HashMap::from([(2, last)]);
    let now = Instant::now();
    writes.complete(&first, completion(&bytes, false));
    writes.complete(&read, completion(&bytes, false));
    writes.complete(&failed, completion(&bytes, true));
    writes.complete(&other, completion(&bytes, false));
    let deadline = writes.flush(&live, now).unwrap();
    assert!(a.try_recv().is_err());
    assert!(r.try_recv().is_ok() && c.try_recv().is_ok());
    assert!(matches!(
        f.try_recv(),
        Ok(Event::Complete { failed: true, .. })
    ));
    let last = live.remove(&2).unwrap();
    writes.complete(&last, completion(&bytes, false));
    // No SQL remains outstanding between turns. Retain the partial
    // group until its original deadline instead of splitting this burst.
    assert_eq!(writes.flush(&live, now), Some(deadline));
    assert!(a.try_recv().is_err() && b.try_recv().is_err());
    assert_eq!(writes.flush(&live, deadline), None);
    assert!(a.try_recv().is_ok() && b.try_recv().is_ok());
    assert_eq!(bytes.available_permits(), 5);
}

#[test]
fn continuous_arrivals_cannot_extend_the_first_deadline() {
    let mut writes = Writes::default();
    let bytes = Arc::new(Semaphore::new(2));
    let owner = Arc::new(AtomicBool::new(true));
    let (first, mut a) = invocation(1, &owner);
    let (second, mut b) = invocation(1, &owner);
    let (mut stalled, _receive) = invocation(1, &owner);
    stalled.storage_pending = true;
    let live = HashMap::from([(3, stalled)]);
    let now = Instant::now();
    writes.complete(&first, completion(&bytes, false));
    let until = writes.flush(&live, now).unwrap();
    writes.complete(&second, completion(&bytes, false));
    assert_eq!(
        writes.flush(&live, until - Duration::from_nanos(1)),
        Some(until)
    );
    assert!(a.try_recv().is_err() && b.try_recv().is_err());
    assert_eq!(writes.flush(&live, until), None);
    assert!(a.try_recv().is_ok() && b.try_recv().is_ok());
    assert_eq!(bytes.available_permits(), 2);
}

#[test]
fn abandoned_receiver_and_retired_owner_release_reserved_bytes() {
    let mut writes = Writes::default();
    let owner = Arc::new(AtomicBool::new(true));
    let bytes = Arc::new(Semaphore::new(2));
    let (cancelled, a) = invocation(1, &owner);
    let (retired, mut b) = invocation(1, &owner);
    let (mut stalled, _receive) = invocation(1, &owner);
    stalled.storage_pending = true;
    let live = HashMap::from([(3, stalled)]);
    let now = Instant::now();
    writes.complete(&cancelled, completion(&bytes, false));
    writes.complete(&retired, completion(&bytes, false));
    drop(a);
    assert!(writes.flush(&live, now).is_some());
    assert_eq!(bytes.available_permits(), 1);
    owner.store(false, Ordering::Release);
    assert_eq!(writes.flush(&live, now), None);
    assert!(b.try_recv().is_err());
    assert_eq!(bytes.available_permits(), 2);
}

#[test]
fn a_full_group_releases_early_and_the_next_solo_write_does_not_wait() {
    let mut writes = Writes::default();
    let mut receivers = Vec::new();
    let owner = Arc::new(AtomicBool::new(true));
    let bytes = Arc::new(Semaphore::new(TARGET));
    let now = Instant::now();
    let live = HashMap::new();
    for _ in 0..TARGET {
        let (sibling, receive) = invocation(1, &owner);
        writes.complete(&sibling, completion(&bytes, false));
        receivers.push(receive);
    }
    assert_eq!(writes.flush(&live, now), None);
    assert!(receivers.iter_mut().all(|rx| rx.try_recv().is_ok()));
    let (solo, mut receive) = invocation(1, &owner);
    writes.complete(&solo, completion(&bytes, false));
    assert_eq!(writes.flush(&live, now), None);
    assert!(receive.try_recv().is_ok());
    assert_eq!(bytes.available_permits(), TARGET);
}

#[test]
fn waiting_fetch_parent_does_not_delay_a_single_nested_write_after_a_burst() {
    let owner = Arc::new(AtomicBool::new(true));
    let (mut parent, _rx) = invocation(2, &owner);
    parent.activation = None;
    parent.pending = 1;
    parent.mutation = true;
    parent.wrote = false;
    let live = HashMap::from([(2, parent)]);
    let mut writes = Writes::default();
    let now = Instant::now();
    writes.last_group.insert(1, Burst::observed(now, TARGET));
    let bytes = Arc::new(Semaphore::new(1));
    let (solo, mut receive) = invocation(1, &owner);
    writes.complete(&solo, completion(&bytes, false));
    assert_eq!(writes.flush(&live, now), None);
    assert!(receive.try_recv().is_ok());
    assert_eq!(bytes.available_permits(), 1);
}

#[test]
fn only_real_groups_enable_a_brief_activation_local_hint() {
    let mut writes = Writes::default();
    let owner = Arc::new(AtomicBool::new(true));
    let bytes = Arc::new(Semaphore::new(2));
    let (a, mut first) = invocation(1, &owner);
    let (b, mut second) = invocation(1, &owner);
    let (peer, _p) = invocation(2, &owner);
    let (caller, _c) = invocation(3, &owner);
    let live = HashMap::from([(2, peer), (3, caller)]);
    let now = Instant::now();
    writes.complete(&a, completion(&bytes, false));
    writes.complete(&b, completion(&bytes, false));
    let until = writes.flush(&live, now).unwrap();
    assert_eq!(writes.flush(&live, until), None);
    assert!(first.try_recv().is_ok() && second.try_recv().is_ok());

    // Age the saved timestamp without sleeping or depending on timer precision.
    let recent = Instant::now() - RECENT / 2;
    writes.last_group.insert(1, Burst::observed(recent, 2));
    let (other, mut separate) = invocation(2, &owner);
    let (next, mut held) = invocation(1, &owner);
    writes.complete(&other, completion(&bytes, false));
    writes.complete(&next, completion(&bytes, false));
    let next_deadline = writes.flush(&live, recent + RECENT / 2).unwrap();
    assert!(separate.try_recv().is_ok() && held.try_recv().is_err());
    assert_eq!(writes.flush(&live, next_deadline), None);
    assert!(held.try_recv().is_ok());
    assert_eq!(writes.last_group[&1].released, recent);

    let (later, mut immediate) = invocation(1, &owner);
    let expired = Instant::now();
    writes
        .last_group
        .insert(1, Burst::observed(expired - RECENT, 2));
    writes.complete(&later, completion(&bytes, false));
    assert_eq!(writes.flush(&live, expired), None);
    assert!(immediate.try_recv().is_ok());
    writes.retire(1);
    assert!(writes.last_group.is_empty());
    assert_eq!(bytes.available_permits(), 2);
}

#[test]
fn sustained_contention_preserves_the_full_window() {
    let now = Instant::now();
    assert_eq!(Burst::observed(now, 2).window, MAX_WAIT / 4);
    assert_eq!(Burst::observed(now, 4).window, MAX_WAIT / 2);
    for count in [TARGET / 2, TARGET, TARGET + 1] {
        assert_eq!(Burst::observed(now, count).window, MAX_WAIT);
    }
}

#[test]
fn small_group_shortens_only_its_own_next_window() {
    let owner = Arc::new(AtomicBool::new(true));
    let mut writes = Writes::default();
    let bytes = Arc::new(Semaphore::new(4));
    let mut receivers = Vec::new();
    for object in [1, 1, 2, 2] {
        let (sibling, receive) = invocation(object, &owner);
        writes.complete(&sibling, completion(&bytes, false));
        receivers.push(receive);
    }
    let now = Instant::now();
    let live = HashMap::new();
    assert!(writes.flush(&live, now + MAX_WAIT * 2).is_none());
    assert!(receivers.iter_mut().all(|rx| rx.try_recv().is_ok()));
    writes.retire(2);
    for object in [1, 1, 2, 2] {
        let (sibling, receive) = invocation(object, &owner);
        writes.complete(&sibling, completion(&bytes, false));
        receivers.push(receive);
    }
    let first = &writes.batches[&1];
    let second = &writes.batches[&2];
    assert_eq!(first.window, MAX_WAIT / 4);
    assert_eq!(second.window, MAX_WAIT);
    let early = first.first + first.window;
    let late = second.first + second.window;
    assert_eq!(writes.flush(&live, early), Some(late));
    assert!(receivers[4..6].iter_mut().all(|rx| rx.try_recv().is_ok()));
    assert!(receivers[6..].iter_mut().all(|rx| rx.try_recv().is_err()));
    assert!(writes.flush(&live, late).is_none());
    assert!(receivers[6..].iter_mut().all(|rx| rx.try_recv().is_ok()));
}
