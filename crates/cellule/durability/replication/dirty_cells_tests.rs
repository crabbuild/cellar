// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use futures_util::FutureExt as _;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;

#[derive(Default)]
struct Cell {
    asked: AtomicBool,
    work: AtomicU64,
    visits: AtomicU64,
}

/// Resident cells, and a loop that takes the work of the cells it gets.
struct Node {
    cells: Mutex<BTreeMap<Key, Arc<Cell>>>,
    dirty: DirtyCells<Arc<Cell>>,
    rounds: Rounds,
    now_ms: u64,
}

fn key(index: usize) -> Key {
    (format!("cell-{index:05}"), 1)
}

impl Node {
    fn new(count: usize) -> Self {
        Self {
            cells: Mutex::new(
                (0..count)
                    .map(|index| (key(index), Arc::default()))
                    .collect(),
            ),
            dirty: DirtyCells::new(|cell: &Arc<Cell>| &cell.asked),
            rounds: Rounds::default(),
            now_ms: 0,
        }
    }

    fn cell(&self, index: usize) -> Arc<Cell> {
        self.cells.lock().unwrap()[&key(index)].clone()
    }

    fn work(&self, index: usize) {
        self.cell(index).work.fetch_add(1, Ordering::SeqCst);
    }

    fn ask(&self, index: usize) {
        self.work(index);
        self.dirty.ask(&key(index), &self.cell(index));
    }

    fn round(&mut self) -> Vec<Key> {
        let has_work = |cell: &Arc<Cell>| {
            cell.visits.fetch_add(1, Ordering::SeqCst);
            cell.work.load(Ordering::SeqCst) > 0
        };
        let round = self
            .rounds
            .next(self.now_ms, &self.dirty, &self.cells, has_work);
        for (_, cell) in &round {
            cell.work.store(0, Ordering::SeqCst);
        }
        round.into_iter().map(|(key, _)| key).collect()
    }

    fn visits(&self) -> u64 {
        let cells = self.cells.lock().unwrap();
        cells
            .values()
            .map(|cell| cell.visits.swap(0, Ordering::SeqCst))
            .sum()
    }

    /// Finish the pass that a new loop begins with.
    fn settle(&mut self) {
        while self.rounds.pending() || self.visits() == 0 {
            self.round();
        }
        self.visits();
        self.woken();
    }

    /// Whether something woke the loop since the last look.
    fn woken(&self) -> bool {
        self.dirty.wake.notified().now_or_never().is_some()
    }
}

#[test]
fn a_round_visits_only_the_cells_that_asked() {
    let mut node = Node::new(5000);
    node.settle();
    for index in [4999, 7, 4999, 7] {
        node.ask(index);
    }
    assert_eq!(node.round(), [key(4999), key(7)]);
    assert_eq!(node.visits(), 2);
    // A cell can ask again, also while its round is under way.
    node.ask(7);
    assert_eq!(node.round(), [key(7)]);
    assert!(node.round().is_empty());
    assert_eq!(node.visits(), 1);
}

#[test]
fn a_regular_pass_finds_what_nobody_announced() {
    let mut node = Node::new(5000);
    node.settle();
    node.work(4999);
    node.work(3);
    let mut found = Vec::new();
    // Requests that never pause must not put the pass off.
    for _ in 0..PASS.as_millis() as u64 + 3 {
        node.now_ms += 1;
        node.ask(100);
        found.extend(node.round());
    }
    found.retain(|cell| *cell != key(100));
    assert_eq!(found, [key(3), key(4999)]);
}

#[test]
fn a_pass_that_is_asked_for_visits_every_cell_once() {
    let mut node = Node::new(5000);
    node.settle();
    node.dirty.ask_all();
    node.round();
    assert!(node.rounds.pending());
    // This request comes too late for the first page.
    node.work(0);
    node.dirty.ask_all();
    assert!(node.round().is_empty());
    assert_eq!(node.visits(), 5000);
    assert_eq!(node.round(), [key(0)]);
    assert!(node.round().is_empty());
    assert_eq!(node.visits(), 5000);
    assert!(node.round().is_empty());
    assert_eq!(node.visits(), 0);
}

#[test]
fn a_loop_can_begin_its_pass_again() {
    let mut node = Node::new(5000);
    node.settle();
    // A failed shipment makes these two cells due again.
    node.work(2);
    node.work(4998);
    assert!(node.round().is_empty());
    node.rounds.restart();
    assert_eq!(node.round(), [key(2)]);
    node.work(2);
    node.rounds.restart();
    assert_eq!(node.round(), [key(2)]);
    assert_eq!(node.round(), [key(4998)]);
    assert!(!node.rounds.pending());
}

#[test]
fn a_burst_is_split_into_rounds_that_wake_the_loop() {
    let mut node = Node::new(CaptureScan::CELLS + 1);
    node.settle();
    for index in 0..=CaptureScan::CELLS {
        node.ask(index);
    }
    assert!(node.woken());
    assert_eq!(node.round().len(), CaptureScan::CELLS);
    assert!(node.woken());
    assert_eq!(node.round(), [key(CaptureScan::CELLS)]);
    assert!(!node.woken());
}

#[tokio::test]
async fn a_loop_wakes_for_its_pass_without_a_request() -> anyhow::Result<()> {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    domain
        .run(async { Node::new(1).dirty.changed().await })
        .await?;
    domain.shutdown().await;
    Ok(())
}

#[test]
fn a_loop_without_a_target_keeps_no_cell() {
    let mut node = Node::new(3);
    node.settle();
    node.ask(1);
    assert!(node.dirty.any(|(asked, _)| *asked == key(1)));
    node.dirty.forget();
    assert!(!node.dirty.any(|_| true));
    assert_eq!(Arc::strong_count(&node.cell(1)), 2);
    node.ask(1);
    assert_eq!(node.round(), [key(1)]);
}

#[test]
fn a_request_during_a_round_is_never_lost() {
    let mut node = Node::new(4);
    node.settle();
    node.rounds.next_pass_ms = u64::MAX;
    let cell = node.cell(2);
    let requests = 200_000;
    let taken = std::thread::scope(|scope| {
        scope.spawn(|| {
            for _ in 0..requests {
                cell.work.fetch_add(1, Ordering::SeqCst);
                node.dirty.ask(&key(2), &cell);
            }
        });
        let mut taken = 0;
        while taken < requests {
            let has_work = |cell: &Arc<Cell>| cell.work.load(Ordering::SeqCst) > 0;
            for (_, cell) in node.rounds.next(0, &node.dirty, &node.cells, has_work) {
                taken += cell.work.swap(0, Ordering::SeqCst);
            }
        }
        taken
    });
    assert_eq!(taken, requests);
}
