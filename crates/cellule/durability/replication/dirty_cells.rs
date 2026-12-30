// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The resident cells that a background loop looks at in its next round.

use cellule_logic::log_tier::CaptureScan;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::Duration;

type Key = (String, u64);

/// A full pass over the resident cells starts at least this often.
const PASS: Duration = Duration::from_millis(25);

/// The cells that asked one loop for work.
///
/// A round visits those cells only, because a large node has thousands that rest
/// and hundreds of rounds in a second. A regular pass over every resident cell
/// finds the work that no request announces, such as a retry that is due now.
pub(crate) struct DirtyCells<T> {
    asked: Mutex<Vec<(Key, T)>>,
    /// Whether a cell is in `asked`. Each loop has its own flag in the cell.
    flag: fn(&T) -> &AtomicBool,
    pass: AtomicBool,
    wake: tokio::sync::Notify,
}

impl<T: Clone> DirtyCells<T> {
    pub(crate) fn new(flag: fn(&T) -> &AtomicBool) -> Self {
        Self {
            asked: Mutex::default(),
            flag,
            pass: AtomicBool::new(false),
            wake: tokio::sync::Notify::new(),
        }
    }

    /// Announce new work of one cell. Change its state first.
    pub(crate) fn ask(&self, key: &Key, cell: &T) {
        if !(self.flag)(cell).swap(true, Ordering::SeqCst) {
            let asked = (key.clone(), cell.clone());
            self.asked.lock().unwrap().push(asked);
        }
        self.wake.notify_one();
    }

    /// Announce that any resident cell can have work.
    pub(crate) fn ask_all(&self) {
        self.pass.store(true, Ordering::SeqCst);
        self.wake.notify_one();
    }

    /// Forget the cells that asked, so that a loop without a target keeps no
    /// closed cell alive. The next pass finds the ones that still have work.
    pub(crate) fn forget(&self) {
        for (_, cell) in std::mem::take(&mut *self.asked.lock().unwrap()) {
            (self.flag)(&cell).store(false, Ordering::SeqCst);
        }
    }

    /// Whether a cell that asked matches. This misses work that only a pass
    /// finds, so use it for a hint.
    pub(crate) fn any(&self, predicate: impl FnMut(&(Key, T)) -> bool) -> bool {
        self.asked.lock().unwrap().iter().any(predicate)
    }

    /// Wait for new work, or for the next pass.
    pub(crate) async fn changed(&self) {
        crate::asyncrt::select_biased! {
            "a request wins a tie with the regular pass to retain wake order";
            _ = self.wake.notified() => {},
            _ = crate::asyncrt::sleep(PASS) => {},
        }
    }
}

/// One loop's place in its regular pass.
#[derive(Default)]
pub(crate) struct Rounds {
    scan: CaptureScan,
    next_pass_ms: u64,
}

impl Rounds {
    /// The cells of the round at `now_ms`, each of them once. It is a page of a
    /// pass if one is due or unfinished, and otherwise the cells that asked.
    pub(crate) fn next<T: Clone>(
        &mut self,
        now_ms: u64,
        dirty: &DirtyCells<T>,
        cells: &Mutex<BTreeMap<Key, T>>,
        mut has_work: impl FnMut(&T) -> bool,
    ) -> Vec<(Key, T)> {
        // An unfinished pass leaves the request for another one in place,
        // because it can already be past the cell that is meant.
        if self.scan.pending()
            || dirty.pass.swap(false, Ordering::SeqCst)
            || now_ms >= self.next_pass_ms
        {
            let page = self.scan.next_page(&cells.lock().unwrap(), has_work);
            if !self.scan.pending() {
                self.next_pass_ms = now_ms.saturating_add(PASS.as_millis() as u64);
            }
            // Cells of this page can also have asked. The next round drops
            // them if this one serves them.
            dirty.wake.notify_one();
            return page;
        }
        let mut asked = dirty.asked.lock().unwrap();
        let count = asked.len().min(CaptureScan::CELLS);
        let round: Vec<_> = asked.drain(..count).collect();
        if !asked.is_empty() {
            dirty.wake.notify_one();
        }
        drop(asked);
        round
            .into_iter()
            .filter(|(_, cell)| {
                // Clear the flag before the check. A request that comes later
                // then queues the cell again.
                (dirty.flag)(cell).store(false, Ordering::SeqCst);
                has_work(cell)
            })
            .collect()
    }

    /// Begin another pass with the next round.
    pub(crate) fn restart(&mut self) {
        *self = Self::default();
    }

    /// Whether a pass has more pages.
    pub(crate) fn pending(&self) -> bool {
        self.scan.pending()
    }
}

#[cfg(test)]
#[path = "dirty_cells_tests.rs"]
mod tests;
