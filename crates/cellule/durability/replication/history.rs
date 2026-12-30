// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Keeps the history of a busy cell short in the bucket.
//!
//! [`cellule_logic::history`] decides which files become one, and which may go
//! afterwards. This module does the work for the cells of one node:
//!
//! ```text
//! merge of level 0 ──▶ 16 files? ──▶ the newest become one ──▶ a minute ──▶ delete
//! ```

use crate::asyncrt;
use crate::ltx_repl::{StopToken, TaskGroup};
use crate::replica_storage::{list_epochs, ReplicaStorage};
use cellule_logic::history::{History, HistoryFile, Merge};
use cellule_ltx::client::epochs::EpochChain;
use cellule_ltx::merge::FileMerge;
use cellule_ltx::{Error, FileInfo, LtxHost, ObjectStoreClient, ReplicaClient, TXID};
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{watch, Semaphore, SemaphorePermit};
use tracing::{info, warn};

/// A merge that reads more takes the node's one slot for large merges. The
/// others keep their slots, so a large cell never delays the small ones.
const LARGE_MERGE_BYTES: u64 = 256 << 20;

/// How long a handoff, or a node that stops, waits for a stopped merge to abort
/// its upload. Nobody can abort an upload that the store completes already, and
/// for a large file that can take longer.
pub(crate) const ABORT_TIMEOUT: Duration = Duration::from_secs(5);

/// The longest pause between two merges of a history that is still too long.
const MAX_PAUSE: Duration = Duration::from_secs(2);

/// The pause after a merge that failed. It doubles three times, to four minutes.
/// Level 1 is tried again as often, so few files gather after an outage.
#[cfg(not(test))]
const RETRY_PAUSE: Duration = Duration::from_secs(30);
#[cfg(test)]
const RETRY_PAUSE: Duration = Duration::from_millis(10);

/// What the histories of one node share.
pub(crate) struct HistoryMerges {
    storage: ReplicaStorage,
    host: LtxHost,
    tasks: TaskGroup,
    slots: Semaphore,
    large_slot: Semaphore,
    /// The cell and the epoch of every task that merges a history, or waits to
    /// do so.
    running: watch::Sender<Vec<(String, u64)>>,
}

impl HistoryMerges {
    pub(crate) fn new(
        storage: ReplicaStorage,
        host: LtxHost,
        tasks: TaskGroup,
        concurrency: usize,
    ) -> Arc<Self> {
        Arc::new(Self {
            storage,
            host,
            tasks,
            slots: Semaphore::new(concurrency),
            large_slot: Semaphore::new(1),
            running: watch::Sender::new(Vec::new()),
        })
    }

    /// Whether a merge can still add a file to such a cell and epoch.
    pub(crate) fn runs(&self, which: impl Fn(&str, u64) -> bool) -> bool {
        let running = self.running.borrow();
        running.iter().any(|(cell, epoch)| which(cell, *epoch))
    }

    /// Waits until no merge can. The merges of a closed history end soon, but not
    /// before the store has answered.
    pub(crate) async fn ended(&self, which: impl Fn(&str, u64) -> bool) {
        let mut running = self.running.subscribe();
        // It fails only without a sender, and this node's merges hold one.
        let _ = running
            .wait_for(|running| !running.iter().any(|(cell, epoch)| which(cell, *epoch)))
            .await;
    }
}

/// Keeps a history in [`HistoryMerges::running`] for as long as its task exists.
struct Running(Arc<CellHistory>);

impl Running {
    fn new(history: &Arc<CellHistory>) -> Self {
        let running = &history.node.running;
        running.send_modify(|running| running.push((history.cell.clone(), history.epoch)));
        Self(history.clone())
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let history = &self.0;
        if std::thread::panicking() {
            // The next merge of level 0 starts another one.
            if let Ok(mut state) = history.state.lock() {
                state.history.merge_failed();
                state.merging = false;
            }
        }
        history.node.running.send_modify(|running| {
            let of_this =
                |(cell, epoch): &(String, u64)| *cell == history.cell && *epoch == history.epoch;
            if let Some(at) = running.iter().position(of_this) {
                running.swap_remove(at);
            }
        });
    }
}

/// The history of one cell that this node keeps.
pub(crate) struct CellHistory {
    cell: String,
    epoch: u64,
    node: Arc<HistoryMerges>,
    state: Mutex<State>,
    /// Only one task lists the epoch to find out what it holds.
    listing: tokio::sync::Mutex<()>,
    closed: StopToken,
}

struct State {
    history: History,
    /// How many merges have added a file. A listing that began before one ended
    /// can lack its file.
    published: u64,
    /// A task merges this history, or waits to do so.
    merging: bool,
}

impl CellHistory {
    pub(crate) fn new(
        node: Arc<HistoryMerges>,
        cell: &str,
        epoch: u64,
        history: History,
    ) -> Arc<Self> {
        Arc::new(Self {
            cell: cell.to_owned(),
            epoch,
            node,
            state: Mutex::new(State {
                history,
                published: 0,
                merging: false,
            }),
            listing: tokio::sync::Mutex::new(()),
            closed: StopToken::new(),
        })
    }

    #[cfg(test)]
    pub(crate) fn cell(&self) -> &str {
        &self.cell
    }

    /// Where the next merge of level 0 has to look for level 1.
    pub(crate) async fn level_one_base(&self) -> cellule_ltx::Result<TXID> {
        self.settle().await?;
        Ok(TXID(self.state.lock().unwrap().history.base()))
    }

    /// Takes over what level 1 holds after a merge of level 0, and starts the
    /// next merge if there are too many files. `replaces` says whether level 0
    /// has files in the bucket, and not only rows in the node's bundles.
    pub(crate) fn level_one_merged(self: &Arc<Self>, files: &[FileInfo], replaces: bool) {
        let files = files.iter().map(|file| history_file(self.epoch, file));
        {
            let mut state = self.state.lock().unwrap();
            let now_ms = asyncrt::mono_ms();
            state.history.set_level_one(files, replaces, now_ms);
            state.published += 1;
        }
        self.merge_if_long();
    }

    /// Notes that a merge of level 0 failed. Its file can still have arrived,
    /// or one of an earlier merge that overlaps it. The next merge looks what
    /// the bucket holds, and a deletion resolves an overlap.
    pub(crate) fn level_one_failed(&self) {
        let mut state = self.state.lock().unwrap();
        state.history.merge_failed();
        state.history.sweep_after(asyncrt::mono_ms());
    }

    pub(crate) fn merge_if_long(self: &Arc<Self>) {
        {
            let mut state = self.state.lock().unwrap();
            if state.merging || self.is_stopped() || state.history.next_merge().is_none() {
                return;
            }
            state.merging = true;
        }
        let running = Running::new(self);
        let tasks = &self.node.tasks;
        tasks.spawn_owned("ltx_history_merge", async move {
            running.0.shorten().await;
        });
    }

    /// Ends the merges of a cell that closes.
    pub(crate) fn close(&self) {
        self.closed.request_stop();
    }

    fn is_stopped(&self) -> bool {
        self.closed.is_stopped() || self.node.tasks.stop_token().is_stopped()
    }

    async fn stopped(&self) {
        let node = self.node.tasks.stop_token();
        asyncrt::select! {
            _ = self.closed.stopped() => {}
            _ = node.stopped() => {}
        }
    }

    /// Merges until the history is short. A failure is tried again, because a
    /// cell that nobody writes to has no later merge of level 0.
    async fn shorten(&self) {
        let mut failures = 0_u32;
        loop {
            let pause = match self.merge_once().await {
                Ok(None) => return,
                // As for level 0, a node with a long backlog spends at most
                // half of its time on one cell.
                Ok(Some(took)) => {
                    failures = 0;
                    took.min(MAX_PAUSE)
                }
                Err(error) => {
                    warn!(
                        event = "ltx_history_merge",
                        cell = %self.cell,
                        epoch = self.epoch,
                        result = "error",
                        %error,
                        "merging a cell's history failed"
                    );
                    let pause = RETRY_PAUSE * (1 << failures);
                    failures = (failures + 1).min(3);
                    pause
                }
            };
            asyncrt::select_biased! {
                "a stop that ties the pause starts no further merge";
                _ = self.stopped() => return,
                _ = asyncrt::sleep(pause) => {},
            }
        }
    }

    /// Merges once if the history is too long, and returns how long it took.
    async fn merge_once(&self) -> anyhow::Result<Option<Duration>> {
        let ready = asyncrt::select_biased! {
            "a stop that ties a free slot starts no merge";
            _ = self.stopped() => None,
            ready = self.ready() => ready?,
        };
        let Some((merge, _slot)) = ready else {
            return Ok(None);
        };
        let started = asyncrt::mono_ms();
        // A merge of a closed history also ends its upload, however long that
        // takes: a file must not arrive after the cell's files are deleted.
        let result = asyncrt::select_biased! {
            "a node that stops drops a merge that could not end its upload in time";
            _ = async {
                self.node.tasks.stop_token().stopped().await;
                asyncrt::sleep(ABORT_TIMEOUT).await;
            } => return Ok(None),
            result = self.merge(&merge) => result,
        };
        let mut state = self.state.lock().unwrap();
        let file = match result {
            Ok(file) => file,
            Err(_) if self.is_stopped() => return Ok(None),
            Err(error) => {
                state.history.merge_failed();
                return Err(error.into());
            }
        };
        let size = file.size.max(0) as u64;
        state.history.merged(&merge, size, asyncrt::mono_ms());
        state.published += 1;
        let elapsed_ms = asyncrt::mono_ms().saturating_sub(started);
        info!(
            event = "ltx_history_merge",
            cell = %self.cell,
            epoch = self.epoch,
            destination_level = merge.level,
            min_txid = merge.min_txid,
            max_txid = merge.max_txid,
            input_objects = merge.sources.len(),
            input_bytes = merge.bytes(),
            output_bytes = size,
            elapsed_ms,
            result = "ok",
            "merged files of a cell's history"
        );
        Ok(Some(Duration::from_millis(elapsed_ms)))
    }

    /// Waits until a merge can start. None if the history is short.
    async fn ready(&self) -> anyhow::Result<Option<(Merge, SemaphorePermit<'_>)>> {
        self.settle().await?;
        let is_large = |merge: &Merge| merge.bytes() > LARGE_MERGE_BYTES;
        let Some(merge) = self.next_merge() else {
            return Ok(None);
        };
        if !is_large(&merge) {
            let slot = self.node.slots.acquire().await?;
            // More files can have arrived since, and made it a large merge.
            let merge = self.next_merge();
            if !merge.as_ref().is_some_and(is_large) {
                return Ok(merge.map(|merge| (merge, slot)));
            }
        }
        let slot = self.node.large_slot.acquire().await?;
        Ok(self.next_merge().map(|merge| (merge, slot)))
    }

    /// The next merge, or the end of this task.
    fn next_merge(&self) -> Option<Merge> {
        let mut state = self.state.lock().unwrap();
        let merge = state.history.next_merge();
        state.merging = merge.is_some();
        merge
    }

    async fn merge(&self, merge: &Merge) -> cellule_ltx::Result<FileInfo> {
        let mut clients = BTreeMap::from([(self.epoch, self.client(self.epoch))]);
        for file in &merge.sources {
            clients
                .entry(file.epoch)
                .or_insert_with(|| self.client(file.epoch));
        }
        let sources = merge
            .sources
            .iter()
            .map(|file| (&clients[&file.epoch], file_info(file)))
            .collect();
        FileMerge {
            sources,
            level: merge.level,
            min_txid: TXID(merge.min_txid),
        }
        .run(&clients[&self.epoch], &self.node.host, self.stopped())
        .await
    }

    /// Finds out what the bucket holds, if this owner cannot know.
    async fn settle(&self) -> cellule_ltx::Result<()> {
        let _listing = self.listing.lock().await;
        loop {
            let (published, continues) = {
                let state = self.state.lock().unwrap();
                if !state.history.is_unsure() {
                    return Ok(());
                }
                (state.published, state.history.continues())
            };
            let listed = match continues {
                true => self.list_chain().await?,
                false => self.list().await?,
            };
            let mut state = self.state.lock().unwrap();
            if state.published != published {
                continue;
            }
            if state.history.found(listed, asyncrt::mono_ms()) {
                return Ok(());
            }
            return Err(Error::Other(
                "the bucket lacks files that this history has".into(),
            ));
        }
    }

    /// The files of this epoch.
    async fn list(&self) -> cellule_ltx::Result<Vec<HistoryFile>> {
        let client = self.client(self.epoch);
        let levels = client.ltx_levels(&Semaphore::new(1)).await?;
        let files = levels.iter().flatten();
        Ok(files.map(|file| history_file(self.epoch, file)).collect())
    }

    /// The files of this epoch and of those that it continues, as a restore
    /// finds them.
    async fn list_chain(&self) -> cellule_ltx::Result<Vec<HistoryFile>> {
        let storage = &self.node.storage;
        let store = storage.object_store();
        let mut epochs = list_epochs(store.as_ref(), storage.prefix(), &self.cell)
            .await
            .map_err(|error| Error::Other(error.into()))?;
        // The cell can have a newer owner by now.
        epochs.retain(|epoch| *epoch <= self.epoch);
        let clients = epochs.into_iter().map(|epoch| (epoch, self.client(epoch)));
        let chain = EpochChain::build(clients.collect()).await?;
        let levels = chain.ltx_levels(&Semaphore::new(1)).await?;
        let files = levels.iter().flatten();
        Ok(files
            .map(|file| history_file(chain.epoch_of(file), file))
            .collect())
    }

    fn client(&self, epoch: u64) -> ObjectStoreClient {
        self.node.storage.client_for(&self.cell, epoch)
    }

    /// When replaced files of this cell may next be deleted.
    pub(crate) fn sweep_ms(&self) -> Option<u64> {
        self.state.lock().unwrap().history.sweep_ms()
    }

    /// Deletes the files that another file has replaced.
    ///
    /// `is_owner` reads the ownership record of a cell, and says whether it
    /// still names this node at an epoch. It runs after the listing and before
    /// the deletion. This order is the fence, see [`cellule_logic::history`].
    pub(crate) async fn delete_replaced<'a, F>(
        &'a self,
        now_ms: u64,
        is_owner: impl FnOnce(&'a str, u64) -> F,
    ) where
        F: Future<Output = anyhow::Result<bool>>,
    {
        let result = self.sweep(now_ms, is_owner).await;
        let mut state = self.state.lock().unwrap();
        match result {
            Ok(deleted) => {
                state.history.swept(now_ms);
                if deleted > 0 {
                    info!(
                        event = "ltx_history_delete",
                        cell = %self.cell,
                        epoch = self.epoch,
                        deleted,
                        "deleted replaced files of a cell's history"
                    );
                }
            }
            Err(error) => {
                state.history.sweep_failed(now_ms);
                warn!(
                    event = "ltx_history_delete",
                    cell = %self.cell,
                    epoch = self.epoch,
                    result = "error",
                    %error,
                    "deleting replaced files of a cell's history failed"
                );
            }
        }
    }

    async fn sweep<'a, F>(
        &'a self,
        now_ms: u64,
        is_owner: impl FnOnce(&'a str, u64) -> F,
    ) -> anyhow::Result<usize>
    where
        F: Future<Output = anyhow::Result<bool>>,
    {
        let listed = self.list().await?;
        let replaced = {
            let mut state = self.state.lock().unwrap();
            state.history.replaced(listed, now_ms)
        };
        // A facet has no ownership record. The one of its root counts.
        let root = self.cell.split("/facets/").next().unwrap_or(&self.cell);
        if replaced.is_empty() || !is_owner(root, self.epoch).await? {
            return Ok(0);
        }
        let files: Vec<_> = replaced.iter().map(file_info).collect();
        self.client(self.epoch).delete_ltx_files(&files).await?;
        Ok(files.len())
    }
}

pub(crate) fn history_file(epoch: u64, file: &FileInfo) -> HistoryFile {
    HistoryFile {
        epoch,
        level: file.level,
        min_txid: file.min_txid.0,
        max_txid: file.max_txid.0,
        size: file.size.max(0) as u64,
    }
}

fn file_info(file: &HistoryFile) -> FileInfo {
    FileInfo {
        level: file.level,
        min_txid: TXID(file.min_txid),
        max_txid: TXID(file.max_txid),
        size: file.size as i64,
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cellule_logic::history::MAX_FILES;
    use futures_util::poll;
    use std::pin::pin;

    #[tokio::test]
    async fn a_merge_that_grows_while_it_waits_leaves_the_slots_of_small_ones() {
        let bucket = Arc::new(object_store::memory::InMemory::new());
        let storage = ReplicaStorage::new(bucket, Default::default()).unwrap();
        let tasks = TaskGroup::new(StopToken::new());
        let node = HistoryMerges::new(storage, LtxHost::default(), tasks, 1);
        let most = MAX_FILES as u64;
        let file = |txid| HistoryFile {
            epoch: 1,
            level: 1,
            min_txid: txid,
            max_txid: txid,
            size: LARGE_MERGE_BYTES / most,
        };
        let mut history = History::new(1, Vec::new());
        history.set_level_one((1..=most).map(file), false, 0);
        let cell = CellHistory::new(node.clone(), "Account:busy", 1, history);

        let taken = node.slots.acquire().await.unwrap();
        let mut ready = pin!(cell.ready());
        assert!(poll!(ready.as_mut()).is_pending());
        {
            let mut state = cell.state.lock().unwrap();
            let one_more = [file(most + 1)];
            state.history.set_level_one(one_more, false, 0);
        }
        drop(taken);

        let (merge, _slot) = ready.await.unwrap().unwrap();
        assert!(merge.bytes() > LARGE_MERGE_BYTES);
        assert_eq!(node.slots.available_permits(), 1);
        assert_eq!(node.large_slot.available_permits(), 0);
    }
}
