// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Observe a filesystem checkpoint across a held archive proof and lost output.

use super::*;
use cellar::raft::hosting::RaftCellsOperator;
use cellar::sdk::filesystem::OpenOptions;

pub(super) const METHOD: &str = "HoldAfterSync";
const FILE: &str = "/sync-cut";
const BYTES: &[u8] = b"file and business state at the same checkpoint";
const INPUT: &[u8] = b"null";

pub(super) struct Signals {
    store: Arc<catalog_fault::Store>,
    started: Notify,
    synced: Notify,
    returned: AtomicUsize,
}

impl Signals {
    pub(super) fn new(store: Arc<catalog_fault::Store>) -> Self {
        Self {
            store,
            started: Notify::new(),
            synced: Notify::new(),
            returned: AtomicUsize::new(0),
        }
    }

    pub(super) async fn invoke(&self, context: &Context) -> Result<Output> {
        let storage = context.storage()?;
        storage.tx(|tx| {
            tx.fs()?.write_file(FILE, BYTES)?;
            tx.put_json("sync-cut", &json!(BYTES))
        })?;
        let file = context.fs()?.open(FILE, OpenOptions::read_only())?;
        // Admission can require an earlier S3 proof. Intercept the file
        // checkpoint only after the original invocation owns its turn.
        self.store.group_archive_writes.arm();
        self.started.notify_one();
        file.fsync().await?;
        self.returned.fetch_add(1, Ordering::AcqRel);
        self.synced.notify_one();
        // The file checkpoint is proved. The original invocation's deadline
        // now cuts its final result while preserving that checkpoint.
        std::future::pending().await
    }
}

pub(super) fn state(storage: &Storage) -> Result<Vec<u8>> {
    let bytes = storage.fs()?.read_file(FILE)?;
    ensure!(storage.get_json("sync-cut")? == Some(json!(bytes)));
    Ok(bytes)
}

struct HeldArchive<'a>(&'a catalog_fault::ArchiveWriteGate);

impl Drop for HeldArchive<'_> {
    fn drop(&mut self) {
        self.0.release();
    }
}

pub(super) struct Receipt {
    options: CommandOptions,
}

impl Receipt {
    async fn settled(&self, source: &RaftCellHandle, expected: &CommandFailure) -> Result<()> {
        let request = CellReceiptRequest {
            id: self.options.id,
            input: INPUT.to_vec(),
            contract: source.contract(METHOD)?,
            durability: self.options.durability,
        };
        let deadline = cellar::asyncrt::mono_ms() + 60_000;
        loop {
            let error = source
                .receipt(request.clone(), TIMEOUT)
                .await
                .err()
                .context("interrupted filesystem command returned a successful receipt")?;
            if error.refusal() == Some(expected) {
                return Ok(());
            }
            ensure!(
                matches!(
                    error.as_ref(),
                    CellDispatchError::Execution(ExecutionError::Uncertain)
                ) || matches!(
                    error.refusal(),
                    Some(CommandFailure::Unavailable | CommandFailure::ArchiveUnavailable { .. })
                ),
                "unexpected filesystem receipt failure: {error}"
            );
            ensure!(
                cellar::asyncrt::mono_ms() < deadline,
                "filesystem checkpoint receipt did not settle: {error}"
            );
            cellar::asyncrt::sleep(Duration::from_millis(100)).await;
        }
    }

    pub(super) async fn verify(
        &self,
        cluster: &ManagedCluster,
        history: &CellHistory,
    ) -> Result<()> {
        let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
        let source = cluster.hosts[leader].cell(history.clone())?;
        let expected = CommandFailure::Interrupted {
            command: self.options.id,
            checkpoints: 1,
        };
        self.settled(&source, &expected).await?;
        let repeated = source
            .command(
                &source.contract(METHOD)?,
                INPUT.to_vec(),
                self.options.clone(),
            )
            .await
            .err()
            .context("filesystem checkpoint was replayed as a completed invocation")?;
        ensure!(
            repeated.command == self.options.id
                && !repeated.ambiguous
                && repeated.cause.refusal() == Some(&expected),
            "filesystem invocation did not preserve its original interruption: {repeated}"
        );
        let confirmed = source
            .query(
                ProposalId::new([206; 16])?,
                &source.contract("SyncState")?,
                vec![],
                QueryOptions::default(),
            )
            .await?;
        ensure!(
            &confirmed.version.history == source.history() && confirmed.result == BYTES,
            "quorum did not preserve the interrupted file or business checkpoint"
        );
        let follower = &cluster.hosts[(leader + 1) % cluster.hosts.len()];
        let observer = follower.cell(history.clone())?;
        let result = observer
            .query(
                ProposalId::new([205; 16])?,
                &observer.contract("SyncState")?,
                vec![],
                QueryOptions {
                    consistency: QueryConsistency::AtLeast(confirmed.version_token),
                    routing: QueryRouting::Local,
                    ..Default::default()
                },
            )
            .await?;
        ensure!(
            result.served_by_node.node == RaftCellsOperator::new(follower).identity().node
                && result.result == BYTES,
            "independent voter lost the interrupted file or business checkpoint"
        );
        Ok(())
    }
}

pub(super) async fn lose_response(
    cluster: &ManagedCluster,
    history: &CellHistory,
    signals: &Signals,
    horizon: u64,
) -> Result<Receipt> {
    let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
    let cell = cluster.hosts[leader].cell(history.clone())?;
    let group = RaftCellsOperator::new(&cluster.hosts[leader]).group(cluster.history)?;
    let before = group.status().await?.applied.index;
    let options = CommandOptions {
        durability: Durability::S3,
        ..CommandOptions::new(CommandId::new(ClientId::new([204; 16])?, 1)?, horizon)
    };
    let gate = &signals.store.group_archive_writes;
    let hold = HeldArchive(gate);
    let mut pending =
        Box::pin(cell.command(&cell.contract(METHOD)?, INPUT.to_vec(), options.clone()));
    let applied = async {
        signals.started.notified().await;
        gate.entered.notified().await;
        while group.status().await?.applied.index <= before {
            cellar::asyncrt::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, anyhow::Error>(())
    };
    cellar::asyncrt::select! {
        result = &mut pending => anyhow::bail!("filesystem invocation returned with its archive proof held: {result:?}"),
        result = cellar::asyncrt::timeout(TIMEOUT, applied) => {
            result.context("filesystem checkpoint did not apply during the held archive write")??;
        }
    }
    ensure!(
        signals.returned.load(Ordering::Acquire) == 0,
        "file fsync returned before its S3 archive proof"
    );
    drop(hold);
    cellar::asyncrt::select! {
        result = &mut pending => anyhow::bail!("filesystem invocation ended before the proved fsync returned: {result:?}"),
        _ = signals.synced.notified() => {}
    }
    let lost = pending
        .await
        .err()
        .context("held filesystem invocation returned a successful result")?;
    ensure!(
        lost.ambiguous && lost.command == options.id,
        "filesystem caller received a definitive outcome without its result: {lost}"
    );
    let proof = Receipt { options };
    proof.verify(cluster, history).await?;
    ensure!(signals.returned.load(Ordering::Acquire) == 1);
    Ok(proof)
}
