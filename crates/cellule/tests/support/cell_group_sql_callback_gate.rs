// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A real callback-worker cut; page publication uses an independent I/O lane.
use super::*;

// The fixture starts its original one-worker pool with one extra queue slot
// and retained-operation item. This reader owns both, leaving one for the app.
pub(super) struct Gate {
    release: Option<std::sync::mpsc::SyncSender<()>>,
    joined: Option<tokio::sync::oneshot::Receiver<Result<()>>>,
}

impl Gate {
    pub(super) async fn enter(
        fixture: &RuntimeCluster,
        group: GroupHistory,
        cell: &CellHistory,
    ) -> Result<Self> {
        let pool = fixture.appliers[&(0, group)].0.clone();
        let options = fixture.cell_options(cell).await?;
        let authority = fixture.runtimes[0]
            .read_authority(
                group,
                cell.clone(),
                CellReadConsistency::Stale,
                reads::deadline(fixture, 15_000).await?,
            )
            .await?;
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::sync_channel(1);
        let (joined, receive) = tokio::sync::oneshot::channel();
        fixture.cluster.domain.spawn(async move {
            let result = pool
                .query(options, authority, move |query, _| {
                    let value: i64 =
                        query.query_row("SELECT n FROM value", [], |row| row.get(0))?;
                    anyhow::ensure!(value == 0, "blocker reads the committed image");
                    let _ = entered.send(());
                    wait.recv_timeout(Duration::from_secs(15))?;
                    Ok(Vec::new())
                })
                .await
                .map(|_| ())
                .map_err(anyhow::Error::from);
            let _ = joined.send(result);
        })?;
        let mut gate = Self {
            release: Some(release),
            joined: Some(receive),
        };
        if tokio::time::timeout(Duration::from_secs(5), started)
            .await?
            .is_err()
        {
            gate.joined
                .take()
                .context("callback gate completion")?
                .await?
                .context("SQL reader failed before the callback-worker cut")?;
            anyhow::bail!("SQL reader completed without entering its callback");
        }
        Ok(gate)
    }

    pub(super) async fn release(mut self) -> Result<()> {
        self.release.take().context("callback gate")?.send(())?;
        self.joined.take().context("callback join")?.await??;
        Ok(())
    }
}

impl Drop for Gate {
    fn drop(&mut self) {
        if let Some(release) = self.release.take() {
            let _ = release.send(());
        }
    }
}
