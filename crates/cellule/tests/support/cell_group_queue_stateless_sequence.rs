// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A public mutation names its own command, so it commits without first reading
//! the cell's command stream through a quorum.

use super::*;
use cellule::raft::hosting::RaftCellsOperator;

pub async fn qualify(rooted: bool) -> Result<()> {
    let s = Scenario::start(
        rooted,
        Arc::new(catalog_fault::Store::default()),
        false,
        5000,
        None,
        8,
        Durability::Quorum.into(),
    )
    .await?;
    let domain = s.cluster.fixtures[0].domain.clone();
    let outcome = domain
        .run(async {
            ready(&s.cluster, &[s.dead]).await?;
            let leader = managed_fixture::leader(&s.cluster.hosts, s.dead).await?;
            let group = RaftCellsOperator::new(&s.cluster.hosts[leader]).group(s.dead)?;
            let before = group.status().await?;
            let reads = || -> Result<u64> {
                s.cluster.hosts.iter().try_fold(0_u64, |sum, host| {
                    let snapshot = RaftCellsOperator::new(host).performance();
                    ensure!(snapshot.available && !snapshot.saturated);
                    let count = snapshot
                        .operations
                        .iter()
                        .find(|sample| sample.name == "cell_read_authority")
                        .context("quorum read observations")?
                        .started;
                    sum.checked_add(count).context("read observation overflow")
                })
            };
            // There are no consumer/timer mutations in this storage-only Queue,
            // and each complete response precedes the next request.
            let paused = admin(&s.cluster, DEAD, json!({"op":"pause"})).await?;
            ensure!(paused["paused"] == true);
            let read_before = reads()?;
            let resumed = admin(&s.cluster, DEAD, json!({"op":"resume"})).await?;
            ensure!(resumed["paused"] == false);
            let read_after = reads()?;
            let info = admin(&s.cluster, DEAD, json!({"op":"info"})).await?;
            ensure!(info["paused"] == false && info["backlogCount"] == 0.0);
            ready(&s.cluster, &[s.dead]).await?;
            let after = group.status().await?;
            ensure!(before.term == after.term && before.leader == after.leader);
            ensure!(
                before.committed.get().checked_add(2) == Some(after.committed.get()),
                "two public operator mutations did not retain their individual commits"
            );
            ensure!(after.applied.index == after.committed);
            Ok::<_, anyhow::Error>((read_before, read_after))
        })
        .await;
    let retain = !matches!(&outcome, Ok(Ok((before, after))) if after == before);
    let cleanup = s.close(retain).await;
    let (before, after) = outcome??;
    cleanup?;
    ensure!(
        after == before,
        "a public Queue mutation made {} quorum reads before its command",
        after.saturating_sub(before)
    );
    Ok(())
}
