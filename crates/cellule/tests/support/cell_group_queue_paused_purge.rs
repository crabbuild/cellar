// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A paused Queue still retires an expired purge obligation on its successor.

use super::*;
use cellule::raft::hosting::RaftCellsOperator;

async fn exercise(s: &Scenario) -> Result<()> {
    let _release = ReleaseBatch(s.signals.clone());
    send(&s.cluster, QUEUE, &["purge".into()]).await?;
    s.signals.wait("purge", 1, false, TIMEOUT).await?;
    ensure!(admin(&s.cluster, QUEUE, json!({"op":"pause"})).await?["paused"] == true);
    let purged = admin(&s.cluster, QUEUE, json!({"op":"purge"})).await?;
    ensure!(purged["leased"] == 1 && purged["deleted"] == 0, "{purged}");
    let observed = admin(&s.cluster, QUEUE, json!({"op":"peek"})).await?;
    let rows = observed["messages"]
        .as_array()
        .context("purged lease rows")?;
    ensure!(
        rows.len() == 1 && rows[0]["state"] == "purging",
        "{observed}"
    );
    let expires = rows[0]["lease"]["expiresAt"]
        .as_i64()
        .context("purged lease expiry")?;
    let retired = s
        .signals
        .held
        .lock()
        .unwrap()
        .get("purge")
        .context("original purge callback")?
        .clone();
    ensure!(rows[0]["id"] == retired.messages()[0].id);

    let leader = managed_fixture::leader(&s.cluster.hosts, s.queue).await?;
    let term = RaftCellsOperator::new(&s.cluster.hosts[leader])
        .group(s.queue)?
        .status()
        .await?
        .term;
    let successor = (leader + 1) % s.cluster.hosts.len();
    move_leader(&s.cluster, s.queue, successor).await?;
    let group = RaftCellsOperator::new(&s.cluster.hosts[successor]).group(s.queue)?;
    let cut = group.status().await?;
    ensure!(cut.term > term && cellule::asyncrt::wall_ms() < expires);

    let remaining = Duration::from_millis(u64::try_from(
        expires.saturating_sub(cellule::asyncrt::wall_ms()).max(0),
    )?);
    cellule::asyncrt::timeout(remaining + TIMEOUT, async {
        loop {
            let current = group.status().await?;
            ensure!(current.term == cut.term && current.leader == cut.leader);
            if cellule::asyncrt::wall_ms() >= expires && current.applied.index > cut.applied.index {
                // The replicated position must advance before ordinary ingress
                // independently checks that the physical row is gone.
                let info = admin(&s.cluster, QUEUE, json!({"op":"info"})).await?;
                ensure!(
                    info["paused"] == true && info["backlogCount"] == 0.0,
                    "{info}"
                );
                if info["stored"] == 0.0 {
                    return Ok::<_, anyhow::Error>(());
                }
            }
            cellule::asyncrt::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .context("paused successor did not reclaim the expired purge")??;
    ensure!(
        retired.ack_all().is_err(),
        "old consumer still owns the purged delivery"
    );
    ensure!(s.signals.deliveries.lock().unwrap().len() == 1);
    ensure!(admin(&s.cluster, DEAD, json!({"op":"info"})).await?["stored"] == 0.0);
    Ok(())
}

pub async fn qualify(real: bool) -> Result<()> {
    for rooted in [false, true] {
        let store = Arc::new(if real {
            catalog_fault::Store::around(rustfs::store("queue-paused-purge", rooted)?)
        } else {
            catalog_fault::Store::default()
        });
        let scenario = Scenario::start(
            rooted,
            store,
            false,
            5000,
            None,
            2,
            Durability::Quorum.into(),
        )
        .await?;
        let domain = scenario.cluster.fixtures[0].domain.clone();
        let checked = domain.run(exercise(&scenario)).await;
        let cleanup = scenario.close(!matches!(&checked, Ok(Ok(())))).await;
        checked??;
        cleanup?;
    }
    Ok(())
}
