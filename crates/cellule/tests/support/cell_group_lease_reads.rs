// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A leader lease answers linearizable cell reads without a quorum heartbeat,
//! observes every acknowledged write, and ends with the leader's term.
use super::*;

const BARRIERS: &str = "cell_linearizable_read_barriers";
const HITS: &str = "cell_linearizable_read_lease_hits";
const PROBES: &str = "cell_linearizable_read_lease_probes";

// The 100 ms test tick gives a 1530 ms lease.
const LEASE_MS: u64 = 1530;

fn counter(fixture: &RuntimeCluster, node: usize, name: &str) -> Result<u64> {
    fixture.cluster.voters[node]
        .log
        .performance_snapshot()
        .counters
        .iter()
        .find(|counter| counter.name == name)
        .map(|counter| counter.value)
        .with_context(|| format!("{name} counter"))
}

async fn now(fixture: &RuntimeCluster) -> Result<u64> {
    Ok(fixture
        .cluster
        .domain
        .run(async { cellule::asyncrt::mono_ms() })
        .await?)
}

async fn read(
    fixture: &mut RuntimeCluster,
    pool: &CellGroupSqlPool,
    node: usize,
    cell: &CellHistory,
) -> Result<i64> {
    let options = fixture.cell_options(cell).await?;
    let authority = selected(fixture, node, cell, CellReadConsistency::Linearizable).await?;
    let output = value(pool, options, authority).await?;
    Ok(i64::from_le_bytes(output.result().try_into()?))
}

/// Commit the test client's command `sequence` on `cell`.
async fn increment(
    fixture: &mut RuntimeCluster,
    pool: &CellGroupSqlPool,
    cell: &CellHistory,
    sequence: u8,
) -> Result<()> {
    let group = fixture.cluster.birth.route().history;
    let authority = fixture.runtimes[0]
        .execution_authority(group, cell.clone())
        .await?;
    let options = fixture.cell_options(cell).await?;
    // Each increment is the client's next command. A repeated command id
    // would return the first command's receipt instead of preparing again,
    // and a client's ids have no gaps.
    let mut command = cell_attempt(60 + sequence)?;
    command.request.id = CommandId::new(ClientId::new([81; 16])?, u64::from(sequence))?;
    let CellSqlOutcome::Prepared(prepared) = pool
        .stage(options, authority, command, true, |tx| {
            tx.execute("UPDATE value SET n=n+1", [])?;
            Ok(b"leased".to_vec())
        })
        .await?
    else {
        anyhow::bail!("lease write preparation");
    };
    pool.mark_submitted(cell.clone(), prepared.proposal())
        .await?;
    let accepted = accepted_sql(&fixture.runtimes[0], &prepared).await?;
    fixture.drive(Some(accepted.position.index)).await?;
    drop(
        pool.finish(
            fixture.runtimes[0]
                .execution_authority(group, cell.clone())
                .await?,
        )
        .await?,
    );
    Ok(())
}

/// Pump until every member names `leader` and the leader is ready.
async fn settle_leader(fixture: &mut RuntimeCluster, leader: usize) -> Result<()> {
    let history = fixture.cluster.birth.route().history;
    let member = leader as u64 + 1;
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            fixture.pump(&[], &mut BTreeMap::new()).await?;
            let mut settled = true;
            for (n, runtime) in fixture.runtimes.iter().enumerate() {
                match runtime.status(history).await {
                    Ok(status) => {
                        settled &= status.leader == Some(member) && (n != leader || status.ready)
                    }
                    Err(RuntimeError::Overloaded) => settled = false,
                    Err(error) => return Err(error.into()),
                }
            }
            if settled {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::task::yield_now().await;
        }
    })
    .await?
}

pub(crate) async fn run() -> Result<()> {
    let fixture = Box::pin(RuntimeCluster::from_cluster_with(
        Cluster::new().await?,
        RaftRuntimeOptions {
            tick_interval_ms: Some(100),
            election_seed: Some([71; 32]),
            lease_reads: true,
            ..Default::default()
        },
    ))
    .await?;
    let (mut fixture, route, a, _) =
        Box::pin(enroll_sql_cells(fixture, false, Arc::new(DirectFileSystem))).await?;
    let pool = pool(&fixture, 0)?;

    // The first read proves a quorum heartbeat and starts the lease at its
    // submission time. Later reads skip the heartbeat while it is valid.
    let barriers = counter(&fixture, 0, BARRIERS)?;
    assert_eq!(read(&mut fixture, &pool, 0, &a).await?, 0);
    assert!(counter(&fixture, 0, BARRIERS)? > barriers);
    let hits = counter(&fixture, 0, HITS)?;
    for _ in 0..8 {
        assert_eq!(read(&mut fixture, &pool, 0, &a).await?, 0);
    }
    assert!(counter(&fixture, 0, HITS)? > hits, "no read used the lease");

    // A lease answers at the leader's commit index, so an acknowledged write
    // is visible to the next read that the lease serves.
    let mut leased_after_write = false;
    for attempt in 0..4u8 {
        increment(&mut fixture, &pool, &a, attempt + 1).await?;
        let hits = counter(&fixture, 0, HITS)?;
        assert_eq!(
            read(&mut fixture, &pool, 0, &a).await?,
            i64::from(attempt) + 1,
            "a linearizable read missed an acknowledged write"
        );
        leased_after_write |= counter(&fixture, 0, HITS)? > hits;
    }
    assert!(leased_after_write, "no lease read followed a write");

    // While reads keep arriving, background probes renew the lease beyond
    // its first duration without per-read heartbeats.
    let started = now(&fixture).await?;
    let probes = counter(&fixture, 0, PROBES)?;
    let mut renewed = None;
    while now(&fixture).await? < started + 3 * LEASE_MS {
        assert_eq!(read(&mut fixture, &pool, 0, &a).await?, 4);
        if renewed.is_none() && now(&fixture).await? >= started + LEASE_MS {
            renewed = Some(counter(&fixture, 0, HITS)?);
        }
    }
    assert!(counter(&fixture, 0, PROBES)? > probes, "no lease probe");
    assert!(
        counter(&fixture, 0, HITS)? > renewed.context("renewal window")?,
        "the lease was not renewed"
    );

    // A transfer ends the old leader's lease before the target campaigns.
    fixture.runtimes[0]
        .transfer_leader(route.history, 2)
        .await?;
    settle_leader(&mut fixture, 1).await?;
    let old = counter(&fixture, 0, HITS)?;
    let new = counter(&fixture, 1, HITS)?;
    for _ in 0..8 {
        assert_eq!(read(&mut fixture, &pool, 0, &a).await?, 4);
    }
    assert_eq!(
        counter(&fixture, 0, HITS)?,
        old,
        "an old leader served a lease read"
    );
    // The forwarded reads first prove the new leader's own quorum heartbeat.
    assert!(
        counter(&fixture, 1, HITS)? > new,
        "the new leader did not lease forwarded reads"
    );
    pool.close().await?;
    fixture.close().await
}
