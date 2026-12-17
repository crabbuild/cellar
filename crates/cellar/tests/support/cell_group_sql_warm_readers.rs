// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A parked read-only connection serves only the same cell, group and root.
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

fn warm_hits(fixture: &RuntimeCluster) -> Result<u64> {
    Ok(fixture.cluster.voters[0]
        .log
        .performance_snapshot()
        .counters
        .iter()
        .find(|counter| counter.name == "sql_query_warm_hits")
        .context("warm hit counter")?
        .value)
}

fn opened(fixture: &RuntimeCluster) -> Result<u64> {
    Ok(fixture.cluster.voters[0]
        .log
        .performance_snapshot()
        .operations
        .iter()
        .find(|operation| operation.name == "sql_query_open")
        .context("query open timer")?
        .succeeded)
}

async fn get(
    fixture: &mut RuntimeCluster,
    pool: &CellGroupSqlPool,
    class: &Arc<RaftClass>,
    cell: &CellHistory,
    input: &[u8],
) -> Result<i64> {
    let options = fixture.cell_options(cell).await?;
    let authority = reads::selected(fixture, 0, cell, CellReadConsistency::Stale).await?;
    let output = pool
        .query_registered(
            options,
            authority,
            class.clone(),
            class.contract("Get").context("Get")?,
            input.to_vec(),
        )
        .await?;
    Ok(i64::from_le_bytes(output.result().try_into()?))
}

async fn increment(
    fixture: &mut RuntimeCluster,
    pool: &CellGroupSqlPool,
    class: &Arc<RaftClass>,
    route: &GroupRoute,
    cell: &CellHistory,
) -> Result<()> {
    let mut attempt = cell_attempt(190)?;
    attempt.request.operation = "Increment".into();
    attempt.request.contract_digest = [62; 32];
    attempt.request.request_digest = command_request_digest(&[]);
    let authority = fixture.runtimes[0]
        .execution_authority(route.history, cell.clone())
        .await?;
    let CellSqlOutcome::Prepared(prepared) = pool
        .stage_registered(
            fixture.cell_options(cell).await?,
            authority,
            attempt,
            class.clone(),
            vec![],
            true,
        )
        .await?
    else {
        anyhow::bail!("command preparation")
    };
    pool.mark_submitted(cell.clone(), prepared.proposal())
        .await?;
    let accepted = accepted_sql(&fixture.runtimes[0], &prepared).await?;
    fixture.drive(Some(accepted.position.index)).await?;
    let authority = fixture.runtimes[0]
        .execution_authority(route.history, cell.clone())
        .await?;
    drop(pool.finish(authority).await?);
    Ok(())
}

pub(crate) async fn reuse() -> Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let class = Arc::new(
        RaftClass::new("Counter", 1, [61; 32])?
            .command("Increment", [62; 32], |context, _| {
                context.sql().execute("UPDATE value SET n=n+7", [])?;
                Ok(vec![7])
            })?
            .query("Get", [63; 32], move |context, input| {
                observed.fetch_add(1, Ordering::SeqCst);
                // A reused connection keeps the read-only policy.
                for sql in [
                    "UPDATE value SET n=999 RETURNING n",
                    "PRAGMA user_version=8",
                    "ATTACH DATABASE ':memory:' AS other",
                    "SELECT count(*) FROM __sys_raft_receipts",
                ] {
                    assert!(
                        context
                            .query_row(sql, [], |row| row.get::<_, i64>(0))
                            .is_err(),
                        "{sql}"
                    );
                }
                if input == b"panic" {
                    panic!("contained warm reader panic");
                }
                let value: i64 = context.query_row("SELECT n FROM value", [], |row| row.get(0))?;
                Ok(value.to_le_bytes().to_vec())
            })?,
    );
    let (mut fixture, route, a, b) =
        Box::pin(registered::setup_with_warm_readers(&class, 4)).await?;
    let pool = fixture.appliers[&(0, route.history)].0.clone();
    let CellSqlOptions::Extents(rooted) = fixture.cell_options(&a).await? else {
        anyhow::bail!("rooted warm reader fixture");
    };
    let scratch = rooted.cache_pool.clone();

    // The first read opens a connection and parks it. Parking releases the
    // image's cached extents, so the parked reader holds no scratch.
    assert_eq!(get(&mut fixture, &pool, &class, &a, b"").await?, 0);
    assert_eq!((opened(&fixture)?, warm_hits(&fixture)?), (1, 0));
    assert_eq!(scratch.usage()?.reserved_files, 0);
    assert_eq!(get(&mut fixture, &pool, &class, &a, b"").await?, 0);
    assert_eq!((opened(&fixture)?, warm_hits(&fixture)?), (1, 1));
    assert_eq!(scratch.usage()?.reserved_files, 0);

    // Another cell has its own reader.
    assert_eq!(get(&mut fixture, &pool, &class, &b, b"").await?, 0);
    assert_eq!((opened(&fixture)?, warm_hits(&fixture)?), (2, 1));
    assert_eq!(get(&mut fixture, &pool, &class, &b, b"").await?, 0);
    assert_eq!((opened(&fixture)?, warm_hits(&fixture)?), (2, 2));

    // A callback that unwinds closes the reader it took.
    let panicked = get(&mut fixture, &pool, &class, &a, b"panic").await;
    assert!(panicked.is_err());
    assert_eq!((opened(&fixture)?, warm_hits(&fixture)?), (2, 3));
    assert_eq!(get(&mut fixture, &pool, &class, &a, b"").await?, 0);
    assert_eq!((opened(&fixture)?, warm_hits(&fixture)?), (3, 3));

    // A committed mutation moves the cell to a new root. The parked reader of
    // the old root is dropped, and the new root opens and parks its own.
    increment(&mut fixture, &pool, &class, &route, &a).await?;
    assert_eq!(get(&mut fixture, &pool, &class, &a, b"").await?, 7);
    assert_eq!((opened(&fixture)?, warm_hits(&fixture)?), (4, 3));
    assert_eq!(get(&mut fixture, &pool, &class, &a, b"").await?, 7);
    assert_eq!((opened(&fixture)?, warm_hits(&fixture)?), (4, 4));
    // The other cell's root did not move.
    assert_eq!(get(&mut fixture, &pool, &class, &b, b"").await?, 0);
    assert_eq!((opened(&fixture)?, warm_hits(&fixture)?), (4, 5));
    assert_eq!(calls.load(Ordering::SeqCst), 9);
    assert_eq!(scratch.usage()?.reserved_files, 0);

    drop(pool);
    fixture.close().await?;
    Ok(())
}
