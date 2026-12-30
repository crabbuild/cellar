// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::reconciliation::apply_through;
use super::*;
use cellule::raft::hosting::{VersionKeys, VersionSigningKey};
use raft::prelude::Entry;

#[path = "cell_group_change_reads.rs"]
mod changes;
pub(crate) use changes::{run as change_reads, unapplied as unapplied_cell_reads};

#[path = "cell_group_lease_reads.rs"]
mod leases;
pub(crate) use leases::run as lease_reads;

#[path = "cell_group_read_cohorts.rs"]
mod cohorts;
pub(crate) use cohorts::{
    invalidated as cohort_invalidated, lost_heartbeat as leader_read_retry, run as cohort_reads,
};

pub(super) async fn deadline(fixture: &RuntimeCluster, ms: u64) -> Result<u64> {
    fixture
        .cluster
        .domain
        .run(async { cellule::asyncrt::mono_ms() })
        .await?
        .checked_add(ms)
        .context("deadline")
}

fn pool(fixture: &RuntimeCluster, node: usize) -> Result<CellGroupSqlPool> {
    Ok(CellGroupSqlPool::start(
        &fixture.cluster.voters[node].log,
        CellSqlLimits {
            workers: 2,
            queue_per_worker: 4,
            max_pending_cells: 8,
            group_pending_cells: 8,
            node_bytes: 512 * 1024 * 1024,
            group_bytes: 512 * 1024 * 1024,
        },
    )?)
}

pub(super) async fn selected(
    fixture: &mut RuntimeCluster,
    node: usize,
    cell: &CellHistory,
    consistency: CellReadConsistency,
) -> Result<CellReadAuthority> {
    let runtime = fixture.runtimes[node].clone();
    let read = runtime.read_authority(
        fixture.cluster.birth.route().history,
        cell.clone(),
        consistency,
        deadline(fixture, 5000).await?,
    );
    tokio::pin!(read);
    loop {
        cellule::asyncrt::select! {
            result = &mut read => return result.map_err(Into::into),
            result = async {
                fixture.pump(&[], &mut BTreeMap::new()).await?;
                tokio::task::yield_now().await;
                Ok::<_, anyhow::Error>(())
            } => result?,
        }
    }
}

async fn value(
    pool: &CellGroupSqlPool,
    options: CellSqlOptions,
    authority: CellReadAuthority,
) -> Result<CellSqlQueryResult> {
    Ok(pool
        .query(options, authority, |db, version| {
            let n: i64 = db.query_row("SELECT n FROM value", [], |row| row.get(0))?;
            assert!(db
                .connection()
                .execute("UPDATE value SET n=999", [])
                .is_err());
            assert!(version.sequence.get() > 0);
            Ok(n.to_le_bytes().to_vec())
        })
        .await?)
}

pub(super) fn verify_observation(output: &CellSqlQueryResult, schema: [u8; 32]) -> Result<()> {
    let keys = VersionKeys::new(
        VersionSigningKey::new([73; 32], 100_000)?,
        vec![],
        Duration::from_secs(10),
    )?;
    let token = keys.issue_cell(output.observation(), schema, 100)?;
    assert_eq!(
        &keys.verify_cell(&token, &output.version().history, schema, 101)?,
        output.observation(),
    );
    Ok(())
}

pub(crate) async fn coherent(rooted: bool) -> Result<()> {
    let (mut fixture, route, a, b) = enrolled_sql_cells(rooted).await?;
    let pool = pool(&fixture, 0)?;
    let oa = fixture.cell_options(&a).await?;
    let ob = fixture.cell_options(&b).await?;
    let original = selected(&mut fixture, 0, &a, CellReadConsistency::Stale).await?;
    let original_version = original.cell().version.clone();
    let original_observation = original.cell().observation();
    drop(value(&pool, oa.clone(), original).await?);

    // A ready leader without any new peer responses cannot reuse a cached cut.
    assert!(fixture.runtimes[0].status(route.history).await?.ready);
    assert!(matches!(
        fixture.runtimes[0]
            .read_authority(
                route.history,
                a.clone(),
                CellReadConsistency::Linearizable,
                deadline(&fixture, 50).await?
            )
            .await,
        Err(RuntimeError::DeadlineExceeded)
    ));
    fixture.drive(None).await?;
    assert!(fixture.runtimes[0]
        .read_index(route.history, b"cellule-cell-read-1\0forged".to_vec())
        .await
        .is_err());

    let authority = fixture.runtimes[0]
        .execution_authority(route.history, b.clone())
        .await?;
    let CellSqlOutcome::Prepared(prepared) = pool
        .stage(ob.clone(), authority, cell_attempt(201)?, true, |tx| {
            tx.execute("UPDATE value SET n=n+1", [])?;
            Ok(b"b".to_vec())
        })
        .await?
    else {
        anyhow::bail!("B preparation")
    };
    let private_b = selected(&mut fixture, 0, &b, CellReadConsistency::Stale).await?;
    assert_eq!(
        value(&pool, ob.clone(), private_b).await?.result(),
        0_i64.to_le_bytes()
    );
    let old_b = selected(&mut fixture, 0, &b, CellReadConsistency::Stale).await?;
    let old_b_version = old_b.cell().version.clone();
    let old_b_observation = old_b.cell().observation();
    let encoded = CellGroupEntry::decode(prepared.bytes(), &route, GroupEntryLimits::default())?;
    let GroupCommand::Mutation(mutation) = encoded.command else {
        anyhow::bail!("B mutation")
    };
    let expected_b = CellVersion {
        history: b.clone(),
        sequence: mutation.sequence,
        image: mutation.result.into(),
    };
    pool.mark_submitted(b.clone(), prepared.proposal()).await?;
    let accepted = accepted_sql(&fixture.runtimes[0], &prepared).await?;
    let expected_witness = CommitWitness {
        group: route.history,
        position: accepted.position,
        proposal: prepared.proposal(),
    };
    let mut held = BTreeMap::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            fixture.pump(&[route.history], &mut held).await?;
            if held.contains_key(&route.history) {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::task::yield_now().await;
        }
    })
    .await??;
    // A has not changed, but a strong A read must still wait for B's earlier
    // committed entry to enter the contiguous group publication prefix.
    let runtime = fixture.runtimes[0].clone();
    let pending = runtime.read_authority(
        route.history,
        a.clone(),
        CellReadConsistency::Linearizable,
        deadline(&fixture, 5000).await?,
    );
    tokio::pin!(pending);
    let at_least = runtime.read_authority(
        route.history,
        b.clone(),
        CellReadConsistency::AtLeast(expected_b.clone()),
        deadline(&fixture, 5000).await?,
    );
    tokio::pin!(at_least);
    for _ in 0..30 {
        assert!(tokio::time::timeout(Duration::from_millis(2), &mut pending)
            .await
            .is_err());
        assert!(
            tokio::time::timeout(Duration::from_millis(2), &mut at_least)
                .await
                .is_err()
        );
        fixture.pump(&[route.history], &mut held).await?;
    }
    let work = held.remove(&route.history).context("held B apply")?;
    assert_eq!(work.entry.index, accepted.position.index.get());
    let next = prepare(&mut fixture.cluster.voters[0], &work)?;
    fixture.runtimes[0]
        .complete_apply(route.history, work, next)
        .await?;
    apply_through(&mut fixture, accepted.position.index).await?;
    let selected = tokio::time::timeout(Duration::from_secs(5), pending).await??;
    let at_least = tokio::time::timeout(Duration::from_secs(5), at_least).await??;
    assert_eq!(at_least.cell().version, expected_b);
    drop(value(&pool, ob.clone(), at_least).await?);
    let old_output = value(&pool, ob.clone(), old_b).await?;
    assert_eq!(old_output.result(), 0_i64.to_le_bytes());
    assert_eq!(old_output.version(), &old_b_version);
    assert_eq!(old_output.observation(), &old_b_observation);
    verify_observation(&old_output, route.schema_digest)?;
    drop(old_output);
    assert_eq!(selected.cell().version, original_version);
    assert_eq!(selected.cell().observation(), original_observation);
    assert!(selected.applied().index >= accepted.position.index);
    assert!(selected.barrier().context("fresh barrier")?.index >= accepted.position.index);
    assert_eq!(
        value(&pool, oa.clone(), selected).await?.result(),
        0_i64.to_le_bytes()
    );
    let receipt = pool
        .finish(
            fixture.runtimes[0]
                .execution_authority(route.history, b.clone())
                .await?,
        )
        .await?;
    assert_eq!(receipt.receipt().witness, expected_witness);
    assert_eq!(receipt.receipt().observation().version, expected_b);
    drop(receipt);
    drop(prepared);

    let version_b = fixture.runtimes[0]
        .execution_authority(route.history, b.clone())
        .await?
        .cell()
        .version
        .clone();
    let ready_b = self::selected(
        &mut fixture,
        0,
        &b,
        CellReadConsistency::AtLeast(version_b.clone()),
    )
    .await?;
    let output = value(&pool, ob, ready_b).await?;
    assert_eq!(output.result(), 1_i64.to_le_bytes());
    assert_eq!(output.version(), &version_b);
    assert_eq!(output.observation().witness, expected_witness);
    verify_observation(&output, route.schema_digest)?;
    drop(output);
    assert!(fixture.runtimes[0]
        .read_authority(
            route.history,
            a.clone(),
            CellReadConsistency::AtLeast(version_b),
            deadline(&fixture, 1000).await?
        )
        .await
        .is_err());
    let mut future = original_version.clone();
    future.sequence = MutationSequence::new(2)?;
    assert!(matches!(
        fixture.runtimes[0]
            .read_authority(
                route.history,
                a.clone(),
                CellReadConsistency::AtLeast(future),
                deadline(&fixture, 30).await?
            )
            .await,
        Err(RuntimeError::DeadlineExceeded)
    ));
    let mut wrong = a.clone();
    wrong.incarnation = IncarnationId::new([202; 16])?;
    assert!(fixture.runtimes[0]
        .read_authority(
            route.history,
            wrong,
            CellReadConsistency::Stale,
            deadline(&fixture, 1000).await?
        )
        .await
        .is_err());

    let strong = self::selected(&mut fixture, 0, &a, CellReadConsistency::Linearizable).await?;
    super::reconciliation::transfer(&mut fixture, 0, 1).await?;
    let refused = pool
        .query(oa.clone(), strong, |_, _| panic!("old leader query"))
        .await
        .err()
        .context("revoked read authority must refuse before callback entry")?;
    assert!(
        matches!(&refused, ExecutionError::Storage(error)
            if error.downcast_ref::<RuntimeError>() == Some(&RuntimeError::NotReady)),
        "an immutable reader must request fresh authority after a term change: {refused:?}"
    );
    // A changed term does not require an unrelated application mutation. The
    // new leader must establish a fresh quorum barrier over the same cell.
    let fresh_pool = self::pool(&fixture, 1)?;
    let fresh_options = fixture.cell_options_at(&a, 1).await?;
    let fresh = self::selected(&mut fixture, 1, &a, CellReadConsistency::Linearizable).await?;
    let observed = value(&fresh_pool, fresh_options, fresh).await?;
    assert_eq!(observed.version(), &original_version);
    assert_eq!(observed.observation(), &original_observation);
    assert_eq!(observed.result(), 0_i64.to_le_bytes());
    drop(observed);
    fresh_pool.close().await?;
    assert!(fixture.runtimes[0]
        .read_authority(
            route.history,
            a.clone(),
            CellReadConsistency::Linearizable,
            deadline(&fixture, 1000).await?
        )
        .await
        .is_err());
    let stale = self::selected(
        &mut fixture,
        0,
        &a,
        CellReadConsistency::AtLeast(original_version),
    )
    .await?;
    drop(value(&pool, oa, stale).await?);
    assert_eq!(pool.usage()?.active_cells, 0);
    assert_eq!(pool.usage()?.retained_bytes, 0);
    pool.close().await?;
    fixture.close().await
}

/// A callback can finish after the term that authorized its image is revoked.
/// Its bytes must be discarded, without turning a new immutable read into a
/// command retry or waiting for an unrelated cell mutation.
pub(crate) async fn authority_during_callback(rooted: bool) -> Result<()> {
    let (mut fixture, _, cell, _) = enrolled_sql_cells(rooted).await?;
    fixture.cluster._root.disable_cleanup(true);
    eprintln!(
        "reader authority fixture: {}",
        fixture.cluster._root.path().display()
    );
    let pool = pool(&fixture, 0)?;
    let options = fixture.cell_options(&cell).await?;
    let authority = selected(&mut fixture, 0, &cell, CellReadConsistency::Linearizable).await?;
    let observation = authority.cell().observation();
    let caller = pool.clone();
    let (entered, started) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::sync_channel(1);
    let reader = fixture.cluster.domain.spawn(async move {
        caller
            .query(options, authority, move |database, _| {
                let n: i64 = database.query_row("SELECT n FROM value", [], |row| row.get(0))?;
                let _ = entered.send(());
                wait.recv_timeout(Duration::from_secs(10))?;
                Ok(n.to_le_bytes().to_vec())
            })
            .await
    })?;
    let started = tokio::time::timeout(Duration::from_secs(5), started).await;
    let moved = if matches!(&started, Ok(Ok(()))) {
        super::reconciliation::transfer(&mut fixture, 0, 1).await
    } else {
        Err(anyhow::anyhow!(
            "reader did not enter before its original deadline"
        ))
    };
    // Dropping the release also unblocks a late worker on a failed start. Join
    // it before inspecting results or closing its physical owner.
    let _ = release.send(());
    let observed = reader.await?;
    pool.close().await?;
    started??;
    moved?;
    let error = observed
        .err()
        .context("old-term reader returned unproved bytes")?;
    assert!(
        matches!(&error, ExecutionError::Storage(cause)
        if cause.downcast_ref::<RuntimeError>() == Some(&RuntimeError::NotReady)),
        "entered immutable reader must request fresh authority: {error:?}"
    );

    let fresh_pool = self::pool(&fixture, 1)?;
    let options = fixture.cell_options_at(&cell, 1).await?;
    let fresh = selected(&mut fixture, 1, &cell, CellReadConsistency::Linearizable).await?;
    let output = value(&fresh_pool, options.clone(), fresh).await?;
    assert_eq!(output.observation(), &observation);
    assert_eq!(output.result(), 0_i64.to_le_bytes());
    drop(output);
    let authority = selected(&mut fixture, 1, &cell, CellReadConsistency::Linearizable).await?;
    fresh_pool.close().await?;
    assert!(matches!(
        fresh_pool
            .query(options, authority, |_, _| panic!("closed reader callback"))
            .await,
        Err(ExecutionError::Refused(CommandFailure::Unavailable))
    ));
    fixture.close().await
}

pub(crate) async fn lifecycle(rooted: bool) -> Result<()> {
    let (mut fixture, route, a, _) = enrolled_sql_cells(rooted).await?;
    let pool = pool(&fixture, 0)?;
    let oa = fixture.cell_options(&a).await?;
    let mut pins = Vec::new();
    for _ in 0..32 {
        pins.push(selected(&mut fixture, 0, &a, CellReadConsistency::Stale).await?);
    }
    assert!(matches!(
        fixture.runtimes[0]
            .read_authority(
                route.history,
                a.clone(),
                CellReadConsistency::Stale,
                deadline(&fixture, 1000).await?
            )
            .await,
        Err(RuntimeError::Overloaded)
    ));
    drop(pins);
    let authority = selected(&mut fixture, 0, &a, CellReadConsistency::Stale).await?;
    let foreign = self::pool(&fixture, 1)?;
    assert!(foreign
        .query(oa.clone(), authority, |_, _| panic!("foreign query"))
        .await
        .is_err());
    foreign.close().await?;

    let authority = fixture.runtimes[0]
        .read_authority(
            route.history,
            a.clone(),
            CellReadConsistency::Stale,
            deadline(&fixture, 100).await?,
        )
        .await?;
    assert!(pool.query(oa.clone(), authority, |db, _| {
        let n: i64 = db.query_row("WITH RECURSIVE n(x) AS (VALUES(0) UNION ALL SELECT x+1 FROM n WHERE x<1000000000) SELECT sum(x) FROM n", [], |row| row.get(0))?;
        Ok(n.to_le_bytes().to_vec())
    }).await.is_err());
    let authority = selected(&mut fixture, 0, &a, CellReadConsistency::Stale).await?;
    drop(value(&pool, oa.clone(), authority).await?);
    let authority = selected(&mut fixture, 0, &a, CellReadConsistency::Stale).await?;
    assert!(pool
        .query(oa.clone(), authority, |_, _| panic!(
            "contained query panic"
        ))
        .await
        .is_err());
    let authority = selected(&mut fixture, 0, &a, CellReadConsistency::Stale).await?;
    drop(value(&pool, oa.clone(), authority).await?);

    let authority = selected(&mut fixture, 0, &a, CellReadConsistency::Stale).await?;
    let (entered, started) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::sync_channel(1);
    let caller = pool.clone();
    let waiter = fixture.cluster.domain.spawn(async move {
        caller
            .query(oa, authority, move |db, _| {
                let _ = entered.send(());
                wait.recv_timeout(Duration::from_secs(10))?;
                let n: i64 = db.query_row("SELECT n FROM value", [], |row| row.get(0))?;
                Ok(n.to_le_bytes().to_vec())
            })
            .await
    })?;
    tokio::time::timeout(Duration::from_secs(5), started).await??;
    waiter.abort();
    assert!(waiter.await.is_err());
    assert_eq!(pool.usage()?.active_cells, 0);
    assert_eq!(pool.usage()?.retained_operations, 1);
    assert!(
        tokio::time::timeout(Duration::from_millis(30), pool.close())
            .await
            .is_err()
    );
    release.send(())?;
    tokio::time::timeout(Duration::from_secs(5), pool.close()).await??;
    assert_eq!(pool.usage()?.retained_operations, 0);
    assert_eq!(pool.usage()?.retained_bytes, 0);
    assert_eq!(pool.usage()?.running_workers, 0);
    fixture.close().await
}

/// A follower must obtain its own correlated quorum barrier, apply through it,
/// and retain only that invocation's authority across SQL work.
pub(crate) async fn follower_linearizable(rooted: bool) -> Result<()> {
    let (mut fixture, route, a, _) = enrolled_sql_cells(rooted).await?;
    let pool = pool(&fixture, 1)?;
    let options = fixture.cell_options_at(&a, 1).await?;
    let authority = selected(&mut fixture, 1, &a, CellReadConsistency::Linearizable).await?;
    let barrier = authority.barrier().context("follower correlated barrier")?;
    assert!(authority.applied().index >= barrier.index);
    assert_eq!(authority.cell().version.history, a);
    let output = value(&pool, options.clone(), authority).await?;
    assert_eq!(
        output.replica(),
        fixture.cluster.voters[1]
            .log
            .cell_group(&route.history)?
            .identity()
    );
    drop(output);

    // No response from a live quorum: a previous successful read cannot be reused.
    assert!(matches!(
        fixture.runtimes[1]
            .read_authority(
                route.history,
                a.clone(),
                CellReadConsistency::Linearizable,
                deadline(&fixture, 50).await?,
            )
            .await,
        Err(RuntimeError::DeadlineExceeded)
    ));
    fixture.drive(None).await?;

    let mut forged = b"cellule-cell-forward-read-1\0".to_vec();
    forged.extend_from_slice(&3_u64.to_be_bytes());
    forged.extend_from_slice(&[41; 16]);
    forged.extend_from_slice(&1_u64.to_be_bytes());
    let term = fixture.runtimes[0].status(route.history).await?.term.get();
    let message = Message {
        msg_type: MessageType::MsgReadIndex,
        from: 2,
        to: 1,
        term,
        entries: vec![Entry {
            data: forged.into(),
            ..Default::default()
        }]
        .into(),
        ..Default::default()
    };
    assert!(
        fixture.runtimes[0]
            .step(route.history, message)
            .await
            .is_err(),
        "forwarded read context must name its authenticated origin"
    );
    assert!(
        fixture.runtimes[0]
            .read_index(
                route.history,
                b"cellule-cell-forward-read-1\0forged".to_vec(),
            )
            .await
            .is_err(),
        "public contexts cannot enter the private cell-read namespace"
    );

    let retained = selected(&mut fixture, 1, &a, CellReadConsistency::Linearizable).await?;
    super::reconciliation::transfer(&mut fixture, 0, 2).await?;
    assert!(pool
        .query(options, retained, |_, _| panic!(
            "revoked follower authority"
        ))
        .await
        .is_err());
    // A request already forwarded by another member must not be relayed by
    // the former leader under that member's identity. Local follower reads
    // still issue their own authenticated context directly to the new leader.
    for prefix in [
        b"cellule-cell-forward-read-1\0".as_slice(),
        b"cellule-group-membership-read-1\0".as_slice(),
    ] {
        let mut context = prefix.to_vec();
        context.extend_from_slice(&2_u64.to_be_bytes());
        context.extend_from_slice(&[47; 16]);
        context.extend_from_slice(&1_u64.to_be_bytes());
        let message = Message {
            msg_type: MessageType::MsgReadIndex,
            from: 2,
            to: 1,
            entries: vec![Entry {
                data: context.into(),
                ..Default::default()
            }]
            .into(),
            ..Default::default()
        };
        assert!(matches!(
            fixture.runtimes[0].step(route.history, message).await,
            Err(RuntimeError::NotLeader)
        ));
        assert_eq!(
            fixture.runtimes[0].status(route.history).await?.leader,
            Some(3)
        );
    }
    let fresh = selected(&mut fixture, 1, &a, CellReadConsistency::Linearizable).await?;
    let options = fixture.cell_options_at(&a, 1).await?;
    assert_eq!(
        value(&pool, options, fresh).await?.result(),
        0_i64.to_le_bytes()
    );
    pool.close().await?;
    fixture.close().await
}

/// Source-age bounds follow the physical query pin, including entered callbacks.
pub(crate) async fn recent_source_reads(rooted: bool) -> Result<()> {
    let (mut fixture, route, a, _) = enrolled_sql_cells(rooted).await?;
    let pool = pool(&fixture, 1)?;
    let options = fixture.cell_options_at(&a, 1).await?;
    // Generate and deliver a real leader heartbeat before capture. drive()
    // observes applied roots and can finish before the asynchronous message
    // event appears. Do not pump after capture: a later current-term heartbeat
    // would change the observation used by the stale-term refusal below.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            // A heartbeat takes two ticks, and a group merges the ticks that
            // reach it before it has run the last one.
            fixture.runtimes[0].tick().await?;
            let mut delivered = false;
            fixture
                .pump_with_network(&[], &mut BTreeMap::new(), |_, message| {
                    let selected = message.from == 1
                        && message.to == 2
                        && message.get_msg_type() == MessageType::MsgHeartbeat;
                    delivered |= selected;
                    selected
                })
                .await?;
            if delivered {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .context("deliver actual leader heartbeat before recent-source capture")??;
    // No peer traffic runs during this capture or its physical SQL hold.
    let authority = fixture.runtimes[1]
        .read_authority(
            route.history,
            a.clone(),
            CellReadConsistency::RecentSource { max_age_ms: 100 },
            deadline(&fixture, 5000).await?,
        )
        .await?;
    let expiry = authority.deadline();
    let (entered, started) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::sync_channel(1);
    let reader = pool.clone();
    let held_options = options.clone();
    let pending = fixture.cluster.domain.spawn(async move {
        reader
            .query(held_options, authority, move |db, _| {
                let _ = entered.send(());
                blocked.recv_timeout(Duration::from_secs(5))?;
                let value: i64 = db.query_row("SELECT n FROM value", [], |row| row.get(0))?;
                Ok(value.to_le_bytes().to_vec())
            })
            .await
    })?;
    tokio::time::timeout(Duration::from_secs(5), started).await??;
    fixture
        .cluster
        .domain
        .run(async { cellule::asyncrt::sleep_until(expiry).await })
        .await?;
    assert!(
        pending.await?.is_err(),
        "old source observation cannot authorize a late reply"
    );
    assert_eq!(
        pool.usage()?.retained_operations,
        1,
        "expired waiter retains entered physical SQL"
    );
    release.send(())?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while pool.usage()?.retained_operations != 0 {
            tokio::task::yield_now().await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    // A stale-term heartbeat cannot refresh the current source observation.
    let term = fixture.runtimes[1].status(route.history).await?.term.get();
    assert!(term > 1);
    fixture.runtimes[1]
        .step(
            route.history,
            Message {
                msg_type: MessageType::MsgHeartbeat,
                from: 1,
                to: 2,
                term: term - 1,
                ..Default::default()
            },
        )
        .await?;
    assert!(matches!(
        fixture.runtimes[1]
            .read_authority(
                route.history,
                a.clone(),
                CellReadConsistency::RecentSource { max_age_ms: 100 },
                deadline(&fixture, 30).await?
            )
            .await,
        Err(RuntimeError::DeadlineExceeded)
    ));
    // Historical reads are a separate explicit policy, never the fallback above.
    let authority = selected(&mut fixture, 1, &a, CellReadConsistency::Stale).await?;
    drop(value(&pool, options.clone(), authority).await?);
    for _ in 0..2 {
        fixture.runtimes[0].tick().await?;
        fixture.drive(None).await?;
    }
    let authority = selected(
        &mut fixture,
        1,
        &a,
        CellReadConsistency::RecentSource { max_age_ms: 1000 },
    )
    .await?;
    drop(value(&pool, options, authority).await?);
    pool.close().await?;
    fixture.close().await
}
