// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Adaptive query routing over real voters, storage and TLS lanes.
use super::*;
use anyhow::ensure;

async fn cluster<const N: usize>(query: Arc<Query>, tick_ms: u64) -> Result<Fixture> {
    start_cluster::<N>(query, tick_ms, false).await
}

async fn start_cluster<const N: usize>(
    query: Arc<Query>,
    tick_ms: u64,
    forward_commands: bool,
) -> Result<Fixture> {
    let definition = Definition::new(Some(query))?;
    let mut limits = public_node::limits();
    limits.controller.max_commands = 64;
    limits.controller.max_command_bytes = 4 * 1024 * 1024;
    limits.dispatch.max_invocations = 64;
    limits.sql.queue_per_worker = 32;
    let fixture = Fixture::start_definitions::<N>(
        std::array::from_fn(|_| definition.clone()),
        limits,
        RaftHostOptions::default(),
        tick_ms,
        forward_commands,
    )
    .await?;
    for index in 0..N {
        let membership = fixture.group(index)?.quorum_membership(TIMEOUT).await?;
        let config = membership.configuration();
        ensure!(
            config.voters.len() == N
                && config.learners.is_empty()
                && config.voters_outgoing.is_empty()
        );
        ensure!((1..=N as u64).all(|id| config.voters.contains(&id)));
    }
    Ok(fixture)
}

fn policies() -> [QueryRouting; 6] {
    [
        QueryRouting::Automatic,
        QueryRouting::LeaderPreferred,
        QueryRouting::FollowerPreferred,
        QueryRouting::NearestReplica,
        QueryRouting::LeastLoaded,
        QueryRouting::Adaptive,
    ]
}

fn adaptive() -> QueryOptions {
    QueryOptions {
        routing: QueryRouting::Adaptive,
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn follower_executes_strong_reads_and_respects_minima() -> Result<()> {
    let fixture = cluster::<3>(Arc::new(get), 20).await?;
    let primary = fixture.cluster.leader(None).await?;
    let source = &fixture.handles[primary];
    let first = source
        .query(
            query_id(),
            &fixture.definition.get,
            vec![],
            QueryOptions {
                max_attempts: 1,
                ..adaptive()
            },
        )
        .await?;
    assert_ne!(first.served_by.get(), primary as u64 + 1);
    assert_eq!(first.version, fixture.initial.version);
    // Preserve the token's framing but corrupt its signature. No destination
    // or fallback may turn an invalid minimum into an ordinary read.
    let mut encoded = first.version_token.as_str().to_owned();
    let index = encoded.len() - 4;
    let replacement = if encoded.as_bytes()[index] == b'A' {
        "B"
    } else {
        "A"
    };
    encoded.replace_range(index..=index, replacement);
    let invalid = CellVersionToken::from_encoded(&encoded)?;
    for consistency in [
        QueryConsistency::AtLeast(invalid.clone()),
        QueryConsistency::LinearizableAfter(invalid),
    ] {
        let error = source
            .query(
                query_id(),
                &fixture.definition.get,
                vec![],
                QueryOptions {
                    consistency,
                    ..adaptive()
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(
            error.as_ref(),
            CellDispatchError::Version(VersionError::Invalid)
        ));
    }
    let unchanged = source
        .query(
            query_id(),
            &fixture.definition.get,
            vec![],
            QueryOptions {
                consistency: QueryConsistency::LinearizableAfter(first.version_token.clone()),
                timeout: Duration::from_millis(200),
                ..adaptive()
            },
        )
        .await;
    assert_unavailable(unchanged);
    let follower = first.served_by.get() as usize - 1;
    fixture.cluster.isolate_consensus(follower).await?;
    let written = fixture.write(primary, 2, 4).await?;
    let read = fixture.handles[follower]
        .query(
            query_id(),
            &fixture.definition.get,
            vec![],
            QueryOptions {
                consistency: QueryConsistency::AtLeast(written.version_token.clone()),
                ..adaptive()
            },
        )
        .await?;
    assert_ne!(read.served_by, first.served_by);
    assert_eq!(read.result, written.result);
    assert!(read.version.covers(&written.version)?);
    let after = source
        .query(
            query_id(),
            &fixture.definition.get,
            vec![],
            QueryOptions {
                consistency: QueryConsistency::LinearizableAfter(first.version_token),
                ..adaptive()
            },
        )
        .await?;
    assert_eq!(after.version, written.version);
    fixture.cluster.heal();
    fixture.close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn rf5_minority_cannot_supply_quorum_or_unapplied_version() -> Result<()> {
    let fixture = cluster::<5>(Arc::new(get), 20).await?;
    let primary = fixture.cluster.leader(None).await?;
    let isolated = (primary + 1) % 5;
    fixture
        .cluster
        .partition(&[isolated, (primary + 2) % 5])
        .await?;
    let written = fixture.write(primary, 2, 9).await?;
    for routing in policies() {
        for consistency in [
            QueryConsistency::Linearizable,
            QueryConsistency::LinearizableAfter(fixture.initial.version_token.clone()),
            QueryConsistency::AtLeast(written.version_token.clone()),
        ] {
            let result = fixture.handles[isolated]
                .query(
                    query_id(),
                    &fixture.definition.get,
                    vec![],
                    QueryOptions {
                        consistency,
                        timeout: Duration::from_millis(300),
                        routing: routing.clone(),
                        ..Default::default()
                    },
                )
                .await;
            assert!(
                result.is_err(),
                "isolated voter served an unproven read via {routing:?}"
            );
        }
    }
    fixture.cluster.heal();
    let read = fixture.handles[isolated]
        .query(query_id(), &fixture.definition.get, vec![], adaptive())
        .await?;
    assert_eq!(read.result, written.result);
    assert!(read.version.covers(&written.version)?);
    fixture.close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn stalled_primary_yields_to_another_member() -> Result<()> {
    let fixture = cluster::<3>(Arc::new(get), 20).await?;
    let leader = fixture.cluster.leader(None).await?;
    let target = (0..3).find(|i| *i != leader).unwrap();
    let held = fixture.cluster.hold_query_responses(leader, target)?;
    let read = fixture.handles[leader]
        .query(
            query_id(),
            &fixture.definition.get,
            vec![],
            QueryOptions {
                max_attempts: 2,
                ..adaptive()
            },
        )
        .await?;
    assert!(fixture.cluster.held_query_response_bytes(leader, target)? > 0);
    assert_eq!(read.served_by.get(), leader as u64 + 1);
    assert_eq!(read.version, fixture.initial.version);
    let next = fixture.handles[leader]
        .query(
            query_id(),
            &fixture.definition.get,
            vec![],
            QueryOptions {
                max_attempts: 1,
                ..adaptive()
            },
        )
        .await?;
    assert_ne!(next.served_by.get(), target as u64 + 1);
    drop(held);
    fixture.join_reads(&[0, 1, 2], TIMEOUT).await?;
    fixture.close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn routing_policies_follow_leadership_and_preserve_read_floors() -> Result<()> {
    let fixture = start_cluster::<3>(Arc::new(get), 100, true).await?;
    let mut leader = fixture.cluster.leader(None).await?;
    let mut previous = fixture.initial.clone();
    for sequence in [2, 3] {
        let follower = (leader + 1) % 3;
        // Enter through a follower, including after the leadership transfer.
        let current =
            increment(&fixture.handles[follower], &fixture.definition, sequence, 1).await?;
        assert_eq!(current.durability, Durability::Quorum);
        for routing in policies() {
            for consistency in [
                QueryConsistency::Linearizable,
                QueryConsistency::AtLeast(current.version_token.clone()),
                QueryConsistency::LinearizableAfter(previous.version_token.clone()),
            ] {
                let source = if matches!(routing, QueryRouting::FollowerPreferred) {
                    leader
                } else {
                    follower
                };
                let response = fixture.handles[source]
                    .query(
                        query_id(),
                        &fixture.definition.get,
                        vec![],
                        QueryOptions {
                            routing: routing.clone(),
                            consistency,
                            ..Default::default()
                        },
                    )
                    .await?;
                assert_eq!(response.result, current.result);
                assert_eq!(response.version, current.version);
                assert_eq!(response.witness, current.witness);
                if matches!(routing, QueryRouting::LeaderPreferred) {
                    assert_eq!(response.served_by.get(), leader as u64 + 1);
                }
                if matches!(routing, QueryRouting::FollowerPreferred) {
                    assert_ne!(response.served_by.get(), leader as u64 + 1);
                }
            }
        }
        previous = current;
        if sequence == 2 {
            let group = fixture.group(leader)?;
            let before = group.observe(TIMEOUT).await?;
            fixture
                .group(follower)?
                .quorum_membership_after(before.status.applied.index, TIMEOUT)
                .await?;
            group
                .transfer_leadership(
                    LeadershipTransfer {
                        target: MemberId::new(follower as u64 + 1)?,
                        expected_term: before.status.term,
                        expected_revision: before.membership_revision,
                    },
                    TIMEOUT,
                )
                .await?;
            leader = fixture.cluster.leader(Some(leader)).await?;
            assert_eq!(leader, follower);
            for index in 0..3 {
                fixture.group(index)?.quorum_membership(TIMEOUT).await?;
            }
        }
    }
    fixture.close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn follower_preference_reserves_the_last_attempt_for_the_leader() -> Result<()> {
    let fixture = cluster::<3>(Arc::new(get), 100).await?;
    let leader = fixture.cluster.leader(None).await?;
    let followers: Vec<_> = (0..3).filter(|i| *i != leader).collect();
    let mut held = Vec::new();
    for &target in &followers {
        held.push(fixture.cluster.hold_query_responses(leader, target)?);
    }
    let response = fixture.handles[leader]
        .query(
            query_id(),
            &fixture.definition.get,
            vec![],
            QueryOptions {
                routing: QueryRouting::FollowerPreferred,
                max_attempts: 2,
                ..Default::default()
            },
        )
        .await?;
    assert_eq!(response.served_by.get(), leader as u64 + 1);
    assert_eq!(response.witness, fixture.initial.witness);
    let mut contacted = 0;
    for target in followers {
        contacted += usize::from(fixture.cluster.held_query_response_bytes(leader, target)? > 0);
    }
    assert_eq!(contacted, 1);
    drop(held);
    fixture.join_reads(&[0, 1, 2], TIMEOUT).await?;
    fixture.close().await
}

#[tokio::test]
async fn fixed_voter_count_is_bound_to_the_namespace() -> Result<()> {
    use cellule::raft::verification::{Catalog, CatalogError, CatalogOptions};
    use cellule::sdk::ExecutionDomain;

    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let catalog = Catalog::new(
        Arc::new(object_store::memory::InMemory::new()),
        CatalogOptions::default(),
    )?;
    let mut config = NamespaceConfig::new(
        ClusterId::new([1; 16])?,
        NamespaceId::new([2; 16])?,
        NamespaceMode::Raft,
        [3; 32],
    );
    config.voters = VoterPolicy::FiveVoters;
    domain.run(catalog.open_namespace(config.clone())).await??;
    config.voters = VoterPolicy::ThreeVoters;
    assert!(matches!(
        domain.run(catalog.existing_namespace(config)).await?,
        Err(CatalogError::Conflict("immutable namespace root"))
    ));
    domain.shutdown().await;
    Ok(())
}

#[path = "adaptive_benchmark.rs"]
mod benchmark;
