// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Paired, closed-loop SDK measurements. No external server or separate load
//! generator is needed. The same leader, disks and cluster serve both policies.
use super::*;
use futures_util::{stream, StreamExt, TryStreamExt};
use std::time::Instant;

const READERS: usize = 9;
const ROUNDS: usize = 4;
const BATCHES: usize = 50;

#[derive(Clone, Copy, Debug)]
enum Workload {
    Point,
    Aggregate,
    Mixed,
    RoutedMixed,
}

fn query(context: &QueryContext<'_>, input: &[u8]) -> Result<Vec<u8>> {
    if !input.is_empty() {
        // A repeatable SQL CPU workload with no sleeps or simulated network.
        let sum: i64 = context.query_row(
            "WITH RECURSIVE series(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM series WHERE x<4096) SELECT sum(x) FROM series",
            [], |row| row.get(0),
        )?;
        ensure!(sum == 4096 * 4097 / 2);
    }
    get(context, &[])
}

struct Measurements {
    reads: Vec<u128>,
    writes: Vec<u128>,
    serving: Vec<usize>,
}

fn percentiles(times: &mut [u128]) -> Vec<u128> {
    if times.is_empty() {
        return vec![];
    }
    times.sort_unstable();
    [50, 95, 99]
        .map(|p| times[(times.len() * p).div_ceil(100) - 1])
        .to_vec()
}

impl Measurements {
    fn record(
        &mut self,
        elapsed: u128,
        response: &QueryResult,
        before: &CommandReceipt,
        after: &CommandReceipt,
    ) -> Result<()> {
        let expected = if response.version == before.version {
            before
        } else {
            after
        };
        ensure!(
            response.version == expected.version
                && response.witness == expected.witness
                && response.result == expected.result,
            "read did not match either legal committed state"
        );
        self.serving[response.served_by.get() as usize - 1] += 1;
        self.reads.push(elapsed);
        Ok(())
    }
}

async fn measure(
    fixture: &Fixture,
    leader: usize,
    current: &mut CommandReceipt,
    workload: Workload,
    routing: QueryRouting,
    batches: usize,
    round: usize,
) -> Result<()> {
    let mut samples = Measurements {
        reads: Vec::with_capacity(READERS * batches),
        writes: Vec::new(),
        serving: vec![0; fixture.handles.len()],
    };
    let options = QueryOptions {
        routing,
        ..Default::default()
    };
    let read = |index: usize| {
        let source = &fixture.handles[index % fixture.handles.len()];
        let options = options.clone();
        async move {
            let input = if matches!(workload, Workload::Point) {
                vec![]
            } else {
                vec![1]
            };
            let start = Instant::now();
            let result = source
                .query(query_id(), &fixture.definition.get, input, options)
                .await?;
            Ok::<_, anyhow::Error>((start.elapsed().as_micros(), result))
        }
    };
    let start = Instant::now();
    if matches!(workload, Workload::Mixed | Workload::RoutedMixed) {
        for batch in 0..batches {
            let readers =
                futures_util::future::try_join_all((0..READERS).map(|i| read(batch * READERS + i)));
            let write = async {
                let start = Instant::now();
                let source = if matches!(workload, Workload::RoutedMixed) {
                    (leader + 1 + batch % (fixture.handles.len() - 1)) % fixture.handles.len()
                } else {
                    leader
                };
                let receipt = fixture.write(source, current.id.sequence() + 1, 1).await?;
                Ok::<_, anyhow::Error>((start.elapsed().as_micros(), receipt))
            };
            let (results, (us, next)) = futures_util::future::try_join(readers, write).await?;
            ensure!(
                next.durability == Durability::Quorum && next.version.covers(&current.version)?
            );
            ensure!(
                i64::from_be_bytes(next.result.as_slice().try_into()?)
                    == i64::from_be_bytes(current.result.as_slice().try_into()?) + 1
            );
            samples.writes.push(us);
            for (elapsed, response) in results {
                samples.record(elapsed, &response, current, &next)?;
            }
            *current = next;
        }
    } else {
        let mut reads = stream::iter(0..READERS * batches)
            .map(read)
            .buffer_unordered(READERS);
        while let Some((elapsed, response)) = reads.try_next().await? {
            samples.record(elapsed, &response, current, current)?;
        }
    }
    let elapsed = start.elapsed();
    ensure!(fixture.cluster.leader(None).await? == leader);
    ensure!(samples.reads.len() == READERS * batches);
    if round > 0 {
        cellule::cli_output::Output::new(cellule::cli_output::Format::Text).line(format_args!(
            "ROUTING {}",
            serde_json::json!({
                "rf": fixture.handles.len(), "workload": format!("{workload:?}"),
                "policy": format!("{:?}", options.routing), "round": round,
                "leader": leader + 1, "served": samples.serving,
                "reads": samples.reads.len(), "writes": samples.writes.len(),
                "elapsed_us": elapsed.as_micros(),
                "read_us": percentiles(&mut samples.reads),
                "write_us": percentiles(&mut samples.writes),
            })
        ))?;
    }
    Ok(())
}

async fn compare<const N: usize>() -> Result<()> {
    // Use the normal runtime tick instead of accelerating elections for faults.
    let tick_ms = cellule::raft::hosting::RaftRuntimeOptions::default()
        .tick_interval_ms
        .unwrap();
    let fixture = cluster::<N>(Arc::new(query), tick_ms).await?;
    let result = async {
        let leader = fixture.cluster.leader(None).await?;
        let term = fixture.group(leader)?.status().await?.term;
        let mut current = fixture.initial.clone();
        for workload in [Workload::Point, Workload::Aggregate, Workload::Mixed] {
            for round in 0..=ROUNDS {
                let mut policies = [QueryRouting::Automatic, QueryRouting::Adaptive];
                if round % 2 == 0 {
                    policies.reverse();
                }
                for routing in policies {
                    measure(
                        &fixture,
                        leader,
                        &mut current,
                        workload,
                        routing,
                        if round == 0 { 5 } else { BATCHES },
                        round,
                    )
                    .await?;
                    ensure!(
                        fixture.group(leader)?.status().await?.term == term,
                        "leader changed during comparison"
                    );
                }
            }
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;
    fixture.close().await?;
    result
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "paired RF3/RF5 throughput and latency benchmark"]
async fn paired_routing() -> Result<()> {
    compare::<3>().await?;
    compare::<5>().await
}

// Each policy occupies each position once. This balanced order also varies
// the preceding policy instead of always warming one with the same neighbor.
async fn matrix<const N: usize>() -> Result<()> {
    let tick = cellule::raft::hosting::RaftRuntimeOptions::default()
        .tick_interval_ms
        .unwrap();
    let fixture = start_cluster::<N>(Arc::new(query), tick, true).await?;
    let result = async {
        let leader = fixture.cluster.leader(None).await?;
        let term = fixture.group(leader)?.status().await?.term;
        let mut current = fixture.initial.clone();
        let choices = policies();
        for workload in [Workload::Point, Workload::Aggregate, Workload::RoutedMixed] {
            let mixed = matches!(workload, Workload::RoutedMixed);
            for round in 0..=choices.len() {
                for offset in [0, 1, 5, 2, 4, 3] {
                    let routing = choices[(round + offset) % choices.len()].clone();
                    let batches = match (round, mixed) {
                        (0, true) => 2,
                        (0, false) => 5,
                        (_, true) => 10,
                        (_, false) => BATCHES,
                    };
                    measure(
                        &fixture,
                        leader,
                        &mut current,
                        workload,
                        routing,
                        batches,
                        round,
                    )
                    .await?;
                    ensure!(
                        fixture.group(leader)?.status().await?.term == term,
                        "term changed"
                    );
                }
            }
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;
    fixture.close().await?;
    result
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "balanced RF3/RF5 comparison of all read policies and delegated writes"]
async fn policy_matrix() -> Result<()> {
    matrix::<3>().await?;
    matrix::<5>().await
}
