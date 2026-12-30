// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A stream lane against followers that go silent, as a frozen process or a
//! cut network path does, and against slow, refusing and restarting ones.
use super::*;
use cellule_logic::log_evict::{EvictionPolicy, FollowerHealth, Verdict};
use std::collections::VecDeque;
use std::future::Future;
use std::ops::RangeInclusive;
use std::pin::Pin;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

const FOLLOWER: &str = "follower";

/// The epoch of every round.
const EPOCH: u64 = 1;

/// Long enough that a busy machine does not turn a served round into a late one.
const BACKSTOP_MS: u64 = 1_500;

/// A backstop that no test waits for.
const NEVER_MS: u64 = 3_600_000;

/// More than the socket of a slow follower holds.
const LARGE: usize = 64 << 10;

/// What stands behind one dial.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Follower {
    /// The connection opens, but nobody completes the upgrade.
    NeverUpgrades,
    /// A frame does not fit into the socket, and nobody reads it.
    NeverReads,
    /// It answers this many frames and no more.
    Answers(usize),
    /// It answers this many frames and closes the connection.
    Leaves(usize),
    /// It refuses every frame, as one with a full disk does.
    Refuses,
    /// It needs this long for each of so many frames, and reads no more. Its
    /// socket holds a few small ones.
    Slow(Duration, usize),
}

/// Followers that differ in where they stop.
const SILENT: [Follower; 4] = [
    Follower::NeverUpgrades,
    Follower::NeverReads,
    Follower::Answers(0),
    Follower::Answers(1),
];

#[derive(Default)]
struct Dials {
    next: Mutex<VecDeque<Follower>>,
    count: AtomicUsize,
    /// The far ends of silent connections, which stay open.
    held: Arc<Mutex<Vec<tokio::io::DuplexStream>>>,
}

impl LogTransport for Dials {
    /// The hedge meets the same silence.
    fn post<'a>(
        &'a self,
        _: &'a str,
        _: &'a str,
        _: &'a str,
        _: Vec<u8>,
        _: Option<Duration>,
    ) -> Pin<Box<dyn Future<Output = anyhow::Result<bytes::Bytes>> + Send + 'a>> {
        Box::pin(std::future::pending())
    }

    fn open_stream<'a>(
        &'a self,
        _: &'a str,
        _: &'a str,
        _: &'a str,
    ) -> Pin<Box<dyn Future<Output = anyhow::Result<LogStreamIo>> + Send + 'a>> {
        self.count.fetch_add(1, Ordering::SeqCst);
        let follower = self.next.lock().unwrap().pop_front();
        let held = self.held.clone();
        Box::pin(async move {
            let follower = follower.ok_or_else(|| anyhow::anyhow!("unexpected dial"))?;
            let (room, answers) = match follower {
                Follower::NeverUpgrades => return std::future::pending().await,
                Follower::NeverReads => (64, 0),
                Follower::Answers(count) | Follower::Leaves(count) => (1 << 20, count),
                Follower::Refuses => (1 << 20, usize::MAX),
                Follower::Slow(_, count) => (16 << 10, count),
            };
            let (near, mut far) = tokio::io::duplex(room);
            crate::asyncrt::try_spawn(async move {
                for _ in 0..answers {
                    let Ok(Some(frame)) = read_frame(&mut far).await else {
                        return;
                    };
                    if let Follower::Slow(pause, _) = follower {
                        crate::asyncrt::sleep(pause).await;
                    }
                    let request = decode_append(&frame).unwrap();
                    let ok = follower != Follower::Refuses;
                    let last = request.entries.last().unwrap().seq;
                    let answer = AppendResp {
                        ok,
                        end: if ok { last } else { 0 },
                        epoch: Some(request.epoch),
                    };
                    let answer = serde_json::to_vec(&answer).unwrap();
                    if write_frame(&mut far, &answer).await.is_err() {
                        return;
                    }
                }
                if !matches!(follower, Follower::Leaves(_)) {
                    held.lock().unwrap().push(far);
                }
            })?;
            Ok(Box::new(near) as LogStreamIo)
        })
    }
}

struct Lane {
    dials: Arc<Dials>,
    policy: Arc<EvictionPolicy>,
    health: Arc<Mutex<FollowerHealth>>,
    stop: crate::ltx_repl::StopToken,
    jobs: mpsc::UnboundedSender<LaneJob>,
    task: crate::asyncrt::TaskHandle<()>,
    first: Vec<Round>,
}

impl Lane {
    /// What the watch would do about the follower at this time.
    fn verdict(&self, now: u64) -> Verdict {
        let members = [FOLLOWER.to_string()];
        let mut health = self.health.lock().unwrap();
        health.verdict(&self.policy, FOLLOWER, &members, now)
    }

    /// Wait until the ledger knows that the follower owes something.
    async fn indebted(&self, case: &str) -> anyhow::Result<()> {
        let indebted = async {
            while self.verdict(mono_ms() + self.policy.backstop_ms) != Verdict::Evict {
                crate::asyncrt::sleep(Duration::from_millis(1)).await;
            }
        };
        soon(case, indebted).await?;
        assert_eq!(self.verdict(mono_ms()), Verdict::Healthy, "{case}");
        Ok(())
    }
}

type Round = oneshot::Receiver<Option<(String, u64)>>;

fn submit_one(jobs: &mpsc::UnboundedSender<LaneJob>, seq: u64, size: usize) -> Round {
    let (resp, round) = oneshot::channel();
    let entry = Entry {
        seq,
        cell: "cell".into(),
        cell_epoch: 1,
        txid: seq,
        bytes: vec![1; size],
    };
    let job = LaneJob {
        req: Arc::new(AppendReq {
            leader: "leader/00000000000000000000000000000001/generation".into(),
            epoch: EPOCH,
            truncate_to: 0,
            entries: vec![entry],
        }),
        enqueued: mono_us(),
        bytes: size as u64,
        resp,
    };
    assert!(jobs.send(job).is_ok());
    round
}

fn submit(jobs: &mpsc::UnboundedSender<LaneJob>, sequences: RangeInclusive<u64>) -> Vec<Round> {
    sequences.map(|seq| submit_one(jobs, seq, 1024)).collect()
}

/// Every round, in order from the first sequence on, reached the follower.
async fn confirmed(case: &str, rounds: Vec<Round>, first: u64) -> anyhow::Result<()> {
    for (round, seq) in rounds.into_iter().zip(first..) {
        let answer = soon(case, round).await??;
        assert_eq!(answer, Some((FOLLOWER.into(), seq)), "{case}, round {seq}");
    }
    Ok(())
}

/// A lane that finds three rounds in its queue.
fn lane(backstop_ms: u64, hedge: HedgeMode, followers: &[Follower]) -> anyhow::Result<Lane> {
    let dials = Arc::new(Dials {
        next: Mutex::new(followers.iter().copied().collect()),
        ..Default::default()
    });
    let policy = Arc::new(EvictionPolicy {
        backstop_ms,
        ..Default::default()
    });
    let mut health = FollowerHealth::default();
    health.reset(EPOCH);
    let health = Arc::new(Mutex::new(health));
    let stop = crate::ltx_repl::StopToken::new();
    let (jobs, queue) = mpsc::unbounded_channel();
    let first = submit(&jobs, 1..=3);
    let task = crate::asyncrt::try_spawn(member_lane(
        Member {
            node: FOLLOWER.into(),
            addr: "unused".into(),
        },
        dials.clone(),
        policy.clone(),
        health.clone(),
        LaneTuning {
            hedge,
            stream: None,
            stream_transport: true,
        },
        queue,
        stop.clone(),
    ))?;
    Ok(Lane {
        dials,
        policy,
        health,
        stop,
        jobs,
        task,
        first,
    })
}

/// Far more than a limit, and far less than a wait that nothing ends.
async fn soon<T>(what: &str, work: impl Future<Output = T>) -> anyhow::Result<T> {
    crate::asyncrt::timeout(Duration::from_secs(20), work)
        .await
        .map_err(|_| anyhow::anyhow!("{what} did not end"))
}

async fn in_domain(work: impl Future<Output = anyhow::Result<()>>) -> anyhow::Result<()> {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain.run(work).await;
    domain.shutdown().await;
    result?
}

async fn a_silent_follower_costs_one_limit(
    follower: Follower,
    hedge: HedgeMode,
) -> anyhow::Result<()> {
    let case = format!("{follower:?} with {hedge:?}");
    let served = Follower::Answers(usize::MAX);
    let mut lane = lane(BACKSTOP_MS, hedge, &[follower, served])?;
    let mut first = std::mem::take(&mut lane.first);
    let failed = first.split_off(usize::from(follower == Follower::Answers(1)));
    confirmed(&case, first, 1).await?;
    for round in failed {
        assert_eq!(soon(&case, round).await??, None, "{case}");
    }
    // One dial failed all of them. A replay or a dial for each round would
    // hold up a new ensemble for a limit every time.
    assert_eq!(lane.dials.count.load(Ordering::SeqCst), 1, "{case}");
    confirmed(&case, submit(&lane.jobs, 4..=4), 4).await?;
    assert_eq!(lane.dials.count.load(Ordering::SeqCst), 2, "{case}");
    drop(lane.jobs);
    soon(&case, lane.task).await??;
    Ok(())
}

#[tokio::test]
async fn a_silent_follower_costs_its_rounds_one_limit_and_the_next_dial_none() -> anyhow::Result<()>
{
    in_domain(async {
        let cases = SILENT.into_iter().flat_map(|follower| {
            [HedgeMode::Fixed(0), HedgeMode::Fixed(20)]
                .map(|hedge| a_silent_follower_costs_one_limit(follower, hedge))
        });
        futures_util::future::try_join_all(cases).await?;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_slow_follower_that_keeps_answering_is_not_silent() -> anyhow::Result<()> {
    in_domain(async {
        let pause = Duration::from_millis(BACKSTOP_MS / 4);
        let follower = Follower::Slow(pause, usize::MAX);
        let mut lane = lane(BACKSTOP_MS, HedgeMode::Fixed(0), &[follower])?;
        let mut rounds = std::mem::take(&mut lane.first);
        rounds.extend(submit(&lane.jobs, 4..=8));
        // The last frame does not fit into the socket before the follower has
        // read all the others, and that takes longer than one limit.
        rounds.push(submit_one(&lane.jobs, 9, LARGE));
        confirmed("a slow follower", rounds, 1).await?;
        assert_eq!(lane.dials.count.load(Ordering::SeqCst), 1);
        drop(lane.jobs);
        soon("the lane", lane.task).await??;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_stream_that_ends_is_dialed_again_only_for_work() -> anyhow::Result<()> {
    in_domain(async {
        let served = Follower::Answers(usize::MAX);
        for answers in [1, 3] {
            let case = format!("{answers} answers");
            let followers = [Follower::Leaves(answers), served];
            let mut lane = lane(BACKSTOP_MS, HedgeMode::Fixed(0), &followers)?;
            confirmed(&case, std::mem::take(&mut lane.first), 1).await?;
            // Give the lane time to see the end of the stream.
            crate::asyncrt::sleep(Duration::from_millis(50)).await;
            // Only rounds without an answer need another stream at once.
            let dials = if answers < 3 { 2 } else { 1 };
            assert_eq!(lane.dials.count.load(Ordering::SeqCst), dials, "{case}");
            confirmed(&case, submit(&lane.jobs, 4..=4), 4).await?;
            assert_eq!(lane.dials.count.load(Ordering::SeqCst), 2, "{case}");
            drop(lane.jobs);
            soon(&case, lane.task).await??;
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_replay_counts_each_answer_at_once() -> anyhow::Result<()> {
    in_domain(async {
        let stuck = Follower::Slow(Duration::from_millis(20), 2);
        let followers = [Follower::Leaves(1), stuck];
        let mut lane = lane(BACKSTOP_MS, HedgeMode::Fixed(0), &followers)?;
        let last = submit_one(&lane.jobs, 4, LARGE);
        // The replay brings three frames. The last one never fits, and that
        // must not cost the two others what the follower holds of them.
        confirmed("a replay", std::mem::take(&mut lane.first), 1).await?;
        assert_eq!(soon("the last round", last).await??, None);
        assert_eq!(lane.dials.count.load(Ordering::SeqCst), 2);
        drop(lane.jobs);
        soon("the lane", lane.task).await??;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_follower_that_refuses_is_the_last_choice_for_a_while() -> anyhow::Result<()> {
    in_domain(async {
        let mut lane = lane(NEVER_MS, HedgeMode::Fixed(0), &[Follower::Refuses])?;
        for round in std::mem::take(&mut lane.first) {
            assert_eq!(soon("a refused round", round).await??, None);
        }
        {
            let now = mono_ms();
            let health = lane.health.lock().unwrap();
            assert!(health.doubtful(FOLLOWER, now));
            assert!(!health.quarantined(FOLLOWER, now), "it can serve others");
        }
        drop(lane.jobs);
        soon("the lane", lane.task).await??;
        Ok(())
    })
    .await
}

/// A follower that fails in one ensemble after another has to rest.
#[tokio::test]
async fn a_confirmed_round_ends_a_row_of_failures() -> anyhow::Result<()> {
    in_domain(async {
        let served = Follower::Answers(usize::MAX);
        let mut lane = lane(NEVER_MS, HedgeMode::Fixed(0), &[served])?;
        let first = std::mem::take(&mut lane.first);
        let fails_in_an_ensemble = || {
            let mut health = lane.health.lock().unwrap();
            health.append_failed(&lane.policy, FOLLOWER, EPOCH, mono_ms());
            health.reset(EPOCH);
        };
        let rests = || {
            let health = lane.health.lock().unwrap();
            let width = |nodes: &BTreeSet<&str>| nodes.len();
            let ready = health.recruits([FOLLOWER], width, mono_ms());
            ready.is_empty()
        };
        fails_in_an_ensemble();
        assert!(!rests(), "one lost append is no outage");
        fails_in_an_ensemble();
        assert!(rests());
        confirmed("a served round", first, 1).await?;
        assert!(!rests());
        fails_in_an_ensemble();
        assert!(!rests(), "this is the first of a new row");
        drop(lane.jobs);
        soon("the lane", lane.task).await??;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_stop_ends_every_wait_for_a_silent_follower() -> anyhow::Result<()> {
    in_domain(async {
        for follower in SILENT {
            let case = format!("{follower:?}");
            // No limit can pass here, so only the stop can end the wait.
            let lane = lane(NEVER_MS, HedgeMode::Fixed(0), &[follower])?;
            let dialed = async {
                while lane.dials.count.load(Ordering::SeqCst) == 0 {
                    crate::asyncrt::sleep(Duration::from_millis(1)).await;
                }
                // Let it reach the write or the answer that never comes.
                crate::asyncrt::sleep(Duration::from_millis(20)).await;
            };
            soon(&case, dialed).await?;
            lane.stop.request_stop();
            soon(&case, lane.task).await??;
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_dial_that_hangs_reaches_the_eviction_backstop() -> anyhow::Result<()> {
    in_domain(async {
        let lane = lane(NEVER_MS, HedgeMode::Fixed(0), &[Follower::NeverUpgrades])?;
        lane.indebted("the dial").await?;
        lane.stop.request_stop();
        soon("the lane", lane.task).await??;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_frame_that_nobody_reads_reaches_the_eviction_backstop() -> anyhow::Result<()> {
    in_domain(async {
        // The answers to the first rounds come during its write, or before it.
        for during in [true, false] {
            let case = format!("answers during the write: {during}");
            let follower = Follower::Slow(Duration::from_millis(20), 3);
            let mut lane = lane(NEVER_MS, HedgeMode::Fixed(0), &[follower])?;
            let early = during.then(|| submit_one(&lane.jobs, 4, LARGE));
            confirmed(&case, std::mem::take(&mut lane.first), 1).await?;
            let _unread = early.unwrap_or_else(|| submit_one(&lane.jobs, 4, LARGE));
            lane.indebted(&case).await?;
            lane.stop.request_stop();
            soon(&case, lane.task).await??;
        }
        Ok(())
    })
    .await
}
