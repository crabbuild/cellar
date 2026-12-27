// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A stream lane against followers that take work and then go silent, as a
//! frozen process or a cut network path does.
use super::*;
use cellar_logic::log_evict::{EvictionPolicy, FollowerHealth, Verdict};
use std::collections::VecDeque;
use std::future::Future;
use std::ops::RangeInclusive;
use std::pin::Pin;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

const FOLLOWER: &str = "follower";

/// What stands behind one dial.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Follower {
    /// The connection opens, but nobody completes the upgrade.
    NeverUpgrades,
    /// A frame does not fit into the socket, and nobody reads it.
    NeverReads,
    /// It answers this many frames and no more.
    Answers(usize),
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
            let (room, answers) = match follower {
                None => anyhow::bail!("unexpected dial"),
                Some(Follower::NeverUpgrades) => return std::future::pending().await,
                Some(Follower::NeverReads) => (64, 0),
                Some(Follower::Answers(count)) => (1 << 20, count),
            };
            let (near, mut far) = tokio::io::duplex(room);
            crate::asyncrt::try_spawn(async move {
                for _ in 0..answers {
                    let Ok(Some(frame)) = read_frame(&mut far).await else {
                        return;
                    };
                    let request = decode_append(&frame).unwrap();
                    let answer = AppendResp {
                        ok: true,
                        end: request.entries.last().unwrap().seq,
                        epoch: Some(request.epoch),
                    };
                    let answer = serde_json::to_vec(&answer).unwrap();
                    if write_frame(&mut far, &answer).await.is_err() {
                        return;
                    }
                }
                held.lock().unwrap().push(far);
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

type Round = oneshot::Receiver<Option<(String, u64)>>;

fn submit(jobs: &mpsc::UnboundedSender<LaneJob>, sequences: RangeInclusive<u64>) -> Vec<Round> {
    sequences
        .map(|seq| {
            let (resp, round) = oneshot::channel();
            let entry = Entry {
                seq,
                cell: "cell".into(),
                cell_epoch: 1,
                txid: seq,
                bytes: vec![1; 1024],
            };
            let job = LaneJob {
                req: Arc::new(AppendReq {
                    leader: "leader/00000000000000000000000000000001/generation".into(),
                    epoch: 1,
                    truncate_to: 0,
                    entries: vec![entry],
                }),
                enqueued: mono_us(),
                bytes: 1024,
                resp,
            };
            assert!(jobs.send(job).is_ok());
            round
        })
        .collect()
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
    let health = Arc::new(Mutex::new(FollowerHealth::default()));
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

#[tokio::test]
async fn a_silent_follower_costs_its_rounds_one_limit_and_the_next_dial_none() -> anyhow::Result<()>
{
    in_domain(async {
        for follower in SILENT {
            for hedge in [HedgeMode::Fixed(0), HedgeMode::Fixed(20)] {
                let case = format!("{follower:?} with {hedge:?}");
                let served = Follower::Answers(usize::MAX);
                let mut lane = lane(200, hedge, &[follower, served])?;
                let answered = u64::from(follower == Follower::Answers(1));
                for (round, seq) in std::mem::take(&mut lane.first).into_iter().zip(1..) {
                    let expected = (seq <= answered).then(|| (FOLLOWER.to_string(), seq));
                    assert_eq!(soon(&case, round).await??, expected, "{case}, round {seq}");
                }
                // One dial failed all of them. A replay or a dial for each
                // round would hold up a new ensemble for a limit every time.
                assert_eq!(lane.dials.count.load(Ordering::SeqCst), 1, "{case}");
                let next = submit(&lane.jobs, 4..=4).pop().unwrap();
                let confirmed = Some((FOLLOWER.to_string(), 4));
                assert_eq!(soon(&case, next).await??, confirmed, "{case}");
                assert_eq!(lane.dials.count.load(Ordering::SeqCst), 2, "{case}");
                drop(lane.jobs);
                soon(&case, lane.task).await??;
            }
        }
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
            let lane = lane(3_600_000, HedgeMode::Fixed(0), &[follower])?;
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
        let lane = lane(3_600_000, HedgeMode::Fixed(0), &[Follower::NeverUpgrades])?;
        let dialed = async {
            while lane.dials.count.load(Ordering::SeqCst) == 0 {
                crate::asyncrt::sleep(Duration::from_millis(1)).await;
            }
        };
        soon("the dial", dialed).await?;
        let verdict = |now| {
            let members = [FOLLOWER.to_string()];
            let mut health = lane.health.lock().unwrap();
            health.verdict(&lane.policy, FOLLOWER, &members, now)
        };
        assert_eq!(verdict(mono_ms()), Verdict::Healthy);
        let backstop = mono_ms() + lane.policy.backstop_ms;
        assert_eq!(verdict(backstop), Verdict::Evict);
        lane.stop.request_stop();
        soon("the lane", lane.task).await??;
        Ok(())
    })
    .await
}
