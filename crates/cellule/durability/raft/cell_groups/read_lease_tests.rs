// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A reopened voter cannot lend its vote to a new leader inside a lease it may
//! have acknowledged before it opened. A genesis voter and a leadership
//! transfer are not delayed. The same voter shows where its messages leave.
use crate::{
    asyncrt::ExecutionDomain,
    raft::{
        catalog::{Catalog, CatalogOptions, InitialMember, NamespaceConfig},
        cell_groups::{
            CellGroupBirth, CellGroupBirthSpec, CellGroupEffect, CellGroupRuntime,
            CellGroupRuntimeEvent, CellGroupRuntimeEvents, DirectoryLimits, ManifestPageStore,
            ManifestTree, PeerSender, PreparedGroupManifest, RangeDirectory,
        },
        completion::RuntimeError,
        options::{LogOpenMode, RaftRuntimeOptions, ReplicaLogOptions},
        storage::ReplicaLog,
    },
};
use ::raft::prelude::{Message, MessageType};
use anyhow::Context as _;
use cellule_logic::{
    cell_group::{CellRange, GroupHistory, GroupRoute, RouteEpoch},
    consensus::{
        ClusterId, DiskLineage, GroupId, IncarnationId, MemberId, NamespaceId, NodeId,
        ProcessGeneration, ProposalId,
    },
};
use cellule_ltx::DirectFileSystem;
use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

const TICK_MS: u64 = 200;

// The quiet period is one election timeout less two scheduled ticks.
const QUIET_MS: u64 = (super::ELECTION_TICKS - 2) * TICK_MS;

async fn birth(domain: &ExecutionDomain) -> anyhow::Result<(RangeDirectory, CellGroupBirth)> {
    let route = GroupRoute {
        history: GroupHistory {
            cluster: ClusterId::new([1; 16])?,
            namespace: NamespaceId::new([2; 16])?,
            group: GroupId::new([3; 16])?,
            incarnation: IncarnationId::new([4; 16])?,
        },
        range: CellRange::all(),
        epoch: RouteEpoch::new(1)?,
        birth_digest: [5; 32],
        schema_digest: [6; 32],
    };
    let catalog = Catalog::new(
        Arc::new(object_store::memory::InMemory::new()),
        CatalogOptions::default(),
    )?;
    let namespace = domain
        .run(catalog.open_namespace(NamespaceConfig::new(
            route.history.cluster,
            route.history.namespace,
            cellule_logic::NamespaceMode::Raft,
            route.schema_digest,
        )))
        .await??;
    let directory = RangeDirectory::new(namespace, DirectoryLimits::default())?;
    let request = directory.prepare_group_birth(CellGroupBirthSpec {
        history: route.history,
        range: route.range,
        epoch: route.epoch,
        creation: ProposalId::new([16; 16])?,
        voters: (1..=3u8)
            .map(|id| -> anyhow::Result<_> {
                Ok(InitialMember {
                    member: MemberId::new(u64::from(id))?,
                    node: NodeId::new([id + 10; 16])?,
                })
            })
            .collect::<anyhow::Result<_>>()?,
        learners: vec![],
    })?;
    domain
        .run(directory.reserve_group_birth(&request))
        .await??;
    let initialize =
        directory.prepare_initialization(ProposalId::new([17; 16])?, &[request.route().clone()])?;
    domain.run(directory.publish(&initialize)).await??;
    let birth = domain
        .run(directory.materialize_group_birth(&request))
        .await??;
    Ok((directory, birth))
}

/// Attach member 1 from its durable state. Nothing beyond genesis is applied.
/// The owner starts its quiet period between the two returned clock samples.
async fn open(
    domain: &ExecutionDomain,
    directory: &RangeDirectory,
    birth: &CellGroupBirth,
    log: &ReplicaLog,
    pages: PathBuf,
) -> anyhow::Result<(CellGroupRuntime, CellGroupRuntimeEvents, (u64, u64))> {
    let permit = domain
        .run(directory.bootstrap_group_member(birth, log))
        .await??;
    let group = permit.group().clone();
    let genesis: PreparedGroupManifest = domain
        .blocking(move || -> anyhow::Result<_> {
            let mut pages =
                ManifestPageStore::open(&pages, Arc::new(DirectFileSystem), 128, 1024 * 1024, 16)?;
            let marker = group.group_manifest()?.context("genesis marker")?;
            let tree = ManifestTree::new(marker.route().clone(), Default::default())?;
            Ok(tree.prepare_complete(
                &group,
                &mut pages,
                marker.root(),
                marker.position(),
                marker.membership_revision(),
                |_| unreachable!("empty genesis"),
            )?)
        })?
        .await??;
    let (runtime, events) = CellGroupRuntime::start(
        log.clone(),
        RaftRuntimeOptions {
            tick_interval_ms: Some(TICK_MS),
            election_seed: Some([23; 32]),
            lease_reads: true,
            ..Default::default()
        },
    )
    .await?;
    let opened = log.domain().mono_ms()?;
    runtime.attach(permit, genesis).await?;
    let attached = log.domain().mono_ms()?;
    Ok((runtime, events, (opened, attached)))
}

fn vote(from: u64, term: u64, kind: MessageType, transfer: bool) -> Message {
    let mut message = Message::default();
    message.set_msg_type(kind);
    message.from = from;
    message.to = 1;
    message.term = term;
    // Genesis is index 1 at term 1 on every member.
    message.log_term = 1;
    message.index = 1;
    if transfer {
        message.context = ::raft::CAMPAIGN_TRANSFER.to_vec().into();
    }
    message
}

/// The first answer to `from`, and when it was observed.
async fn answer(
    domain: &ExecutionDomain,
    log: &ReplicaLog,
    events: &mut CellGroupRuntimeEvents,
    from: u64,
    wait: Duration,
) -> anyhow::Result<Option<(Message, u64)>> {
    let deadline = log
        .domain()
        .mono_ms()?
        .saturating_add(wait.as_millis() as u64);
    loop {
        let now = log.domain().mono_ms()?;
        let Some(remaining) = deadline.checked_sub(now).filter(|left| *left > 0) else {
            return Ok(None);
        };
        let Ok(event) = domain
            .run(crate::asyncrt::timeout(
                Duration::from_millis(remaining),
                events.recv(),
            ))
            .await?
        else {
            return Ok(None);
        };
        let event = event.context("runtime events closed")?;
        if let Ok(CellGroupEffect::Message(message)) = event.effect() {
            if message.to == from
                && matches!(
                    message.get_msg_type(),
                    MessageType::MsgRequestVoteResponse | MessageType::MsgRequestPreVoteResponse
                )
            {
                return Ok(Some((message.clone(), log.domain().mono_ms()?)));
            }
        }
    }
}

async fn log(domain: &ExecutionDomain, root: &std::path::Path) -> anyhow::Result<ReplicaLog> {
    Ok(domain
        .run(ReplicaLog::open(
            ReplicaLogOptions::new(
                root.join("log"),
                NodeId::new([11; 16])?,
                DiskLineage::new([12; 16])?,
                ProcessGeneration::new([13; 16])?,
                LogOpenMode::Create,
            ),
            Arc::new(DirectFileSystem),
        ))
        .await??)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lease_reads_require_the_runtime_clock() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = log(&domain, root.path()).await?;
    assert!(matches!(
        CellGroupRuntime::start(
            log.clone(),
            RaftRuntimeOptions {
                tick_interval_ms: None,
                lease_reads: true,
                ..Default::default()
            },
        )
        .await,
        Err(RuntimeError::Invalid(_))
    ));
    let (runtime, events) = CellGroupRuntime::start(
        log.clone(),
        RaftRuntimeOptions {
            lease_reads: true,
            ..Default::default()
        },
    )
    .await?;
    // A manual tick would let elections outrun the lease's tick bound.
    assert!(matches!(
        runtime.tick().await,
        Err(RuntimeError::Invalid(_))
    ));
    runtime.close().await?;
    drop(events);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reopened_voter_refuses_votes_until_its_quiet_period_ends() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = log(&domain, root.path()).await?;
    let (directory, birth) = birth(&domain).await?;
    let history = birth.route().history;

    // Genesis has acknowledged no leader, so it votes at once.
    let (runtime, mut events, _) = open(
        &domain,
        &directory,
        &birth,
        &log,
        root.path().join("pages-0"),
    )
    .await?;
    runtime
        .step(history, vote(2, 2, MessageType::MsgRequestVote, false))
        .await?;
    let (granted, _) = answer(&domain, &log, &mut events, 2, Duration::from_secs(10))
        .await?
        .context("genesis vote")?;
    assert_eq!(granted.get_msg_type(), MessageType::MsgRequestVoteResponse);
    assert!(!granted.reject, "genesis voter refused an ordinary vote");
    runtime.close().await?;
    drop(events);

    // Durable term 2 may include a heartbeat acknowledged for a leader lease.
    let (runtime, mut events, (opened, attached)) = open(
        &domain,
        &directory,
        &birth,
        &log,
        root.path().join("pages-1"),
    )
    .await?;
    // The quiet period ends no earlier than `quiet_from` and no later than
    // `quiet_until`.
    let quiet_from = opened + QUIET_MS;
    let quiet_until = attached + QUIET_MS;
    let campaign = runtime.campaign(history).await;
    if log.domain().mono_ms()? < quiet_from {
        assert!(
            matches!(campaign, Err(RuntimeError::NotReady)),
            "quiet voter started an explicit campaign: {campaign:?}"
        );
    }
    runtime
        .step(history, vote(3, 3, MessageType::MsgRequestPreVote, false))
        .await?;
    runtime
        .step(history, vote(3, 3, MessageType::MsgRequestVote, false))
        .await?;
    // The vote is dropped when it is stepped, not delayed until later.
    if let Some((message, at)) =
        answer(&domain, &log, &mut events, 3, Duration::from_secs(1)).await?
    {
        // Only a vote this actor turned to after the quiet period may answer.
        assert!(
            at >= quiet_from,
            "quiet voter answered {:?} after {} ms",
            message.get_msg_type(),
            at - opened
        );
    }

    // A transfer is the only forced campaign. Its old leader stopped lease
    // reads before it sent the transfer.
    runtime
        .step(history, vote(2, 4, MessageType::MsgRequestVote, true))
        .await?;
    let (forced, _) = answer(&domain, &log, &mut events, 2, Duration::from_secs(10))
        .await?
        .context("transfer vote")?;
    assert_eq!(forced.get_msg_type(), MessageType::MsgRequestVoteResponse);
    assert!(!forced.reject, "quiet voter refused a leadership transfer");

    // After one quiet period an ordinary vote is answered again.
    let now = log.domain().mono_ms()?;
    if now < quiet_until {
        // A sleep reads the domain clock when it is created.
        domain
            .run(async move {
                crate::asyncrt::sleep(Duration::from_millis(quiet_until - now)).await
            })
            .await?;
    }
    runtime
        .step(history, vote(3, 5, MessageType::MsgRequestVote, false))
        .await?;
    let (later, at) = answer(&domain, &log, &mut events, 3, Duration::from_secs(10))
        .await?
        .context("vote after the quiet period")?;
    assert_eq!(later.get_msg_type(), MessageType::MsgRequestVoteResponse);
    assert!(!later.reject && at >= quiet_from);
    runtime.close().await?;
    Ok(())
}

/// Takes a message until it is full, and leaves the later ones to the events.
#[derive(Default)]
struct Peers {
    taken: Mutex<Vec<Message>>,
    full: AtomicBool,
}

impl PeerSender for Arc<Peers> {
    fn send(&self, event: &CellGroupRuntimeEvent) -> bool {
        let Ok(CellGroupEffect::Message(message)) = event.effect() else {
            return false;
        };
        let full = self.full.load(Ordering::Acquire);
        if !full {
            self.taken.lock().unwrap().push(message.clone());
        }
        !full
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_leaves_through_the_peer_sender_or_the_events() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = log(&domain, root.path()).await?;
    let (directory, birth) = birth(&domain).await?;
    let history = birth.route().history;
    let (runtime, mut events, _) =
        open(&domain, &directory, &birth, &log, root.path().join("pages")).await?;
    let peers = Arc::new(Peers::default());
    runtime.send_through(Box::new(peers.clone()))?;
    assert!(matches!(
        runtime.send_through(Box::new(peers.clone())),
        Err(RuntimeError::AlreadyAttached)
    ));

    let granted = |message: &Message| {
        message.get_msg_type() == MessageType::MsgRequestVoteResponse && !message.reject
    };
    runtime
        .step(history, vote(2, 2, MessageType::MsgRequestVote, false))
        .await?;
    let deadline = log.domain().mono_ms()? + 10_000;
    while !peers.taken.lock().unwrap().iter().any(granted) {
        assert!(log.domain().mono_ms()? < deadline, "no vote was sent");
        domain
            .run(async { crate::asyncrt::sleep(Duration::from_millis(1)).await })
            .await?;
    }

    // The events are in order, so a second copy of the first vote would come
    // before the vote that the sender leaves to them.
    peers.full.store(true, Ordering::Release);
    runtime
        .step(history, vote(3, 3, MessageType::MsgRequestVote, false))
        .await?;
    loop {
        let event = domain
            .run(crate::asyncrt::timeout(
                Duration::from_secs(10),
                events.recv(),
            ))
            .await??
            .context("runtime events closed")?;
        if let Ok(CellGroupEffect::Message(message)) = event.effect() {
            if granted(message) {
                assert_eq!(message.to, 3, "a vote left twice");
                break;
            }
        }
    }
    let taken = std::mem::take(&mut *peers.taken.lock().unwrap());
    let voted: Vec<_> = taken.iter().filter(|m| granted(m)).map(|m| m.to).collect();
    assert_eq!(voted, [2]);
    runtime.close().await?;
    Ok(())
}
