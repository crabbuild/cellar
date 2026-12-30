// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Exercise mechanical snapshot completion at its owning runtime boundary.
//! Physical group transport accepts only complete, verified checkpoints.
#![allow(clippy::disallowed_methods)]
use super::*;
use crate::asyncrt::ExecutionDomain;
use crate::raft::cache::DurableApply;
use crate::raft::options::{LogOpenMode, ReplicaLogOptions};
use crate::raft::storage::GroupBootstrap;
use anyhow::{bail, ensure, Result};
use cellule_logic::consensus::*;
use cellule_ltx::DirectFileSystem;
use raft::{
    prelude::{Entry, MessageType},
    Storage,
};
use std::{path::Path, time::Duration};

fn scope(id: u8) -> GroupScope {
    GroupScope {
        cluster: ClusterId::new([1; 16]).unwrap(),
        namespace: NamespaceId::new([2; 16]).unwrap(),
        cell: format!("Counter:{id}"),
        group: GroupId::new([id; 16]).unwrap(),
        incarnation: IncarnationId::new([3; 16]).unwrap(),
    }
}

fn identity(scope: &GroupScope, member: usize) -> ReplicaIdentity {
    ReplicaIdentity {
        scope: scope.clone(),
        member: MemberId::new(member as u64).unwrap(),
        node: NodeId::new([member as u8; 16]).unwrap(),
        disk: DiskLineage::new([100 + member as u8; 16]).unwrap(),
        process: ProcessGeneration::new([9; 16]).unwrap(),
    }
}

fn heartbeat() -> Message {
    let mut m = Message {
        from: 1,
        to: 2,
        term: 1,
        ..Default::default()
    };
    m.set_msg_type(MessageType::MsgHeartbeat);
    m
}

fn append(bytes: usize) -> Message {
    let mut m = heartbeat();
    m.set_msg_type(MessageType::MsgAppend);
    m.index = 1;
    m.log_term = 1;
    let entry = Entry {
        index: 2,
        term: 1,
        data: vec![9; bytes].into(),
        ..Default::default()
    };
    m.entries.push(entry);
    m
}

struct Host {
    pub domain: ExecutionDomain,
    pub log: ReplicaLog,
    pub runtime: RaftRuntime,
    pub events: Option<RuntimeEvents>,
}

impl Host {
    async fn new(path: &Path, member: usize, scopes: &[GroupScope]) -> Result<Self> {
        std::fs::create_dir_all(path)?;
        let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
        let replica = identity(&scope(10), member);
        let log = domain
            .run(ReplicaLog::open(
                ReplicaLogOptions::new(
                    path.join("log"),
                    replica.node,
                    replica.disk,
                    replica.process,
                    LogOpenMode::Create,
                ),
                Arc::new(DirectFileSystem),
            ))
            .await??;
        for scope in scopes {
            log.create_group(GroupBootstrap {
                scope: scope.clone(),
                member: replica.member,
                birth_digest: [4; 32],
                voters: (1..=3).map(|id| MemberId::new(id).unwrap()).collect(),
                learners: Vec::new(),
            })
            .await?;
        }
        let (runtime, events) = RaftRuntime::start(
            log.clone(),
            RaftRuntimeOptions {
                tick_interval_ms: None,
                election_seed: Some([member as u8; 32]),
                ..Default::default()
            },
        )
        .await?;
        Ok(Self {
            domain,
            log,
            runtime,
            events: Some(events),
        })
    }

    async fn close(self) -> Result<()> {
        self.runtime.close().await?;
        self.log.close().await?;
        self.domain.shutdown().await;
        Ok(())
    }
}

/// This deliberately withholds a mechanical snapshot completion. It tests
/// admission scheduling and durable engine ordering.
async fn hold_snapshot(source: &Host, target: &mut Host, group: u8) -> Result<ApplyTicket> {
    let mut message = heartbeat();
    message.from = source.log.group(&scope(group))?.identity().member.get();
    message.to = target.log.group(&scope(group))?.identity().member.get();
    message.term = 2;
    message.set_msg_type(MessageType::MsgSnapshot);
    let snapshot = message.mut_snapshot();
    snapshot.mut_metadata().index = 5;
    snapshot.mut_metadata().term = 2;
    snapshot.mut_metadata().mut_conf_state().voters = vec![1, 2, 3];
    snapshot.data = b"held mechanical snapshot".to_vec().into();
    tokio::time::timeout(
        Duration::from_secs(2),
        target.runtime.admit_step(&scope(group), message),
    )
    .await??;
    tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(event) = target.events.as_mut().unwrap().recv().await {
            match event.kind {
                RuntimeEventKind::Snapshot { ticket, .. } => return Ok(ticket),
                RuntimeEventKind::Message { .. } | RuntimeEventKind::SnapshotInstalled { .. } => {
                    bail!("dependent response preceded the withheld snapshot install")
                }
                RuntimeEventKind::Failed { error, .. } => bail!("snapshot failed: {error}"),
                _ => (),
            }
        }
        bail!("snapshot event stream closed")
    })
    .await?
}

async fn wait_durable_term(target: &Host, group: u8, term: u64) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if target
                .log
                .group(&scope(group))?
                .initial_state()?
                .hard_state
                .term
                == term
            {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::task::yield_now().await;
        }
    })
    .await?
}

async fn snapshot_hosts(root: &std::path::Path) -> Result<(Host, Host)> {
    let groups = [scope(10), scope(11)];
    let a = Host::new(&root.join("a"), 1, &groups).await?;
    let b = Host::new(&root.join("b"), 2, &groups).await?;
    Ok((a, b))
}

async fn pending_snapshot_isolation(payload_bytes: Option<usize>) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (a, mut b) = snapshot_hosts(dir.path()).await?;
    let ticket = hold_snapshot(&a, &mut b, 10).await?;
    let mut accepted = 0;
    for _ in 0..40 {
        let mut message = payload_bytes.map_or_else(heartbeat, append);
        message.term = 2;
        match tokio::time::timeout(
            Duration::from_secs(2),
            b.runtime.admit_step(&scope(10), message),
        )
        .await?
        {
            Ok(()) => accepted += 1,
            Err(RuntimeError::Overloaded) => break,
            Err(error) => return Err(error.into()),
        }
    }
    assert_eq!(accepted, if payload_bytes.is_some() { 9 } else { 32 });
    // Exercise the same node admission after a stalled group's heartbeat
    // (or after its bounded data queue fills). Admission must not await
    // that group's physical producer, even when its per-group budget is full.
    let mut message = heartbeat();
    message.term = 3;
    tokio::time::timeout(
        Duration::from_secs(2),
        b.runtime.admit_step(&scope(11), message),
    )
    .await??;
    wait_durable_term(&b, 11, 3).await?;
    let waiting = b.log.group(&scope(10))?;
    assert_eq!(waiting.snapshot(0, 2)?.get_metadata().index, 1);
    assert_eq!(waiting.initial_state()?.hard_state.commit, 1);
    assert_eq!(waiting.applied()?.position.index.get(), 1);
    while let Ok(event) = b.events.as_mut().unwrap().try_recv() {
        match event.kind {
            RuntimeEventKind::Message { replica, .. } if replica.scope == scope(10) => {
                bail!("frame admission released a snapshot-dependent response")
            }
            RuntimeEventKind::SnapshotInstalled { .. } => bail!("snapshot installed without bytes"),
            RuntimeEventKind::Failed { error, .. } => bail!("runtime failed: {error}"),
            _ => (),
        }
    }
    b.runtime
        .complete_snapshot(SnapshotCompletion {
            ticket: ticket.clone(),
            applied: DurableApply {
                position: ticket.position(),
                image: None,
            },
            reference: None,
        })
        .await?;
    tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(event) = b.events.as_mut().unwrap().recv().await {
            match event.kind {
                RuntimeEventKind::SnapshotInstalled {
                    ticket: installed, ..
                } => {
                    ensure!(installed == ticket);
                    return Ok(());
                }
                RuntimeEventKind::Failed { error, .. } => bail!("runtime failed: {error}"),
                _ => (),
            }
        }
        bail!("snapshot installation stream closed")
    })
    .await??;
    // Running the queued messages must refund both reservations. A higher-term
    // heartbeat is eventually admitted and its Raft persistence completes.
    let mut message = heartbeat();
    message.term = 4;
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match b.runtime.admit_step(&scope(10), message.clone()).await {
                Ok(()) => return Ok::<_, anyhow::Error>(()),
                Err(RuntimeError::Overloaded) => tokio::task::yield_now().await,
                Err(error) => return Err(error.into()),
            }
        }
    })
    .await??;
    wait_durable_term(&b, 10, 4).await?;
    assert_eq!(waiting.snapshot(0, 2)?.get_metadata().index, 5);
    a.close().await?;
    b.close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn control_progress_while_snapshot_pending() -> Result<()> {
    pending_snapshot_isolation(None).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inbound_byte_budget_survives_admission() -> Result<()> {
    pending_snapshot_isolation(Some(2 * 1024 * 1024)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inbound_snapshot_shutdown_preserves_durable_prefix() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (a, mut b) = snapshot_hosts(dir.path()).await?;
    let before = b.log.group(&scope(10))?.initial_state()?.hard_state;
    let ticket = hold_snapshot(&a, &mut b, 10).await?;
    for _ in 0..32 {
        let mut message = heartbeat();
        message.term = 2;
        b.runtime.admit_step(&scope(10), message).await?;
    }
    tokio::time::timeout(Duration::from_secs(2), a.close()).await??;
    tokio::time::timeout(Duration::from_secs(2), b.close()).await??;
    drop(ticket);
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let replica = identity(&scope(10), 2);
    let log = domain
        .run(ReplicaLog::open(
            ReplicaLogOptions::new(
                dir.path().join("b/log"),
                replica.node,
                replica.disk,
                ProcessGeneration::new([10; 16])?,
                LogOpenMode::Resume,
            ),
            std::sync::Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await??;
    let group = log.group(&scope(10))?;
    assert_eq!(group.initial_state()?.hard_state, before);
    assert_eq!(group.applied()?.position.index.get(), 1);
    assert_eq!(group.snapshot(0, 2)?.get_metadata().index, 1);
    drop(group);
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshot_completion_has_reserved_admission() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let groups = (10..18).map(scope).collect::<Vec<_>>();
    let a = Host::new(&dir.path().join("a"), 1, &groups).await?;
    let mut b = Host::new(&dir.path().join("b"), 2, &groups).await?;
    let mut tickets = Vec::new();
    for group in 10..18 {
        tickets.push(hold_snapshot(&a, &mut b, group).await?);
        for _ in 0..32 {
            let mut message = heartbeat();
            message.term = 2;
            b.runtime.admit_step(&scope(group), message).await?;
        }
    }
    assert_eq!(
        b.runtime.status(&scope(10)).await,
        Err(RuntimeError::Overloaded),
        "the ordinary node request budget must actually be full"
    );
    let ticket = tickets.remove(0);
    b.runtime
        .complete_snapshot(SnapshotCompletion {
            ticket: ticket.clone(),
            applied: DurableApply {
                position: ticket.position(),
                image: None,
            },
            reference: None,
        })
        .await?;
    tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(event) = b.events.as_mut().unwrap().recv().await {
            match event.kind {
                RuntimeEventKind::SnapshotInstalled {
                    ticket: installed, ..
                } => {
                    ensure!(installed == ticket);
                    return Ok(());
                }
                RuntimeEventKind::Failed { error, .. } => bail!("runtime failed: {error}"),
                _ => (),
            }
        }
        bail!("snapshot installation stream closed")
    })
    .await??;
    let mut message = heartbeat();
    message.term = 3;
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match b.runtime.admit_step(&scope(10), message.clone()).await {
                Ok(()) => return Ok::<_, anyhow::Error>(()),
                Err(RuntimeError::Overloaded) => tokio::task::yield_now().await,
                Err(error) => return Err(error.into()),
            }
        }
    })
    .await??;
    wait_durable_term(&b, 10, 3).await?;
    tokio::time::timeout(Duration::from_secs(2), a.close()).await??;
    tokio::time::timeout(Duration::from_secs(2), b.close()).await??;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sender_hints_do_not_block_other_groups() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut a, mut b) = snapshot_hosts(dir.path()).await?;
    let _left = hold_snapshot(&b, &mut a, 10).await?;
    // Even with both installs pending, feedback must have reserved admission.
    let _right = hold_snapshot(&a, &mut b, 10).await?;
    tokio::time::timeout(Duration::from_secs(2), async {
        a.runtime.admit_snapshot_status(&scope(10), 2, true).await?;
        a.runtime.admit_unreachable(&scope(10), 2).await
    })
    .await??;
    let mut message = heartbeat();
    message.term = 3;
    tokio::time::timeout(
        Duration::from_secs(2),
        b.runtime.admit_step(&scope(11), message),
    )
    .await??;
    wait_durable_term(&b, 11, 3).await?;
    assert_eq!(a.log.group(&scope(10))?.applied()?.position.index.get(), 1);
    assert_eq!(b.log.group(&scope(10))?.applied()?.position.index.get(), 1);
    tokio::time::timeout(Duration::from_secs(2), a.close()).await??;
    tokio::time::timeout(Duration::from_secs(2), b.close()).await??;
    Ok(())
}
