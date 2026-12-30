// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! When a group's shared state may issue a command's authority.

use super::super::*;
use crate::asyncrt::ExecutionDomain;
use crate::raft::cache::Leadership;
use crate::raft::options::{LogOpenMode, ReplicaLogOptions};
use crate::raft::storage::{CellGroupBootstrap, ReplicaLog};
use anyhow::Context as _;
use cellule_logic::{cell_group::*, consensus::*};
use cellule_ltx::DirectFileSystem;
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

#[test]
fn the_owner_counts_a_fence_before_it_withdraws_it() {
    let leadership = Leadership::default();
    assert!(leadership.current().is_none());
    let fence = Arc::new(AtomicU64::new(0));
    leadership.publish(&fence);
    leadership.set_caught_up(true);
    assert!(leadership.current().is_none(), "a follower's fence");
    assert_eq!(Arc::strong_count(&fence), 1);

    fence.store(7, Ordering::Release);
    leadership.set_caught_up(false);
    assert!(leadership.current().is_none(), "an apply is outstanding");
    leadership.set_caught_up(true);
    let (held, term) = leadership.current().unwrap();
    assert!(Arc::ptr_eq(&held, &fence));
    assert_eq!(term, Term::new(7));
    assert!(!leadership.withdraw(&fence), "an authority pins it");
    assert!(leadership.current().is_some());
    drop(held);
    assert!(leadership.withdraw(&fence));
    assert!(leadership.current().is_none());

    leadership.publish(&fence);
    assert!(leadership.current().is_some());
    drop(fence);
    assert!(leadership.current().is_none(), "its owner is gone");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_state_issues_what_the_worker_would() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let log = domain
        .run(ReplicaLog::open(
            ReplicaLogOptions::new(
                directory.path().join("log"),
                NodeId::new([21; 16])?,
                DiskLineage::new([22; 16])?,
                ProcessGeneration::new([23; 16])?,
                LogOpenMode::Create,
            ),
            Arc::new(DirectFileSystem),
        ))
        .await??;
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
    let group = log
        .create_cell_group(CellGroupBootstrap {
            route: route.clone(),
            member: MemberId::new(1)?,
            voters: vec![MemberId::new(1)?],
            learners: vec![],
        })
        .await?;
    domain
        .blocking(move || -> anyhow::Result<()> {
            let cell = CellHistory {
                cluster: route.history.cluster,
                namespace: route.history.namespace,
                cell: CellId::new("written")?,
                incarnation: route.history.incarnation,
            };
            let proposal = ProposalId::new([7; 16])?;
            let at = LogPosition {
                index: LogIndex::new(2),
                term: Term::new(2),
            };
            let image = CellImage {
                epoch: 1,
                txid: 0,
                checksum: 0,
                commitment: CellImageCommitment::Materialized(Sha256::digest([]).into()),
            };
            let leaf = CellManifestLeaf {
                enrollment: EnrollmentRecord::new(
                    cell.clone(),
                    proposal,
                    route.schema_digest,
                    image,
                )?,
                version: CellVersion {
                    history: cell.clone(),
                    sequence: MutationSequence::new(1)?,
                    image,
                },
                geometry: CellImageGeometry {
                    length: 0,
                    page_size: 512,
                },
                last_mutation: at,
                witness: CommitWitness {
                    group: route.history,
                    position: at,
                    proposal,
                },
                effects: Default::default(),
            };
            let mut pages = ManifestPageStore::open(
                &directory.path().join("pages"),
                Arc::new(DirectFileSystem),
                128,
                1024 * 1024,
                16,
            )?;
            let tree = ManifestTree::new(route.clone(), Default::default())?;
            let root = tree.update(&mut pages, ManifestRoot::default(), leaf.clone(), None)?;
            let applied = tree
                .prepare_complete(&group, &mut pages, root, at, 1, |_| Ok(CellImagePin::Empty))?;
            {
                let mut cache = group.cache.write().unwrap();
                cache.group_manifest = Some(applied.marker().clone());
                cache.manifest_pins = Some(applied.images.clone());
                cache.hard_state.term = 2;
            }
            let observe = |cell: &CellHistory| CellExecutionAuthority::observe(group.clone(), cell);

            assert!(observe(&cell).is_none(), "no owner");
            let fence = Arc::new(AtomicU64::new(0));
            group.leadership.publish(&fence);
            group.leadership.set_caught_up(true);
            assert!(observe(&cell).is_none(), "a follower");
            fence.store(3, Ordering::Release);
            assert!(observe(&cell).is_none(), "nothing applied in its term");

            fence.store(2, Ordering::Release);
            let authority = observe(&cell).context("the leader's applied cell")?;
            let issued = CellExecutionAuthority::new(
                group.clone(),
                &applied,
                &cell,
                Term::new(2),
                fence.clone(),
            )?;
            assert_eq!(authority.term(), issued.term());
            assert_eq!(authority.route(), issued.route());
            assert_eq!(authority.cell(), &leaf);
            assert!(authority
                .activation_fence()
                .same_image(&issued.activation_fence()));
            for other in [
                CellHistory {
                    cell: CellId::new("unknown")?,
                    ..cell.clone()
                },
                CellHistory {
                    incarnation: IncarnationId::new([9; 16])?,
                    ..cell.clone()
                },
            ] {
                assert!(observe(&other).is_none());
            }

            group.leadership.set_caught_up(false);
            assert!(observe(&cell).is_none(), "a committed entry is not applied");
            group.leadership.set_caught_up(true);

            // The owner sees it like one that its worker issued.
            drop(issued);
            assert!(!group.leadership.withdraw(&fence));
            drop(authority);
            assert!(group.leadership.withdraw(&fence));
            assert!(observe(&cell).is_none(), "withdrawn");
            group.leadership.publish(&fence);

            group.cache.write().unwrap().hard_state.term = 3;
            assert!(observe(&cell).is_none(), "a later term is durable");
            group.cache.write().unwrap().hard_state.term = 2;
            let authority = observe(&cell).context("the leader's applied cell")?;
            fence.store(0, Ordering::Release);
            assert!(authority.check().is_err());
            assert!(observe(&cell).is_none(), "fenced");
            Ok(())
        })?
        .await??;
    log.close().await?;
    domain.shutdown().await;
    Ok(())
}
