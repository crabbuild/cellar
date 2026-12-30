//! CAS behavior uses real conditional in-memory writes with lost-response faults.
//! This qualifies the catalog adapter, not the future fleet operating envelope.
#[path = "support/raft_catalog_fault.rs"]
pub mod fault;
#[path = "support/cell_group_rustfs.rs"]
pub mod rustfs;
#[path = "support/raft_service_registration.rs"]
mod service_registration;

use anyhow::{ensure, Result};
use cellule::bucket::{Bucket, StorageBackend};
use cellule::raft::hosting::FleetReplicaSeparation;
use cellule::raft::verification::*;
use cellule::sdk::ExecutionDomain;
use cellule_logic::consensus::{ClusterId, IncarnationId};
use futures_util::TryStreamExt;
use object_store::{list::*, path::Path, ObjectStore};
use std::{
    collections::BTreeMap,
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

const TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug)]
struct NoListing;

#[async_trait::async_trait]
impl PaginatedListStore for NoListing {
    async fn list_paginated(
        &self,
        _: Option<&str>,
        _: PaginatedListOptions,
    ) -> object_store::Result<PaginatedListResult> {
        Err(object_store::Error::NotSupported {
            source: "fleet catalog must never list".into(),
        })
    }
}

struct Fixture {
    domain: ExecutionDomain,
    bucket: Bucket,
    store: Arc<fault::Store>,
    catalog: FleetCatalog,
}

impl Fixture {
    async fn new() -> Result<Self> {
        Self::with_store(fault::Store::default()).await
    }

    async fn with_store(source: fault::Store) -> Result<Self> {
        let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
        let store = Arc::new(source);
        let bucket = Bucket::from_clients(
            store.clone(),
            store.clone(),
            Arc::new(NoListing),
            StorageBackend::S3,
            "fleet-test".into(),
            "tenant/".into(),
        )?;
        let catalog = Self::catalog(&domain, bucket.clone())?;
        catalog.initialize(TIMEOUT).await?;
        Ok(Self {
            domain,
            bucket,
            store,
            catalog,
        })
    }

    fn catalog(domain: &ExecutionDomain, bucket: Bucket) -> Result<FleetCatalog> {
        Ok(FleetCatalog::new(
            domain,
            bucket,
            ClusterId::new([1; 16])?,
            IncarnationId::new([2; 16])?,
            "coordination/",
        )?)
    }

    fn key(tail: &str) -> String {
        format!(
            "tenant/coordination/raft/{}/fleet/{tail}",
            hex::encode([1; 16])
        )
    }

    async fn close(self) {
        self.domain.shutdown().await;
    }
}

fn mutation(id: u8, revision: u64, key: &str, value: &[u8]) -> FleetMutation {
    FleetMutation {
        id: [id; 16],
        operation: [100; 16],
        expected_revision: revision,
        principal: "operator-test".into(),
        changes: vec![FleetChange {
            table: FleetTable::Operations,
            key: key.into(),
            value: Some(value.into()),
        }],
    }
}

#[tokio::test]
async fn reservation_and_promotion_reconcile_lost_root_responses() -> Result<()> {
    use cellule::raft::hosting::{FleetNodeSpec, FleetNodeState, FleetRequestIdentity};
    use cellule_logic::consensus::{DiskLineage, EngineInstanceId, NodeId};

    let f = Fixture::new().await?;
    let reader = Fixture::catalog(&f.domain, f.bucket.clone())?;
    let initial = f.catalog.read(TIMEOUT).await?;
    let spec = FleetNodeSpec {
        node: NodeId::new([5; 16])?,
        disk: DiskLineage::new([6; 16])?,
        physical_host: IncarnationId::new([7; 16])?,
        label: "reserve-test".into(),
        server_name: "reserve.test".into(),
        capability_digest: [8; 32],
        storage_instance: Some(EngineInstanceId::new([9; 16])?),
    };
    let reserve = FleetRequestIdentity {
        id: [10; 16],
        operation: [11; 16],
        expected_revision: initial.revision(),
        principal: "provisioner".into(),
    };
    // The partition and claim pages exist, but the publishing write failed.
    f.store.fail_head_before.store(true, Ordering::Release);
    ensure!(f
        .catalog
        .reserve_node(&initial, &reserve, &spec, TIMEOUT)
        .await
        .is_err());
    let cold = reader.read(TIMEOUT).await?;
    ensure!(cold.revision() == initial.revision() && cold.node_reservation_count() == 0);
    ensure!(reader
        .node_reservation(&cold, spec.node, TIMEOUT)
        .await?
        .is_none());

    f.store
        .fail_head_confirmation
        .store(true, Ordering::Release);
    ensure!(f
        .catalog
        .reserve_node(&initial, &reserve, &spec, TIMEOUT)
        .await
        .is_err());
    let staged = reader.read(TIMEOUT).await?;
    ensure!(staged.node_reservation_count() == 1);
    let pending = reader
        .node_reservation(&staged, spec.node, TIMEOUT)
        .await?
        .unwrap();
    ensure!(pending.id == reserve.id);
    ensure!(reader
        .authorize_host(&staged, spec.node, TIMEOUT)
        .await
        .is_err());
    let admit = FleetRequestIdentity {
        id: [12; 16],
        expected_revision: staged.revision(),
        ..reserve.clone()
    };
    f.store
        .fail_head_confirmation
        .store(true, Ordering::Release);
    ensure!(reader
        .register_reserved_node(&staged, &admit, &pending, TIMEOUT)
        .await
        .is_err());
    let cut = f.catalog.read(TIMEOUT).await?;
    ensure!(cut.node_reservation_count() == 0);
    let host = f.catalog.authorize_host(&cut, spec.node, TIMEOUT).await?;
    ensure!(
        host.state() == FleetNodeState::Registered
            && host.storage_instance() == spec.storage_instance
    );

    let next = f
        .catalog
        .commit(&cut, &mutation(13, cut.revision(), "later", b"ok"), TIMEOUT)
        .await?;
    let replay = f
        .catalog
        .reserve_node(&next.snapshot, &reserve, &spec, TIMEOUT)
        .await?;
    ensure!(replay.applied_revision == staged.revision());
    let replay = f
        .catalog
        .register_reserved_node(&replay.snapshot, &admit, &pending, TIMEOUT)
        .await?;
    ensure!(replay.applied_revision == cut.revision());
    ensure!(replay.snapshot.revision() == next.applied_revision);
    ensure!(replay.snapshot.node_reservation_count() == 0);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn fleet_root_concurrent_cas() -> Result<()> {
    let f = Fixture::new().await?;
    let second = Fixture::catalog(&f.domain, f.bucket.clone())?;
    let a = f.catalog.read(TIMEOUT).await?;
    let b = second.read(TIMEOUT).await?;
    let ma = mutation(3, 1, "winner", b"a");
    let mb = mutation(4, 1, "winner", b"b");
    let (a, b) = tokio::join!(
        f.catalog.commit(&a, &ma, TIMEOUT),
        second.commit(&b, &mb, TIMEOUT)
    );
    ensure!(a.is_ok() != b.is_ok());
    ensure!(matches!(
        a.as_ref().err().or(b.as_ref().err()),
        Some(FleetCatalogError::Conflict)
    ));
    let root = f.catalog.read(TIMEOUT).await?;
    ensure!(root.revision() == 2);
    let winner = f
        .catalog
        .get(&root, FleetTable::Operations, "winner", TIMEOUT)
        .await?;
    ensure!(
        winner
            == Some(if a.is_ok() {
                b"a".to_vec()
            } else {
                b"b".to_vec()
            })
    );
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn fleet_commit_prepares_both_paths_before_root_publication() -> Result<()> {
    let f = Fixture::new().await?;
    let observer = Fixture::catalog(&f.domain, f.bucket.clone())?;
    let root = f.catalog.read(TIMEOUT).await?;
    let request = mutation(8, root.revision(), "prepared", b"visible after CAS");
    // The first mutation from genesis produces exactly one table page and
    // one journal page. Neither can finish until both have entered the store.
    let gate = Arc::new(tokio::sync::Barrier::new(3));
    let commit = fault::gate_fleet_pages(gate.clone(), f.catalog.commit(&root, &request, TIMEOUT));
    let (committed, ()) =
        futures_util::future::try_join(async { Ok::<_, anyhow::Error>(commit.await?) }, async {
            let before = observer.read(TIMEOUT).await?;
            ensure!(before.revision() == root.revision());
            ensure!(observer
                .get(&before, FleetTable::Operations, "prepared", TIMEOUT)
                .await?
                .is_none());
            gate.wait().await;
            Ok(())
        })
        .await?;
    let current = observer.read(TIMEOUT).await?;
    ensure!(current.revision() == committed.applied_revision);
    ensure!(
        observer
            .get(&current, FleetTable::Operations, "prepared", TIMEOUT)
            .await?
            == Some(b"visible after CAS".to_vec())
    );
    ensure!(
        observer
            .commit(&current, &request, TIMEOUT)
            .await?
            .applied_revision
            == committed.applied_revision
    );
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn fleet_root_lost_response() -> Result<()> {
    let f = Fixture::new().await?;
    let before = f.catalog.read(TIMEOUT).await?;
    let first = mutation(3, 1, "lost-reply", b"retained");
    f.store.fail_head_after.store(true, Ordering::Release);
    ensure!(
        f.catalog
            .commit(&before, &first, TIMEOUT)
            .await?
            .applied_revision
            == 2
    );
    let before = f.catalog.read(TIMEOUT).await?;
    let ambiguous = mutation(4, 2, "lost-confirmation", b"committed");
    f.store
        .fail_head_confirmation
        .store(true, Ordering::Release);
    ensure!(f
        .catalog
        .commit(&before, &ambiguous, TIMEOUT)
        .await
        .is_err());
    let later = f.catalog.read(TIMEOUT).await?;
    ensure!(later.revision() == 3);
    f.catalog
        .commit(&later, &mutation(5, 3, "later-writer", b"yes"), TIMEOUT)
        .await?;
    // A fresh adapter, current snapshot and original request must settle the
    // historical result, including after another committed root update.
    let recovered = Fixture::catalog(&f.domain, f.bucket.clone())?;
    let now = recovered.read(TIMEOUT).await?;
    let retry = recovered.commit(&now, &ambiguous, TIMEOUT).await?;
    ensure!(retry.applied_revision == 3 && retry.snapshot.revision() == 4);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn fleet_root_orphan_pages() -> Result<()> {
    let f = Fixture::new().await?;
    let root = f.catalog.read(TIMEOUT).await?;
    let request = mutation(3, 1, "uncommitted", b"orphan");
    f.store.fail_head_before.store(true, Ordering::Release);
    ensure!(f.catalog.commit(&root, &request, TIMEOUT).await.is_err());
    let observed = f.catalog.read(TIMEOUT).await?;
    ensure!(observed.revision() == 1);
    ensure!(f
        .catalog
        .get(&observed, FleetTable::Operations, "uncommitted", TIMEOUT)
        .await?
        .is_none());
    let objects = f.store.inner.list(None).try_collect::<Vec<_>>().await?;
    ensure!(objects
        .iter()
        .any(|object| object.location.as_ref().contains("/objects/")));
    ensure!(
        f.catalog
            .commit(&observed, &request, TIMEOUT)
            .await?
            .applied_revision
            == 2
    );
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn fleet_root_rejects_invalid_records() -> Result<()> {
    use sha2::{Digest, Sha256};
    for invalid in [
        "duplicate",
        "format",
        "oversized",
        "missing-page",
        "missing-protocol",
        "foreign-protocol",
        "missing-separation",
        "unknown-separation",
        "missing-disruption",
        "disruption-without-policy",
    ] {
        let f = Fixture::new().await?;
        let key = Fixture::key("head");
        let original = f
            .store
            .inner
            .get(&Path::from(key.clone()))
            .await?
            .bytes()
            .await?;
        let payload = &original[13..original.len() - 32];
        let value: serde_json::Value = serde_json::from_slice(payload)?;
        let payload = match invalid {
            "duplicate" => String::from_utf8(payload.to_vec())?
                .replacen("\"format\":1", "\"format\":1,\"format\":1", 1)
                .into_bytes(),
            "format" => String::from_utf8(payload.to_vec())?
                .replacen("\"format\":1", "\"format\":2", 1)
                .into_bytes(),
            "missing-page" => String::from_utf8(payload.to_vec())?
                .replacen(
                    "\"tables\":[null",
                    &format!("\"tables\":[{}", serde_json::to_string(&[9u8; 32])?),
                    1,
                )
                .into_bytes(),
            "missing-protocol" => String::from_utf8(payload.to_vec())?
                .replacen(
                    &format!("\"protocol_digest\":{},", value["protocol_digest"]),
                    "",
                    1,
                )
                .into_bytes(),
            "foreign-protocol" => String::from_utf8(payload.to_vec())?
                .replacen(
                    &format!("\"protocol_digest\":{}", value["protocol_digest"]),
                    &format!("\"protocol_digest\":{}", serde_json::to_string(&[9u8; 32])?),
                    1,
                )
                .into_bytes(),
            "missing-separation" => String::from_utf8(payload.to_vec())?
                .replacen("\"replica_separation\":\"PhysicalHosts\",", "", 1)
                .into_bytes(),
            "unknown-separation" => String::from_utf8(payload.to_vec())?
                .replacen(
                    "\"replica_separation\":\"PhysicalHosts\"",
                    "\"replica_separation\":\"Unknown\"",
                    1,
                )
                .into_bytes(),
            "missing-disruption" => String::from_utf8(payload.to_vec())?
                .replacen(",\"disruption\":null", "", 1)
                .into_bytes(),
            "disruption-without-policy" => String::from_utf8(payload.to_vec())?
                .replacen(
                    "\"disruption\":null",
                    &format!("\"disruption\":{}", serde_json::to_string(&[9u8; 32])?),
                    1,
                )
                .into_bytes(),
            _ => vec![0; 1024 * 1024 + 1],
        };
        let mut bytes = original[..9].to_vec();
        bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        bytes.extend_from_slice(&payload);
        bytes.extend_from_slice(&Sha256::digest(&bytes));
        f.store.inner.put(&Path::from(key), bytes.into()).await?;
        if invalid == "missing-page" {
            let root = f.catalog.read(TIMEOUT).await?;
            ensure!(f
                .catalog
                .get(&root, FleetTable::Policy, "absent", TIMEOUT)
                .await
                .is_err());
        } else {
            ensure!(f.catalog.read(TIMEOUT).await.is_err());
            if matches!(
                invalid,
                "missing-protocol"
                    | "foreign-protocol"
                    | "missing-separation"
                    | "unknown-separation"
                    | "missing-disruption"
                    | "disruption-without-policy"
            ) {
                ensure!(f.catalog.initialize(TIMEOUT).await.is_err());
            }
        }
        f.close().await;
    }
    Ok(())
}

#[tokio::test]
async fn fleet_root_terminal_retry() -> Result<()> {
    let f = Fixture::new().await?;
    let root = f.catalog.read(TIMEOUT).await?;
    let request = mutation(3, 1, "operation-state", b"terminal-receipt-digest");
    let committed = f.catalog.commit(&root, &request, TIMEOUT).await?;
    let retry = f
        .catalog
        .commit(&committed.snapshot, &request, TIMEOUT)
        .await?;
    ensure!(retry.applied_revision == 2 && retry.snapshot.revision() == 2);
    let mut conflicting = request;
    conflicting.expected_revision = 2;
    conflicting.changes[0].value = Some(b"different".to_vec());
    ensure!(matches!(
        f.catalog
            .commit(&retry.snapshot, &conflicting, TIMEOUT)
            .await,
        Err(FleetCatalogError::PayloadConflict)
    ));
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn fleet_root_unreferenced_receipt() -> Result<()> {
    let f = Fixture::new().await?;
    let tail = "receipts/original-id/candidate-digest";
    f.store
        .inner
        .put(
            &Path::from(Fixture::key(tail)),
            b"unreferenced".to_vec().into(),
        )
        .await?;
    let root = f.catalog.read(TIMEOUT).await?;
    ensure!(f
        .catalog
        .get(&root, FleetTable::Operations, "original-id", TIMEOUT)
        .await?
        .is_none());
    ensure!(root.revision() == 1);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn fleet_root_finalization_replan() -> Result<()> {
    let f = Fixture::new().await?;
    let root = f.catalog.read(TIMEOUT).await?;
    let a = mutation(3, 1, "operation", b"finalizing:candidate-a");
    let one = f.catalog.commit(&root, &a, TIMEOUT).await?;
    let b = mutation(4, 2, "operation", b"finalizing:candidate-b");
    f.store.fail_head_before.store(true, Ordering::Release);
    ensure!(f.catalog.commit(&one.snapshot, &b, TIMEOUT).await.is_err());
    let current = f.catalog.read(TIMEOUT).await?;
    ensure!(
        f.catalog
            .get(&current, FleetTable::Operations, "operation", TIMEOUT)
            .await?
            == Some(b"finalizing:candidate-a".to_vec())
    );
    let two = f.catalog.commit(&current, &b, TIMEOUT).await?;
    let final_request = mutation(5, 3, "operation", b"completed:candidate-b");
    let final_root = f
        .catalog
        .commit(&two.snapshot, &final_request, TIMEOUT)
        .await?;
    ensure!(
        f.catalog
            .get(
                &final_root.snapshot,
                FleetTable::Operations,
                "operation",
                TIMEOUT
            )
            .await?
            == Some(b"completed:candidate-b".to_vec())
    );
    ensure!(
        f.catalog
            .commit(&final_root.snapshot, &a, TIMEOUT)
            .await?
            .applied_revision
            == 2
    );
    let now = f.catalog.read(TIMEOUT).await?;
    ensure!(now.revision() == 4);
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn fleet_index_pages_preserve_snapshot_and_cursor() -> Result<()> {
    let f = Fixture::new().await?;
    let initial = f.catalog.read(TIMEOUT).await?;
    let mut current = initial.clone();
    let mut expected = BTreeMap::new();
    for batch in 0..24u8 {
        let changes = (0..8u8)
            .map(|at| {
                let key = format!("history-{}", u16::from(batch) * 8 + u16::from(at));
                let value = vec![batch; 1024];
                expected.insert(key.clone(), value.clone());
                FleetChange {
                    table: FleetTable::Histories,
                    key,
                    value: Some(value),
                }
            })
            .collect();
        let mut request = mutation(batch + 1, current.revision(), "unused", b"");
        request.changes = changes;
        current = f
            .catalog
            .commit(&current, &request, TIMEOUT)
            .await?
            .snapshot;
    }
    ensure!(f
        .catalog
        .page(&initial, FleetTable::Histories, None, 7, TIMEOUT)
        .await?
        .entries
        .is_empty());
    let mut actual = BTreeMap::new();
    let mut cursor = None;
    loop {
        let page = f
            .catalog
            .page(&current, FleetTable::Histories, cursor.as_ref(), 7, TIMEOUT)
            .await?;
        for entry in page.entries {
            ensure!(actual.insert(entry.key, entry.value).is_none());
        }
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    ensure!(actual == expected);
    let first_page = f
        .catalog
        .page(&current, FleetTable::Histories, None, 1, TIMEOUT)
        .await?;
    let mut removal = mutation(99, current.revision(), "unused", b"");
    removal.changes = vec![FleetChange {
        table: FleetTable::Histories,
        key: "history-0".into(),
        value: None,
    }];
    let updated = f
        .catalog
        .commit(&current, &removal, TIMEOUT)
        .await?
        .snapshot;
    ensure!(f
        .catalog
        .page(
            &updated,
            FleetTable::Histories,
            first_page.next.as_ref(),
            1,
            TIMEOUT
        )
        .await
        .is_err());
    ensure!(f
        .catalog
        .get(&current, FleetTable::Histories, "history-0", TIMEOUT)
        .await?
        .is_some());
    ensure!(f
        .catalog
        .get(&updated, FleetTable::Histories, "history-0", TIMEOUT)
        .await?
        .is_none());
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn fleet_missing_root_never_resets_a_pinned_fleet() -> Result<()> {
    let f = Fixture::new().await?;
    f.store
        .inner
        .delete(&Path::from(Fixture::key("head")))
        .await?;
    ensure!(matches!(
        f.catalog.initialize(TIMEOUT).await,
        Err(FleetCatalogError::MissingRoot)
    ));
    ensure!(matches!(
        f.catalog.read(TIMEOUT).await,
        Err(FleetCatalogError::MissingRoot)
    ));
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn fleet_catalog_abandoned_reply_keeps_journal_and_backpressure() -> Result<()> {
    let f = Fixture::new().await?;
    let catalog = FleetCatalog::new(
        &f.domain,
        f.bucket.clone(),
        ClusterId::new([1; 16])?,
        IncarnationId::new([2; 16])?,
        "archives/",
    )?;
    let root = catalog.initialize(TIMEOUT).await?;
    let ordinal = f.store.archive_heads_waiting.load(Ordering::Acquire);
    f.store.archive_heads_hang.store(true, Ordering::Release);
    let request = mutation(3, 1, "cancelled-waiter", b"retained");
    let (owner, submitted) = (catalog.clone(), request.clone());
    let job = f
        .domain
        .spawn(async move { owner.commit(&root, &submitted, TIMEOUT).await })?;
    f.domain
        .run(cellule::asyncrt::timeout(TIMEOUT, async {
            while f.store.archive_heads_waiting.load(Ordering::Acquire) == ordinal {
                tokio::task::yield_now().await;
            }
        }))
        .await??;
    ensure!(matches!(
        catalog.read(TIMEOUT).await,
        Err(FleetCatalogError::Overloaded)
    ));
    job.abort();
    ensure!(job.await.is_err());
    f.store.archive_heads_hang.store(false, Ordering::Release);
    f.store.archive_heads_resume.notify_waiters();
    let observed = catalog.read(TIMEOUT).await?;
    ensure!(observed.revision() == 2);
    ensure!(
        catalog
            .commit(&observed, &request, TIMEOUT)
            .await?
            .applied_revision
            == 2
    );
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn fleet_catalog_closed_domain_refuses_new_io() -> Result<()> {
    let f = Fixture::new().await?;
    f.domain.close();
    ensure!(matches!(
        f.catalog.read(TIMEOUT).await,
        Err(FleetCatalogError::Closed)
    ));
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn discovery_partitions_are_pinned_and_independent_of_enrollment_order() -> Result<()> {
    use cellule_logic::consensus::NodeId;
    use sha2::{Digest, Sha256};
    let f = Fixture::new().await?;
    let catalog = FleetCatalog::new(
        &f.domain,
        f.bucket.clone(),
        ClusterId::new([1; 16])?,
        IncarnationId::new([2; 16])?,
        "partitioned/",
    )?;
    let separation = FleetReplicaSeparation::PhysicalHosts;
    let count = std::num::NonZeroU16::new(100).unwrap();
    let cut = catalog
        .initialize_with_discovery_partitions(separation, count, TIMEOUT)
        .await?;
    ensure!(matches!(
        catalog.initialize(TIMEOUT).await,
        Err(FleetCatalogError::Conflict)
    ));
    let reopened = catalog
        .initialize_with_discovery_partitions(separation, count, TIMEOUT)
        .await?;
    ensure!(cut.revision() == reopened.revision() && reopened.discovery_partitions() == count);
    let mut population = [0usize; 100];
    for i in 1..=50_000u128 {
        let id = NodeId::new(i.to_be_bytes())?;
        let part = cut.discovery_partition(id);
        ensure!(reopened.discovery_partition(id) == part);
        population[usize::from(part)] += 1;
    }
    ensure!(
        population.iter().sum::<usize>() == 50_000
            && population.iter().all(|n| (350..=650).contains(n))
    );
    eprintln!(
        "50,000 offline placements across 100 partitions, min {}, max {}",
        population.iter().min().unwrap(),
        population.iter().max().unwrap()
    );
    let path = Path::from(format!(
        "tenant/partitioned/raft/{}/fleet/head",
        hex::encode([1; 16])
    ));
    let original = f.store.inner.get(&path).await?.bytes().await?;
    let payload = std::str::from_utf8(&original[13..original.len() - 32])?;
    let changed = payload.replacen(
        "\"discovery_partitions\":100,",
        "\"discovery_partitions\":101,",
        1,
    );
    ensure!(changed != payload);
    let mut bytes = original[..13].to_vec();
    bytes.extend_from_slice(changed.as_bytes());
    bytes.extend_from_slice(&Sha256::digest(&bytes));
    f.store.inner.put(&path, bytes.into()).await?;
    ensure!(matches!(
        catalog.read(TIMEOUT).await,
        Err(FleetCatalogError::Corrupt("discovery partition policy"))
    ));
    f.close().await;
    Ok(())
}

#[tokio::test]
async fn fleet_root_replica_separation() -> Result<()> {
    use sha2::{Digest, Sha256};
    let f = Fixture::new().await?;
    ensure!(
        f.catalog.read(TIMEOUT).await?.replica_separation()
            == FleetReplicaSeparation::PhysicalHosts
    );
    ensure!(matches!(
        f.catalog
            .initialize_with_replica_separation(FleetReplicaSeparation::Nodes, TIMEOUT)
            .await,
        Err(FleetCatalogError::Conflict)
    ));
    let catalog = FleetCatalog::new(
        &f.domain,
        f.bucket.clone(),
        ClusterId::new([1; 16])?,
        IncarnationId::new([2; 16])?,
        "colocated/",
    )?;
    let root = catalog
        .initialize_with_replica_separation(FleetReplicaSeparation::Nodes, TIMEOUT)
        .await?;
    ensure!(root.replica_separation() == FleetReplicaSeparation::Nodes);
    let reopened = FleetCatalog::new(
        &f.domain,
        f.bucket.clone(),
        ClusterId::new([1; 16])?,
        IncarnationId::new([2; 16])?,
        "colocated/",
    )?;
    ensure!(reopened.read(TIMEOUT).await?.replica_separation() == FleetReplicaSeparation::Nodes);
    ensure!(matches!(
        reopened.initialize(TIMEOUT).await,
        Err(FleetCatalogError::Conflict)
    ));
    let pin = Path::from(format!(
        "tenant/colocated/raft/{}/fleet/pin",
        hex::encode([1; 16])
    ));
    let original = f.store.inner.get(&pin).await?.bytes().await?;
    let payload = std::str::from_utf8(&original[13..original.len() - 32])?;
    let changed = payload.replacen("\"initial_replica_separation\":\"Nodes\",", "", 1);
    ensure!(changed != payload);
    let mut bytes = original[..9].to_vec();
    bytes.extend_from_slice(&(changed.len() as u32).to_be_bytes());
    bytes.extend_from_slice(changed.as_bytes());
    bytes.extend_from_slice(&Sha256::digest(&bytes));
    f.store.inner.put(&pin, bytes.into()).await?;
    ensure!(reopened.read(TIMEOUT).await.is_err());
    f.store.inner.put(&pin, original.into()).await?;
    let head = Path::from(format!(
        "tenant/colocated/raft/{}/fleet/head",
        hex::encode([1; 16])
    ));
    f.store.inner.delete(&head).await?;
    ensure!(matches!(
        reopened
            .initialize_with_replica_separation(FleetReplicaSeparation::Nodes, TIMEOUT)
            .await,
        Err(FleetCatalogError::MissingRoot)
    ));
    f.close().await;
    Ok(())
}

// A node's background trust reads must not consume another caller's lost reply.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fleet_catalog_confirmation_fault_follows_mutating_task() -> Result<()> {
    use object_store::{PutMode, PutOptions, UpdateVersion};
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let store = Arc::new(fault::Store::default());
    let path = Path::from("confirmation/fleet/head");
    let initial = store
        .put_opts(&path, "before".into(), PutMode::Create.into())
        .await?;
    store.fail_fleet_confirmation.store(true, Ordering::Release);
    ensure!(store
        .put_opts(
            &path,
            "after".into(),
            PutOptions::from(PutMode::Update(UpdateVersion {
                e_tag: initial.e_tag,
                version: initial.version,
            })),
        )
        .await
        .is_err());
    let background = store.clone();
    let background_path = path.clone();
    let read = domain.spawn(async move { background.get(&background_path).await })?;
    ensure!(
        read.await?.is_ok(),
        "background read stole confirmation fault"
    );
    ensure!(
        store.get(&path).await.is_err(),
        "mutator must lose confirmation"
    );
    ensure!(store.get(&path).await?.bytes().await?.as_ref() == b"after");
    domain.shutdown().await;
    Ok(())
}
