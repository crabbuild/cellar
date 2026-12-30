// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::{asyncrt::ExecutionDomain, bucket::StorageBackend};
use cellule_logic::consensus::{ClusterId, IncarnationId};
use object_store::list::{PaginatedListOptions, PaginatedListResult, PaginatedListStore};

const TIMEOUT: Duration = Duration::from_secs(5);

struct NoListing;

#[async_trait::async_trait]
impl PaginatedListStore for NoListing {
    async fn list_paginated(
        &self,
        _: Option<&str>,
        _: PaginatedListOptions,
    ) -> object_store::Result<PaginatedListResult> {
        Err(object_store::Error::NotSupported {
            source: "automation holds use exact reads".into(),
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn automation_hold_is_reviewed_by_exact_cut_and_cleared_by_checked_cas() -> anyhow::Result<()>
{
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let memory = Arc::new(object_store::memory::InMemory::new());
    let bucket = Bucket::from_clients(
        memory.clone(),
        memory,
        Arc::new(NoListing),
        StorageBackend::S3,
        "automation-catalog".into(),
        "".into(),
    )?;
    let catalog = FleetCatalog::new(
        &domain,
        bucket,
        ClusterId::new([1; 16])?,
        IncarnationId::new([5; 16])?,
        "fleet/",
    )?;
    catalog
        .initialize_with_replica_separation(FleetReplicaSeparation::Nodes, TIMEOUT)
        .await?;
    let cut = catalog.read(TIMEOUT).await?;
    let boot = |id| BootBinding {
        catalog: [1; 32],
        fleet: [2; 16],
        node: [id; 16],
        disk: [4; 16],
        engine: [5; 16],
        boot: [id; 16],
        process: [id; 16],
        epoch: 1,
        join_key: [7; 32],
    };
    let observer = boot(1);
    let a = boot(2);
    let b = boot(3);
    let raised = catalog
        .hold_automation(&cut, &observer, [&b, &a], TIMEOUT)
        .await?
        .snapshot;
    let hold = raised.automation_hold().unwrap();
    assert_eq!(raised.head.control_revision, raised.revision());
    assert!(matches!(
        cut.check_probe_successor(&raised),
        Err(FleetCatalogError::Conflict)
    ));
    assert_eq!(hold.failures[0].node, a.node);
    assert!(!raised.disruption_held());
    let request = FleetRequestIdentity {
        id: [19; 16],
        operation: hold.id,
        principal: "operator".into(),
        expected_revision: raised.revision(),
    };
    let mut spoof = FleetMutation {
        id: request.id,
        operation: hold.id,
        principal: request.principal.clone(),
        expected_revision: raised.revision(),
        changes: vec![FleetChange {
            table: FleetTable::Operations,
            key: format!("{PREFIX}{}", hex::encode(request.id)),
            value: Some(encode(KIND, &Event::Review, 4096)?),
        }],
    };
    assert!(matches!(
        catalog.commit(&raised, &spoof, TIMEOUT).await,
        Err(FleetCatalogError::Invalid("automation hold authority"))
    ));
    spoof.changes[0].key = "other".into();
    for authority in [
        resources::Authority::FailureAdmission,
        resources::Authority::TopologyAdmission,
    ] {
        assert!(
            matches!(raised.check_automation_event(&spoof,authority), Err(FleetCatalogError::DisruptionInProgress{operation}) if operation==hold.id)
        );
    }
    assert!(catalog
        .clear_automation_hold(&raised, &observer, raised.revision(), TIMEOUT, || Ok(()))
        .await
        .is_err());
    let reviewed = catalog
        .review_automation_hold(&raised, &request, TIMEOUT)
        .await?
        .snapshot;
    assert!(reviewed.permit_elective().is_err());
    let rev = reviewed.revision();
    assert_eq!(
        reviewed.automation_hold().unwrap().reviewed_revision,
        Some(rev)
    );
    assert!(matches!(
        catalog
            .clear_automation_hold(&reviewed, &observer, rev, TIMEOUT, || Err(
                FleetCatalogError::Unconfirmed
            ))
            .await,
        Err(FleetCatalogError::Unconfirmed)
    ));
    let still = catalog.read(TIMEOUT).await?;
    assert_eq!(still.revision(), rev);
    assert!(still.permit_elective().is_err());
    let renewed = catalog
        .hold_automation(&still, &observer, [&a, &b], TIMEOUT)
        .await?
        .snapshot;
    let next = renewed.automation_hold().unwrap();
    assert_ne!(next.id, hold.id);
    assert_eq!(next.reviewed_revision, None);
    assert!(catalog
        .clear_automation_hold(&still, &observer, rev, TIMEOUT, || Ok(()))
        .await
        .is_err());
    assert!(catalog
        .clear_automation_hold(&renewed, &observer, rev, TIMEOUT, || Ok(()))
        .await
        .is_err());
    let ack = FleetRequestIdentity {
        id: [20; 16],
        operation: next.id,
        principal: "operator".into(),
        expected_revision: renewed.revision(),
    };
    let reviewed = catalog
        .review_automation_hold(&renewed, &ack, TIMEOUT)
        .await?
        .snapshot;
    let cleared = catalog
        .clear_automation_hold(
            &reviewed,
            &observer,
            reviewed.revision(),
            TIMEOUT,
            || Ok(()),
        )
        .await?
        .snapshot;
    cleared.permit_elective()?;
    let replay = catalog
        .review_automation_hold(&cleared, &request, TIMEOUT)
        .await?;
    assert_eq!(replay.applied_revision, rev);
    assert_eq!(replay.snapshot.revision(), cleared.revision());
    assert!(replay.snapshot.automation_hold().is_none());
    domain.shutdown().await;
    Ok(())
}
