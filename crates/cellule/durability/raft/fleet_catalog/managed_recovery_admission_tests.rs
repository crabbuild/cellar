// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::{asyncrt::ExecutionDomain, bucket::StorageBackend};
use cellule_logic::consensus::ClusterId;
use object_store::list::{PaginatedListOptions, PaginatedListResult, PaginatedListStore};

struct NoListing;

#[async_trait::async_trait]
impl PaginatedListStore for NoListing {
    async fn list_paginated(
        &self,
        _: Option<&str>,
        _: PaginatedListOptions,
    ) -> object_store::Result<PaginatedListResult> {
        Err(object_store::Error::NotSupported {
            source: "stable recovery admission uses exact keys".into(),
        })
    }
}

fn record(catalog: &FleetCatalog, snapshot: &FleetSnapshot) -> anyhow::Result<Record> {
    Ok(Record {
        catalog: catalog.catalog_id()?,
        namespace_root: [3; 32],
        directory_root: [4; 32],
        input_root: root_digest(snapshot)?,
        groups: vec![([5; 16], [6; 16]), ([7; 16], [8; 16])],
        parent: None,
        request: FleetRequestIdentity {
            id: [9; 16],
            operation: [10; 16],
            expected_revision: snapshot.revision(),
            principal: "operator".into(),
        },
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stable_recovery_slot_refuses_generic_writers_and_competing_disruptions(
) -> anyhow::Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let memory = Arc::new(object_store::memory::InMemory::new());
    let bucket = Bucket::from_clients(
        memory.clone(),
        memory,
        Arc::new(NoListing),
        StorageBackend::S3,
        "stable-recovery-catalog".into(),
        "tenant/".into(),
    )?;
    let catalog = FleetCatalog::new(
        &domain,
        bucket,
        ClusterId::new([1; 16])?,
        IncarnationId::new([2; 16])?,
        "nodes/",
    )?;
    let timeout = Duration::from_secs(5);
    let initial = catalog.initialize(timeout).await?;
    let admitted = record(&catalog, &initial)?;
    admitted.validate(&catalog)?;

    // Every advertised selection must fit, including an escalated slot
    // with maximum-width IDs and an escaped 256-byte principal.
    let mut full = admitted.clone();
    full.groups = (1..=64).map(|n| ([n; 16], [255; 16])).collect();
    full.request.principal = "\"".repeat(256);
    full.request.expected_revision = u64::MAX - 1;
    full.request.operation = [254; 16];
    full.request.id = [255; 16];
    full.parent = Some(Parent {
        operation: [253; 16],
        slot: [252; 32],
        node: [251; 16],
        isolation: [250; 32],
    });
    full.validate(&catalog)?;
    full.mutation()?.validate()?;
    let bytes = encode(KIND, &full, LIMIT)?;
    assert_eq!(decode::<Record>(KIND, &bytes, LIMIT)?, full);
    assert!(catalog
        .next_disruption(
            &initial,
            &full.mutation()?,
            None,
            Some(&bytes),
            Authority::ManagedStableRecovery
        )
        .is_err());

    // Invalid selections refuse before any catalog write.
    let mut duplicate = admitted.clone();
    duplicate.groups[1].0 = duplicate.groups[0].0;
    let mut zero = admitted.clone();
    zero.groups[0].1 = [0; 16];
    let mut empty = admitted.clone();
    empty.groups.clear();
    let mut wide = admitted.clone();
    wide.groups = (1..=65u8).map(|n| ([n; 16], [n; 16])).collect();
    let mut unpinned = admitted.clone();
    unpinned.directory_root = [0; 32];
    for invalid in [duplicate, zero, empty, wide, unpinned] {
        assert!(matches!(
            invalid.validate(&catalog),
            Err(FleetCatalogError::Invalid(
                "managed stable recovery binding"
            ))
        ));
    }

    // Neither a generic writer nor another lifecycle authority can claim the
    // slot or write the stable operation.
    let mutation = admitted.mutation()?;
    assert!(matches!(
        catalog.commit(&initial, &mutation, timeout).await,
        Err(FleetCatalogError::Invalid(
            "managed stable recovery operation authority"
        ))
    ));
    // A refused attempt still journals its request bytes, so it needs its own
    // request ID; the admission below then commits under the record's ID.
    let mut slot_only = mutation.clone();
    slot_only.id = [13; 16];
    slot_only
        .changes
        .retain(|change| change.table == FleetTable::Policy);
    assert!(matches!(
        catalog
            .run(
                timeout,
                catalog.commit_with_disruption(
                    &initial,
                    &slot_only,
                    None,
                    Authority::ManagedPark,
                    || Ok(()),
                ),
            )
            .await,
        Err(FleetCatalogError::Invalid(_))
    ));
    assert_eq!(catalog.read(timeout).await?.revision(), initial.revision());

    // Exercise the actual catalog CAS with an internal, authorized record. The
    // production entry point also selects the routes from the directory.
    let committed = catalog
        .run(
            timeout,
            catalog.commit_with_disruption(
                &initial,
                &mutation,
                None,
                Authority::ManagedStableRecovery,
                || Ok(()),
            ),
        )
        .await?;
    let Some(Disruption::Recovery(active)) = catalog
        .run(timeout, catalog.active_disruption(&committed.snapshot))
        .await?
    else {
        panic!("the slot must hold the stable recovery");
    };
    assert_eq!(active, admitted);
    let permit = ManagedStableRecoveryPermit::new(active)?;
    assert_eq!(
        permit.owner(),
        ManagedRecoveryOwner::Stable {
            operation: [10; 16],
            admission: admitted.digest()?,
        }
    );

    // While it holds the slot, generic history, admission and slot writers
    // refuse with the stable operation as the blocker.
    let mutate = |table, key: &str| FleetMutation {
        id: [11; 16],
        operation: [12; 16],
        principal: "other".into(),
        expected_revision: committed.snapshot.revision(),
        changes: vec![FleetChange {
            table,
            key: key.into(),
            value: None,
        }],
    };
    for (table, key) in [
        (FleetTable::Policy, SLOT_KEY),
        (FleetTable::Admissions, "membership"),
        (FleetTable::Histories, "history"),
    ] {
        assert!(matches!(
            catalog.commit(&committed.snapshot, &mutate(table, key), timeout).await,
            Err(FleetCatalogError::DisruptionInProgress { operation }) if operation == [10; 16]
        ));
    }
    assert_eq!(
        catalog.read(timeout).await?.revision(),
        committed.snapshot.revision()
    );
    domain.shutdown().await;
    Ok(())
}
