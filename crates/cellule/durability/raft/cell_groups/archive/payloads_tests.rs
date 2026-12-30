// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::raft::cell_groups::{
    CellGroupPayloadCollectionLimits, CellGroupPayloadPool, CellGroupPayloadReference,
};
use anyhow::Context as _;
use bytes::Bytes;
use cellule_logic::{
    cell_group::{CellHistory, CellId, CellRange, GroupRoute, RouteEpoch},
    consensus::{ClusterId, GroupId, IncarnationId, NamespaceId},
};
use object_store::memory::InMemory;

async fn body_path(
    backend: &InMemory,
    reference: &CellGroupPayloadReference,
) -> anyhow::Result<Path> {
    let suffix = format!("-{}", hex::encode(reference.digest()));
    let body = backend
        .list(None)
        .try_filter(|item| {
            std::future::ready(
                item.location
                    .filename()
                    .is_some_and(|name| name.ends_with(&suffix)),
            )
        })
        .try_next()
        .await?
        .context("allocation body")?;
    Ok(body.location)
}

#[tokio::test]
async fn archive_collection_shares_retirement_budget_across_namespaces() -> anyhow::Result<()> {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let timeout = Duration::from_secs(3);
            let pool = CellGroupPayloadPool::new(Default::default())?;
            let cluster = ClusterId::new([1; 16])?;
            let first = CellHistory {
                cluster,
                namespace: NamespaceId::new([2; 16])?,
                cell: CellId::new("Counter:first")?,
                incarnation: IncarnationId::new([3; 16])?,
            };
            let second = CellHistory {
                namespace: NamespaceId::new([4; 16])?,
                cell: CellId::new("Counter:second")?,
                ..first.clone()
            };
            let first_backend = Arc::new(InMemory::new());
            let second_backend = Arc::new(InMemory::new());
            let first_store = pool.bind(
                first_backend.clone(),
                Path::from("first"),
                cluster,
                first.namespace,
            )?;
            let second_store = pool.bind(
                second_backend.clone(),
                Path::from("second"),
                cluster,
                second.namespace,
            )?;
            let absent = first_store
                .publish(&first, Bytes::from_static(b"missing"), timeout)
                .await?;
            let still_present = second_store
                .publish(&second, Bytes::from_static(b"present"), timeout)
                .await?;
            first_store.abort_upload(&absent, timeout).await?;
            second_store.abort_upload(&still_present, timeout).await?;
            let absent_path = body_path(&first_backend, absent.reference()).await?;
            let present_path = body_path(&second_backend, still_present.reference()).await?;
            first_backend.delete(&absent_path).await?;

            let history = GroupHistory {
                cluster,
                namespace: first.namespace,
                group: GroupId::new([5; 16])?,
                incarnation: IncarnationId::new([6; 16])?,
            };
            let archive = CellGroupArchivePool::new(Default::default())?
                .with_payloads(pool)
                .for_group(Arc::new(InMemory::new()), Path::from("archive"), history)?;
            let registry = archive
                .prepare_registry_creation(
                    &domain,
                    GroupRoute {
                        history,
                        range: CellRange::all(),
                        epoch: RouteEpoch::new(1)?,
                        birth_digest: [7; 32],
                        schema_digest: [8; 32],
                    },
                )
                .await?
                .commit(&domain)
                .await?;
            registry
                .track_payload_namespaces(&[
                    VerifiedDependency {
                        dependency: Dependency {
                            history: first.clone(),
                            reference: absent.reference().clone(),
                            confirmed: false,
                            guard: [9; 32],
                        },
                        local: true,
                    },
                    VerifiedDependency {
                        dependency: Dependency {
                            history: second.clone(),
                            reference: still_present.reference().clone(),
                            confirmed: false,
                            guard: [10; 32],
                        },
                        local: false,
                    },
                ])
                .await?;

            let limits = CellGroupPayloadCollectionLimits {
                max_scan_objects: 2,
                max_delete_objects: 1,
            };
            let report = registry.collect_payloads(&domain, limits).await?;
            assert_eq!((report.scanned_objects, report.deleted_objects), (2, 0));
            assert_eq!(
                second_backend
                    .get(&present_path)
                    .await?
                    .bytes()
                    .await?
                    .as_ref(),
                b"present"
            );
            let report = registry.collect_payloads(&domain, limits).await?;
            assert_eq!((report.deleted_objects, report.deleted_bytes), (1, 7));
            assert!(matches!(
                second_backend.head(&present_path).await,
                Err(object_store::Error::NotFound { .. })
            ));
            Ok::<_, anyhow::Error>(())
        })
        .await?;
    domain.shutdown().await;
    result
}
