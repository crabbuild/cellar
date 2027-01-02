// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
use super::*;
use crate::bucket::StorageBackend;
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
            source: "service read grants use exact reads".into(),
        })
    }
}

fn request(cut: &FleetSnapshot, id: u8) -> FleetRequestIdentity {
    FleetRequestIdentity {
        id: [id; 16],
        operation: [1; 16],
        principal: "provisioner".into(),
        expected_revision: cut.revision(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_revoker_must_drain_even_after_a_lost_close() -> anyhow::Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let store = Arc::new(object_store::memory::InMemory::new());
    let open = || -> anyhow::Result<FleetCatalog> {
        let bucket = Bucket::from_clients(
            store.clone(),
            store.clone(),
            Arc::new(NoListing),
            StorageBackend::S3,
            "test".into(),
            "".into(),
        )?;
        Ok(FleetCatalog::new(
            &domain,
            bucket,
            ClusterId::new([1; 16])?,
            IncarnationId::new([2; 16])?,
            "test/",
        )?)
    };
    let writer = open()?;
    let reader = open()?;
    let idle = open()?;
    let timeout = Duration::from_secs(8);
    let initial = writer.initialize(timeout).await?;
    let arm = request(&initial, 1);
    let cut = writer
        .open_service_read_grants(&initial, &arm, timeout)
        .await?
        .snapshot;
    let revoke = request(&cut, 2);
    domain
        .run(async {
            assert!(idle.service_grant(0).await?.is_some());
            let (_, start) = reader.service_grant(0).await?.unwrap();
            let before = reader.object_traffic().authority.gets;
            assert_eq!(
                reader.cached_service_page_cut(0)?.unwrap().revision(),
                cut.revision()
            );
            assert!(reader.cached_service_page_cut(1)?.is_none());
            assert!(writer.cached_service_page_cut(0)?.is_none());
            {
                let _refresh = reader.inner.heartbeat_io.grants.0.lock().await;
                assert!(reader.cached_service_page_cut(0)?.is_none());
            }
            assert_eq!(reader.service_grant(0).await?.unwrap().1, start);
            assert_eq!(reader.object_traffic().authority.gets, before);
            assert!(matches!(
                writer
                    .revoke_discovery_certificate(
                        &cut,
                        &revoke,
                        [6; 32],
                        Duration::from_millis(150)
                    )
                    .await,
                Err(FleetCatalogError::Unconfirmed)
            ));
            assert!(writer.gate(arm.id).await?.is_none());
            assert_eq!(writer.read(timeout).await?.revision(), cut.revision());
            // A mode switch cannot recover the cached lease.
            assert!(reader.service_grant(1).await?.is_none());
            let closed = reader.object_traffic().authority.gets;
            assert!(reader.cached_service_page_cut(1)?.is_none());
            assert!(reader.service_grant(1).await?.is_none());
            assert_eq!(reader.object_traffic().authority.gets, closed);
            let retry = sample();
            let denied = writer
                .revoke_discovery_certificate(&cut, &revoke, [6; 32], timeout)
                .await?
                .snapshot;
            assert!(sample().mono >= retry.mono + DRAIN_MS);
            assert!(idle.cached_service_page_cut(0)?.is_none());
            assert!(denied.head.service_grants.is_none());
            assert!(reader.service_grant(0).await?.is_none());
            let fresh = writer
                .open_service_read_grants(&denied, &request(&denied, 3), timeout)
                .await?
                .snapshot;
            assert_ne!(fresh.head.service_grants, Some(arm.id));
            assert!(reader
                .service_grant(2)
                .await?
                .unwrap()
                .0
                .require_allowed_leaf([6; 32])
                .await
                .is_err());
            // A replay cannot resurrect a gate.
            writer
                .open_service_read_grants(&initial, &arm, timeout)
                .await?;
            assert!(writer.gate(arm.id).await?.is_none());
            Ok::<_, FleetCatalogError>(())
        })
        .await??;
    domain.shutdown().await;
    Ok(())
}
