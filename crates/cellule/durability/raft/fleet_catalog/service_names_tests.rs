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
            source: "service names use exact reads".into(),
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bounded_selection_rotates_large_names_and_forgets_replaced_boots() -> anyhow::Result<()> {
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
    let catalog = open()?;
    domain
        .run(async {
            let mut root = None;
            let mut sizes = Vec::new();
            for ordinal in 1u128..=3000 {
                let id = ordinal.to_be_bytes();
                root = catalog
                    .inner
                    .update(root, &hex::encode(id), Some(id.to_vec()), 0)
                    .await?;
                if matches!(
                    ordinal,
                    63 | 64 | 65 | 127 | 128 | 129 | 1023 | 1024 | 1025 | 3000
                ) {
                    sizes.push((ordinal as usize, root.unwrap()));
                }
            }
            let mut cursor = ServiceSelection::default();
            for (size, hash) in sizes {
                // The immutable index orders keys by hash, not numeric node ID.
                let reference = catalog
                    .inner
                    .scan(Some(hash), None, size)
                    .await?
                    .entries
                    .into_iter()
                    .map(candidate)
                    .collect::<Result<Vec<_>>>()?;
                assert_eq!(reference.len(), size);
                let watch = catalog.watch_candidates(Some(hash), size as u32).await;
                if size <= WATCH_LIMIT {
                    assert_eq!(watch?, reference.iter().copied().collect::<Candidates>());
                } else {
                    assert!(matches!(watch, Err(FleetCatalogError::Limit)));
                }
                for ordinal in 0..size {
                    let candidates = cursor.select(&catalog, hash, size as u32).await?;
                    assert!(cursor.page.len() < PAGE + ATTEMPTS);
                    assert_eq!(candidates.len(), ATTEMPTS);
                    for (offset, pair) in candidates.iter().enumerate() {
                        assert_eq!(*pair, reference[(ordinal + offset) % size]);
                    }
                }
                cursor = ServiceSelection::default();
                // Mix fresh page fetches and tentative first choices. Start
                // near the end and cross both the wrap and page boundaries.
                let policy = catalog.service_read_status();
                let start = size - 3;
                cursor.last = Some(reference[start - 1].0);
                for ordinal in start..start + size + 1 {
                    assert!(cursor.hint(policy, 2).is_none());
                    let candidates = match cursor.hint(policy, 1) {
                        Some((index, choices)) => {
                            assert_eq!(index, [7; 32]);
                            choices
                        }
                        None => {
                            if size <= PAGE {
                                assert_eq!(ordinal, start, "small roster required a second scan");
                            }
                            let page = cursor.select(&catalog, hash, size as u32).await?;
                            cursor.source = Some(Source {
                                names: [7; 32],
                                generation: policy.generation,
                                caller: 1,
                            });
                            page
                        }
                    };
                    assert_eq!(candidates.len(), ATTEMPTS);
                    assert!(cursor.page.len() < PAGE + ATTEMPTS);
                    for (offset, pair) in candidates.iter().enumerate() {
                        assert_eq!(*pair, reference[(ordinal + offset) % size]);
                    }
                }
                cursor = ServiceSelection::default();
            }
            let first = cursor.select(&catalog, root.unwrap(), 3000).await?;
            let next = first[1].0;
            let changed = catalog
                .inner
                .update(root, &hex::encode(next.bytes()), Some(vec![99; 16]), 0)
                .await?;
            let page = cursor.select(&catalog, changed.unwrap(), 3000).await?;
            assert_eq!(page[0], (next, ProposalId::new([99; 16]).unwrap()));
            let single = catalog
                .inner
                .update(None, &hex::encode(next.bytes()), Some(vec![77; 16]), 0)
                .await?;
            assert_eq!(
                cursor.select(&catalog, single.unwrap(), 1).await?,
                vec![(next, ProposalId::new([77; 16]).unwrap())]
            );
            Ok::<_, FleetCatalogError>(())
        })
        .await??;
    domain.shutdown().await;
    Ok(())
}
