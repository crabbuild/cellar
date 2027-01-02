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

fn open(domain: &ExecutionDomain) -> anyhow::Result<FleetCatalog> {
    let store = Arc::new(object_store::memory::InMemory::new());
    let bucket = Bucket::from_clients(
        store.clone(),
        store.clone(),
        Arc::new(NoListing),
        StorageBackend::S3,
        "test".into(),
        "".into(),
    )?;
    Ok(FleetCatalog::new(
        domain,
        bucket,
        ClusterId::new([1; 16])?,
        IncarnationId::new([2; 16])?,
        "test/",
    )?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn page_boundaries_preserve_every_boot_and_limit_only_watches() -> anyhow::Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let catalog = open(&domain)?;
    domain
        .run(async {
            let mut root = None;
            let mut expected = Candidates::new();
            assert!(catalog.watch_candidates(None, 0, (0, 1)).await?.is_empty());
            for n in 1u128..=1025 {
                let node = n.to_be_bytes();
                let boot = (n + 4096).to_be_bytes();
                expected.insert(NodeId::new(node).unwrap(), ProposalId::new(boot).unwrap());
                root = catalog
                    .inner
                    .update(root, &hex::encode(node), Some(boot.to_vec()), 0)
                    .await?;
                if !matches!(n, 63..=65 | 127..=129 | 1023..=1025) {
                    continue;
                }
                let snapshot = catalog.watch_candidates(root, n as u32, (0, 1)).await;
                if n <= 1024 {
                    assert_eq!(snapshot?, expected);
                } else {
                    assert!(matches!(snapshot, Err(FleetCatalogError::Limit)));
                    let mut combined = Candidates::new();
                    for index in 0..16 {
                        for (node, boot) in catalog
                            .watch_candidates(root, n as u32, (index, 16))
                            .await?
                        {
                            assert!(combined.insert(node, boot).is_none());
                        }
                    }
                    assert_eq!(combined, expected);
                }
                let mut selection = ServiceSelection::default();
                let mut seen = Candidates::new();
                for _ in 0..n {
                    let choices = selection.select(&catalog, root.unwrap(), n as u32).await?;
                    assert_eq!(choices.len(), ATTEMPTS);
                    assert!(selection.page.len() < PAGE + ATTEMPTS);
                    let (node, boot) = choices[0];
                    assert!(seen.insert(node, boot).is_none());
                }
                assert_eq!(seen, expected);
            }
            Ok::<_, FleetCatalogError>(())
        })
        .await??;
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bounded_selection_rotates_large_names_and_forgets_replaced_boots() -> anyhow::Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let catalog = open(&domain)?;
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
                // The remote reader sends a page once. Each caller must
                // preserve its own first choice and seven backups at wrap.
                let mut remote = ServiceSelection::default();
                let mut local = ServiceSelection::default();
                for ordinal in 0..size {
                    let first = remote.select(&catalog, hash, size as u32).await?;
                    let choices = match local.next_choices() {
                        Some(current) => current,
                        None => {
                            let page = service_relay::Page {
                                revision: 1,
                                index: [1; 32],
                                root: hash,
                                members: remote
                                    .page
                                    .iter()
                                    .map(|(n, b)| (n.bytes(), b.bytes()))
                                    .collect(),
                                remaining: remote.remaining + 1,
                                complete: remote.complete,
                            };
                            local.install_relay_page(page, 1, 1)?.1
                        }
                    };
                    assert_eq!(
                        choices, first,
                        "relay cursor at ordinal {ordinal} of {size}"
                    );
                }
                // A standalone seek key need not be an enrolled node. Every
                // first choice must still belong to the verified index.
                let mut external = ServiceSelection {
                    seek: Some([0xe7; 16]),
                    ..Default::default()
                };
                let mut served = std::collections::BTreeSet::new();
                for _ in 0..size {
                    let page = external.select(&catalog, hash, size as u32).await?;
                    assert!(served.insert(page[0]));
                }
                assert_eq!(served, reference.iter().copied().collect());
                let watch = catalog
                    .watch_candidates(Some(hash), size as u32, (0, 1))
                    .await;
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
                cursor.seek = Some(reference[start - 1].0.bytes());
                for ordinal in start..start + size + 1 {
                    let timeout = Duration::from_secs(1);
                    assert!(cursor.hint(&catalog, 2, timeout).await?.is_none());
                    let candidates = match cursor.hint(&catalog, 1, timeout).await? {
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
