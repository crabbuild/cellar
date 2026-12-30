// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Real conditional object-store operations with dropped responses. No fake
//! publication successes, voter claims or Raft authority are synthesized here.

use super::*;
use anyhow::{Context, Result};
use cellule::raft::verification::{
    Catalog, CatalogError, CatalogOptions, InitialMember, NamespaceConfig,
};
use cellule::sdk::ExecutionDomain;
use cellule_logic::consensus::{MemberId, NodeId};
use object_store::{path::Path, ObjectStore};
use std::{
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

#[path = "cell_group_directory_transition.rs"]
mod transition;
pub(super) use transition::{seal_authorization_cancel_race, unknown_transition_authorization};

#[path = "cell_group_directory_fixture.rs"]
mod fixture;
use fixture::{assigned, birth_spec, operation, split, Fixture};

#[path = "cell_group_birth_validation.rs"]
mod birth_validation;
pub(super) use birth_validation::current_birth_reads_overlap;

pub(super) async fn lost_genesis_confirmation() -> Result<()> {
    let f = Fixture::new(DirectoryLimits::default()).await?;
    let intent = f
        .directory
        .prepare_standby_initialization(operation(72001))?;
    // The initial create committed but neither its response nor the head
    // read-back arrived. Only this exact genesis can finish installing its pin.
    f.store.fail_head_after.store(true, Ordering::Release);
    f.store
        .fail_head_confirmation
        .store(true, Ordering::Release);
    assert!(matches!(
        f.run(f.directory.publish(&intent)).await,
        Err(CatalogError::Unconfirmed)
    ));
    let reopened = f.reopen().await?;
    let competing = reopened.prepare_standby_initialization(operation(72002))?;
    assert!(matches!(
        f.run(reopened.publish(&competing)).await,
        Err(CatalogError::Conflict(_))
    ));
    let retry = reopened.decode_mutation(intent.encode())?;
    let receipt = f.run(reopened.publish(&retry)).await?;
    assert_eq!(receipt.revision(), 1);
    assert_eq!(f.run(reopened.publication(&retry)).await?, Some(receipt));
    f.domain.shutdown().await;
    Ok(())
}

pub(super) async fn standby_initialization() -> Result<()> {
    let f = Fixture::new(DirectoryLimits::default()).await?;
    anyhow::ensure!(f.run(f.directory.observe()).await.is_err());
    anyhow::ensure!(f
        .directory
        .prepare_initialization(operation(72000), &[])
        .is_err());
    let intent = f
        .directory
        .prepare_standby_initialization(operation(72001))?;
    let saved = intent.encode().to_vec();
    f.store.fail_head_after.store(true, Ordering::Release);
    let accepted = f.run(f.directory.publish(&intent)).await?;
    anyhow::ensure!(accepted.revision() == 1 && accepted.tree_digest().is_none());
    let reopened = f.reopen().await?;
    let retry = reopened.decode_mutation(&saved)?;
    anyhow::ensure!(f.run(reopened.publish(&retry)).await? == accepted);
    let view = f.run(reopened.observe()).await?;
    let page = f.run(reopened.group_page(&view, None, 16)).await?;
    anyhow::ensure!(view.groups() == 0 && page.routes.is_empty() && page.next.is_none());
    anyhow::ensure!(matches!(
        f.run(reopened.lookup(&view, &CellId::new("not-enrolled")?))
            .await,
        Err(CatalogError::Conflict(_))
    ));
    let head = f.key("head");
    let bytes = f.store.inner.get(&head).await?.bytes().await?;
    f.store.inner.delete(&head).await?;
    anyhow::ensure!(f.run(reopened.observe()).await.is_err());
    anyhow::ensure!(f.run(reopened.publish(&retry)).await.is_err());
    f.store.inner.put(&head, bytes.into()).await?;
    anyhow::ensure!(f.run(reopened.observe()).await?.digest() == view.digest());
    anyhow::ensure!(f.store.listing_calls.load(Ordering::Acquire) == 0);
    f.domain.shutdown().await;
    Ok(())
}

pub(super) async fn standby_import() -> Result<()> {
    let f = Fixture::new(DirectoryLimits::default()).await?;
    let intent = f
        .directory
        .prepare_standby_initialization(operation(72200))?;
    f.run(f.directory.publish(&intent)).await?;
    let standby = f.run(f.directory.observe()).await?;
    let route =
        f.directory
            .prepare_group_birth(birth_spec(&assigned(72201, CellRange::all(), 1)))?;
    let first = f.directory.prepare_initialization_at(
        &standby,
        operation(72202),
        std::slice::from_ref(route.route()),
    )?;
    let cut = f
        .run(f.directory.freeze_group_births(operation(72203)))
        .await?;
    anyhow::ensure!(cut.is_empty());
    let frozen = f.run(f.directory.observe()).await?;
    anyhow::ensure!(frozen.revision() == 2 && frozen.groups() == 0);
    anyhow::ensure!(f
        .run(f.directory.group_page(&frozen, None, 16))
        .await?
        .routes
        .is_empty());
    anyhow::ensure!(matches!(
        f.run(f.directory.publish(&first)).await,
        Err(CatalogError::BirthsFrozen)
    ));
    let reopened = f.reopen().await?;
    anyhow::ensure!(f
        .run(reopened.freeze_group_births(operation(72203)))
        .await?
        .is_empty());
    anyhow::ensure!(f.run(reopened.observe()).await?.digest() == frozen.digest());
    f.domain.shutdown().await;
    Ok(())
}

pub(super) async fn standby_first_ranges() -> Result<()> {
    let f = Fixture::new(DirectoryLimits::default()).await?;
    let empty = f
        .directory
        .prepare_standby_initialization(operation(72100))?;
    let receipt = f.run(f.directory.publish(&empty)).await?;
    let standby = f.run(f.directory.observe()).await?;
    let mut routes = ranges(3);
    f.reserve(&mut routes).await?;
    let first = f
        .directory
        .prepare_initialization_at(&standby, operation(72101), &routes)?;
    let loser = f
        .directory
        .prepare_initialization_at(&standby, operation(72102), &routes)?;
    // Lose confirmation after the real root CAS. Reopen and retry the original
    // canonical intent; neither a timeout nor another operation can rebase it.
    let saved = first.encode().to_vec();
    f.store
        .fail_head_confirmation
        .store(true, Ordering::Release);
    anyhow::ensure!(matches!(
        f.run(f.directory.publish(&first)).await,
        Err(CatalogError::Unconfirmed)
    ));
    f.store.fail_read.store(false, Ordering::Release);
    let reopened = f.reopen().await?;
    let accepted = f
        .run(reopened.publish(&reopened.decode_mutation(&saved)?))
        .await?;
    anyhow::ensure!(accepted.revision() == 2 && accepted.tree_digest().is_some());
    anyhow::ensure!(matches!(
        f.run(f.directory.publish(&loser)).await,
        Err(CatalogError::Conflict(_))
    ));
    let active = f.run(reopened.observe()).await?;
    anyhow::ensure!(active.groups() == 3 && active.digest() != standby.digest());
    anyhow::ensure!(reopened
        .prepare_initialization_at(&active, operation(72103), &routes)
        .is_err());
    // A standby receipt stays historical after ranges exist. Replaying its
    // operation cannot remove or replace the selected partition.
    anyhow::ensure!(
        f.run(reopened.publish(&reopened.decode_mutation(empty.encode())?))
            .await?
            == receipt
    );
    anyhow::ensure!(f.run(reopened.observe()).await?.digest() == active.digest());
    let page = f.run(reopened.group_page(&active, None, 16)).await?;
    anyhow::ensure!(page.routes == routes && page.next.is_none());
    anyhow::ensure!(f.store.listing_calls.load(Ordering::Acquire) == 0);
    f.domain.shutdown().await;
    Ok(())
}

pub(super) async fn group_import_freeze() -> Result<()> {
    let f = Fixture::new(DirectoryLimits::default()).await?;
    let mut selected = ranges(3);
    f.reserve(&mut selected).await?;
    let genesis = f
        .directory
        .prepare_initialization(operation(71000), &selected)?;
    f.run(f.directory.publish(&genesis)).await?;
    let before = f.run(f.directory.observe()).await?;
    let mut children = split(&selected[1], 71001);
    f.reserve(&mut children).await?;
    let stale =
        f.directory
            .prepare_replacement(&before, operation(71002), &selected[1..2], &children)?;
    let pending =
        f.directory
            .prepare_group_birth(birth_spec(&assigned(71003, CellRange::all(), 2)))?;
    f.run(f.directory.reserve_group_birth(&pending)).await?;
    let delayed =
        f.directory
            .prepare_group_birth(birth_spec(&assigned(71004, CellRange::all(), 2)))?;
    f.store
        .birth_inventory_cas_hang
        .store(true, Ordering::Release);
    f.store
        .hold_next_birth_inventory_cas
        .store(true, Ordering::Release);
    let writer = f.run(f.directory.reserve_group_birth(&delayed));
    let freezer = async {
        let reached = f
            .run(cellule::asyncrt::timeout(Duration::from_secs(5), async {
                while !f.store.birth_inventory_cas_waiting.load(Ordering::Acquire) {
                    tokio::task::yield_now().await;
                }
            }))
            .await;
        // Lose the reply after the actual namespace freeze CAS. The original
        // operation must reconcile; no successful CAS is synthesized.
        f.store
            .fail_birth_inventory_after
            .store(true, Ordering::Release);
        let frozen = if reached.is_ok() {
            f.run(f.directory.freeze_group_births(operation(71005)))
                .await
        } else {
            Err(CatalogError::Unconfirmed)
        };
        f.store
            .birth_inventory_cas_hang
            .store(false, Ordering::Release);
        f.store.birth_inventory_cas_resume.notify_waiters();
        frozen
    };
    let (delayed_result, frozen) = tokio::join!(writer, freezer);
    anyhow::ensure!(matches!(delayed_result, Err(CatalogError::BirthsFrozen)));
    let frozen = frozen?;
    anyhow::ensure!(frozen.len() == 6 && !frozen.is_empty());
    anyhow::ensure!(frozen.operation() == operation(71005));
    anyhow::ensure!(matches!(
        f.run(f.directory.publish(&stale)).await,
        Err(CatalogError::BirthsFrozen)
    ));
    let new = f
        .directory
        .prepare_group_birth(birth_spec(&assigned(71006, CellRange::all(), 2)))?;
    anyhow::ensure!(matches!(
        f.run(f.directory.reserve_group_birth(&new)).await,
        Err(CatalogError::BirthsFrozen)
    ));
    anyhow::ensure!(matches!(
        f.run(f.directory.freeze_group_births(operation(71007)))
            .await,
        Err(CatalogError::Conflict(_))
    ));
    let after = f.run(f.directory.observe()).await?;
    anyhow::ensure!(after.digest() != before.digest() && after.groups() == 3);
    for route in &selected {
        // Lazy selected births remain live; no cell is chosen to stand in for
        // the physical group. Their voters still need real bootstrap/quorum.
        let birth = f.run(f.directory.materialize_selected_group(route)).await?;
        anyhow::ensure!(birth.route() == route);
    }
    let reopened = f.reopen().await?;
    let retried = f
        .run(reopened.freeze_group_births(operation(71005)))
        .await?;
    anyhow::ensure!(retried.len() == frozen.len() && retried.operation() == frozen.operation());
    anyhow::ensure!(f.store.listing_calls.load(Ordering::Acquire) == 0);
    Ok(())
}

fn ranges(count: usize) -> Vec<GroupRoute> {
    let ns = route().history.namespace;
    let mut keys: Vec<_> = (1..count)
        .map(|i| cell_routing_key(ns, &CellId::new(format!("boundary-{i}")).unwrap()))
        .collect();
    keys.sort();
    let mut lower = CellBound::NegativeInfinity;
    let mut result = vec![];
    for (i, upper) in keys
        .into_iter()
        .map(CellBound::Key)
        .chain([CellBound::PositiveInfinity])
        .enumerate()
    {
        result.push(assigned(
            i as u64 + 1,
            CellRange::new(lower, upper.clone()).unwrap(),
            1,
        ));
        lower = upper;
    }
    result
}

/// A paged first map up to the directory's group bound selects every route in
/// one pass: one created range page per route, read back once, and no tree walk.
pub async fn wide_initial_selection() -> Result<()> {
    let limits = DirectoryLimits {
        max_groups: 300,
        ..DirectoryLimits::default()
    };
    let f = Fixture::new(limits).await?;
    let d = &f.directory;
    assert!(matches!(
        d.prepare_initialization(operation(73000), &ranges(301)),
        Err(CatalogError::Limit)
    ));
    let mut initial = ranges(300);
    f.reserve(&mut initial).await?;
    let init = d.prepare_initialization(operation(73001), &initial)?;
    let saved = init.encode().to_vec();
    anyhow::ensure!(
        saved.len() > 64 * 1024,
        "300 routes need continuation pages"
    );
    let puts = f.store.range_page_puts.load(Ordering::Acquire);
    let reads = f.store.range_page_reads.load(Ordering::Acquire);
    // Lose the read after the genesis head create; a reopened owner retries the
    // exact persisted bytes and resumes only that identical first head.
    f.store
        .fail_head_confirmation
        .store(true, Ordering::Release);
    anyhow::ensure!(f.run(d.publish(&init)).await.is_err());
    f.store.fail_read.store(false, Ordering::Release);
    anyhow::ensure!(f.store.range_page_puts.load(Ordering::Acquire) - puts == 300);
    anyhow::ensure!(f.store.range_page_reads.load(Ordering::Acquire) - reads == 300);
    let reopened = f.reopen().await?;
    let accepted = f
        .run(reopened.publish(&reopened.decode_mutation(&saved)?))
        .await?;
    anyhow::ensure!(accepted.revision() == 1 && accepted.tree_digest().is_some());
    let view = f.run(reopened.observe()).await?;
    anyhow::ensure!(view.groups() == 300);
    let mut routes = Vec::new();
    let mut cursor = None;
    loop {
        let page = f
            .run(reopened.group_page(&view, cursor.as_ref(), 128))
            .await?;
        routes.extend(page.routes);
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    anyhow::ensure!(routes == initial);
    for i in 0..100 {
        let cell = CellId::new(format!("wide-{i}"))?;
        let (found, reads) = fault::count_reads(f.run(reopened.lookup(&view, &cell))).await;
        anyhow::ensure!(
            reads.values().sum::<usize>() <= 9,
            "one AVL path: {reads:?}"
        );
        let key = cell_routing_key(f.config.namespace, &cell);
        anyhow::ensure!(found?.range.contains(&key));
    }
    anyhow::ensure!(f.store.listing_calls.load(Ordering::Acquire) == 0);
    f.domain.shutdown().await;
    Ok(())
}

pub async fn inventory_pages() -> Result<()> {
    let f = Fixture::new(DirectoryLimits {
        max_cached_pages: 2,
        max_cache_bytes: 2 * 64 * 1024,
        ..DirectoryLimits::default()
    })
    .await?;
    let d = &f.directory;
    let mut initial = ranges(7);
    f.reserve(&mut initial).await?;
    let init = d.prepare_initialization(operation(991), &initial)?;
    f.run(d.publish(&init)).await?;
    let view = f.run(d.observe()).await?;
    for limit in [0, 129] {
        assert!(f.run(d.group_page(&view, None, limit)).await.is_err());
    }
    let page = f.run(d.group_page(&view, None, 2)).await?;
    assert_eq!(page.routes, initial[..2]);
    let first_cursor = page.next.context("seven groups require a second page")?;

    let mut replacement = split(&initial[0], 992);
    f.reserve(&mut replacement).await?;
    let mutation = d.prepare_replacement(&view, operation(993), &initial[..1], &replacement)?;
    f.run(d.publish(&mutation)).await?;
    let current = f.run(d.observe()).await?;
    assert_eq!(current.groups(), 8);
    assert!(f
        .run(d.group_page(&current, Some(&first_cursor), 2))
        .await
        .is_err());
    let reopened = f.reopen().await?;
    assert!(f.run(reopened.group_page(&view, None, 2)).await.is_err());

    let mut routes = page.routes;
    let mut cursor = Some(first_cursor);
    while let Some(after) = cursor {
        let page = f.run(d.group_page(&view, Some(&after), 2)).await?;
        assert!(!page.routes.is_empty() && page.routes.len() <= 2);
        routes.extend(page.routes);
        cursor = page.next;
    }
    assert_eq!(routes, initial);
    let page = f.run(d.group_page(&current, None, 128)).await?;
    let expected: Vec<_> = replacement
        .into_iter()
        .chain(initial.into_iter().skip(1))
        .collect();
    assert_eq!(page.routes, expected);
    assert!(page.next.is_none());
    let usage = d.cache_usage()?;
    assert!(usage.0 <= f.limits.max_cached_pages && usage.1 <= f.limits.max_cache_bytes);
    assert_eq!(f.store.listing_calls.load(Ordering::Acquire), 0);
    f.domain.shutdown().await;
    Ok(())
}

pub async fn single_owner() -> Result<()> {
    let f = Fixture::new(DirectoryLimits::default()).await?;
    let d = &f.directory;
    let mut initial = ranges(2);
    f.reserve(&mut initial).await?;
    let init = d.prepare_initialization(operation(1), &initial)?;
    for bad in [
        vec![],
        vec![initial[0].clone()],
        vec![initial[1].clone(), initial[0].clone()],
        vec![initial[0].clone(), initial[0].clone()],
    ] {
        assert!(d.prepare_initialization(operation(2), &bad).is_err());
    }
    let mut duplicate = initial.clone();
    duplicate[1].history.group = duplicate[0].history.group;
    assert!(d.prepare_initialization(operation(2), &duplicate).is_err());
    let mut wrong_epoch = initial.clone();
    wrong_epoch[0].epoch = RouteEpoch::new(2)?;
    assert!(d
        .prepare_initialization(operation(2), &wrong_epoch)
        .is_err());
    f.run(d.publish(&init)).await?;
    let view = f.run(d.observe()).await?;
    let mut left = split(&initial[0], 100);
    let mut right = split(&initial[1], 200);
    f.reserve(&mut left).await?;
    f.reserve(&mut right).await?;
    let a = d.prepare_replacement(&view, operation(2), &initial[..1], &left)?;
    let b = d.prepare_replacement(&view, operation(3), &initial[1..], &right)?;
    let mut stale_parent = initial[0].clone();
    stale_parent.birth_digest = [22; 32];
    let stale = d.prepare_replacement(&view, operation(4), &[stale_parent], &left)?;
    assert!(f.run(d.publish(&stale)).await.is_err());
    f.store.range_before.armed.store(true, Ordering::Release);
    let entered = f.store.range_before.entered.notified();
    let (loser, winner) = f
        .run(cellule::asyncrt::timeout(Duration::from_secs(15), async {
            tokio::join!(d.publish(&a), async {
                entered.await;
                let result = d.publish(&b).await;
                f.store.range_before.resume.notify_one();
                result
            })
        }))
        .await?;
    assert!(matches!(loser, Err(CatalogError::Conflict(_))));
    assert_eq!(winner?.revision(), 2);
    let after = f.run(d.observe()).await?;
    assert_eq!(after.groups(), 3);
    assert_eq!(view.groups(), 2);
    assert!(matches!(
        f.run(d.publish(&a)).await,
        Err(CatalogError::Conflict(_))
    ));
    // Previously assigned group IDs stay reserved even after range replacement.
    let mut reused = assigned(201, initial[0].range.clone(), 2);
    reused.history.incarnation = IncarnationId::new([42; 16])?;
    let reused = d.prepare_replacement(&after, operation(5), &initial[..1], &[reused])?;
    assert!(matches!(
        f.run(d.publish(&reused)).await,
        Err(CatalogError::Conflict(_))
    ));
    for i in 0..100 {
        let cell = CellId::new(format!("check-{i}"))?;
        let key = cell_routing_key(f.config.namespace, &cell);
        let old = initial.iter().find(|r| r.range.contains(&key)).unwrap();
        let expected = if old == &initial[0] {
            old
        } else {
            right.iter().find(|r| r.range.contains(&key)).unwrap()
        };
        assert_eq!(&f.run(d.lookup(&after, &cell)).await?, expected);
        assert_eq!(&f.run(d.lookup(&view, &cell)).await?, old);
    }
    assert_eq!(f.store.listing_calls.load(Ordering::Acquire), 0);
    f.domain.shutdown().await;
    Ok(())
}

pub async fn bounded_discovery() -> Result<()> {
    let limits = DirectoryLimits {
        max_cached_pages: 4,
        max_cache_bytes: 4 * 64 * 1024,
        operation_timeout_ms: 30_000,
        ..Default::default()
    };
    let f = Fixture::new(limits).await?;
    let d = &f.directory;
    let mut initial = ranges(128);
    f.reserve(&mut initial).await?;
    let init = d.prepare_initialization(operation(1), &initial)?;
    f.run(d.publish(&init)).await?;
    let view = f.run(d.observe()).await?;
    for i in 0..300 {
        let cell = CellId::new(format!("lookup-{i}"))?;
        let (found, reads) = fault::count_reads(f.run(d.lookup(&view, &cell))).await;
        assert!(
            reads.values().sum::<usize>() <= 8,
            "lookup must read one AVL path: {reads:?}"
        );
        assert!(reads.keys().all(|k| k.contains("/cell-groups/ranges/")));
        let key = cell_routing_key(f.config.namespace, &cell);
        assert_eq!(
            &found?,
            initial.iter().find(|r| r.range.contains(&key)).unwrap()
        );
        let (pages, bytes) = d.cache_usage()?;
        assert!(pages <= 4 && bytes <= limits.max_cache_bytes);
    }
    let parent = &initial[63];
    let mut children = split(parent, 1000);
    f.reserve(&mut children).await?;
    let mutation =
        d.prepare_replacement(&view, operation(2), std::slice::from_ref(parent), &children)?;
    let before = f.store.range_page_puts.load(Ordering::Acquire);
    f.run(d.publish(&mutation)).await?;
    let pages = f.store.range_page_puts.load(Ordering::Acquire) - before;
    assert!(
        pages <= 64,
        "one split rewrote {pages} pages for 128 groups"
    );
    let after = f.run(d.observe()).await?;
    assert_eq!(after.groups(), 129);
    let mut merged = assigned(2000, parent.range.clone(), 3);
    f.reserve(std::slice::from_mut(&mut merged)).await?;
    let merge = d.prepare_replacement(
        &after,
        operation(3),
        &children,
        std::slice::from_ref(&merged),
    )?;
    f.run(d.publish(&merge)).await?;
    let final_view = f.run(d.observe()).await?;
    assert_eq!(final_view.groups(), 128);
    let catalog = Catalog::new(f.store.clone(), CatalogOptions::default())?;
    let namespace = f.run(catalog.existing_namespace(f.config.clone())).await?;
    let warm = RangeDirectory::new(namespace, DirectoryLimits::default())?;
    let warm_view = f.run(warm.observe()).await?;
    let cell = CellId::new("warm-cell")?;
    f.run(warm.lookup(&warm_view, &cell)).await?;
    let (result, reads) = fault::count_reads(f.run(warm.lookup(&warm_view, &cell))).await;
    result?;
    assert!(
        reads.is_empty(),
        "cached route lookup must not refresh S3 metadata"
    );
    assert_eq!(f.store.listing_calls.load(Ordering::Acquire), 0);
    f.domain.shutdown().await;
    Ok(())
}

pub async fn recovery() -> Result<()> {
    let f = Fixture::new(DirectoryLimits::default()).await?;
    let d = &f.directory;
    let mut initial = ranges(1);
    f.reserve(&mut initial).await?;
    let init = d.prepare_initialization(operation(1), &initial)?;
    f.run(d.publish(&init)).await?;
    let view = f.run(d.observe()).await?;
    let mut children = split(&initial[0], 100);
    f.reserve(&mut children).await?;
    let first = d.prepare_replacement(&view, operation(2), &initial, &children)?;
    f.store.fail_head_after.store(true, Ordering::Release);
    f.store
        .fail_head_confirmation
        .store(true, Ordering::Release);
    assert!(matches!(
        f.run(d.publish(&first)).await,
        Err(CatalogError::Unconfirmed)
    ));
    let restarted = f.reopen().await?;
    let retry = restarted.decode_mutation(first.encode())?;
    let selected = f.run(restarted.observe()).await?;
    assert_eq!(selected.revision(), 2);
    let mut second_children = split(&children[0], 200);
    f.reserve(&mut second_children).await?;
    let second =
        restarted.prepare_replacement(&selected, operation(3), &children[..1], &second_children)?;
    let latest_publication = f.run(restarted.publish(&second)).await?;
    let journal_key = f.key(&format!(
        "journal/{}",
        hex::encode(latest_publication.journal_digest())
    ));
    let (result, reads) = fault::count_reads(f.run(restarted.publication(&second))).await;
    assert_eq!(result?, Some(latest_publication));
    assert_eq!(reads.get(journal_key.as_ref()), Some(&1));
    let conflicting = restarted.prepare_replacement(
        &selected,
        operation(3),
        &children[1..],
        &split(&children[1], 300),
    )?;
    assert!(matches!(
        f.run(restarted.publication(&conflicting)).await,
        Err(CatalogError::Conflict(_))
    ));
    assert!(
        fault::missing_read(journal_key.to_string(), f.run(restarted.observe()))
            .await
            .is_err(),
        "a head without its selected journal cannot be observed as valid"
    );
    let receipt = f.run(restarted.publish(&retry)).await?;
    assert_eq!(
        receipt.revision(),
        2,
        "retry finds its own publication after a later CAS"
    );
    assert_eq!(f.run(restarted.publication(&retry)).await?, Some(receipt));
    let latest = f.run(restarted.observe()).await?;
    let reused = restarted.prepare_replacement(
        &latest,
        operation(2),
        &children[1..],
        &split(&children[1], 300),
    )?;
    assert!(matches!(
        f.run(restarted.publish(&reused)).await,
        Err(CatalogError::Conflict(_))
    ));
    assert!(
        restarted.lookup(&view, &CellId::new("x")?).await.is_err(),
        "old process view cannot attach to a new owner"
    );
    // Cold discovery must verify the selected immutable page, not just its name.
    let cold = f.reopen().await?;
    let cold_view = f.run(cold.observe()).await?;
    let cell = CellId::new("corruption-probe")?;
    let (result, reads) = fault::count_reads(f.run(cold.lookup(&cold_view, &cell))).await;
    result?;
    let path = reads
        .keys()
        .find(|k| k.contains("/ranges/"))
        .context("range read")?
        .clone();
    let original = f
        .store
        .inner
        .get(&Path::from(path.clone()))
        .await?
        .bytes()
        .await?;
    let mut corrupt = original.to_vec();
    *corrupt.last_mut().unwrap() ^= 1;
    f.store
        .inner
        .put(&Path::from(path.clone()), corrupt.into())
        .await?;
    let fresh = f.reopen().await?;
    let fresh_view = f.run(fresh.observe()).await?;
    assert!(f.run(fresh.lookup(&fresh_view, &cell)).await.is_err());
    f.store
        .inner
        .put(&Path::from(path.clone()), original.into())
        .await?;
    assert!(
        fault::missing_read(path, f.run(fresh.lookup(&fresh_view, &cell)))
            .await
            .is_err()
    );
    f.store.inner.delete(&f.key("head")).await?;
    assert!(f.run(restarted.observe()).await.is_err());
    assert!(
        f.run(restarted.publish(&init)).await.is_err(),
        "missing occupied metadata cannot reinitialize"
    );
    assert!(matches!(
        f.store.inner.get(&f.key("head")).await,
        Err(object_store::Error::NotFound { .. })
    ));
    f.domain.shutdown().await;
    Ok(())
}

pub async fn genesis_race() -> Result<()> {
    let f = Fixture::new(DirectoryLimits::default()).await?;
    let d = &f.directory;
    let mut initial = ranges(1);
    f.reserve(&mut initial).await?;
    let init = d.prepare_initialization(operation(1), &initial)?;
    f.store
        .range_genesis_after
        .armed
        .store(true, Ordering::Release);
    let entered = f.store.range_genesis_after.entered.notified();
    let (first, second) = f
        .run(cellule::asyncrt::timeout(Duration::from_secs(15), async {
            tokio::join!(d.publish(&init), async {
                entered.await;
                let result = async {
                    let receipt = d.publish(&init).await?;
                    let view = d.observe().await?;
                    let mut children = split(&initial[0], 100);
                    f.reserve(&mut children).await?;
                    let replacement =
                        d.prepare_replacement(&view, operation(2), &initial, &children)?;
                    d.publish(&replacement).await?;
                    Ok::<_, CatalogError>(receipt)
                }
                .await;
                f.store.range_genesis_after.resume.notify_one();
                result
            })
        }))
        .await?;
    assert_eq!(first?, second?);
    assert_eq!(f.run(d.observe()).await?.revision(), 2);
    f.domain.shutdown().await;
    Ok(())
}

pub async fn churn() -> Result<()> {
    let f = Fixture::new(DirectoryLimits {
        max_cached_pages: 3,
        max_cache_bytes: 3 * 64 * 1024,
        operation_timeout_ms: 30_000,
        ..Default::default()
    })
    .await?;
    let d = &f.directory;
    let mut initial = ranges(16);
    f.reserve(&mut initial).await?;
    let init = d.prepare_initialization(operation(1), &initial)?;
    f.run(d.publish(&init)).await?;
    let original_view = f.run(d.observe()).await?;
    // The oracle is an independently maintained flat partition. Alternate
    // splitting and merging different interior ranges so deletions exercise
    // successor replacement and rotations, rather than undoing the last split.
    let mut expected = initial.clone();
    for step in 0..80_usize {
        let view = f.run(d.observe()).await?;
        let position = (step * 7 + 3) % (expected.len() - 1);
        let id = 1000 + step as u64 * 10;
        let (parents, mut children) = if step % 2 == 0 {
            let parent = expected[position].clone();
            let children = split(&parent, id);
            (vec![parent], children)
        } else {
            let parents = expected[position..position + 2].to_vec();
            let range = parents[0].range.merge(&parents[1].range)?;
            let epoch = parents.iter().map(|r| r.epoch.get()).max().unwrap() + 1;
            (parents, vec![assigned(id, range, epoch)])
        };
        f.reserve(&mut children).await?;
        let mutation =
            d.prepare_replacement(&view, operation(step as u64 + 2), &parents, &children)?;
        let receipt = f.run(d.publish(&mutation)).await?;
        expected.splice(position..position + parents.len(), children);
        let after = f.run(d.observe()).await?;
        assert_eq!(after.revision(), step as u64 + 2);
        assert_eq!(after.groups() as usize, expected.len());
        assert_eq!(f.run(d.publication(&mutation)).await?, Some(receipt));
        // Probe every boundary itself (half-open ownership) plus independent
        // cell keys that are not selected from the tree under test.
        let probes = expected
            .iter()
            .filter_map(|r| match r.range.lower() {
                CellBound::Key(key) => Some(key.cell().clone()),
                _ => None,
            })
            .chain((0..32).map(|i| CellId::new(format!("churn-{i}")).unwrap()));
        for cell in probes {
            let key = cell_routing_key(f.config.namespace, &cell);
            let owners: Vec<_> = expected.iter().filter(|r| r.range.contains(&key)).collect();
            assert_eq!(owners.len(), 1);
            assert_eq!(&f.run(d.lookup(&after, &cell)).await?, owners[0]);
            let old = initial.iter().find(|r| r.range.contains(&key)).unwrap();
            assert_eq!(&f.run(d.lookup(&original_view, &cell)).await?, old);
        }
        assert!(d.cache_usage()?.0 <= 3);
    }
    let restarted = f.reopen().await?;
    assert_eq!(f.run(restarted.observe()).await?.revision(), 81);
    assert_eq!(f.run(restarted.publish(&init)).await?.revision(), 1);
    assert_eq!(f.store.listing_calls.load(Ordering::Acquire), 0);
    f.domain.shutdown().await;
    Ok(())
}

pub async fn birth_recovery() -> Result<()> {
    let f = Fixture::new(DirectoryLimits::default()).await?;
    let d = &f.directory;
    let request = d.prepare_group_birth(birth_spec(&ranges(1)[0]))?;
    let route = request.route();
    let birth_key = f.key(&format!(
        "births/{}/{}",
        hex::encode(route.history.group.bytes()),
        hex::encode(route.history.incarnation.bytes())
    ));
    let init = d.prepare_initialization(operation(99), std::slice::from_ref(route))?;
    assert!(matches!(
        f.run(d.publish(&init)).await,
        Err(CatalogError::Corrupt(_))
    ));
    assert!(matches!(
        f.store.inner.get(&f.key("head")).await,
        Err(object_store::Error::NotFound { .. })
    ));
    f.run(d.reserve_group_birth(&request)).await?;
    assert!(
        f.run(d.materialize_group_birth(&request)).await.is_err(),
        "an unselected reservation is not a birth"
    );
    f.run(d.publish(&init)).await?;
    assert!(
        matches!(
            f.store.inner.get(&birth_key).await,
            Err(object_store::Error::NotFound { .. })
        ),
        "range publication must not eagerly materialize groups"
    );
    let unknown = fault::missing_read(
        birth_key.to_string(),
        f.run(d.materialize_group_birth(&request)),
    )
    .await;
    assert!(matches!(unknown, Err(CatalogError::Unconfirmed)));
    assert_eq!(
        f.store.inner.get(&birth_key).await?.bytes().await?.as_ref(),
        request.encode(),
        "unknown confirmation follows actual immutable creation"
    );
    let restarted = f.reopen().await?;
    let retry = restarted.decode_group_birth(request.encode())?;
    assert_eq!(retry.route(), request.route());
    let birth = f.run(restarted.materialize_group_birth(&retry)).await?;
    assert_eq!(birth.route(), route);
    let selected = f
        .run(restarted.materialize_selected_history(route.history))
        .await?;
    assert_eq!(selected.route(), route);
    let mut wrong = route.history;
    wrong.incarnation = IncarnationId::new([77; 16])?;
    assert!(matches!(
        f.run(restarted.materialize_selected_history(wrong)).await,
        Err(CatalogError::Fenced)
    ));
    wrong = route.history;
    wrong.namespace = NamespaceId::new([77; 16])?;
    assert!(matches!(
        f.run(restarted.materialize_selected_history(wrong)).await,
        Err(CatalogError::Conflict(_))
    ));

    assert_eq!(birth.creation(), request.creation());
    assert_eq!(birth.voters(), request.voters());
    assert!(birth.learners().is_empty());
    f.run(restarted.require_current_group_birth(&birth)).await?;
    assert!(matches!(
        f.run(d.require_current_group_birth(&birth)).await,
        Err(CatalogError::Conflict(_))
    ));
    assert!(matches!(
        fault::missing_read(
            birth_key.to_string(),
            f.run(restarted.require_current_group_birth(&birth))
        )
        .await,
        Err(CatalogError::Corrupt(_))
    ));
    let mut corrupt = request.encode().to_vec();
    *corrupt.last_mut().unwrap() ^= 1;
    f.store.inner.put(&birth_key, corrupt.into()).await?;
    assert!(matches!(
        f.run(restarted.require_current_group_birth(&birth)).await,
        Err(CatalogError::Corrupt(_))
    ));
    f.store
        .inner
        .put(&birth_key, request.encode().to_vec().into())
        .await?;
    let view = f.run(restarted.observe()).await?;
    let mut children = split(route, 700);
    f.reserve(&mut children).await?;
    let replace = restarted.prepare_replacement(
        &view,
        operation(100),
        std::slice::from_ref(route),
        &children,
    )?;
    f.run(restarted.publish(&replace)).await?;
    assert!(matches!(
        f.run(restarted.require_current_group_birth(&birth)).await,
        Err(CatalogError::Fenced)
    ));
    assert!(matches!(
        f.run(restarted.materialize_group_birth(&retry)).await,
        Err(CatalogError::Fenced)
    ));
    assert!(matches!(
        f.run(restarted.materialize_selected_history(route.history))
            .await,
        Err(CatalogError::Fenced)
    ));
    assert_eq!(
        f.store.inner.get(&birth_key).await?.bytes().await?.as_ref(),
        request.encode()
    );
    assert_eq!(f.store.listing_calls.load(Ordering::Acquire), 0);
    f.domain.shutdown().await;
    Ok(())
}

pub async fn birth_reservations() -> Result<()> {
    let f = Fixture::new(DirectoryLimits::default()).await?;
    let d = &f.directory;
    let route = ranges(1).remove(0);
    let original = d.prepare_group_birth(birth_spec(&route))?;
    assert_eq!(&original.encode()[..9], b"CLRCAT01\xba");
    let mut wrong_domain = original.encode().to_vec();
    wrong_domain[8] = 86;
    assert!(d.decode_group_birth(&wrong_domain).is_err());
    let mut unordered = birth_spec(&route);
    unordered.voters.reverse();
    assert_eq!(
        d.prepare_group_birth(unordered)?.encode(),
        original.encode()
    );
    let key = Path::from(format!(
        "groups/{}",
        hex::encode(route.history.group.bytes())
    ));
    assert!(matches!(
        fault::missing_read(key.to_string(), f.run(d.reserve_group_birth(&original))).await,
        Err(CatalogError::Unconfirmed)
    ));
    let reservation = f.store.inner.get(&key).await?.bytes().await?;
    let payload = serde_json::to_vec(&serde_json::json!({
        "birth": original.encode(),
        "recovery": null,
    }))?;
    let end = 13 + payload.len();
    assert_eq!(reservation.len(), end + 32);
    assert_eq!(&reservation[..9], b"CLRCAT01\xc2");
    assert_eq!(&reservation[9..13], &(payload.len() as u32).to_be_bytes());
    assert_eq!(&reservation[13..end], payload.as_slice());
    assert_eq!(
        &reservation[end..],
        &Sha256::digest(&reservation[..end])[..]
    );
    // A bare birth is no longer a global reservation. The required origin
    // wrapper must not be synthesized while reading an older record.
    f.store
        .inner
        .put(&key, original.encode().to_vec().into())
        .await?;
    assert!(matches!(
        f.run(d.reserve_group_birth(&original)).await,
        Err(CatalogError::Conflict(_))
    ));
    f.store.inner.put(&key, reservation.clone().into()).await?;
    f.run(d.reserve_group_birth(&original)).await?;
    for which in 0..4 {
        let mut spec = birth_spec(&route);
        match which {
            0 => spec.creation = operation(555),
            1 => spec.history.incarnation = IncarnationId::new([55; 16])?,
            2 => spec.voters[0].node = NodeId::new([55; 16])?,
            _ => spec.epoch = RouteEpoch::new(2)?,
        }
        let changed = d.prepare_group_birth(spec)?;
        assert_ne!(changed.encode(), original.encode());
        assert!(matches!(
            f.run(d.reserve_group_birth(&changed)).await,
            Err(CatalogError::Conflict(_))
        ));
    }
    let mut duplicate = birth_spec(&route);
    duplicate.voters[1].node = duplicate.voters[0].node;
    assert!(d.prepare_group_birth(duplicate).is_err());
    let mut wrong_count = birth_spec(&route);
    wrong_count.voters.pop();
    assert!(d.prepare_group_birth(wrong_count).is_err());
    let mut oversized = birth_spec(&route);
    oversized.learners = vec![oversized.voters[0]; 33];
    assert!(matches!(
        d.prepare_group_birth(oversized),
        Err(CatalogError::Limit)
    ));
    for end in 0..original.encode().len() {
        assert!(d.decode_group_birth(&original.encode()[..end]).is_err());
    }
    assert!(d.decode_group_birth(&vec![0; 64 * 1024 + 1]).is_err());
    let mut config = f.config.clone();
    config.namespace = NamespaceId::new([42; 16])?;
    let catalog = Catalog::new(f.store.clone(), CatalogOptions::default())?;
    let foreign = RangeDirectory::new(
        f.run(catalog.open_namespace(config.clone())).await?,
        DirectoryLimits::default(),
    )?;
    assert!(matches!(
        foreign.decode_group_birth(original.encode()),
        Err(CatalogError::Conflict(_))
    ));
    let mut spec = birth_spec(&route);
    spec.history.namespace = config.namespace;
    let competing = foreign.prepare_group_birth(spec)?;
    assert!(matches!(
        f.run(foreign.reserve_group_birth(&competing)).await,
        Err(CatalogError::Conflict(_))
    ));
    f.run(d.reserve_group_birth(&original)).await?;
    // The original reservation survives every conflicting attempt unchanged.
    assert_eq!(
        f.store.inner.get(&key).await?.bytes().await?.as_ref(),
        reservation.as_ref()
    );
    // Configuring a managed policy does not authorize the unmanaged APIs. No
    // fleet permit is fabricated, and refusal must precede any store access.
    config.namespace = NamespaceId::new([43; 16])?;
    config.managed_fleet = Some(serde_json::from_value(serde_json::json!({
        "fleet": vec![44; 16], "catalog": vec![45; 32],
    }))?);
    let managed = RangeDirectory::new(
        f.run(catalog.open_namespace(config.clone())).await?,
        DirectoryLimits::default(),
    )?;
    let mut spec = birth_spec(&route);
    spec.history.namespace = config.namespace;
    assert!(matches!(
        managed.prepare_group_birth(spec),
        Err(CatalogError::ManagedAdmissionRequired)
    ));
    let (result, reads) = fault::count_reads(f.run(managed.reserve_group_birth(&original))).await;
    assert!(matches!(
        result,
        Err(CatalogError::ManagedAdmissionRequired)
    ));
    assert!(reads.is_empty());
    assert!(matches!(
        f.run(managed.materialize_group_birth(&original)).await,
        Err(CatalogError::ManagedAdmissionRequired)
    ));
    assert_eq!(f.store.listing_calls.load(Ordering::Acquire), 0);
    f.domain.shutdown().await;
    Ok(())
}

fn member_options(
    path: &std::path::Path,
    node: u8,
) -> cellule::raft::verification::ReplicaLogOptions {
    use cellule::raft::verification::{LogOpenMode, ReplicaLogOptions};
    use cellule_logic::consensus::{DiskLineage, ProcessGeneration};
    ReplicaLogOptions::new(
        path.to_owned(),
        NodeId::new([node; 16]).unwrap(),
        DiskLineage::new([node + 10; 16]).unwrap(),
        ProcessGeneration::new([1; 16]).unwrap(),
        LogOpenMode::Create,
    )
}

async fn selected_birth(f: &Fixture) -> Result<CellGroupBirth> {
    let d = &f.directory;
    let request = d.prepare_group_birth(birth_spec(&ranges(1)[0]))?;
    f.run(d.reserve_group_birth(&request)).await?;
    let initial =
        d.prepare_initialization(operation(999), std::slice::from_ref(request.route()))?;
    f.run(d.publish(&initial)).await?;
    Ok(f.run(d.materialize_group_birth(&request)).await?)
}

pub async fn member_bootstrap() -> Result<()> {
    use cellule::raft::verification::{LogOpenMode, ReplicaLog};
    use cellule_logic::consensus::ProcessGeneration;
    let f = Fixture::new(DirectoryLimits::default()).await?;
    let birth = selected_birth(&f).await?;
    let temp = tempfile::tempdir()?;
    let mut options = member_options(&temp.path().join("member"), 1);
    let log = f
        .run(ReplicaLog::open(
            options.clone(),
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await?;
    let history = birth.route().history;
    let claim_key = f.key(&format!(
        "claims/{}/{}/0000000000000001",
        hex::encode(history.group.bytes()),
        hex::encode(history.incarnation.bytes())
    ));
    let result = fault::missing_read(
        claim_key.to_string(),
        f.run(f.directory.bootstrap_group_member(&birth, &log)),
    )
    .await;
    assert!(matches!(result, Err(CatalogError::Unconfirmed)));
    let group = log.cell_group(&history)?;
    assert_eq!(group.group_manifest()?.unwrap().route(), birth.route());
    assert_eq!(group.group_manifest()?.unwrap().root().cells(), 0);
    let key = group.numeric_key();
    let claim = f.store.inner.get(&claim_key).await?.bytes().await?;
    assert_eq!(&claim[..9], b"CLRCAT01\xbb");
    let original_engine = log.storage_instance()?;
    log.close().await?;
    options.mode = LogOpenMode::Resume;
    options.process = ProcessGeneration::new([9; 16])?;
    let log = f
        .run(ReplicaLog::open(
            options.clone(),
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await?;
    let reopened = f.reopen().await?;
    // An observation from a different catalog owner never grants admission.
    assert!(matches!(
        f.run(reopened.bootstrap_group_member(&birth, &log)).await,
        Err(CatalogError::Conflict(_))
    ));
    let request = reopened.prepare_group_birth(birth_spec(birth.route()))?;
    let current = f.run(reopened.materialize_group_birth(&request)).await?;
    let permit = f
        .run(reopened.bootstrap_group_member(&current, &log))
        .await?;
    f.run(permit.revalidate()).await?;
    assert_eq!(permit.group().numeric_key(), key);
    assert_eq!(permit.group().identity().scope, history);
    assert_eq!(permit.group().identity().process, options.process);
    assert_eq!(log.storage_instance()?, original_engine);
    assert_eq!(f.store.inner.get(&claim_key).await?.bytes().await?, claim);
    // Corrupt claims are not overwritten or interpreted as absent.
    f.store
        .inner
        .put(&claim_key, b"not-a-claim".to_vec().into())
        .await?;
    assert!(matches!(
        f.run(permit.revalidate()).await,
        Err(CatalogError::Conflict(_))
    ));
    f.store.inner.put(&claim_key, claim.clone().into()).await?;
    drop(permit);
    log.close().await?;
    // Remove only this owned fixture's group state, preserving the actual
    // engine instance and permanent node pin. This exercises the member claim
    // refusal independently of the earlier node-storage pin check.
    let dir = options.directory.join("log").to_string_lossy().into_owned();
    f.domain
        .blocking(move || -> Result<()> {
            let engine = raft_engine::Engine::open(raft_engine::Config {
                dir,
                ..Default::default()
            })?;
            let mut catalog_key = b"g:".to_vec();
            catalog_key.extend_from_slice(&history.group.bytes());
            catalog_key.extend_from_slice(&history.incarnation.bytes());
            let mut batch = raft_engine::LogBatch::default();
            batch.delete(0, catalog_key);
            batch.add_command(key, raft_engine::Command::Clean);
            engine.write(&mut batch, true)?;
            Ok(())
        })?
        .await??;
    let log = f
        .run(ReplicaLog::open(
            options,
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await?;
    assert_eq!(log.storage_instance()?, original_engine);
    assert!(log.cell_groups()?.is_empty());
    assert!(matches!(
        f.run(reopened.bootstrap_group_member(&current, &log)).await,
        Err(CatalogError::LostStableState)
    ));
    assert!(log.cell_groups()?.is_empty());
    log.close().await?;
    let blank = f
        .run(ReplicaLog::open(
            member_options(&temp.path().join("new-path"), 1),
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await?;
    assert!(matches!(
        f.run(reopened.bootstrap_group_member(&current, &blank))
            .await,
        Err(CatalogError::LostStableState)
    ));
    assert!(blank.cell_groups()?.is_empty());
    blank.close().await?;
    assert_eq!(f.store.inner.get(&claim_key).await?.bytes().await?, claim);
    f.domain.shutdown().await;
    Ok(())
}

pub async fn member_fencing() -> Result<()> {
    use cellule::raft::verification::ReplicaLog;
    let f = Fixture::new(DirectoryLimits::default()).await?;
    let birth = selected_birth(&f).await?;
    let temp = tempfile::tempdir()?;
    let foreign = f
        .run(ReplicaLog::open(
            member_options(&temp.path().join("foreign"), 9),
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await?;
    assert!(matches!(
        f.run(f.directory.bootstrap_group_member(&birth, &foreign))
            .await,
        Err(CatalogError::NotInitialMember)
    ));
    assert!(foreign.cell_groups()?.is_empty());
    foreign.close().await?;
    let log = f
        .run(ReplicaLog::open(
            member_options(&temp.path().join("member"), 1),
            Arc::new(cellule_ltx::DirectFileSystem),
        ))
        .await?;
    let permit = f
        .run(f.directory.bootstrap_group_member(&birth, &log))
        .await?;
    let view = f.run(f.directory.observe()).await?;
    let mut children = split(birth.route(), 700);
    f.reserve(&mut children).await?;
    let replace = f.directory.prepare_replacement(
        &view,
        operation(1000),
        std::slice::from_ref(birth.route()),
        &children,
    )?;
    f.run(f.directory.publish(&replace)).await?;
    assert!(matches!(
        f.run(permit.revalidate()).await,
        Err(CatalogError::Fenced)
    ));
    assert_eq!(log.cell_groups()?.len(), 1);
    log.close().await?;
    f.domain.shutdown().await;
    Ok(())
}

fn route_request() -> CellRouteRequest {
    use cellule_logic::consensus::{ClientId, CommandId};
    CellRouteRequest {
        cell: CellHistory {
            cluster: route().history.cluster,
            namespace: route().history.namespace,
            cell: CellId::new("counter-routing").unwrap(),
            incarnation: IncarnationId::new([81; 16]).unwrap(),
        },
        operation: CellRouteOperation::Command(
            CommandId::new(ClientId::new([82; 16]).unwrap(), 7).unwrap(),
        ),
        fingerprint: Sha256::digest(b"canonical command with input and durability").into(),
    }
}

fn routing_limits(max_attempts: u8) -> CellRoutingLimits {
    CellRoutingLimits {
        timeout: Duration::from_secs(10),
        max_attempts,
    }
}

async fn publish_route_split(
    f: &Fixture,
    parent: &GroupRoute,
    cell: &CellId,
) -> Result<GroupRoute> {
    let view = f.run(f.directory.observe()).await?;
    let mut children = split(parent, 700);
    for child in &mut children {
        child.schema_digest = parent.schema_digest;
    }
    f.reserve(&mut children).await?;
    let replace = f.directory.prepare_replacement(
        &view,
        operation(1000),
        std::slice::from_ref(parent),
        &children,
    )?;
    f.run(f.directory.publish(&replace)).await?;
    let key = cell_routing_key(parent.history.namespace, cell);
    Ok(children
        .into_iter()
        .find(|r| r.range.contains(&key))
        .unwrap())
}

pub async fn routing_authentication() -> Result<()> {
    let f = Fixture::new(DirectoryLimits::default()).await?;
    let birth = selected_birth(&f).await?;
    let request = route_request();
    let mut session =
        f.directory
            .routing_session(&f.domain, request.clone(), routing_limits(4), None)?;
    let first = session.begin().await?;
    assert_eq!(first.route(), birth.route());
    session.mark_submitted(&first)?;
    let CellRouteOperation::Command(id) = &request.operation else {
        unreachable!()
    };
    let id = *id;
    let mut reservation = request.clone();
    reservation.operation = CellRouteOperation::BindingReservation(id);
    let mut reserving =
        f.directory
            .routing_session(&f.domain, reservation.clone(), routing_limits(4), None)?;
    let before_move = reserving.begin().await?;
    reserving.mark_submitted(&before_move)?;
    let next = publish_route_split(&f, birth.route(), &request.cell.cell).await?;
    let second = session.redirect(&first, &next).await?;
    assert_eq!(second.route(), &next);
    assert_eq!(second.request(), &request);
    assert_eq!(second.deadline_ms(), first.deadline_ms());
    assert_eq!(second.ordinal(), 2);
    let stale = session.redirect(&first, &next).await.err().unwrap();
    assert!(matches!(stale.reason, CellRoutingFailure::StaleAttempt));
    assert!(stale.ambiguous_command.is_some());
    let third = session.retry(&second).await?;
    assert_eq!(third.request(), first.request());
    assert_eq!(third.deadline_ms(), first.deadline_ms());
    let after_move = reserving.redirect(&before_move, &next).await?;
    let retried = reserving.retry(&after_move).await?;
    assert_eq!(retried.route(), &next);
    assert_eq!(retried.request(), &reservation);
    assert_eq!(retried.deadline_ms(), before_move.deadline_ms());
    let stale = reserving.redirect(&before_move, &next).await.err().unwrap();
    assert_eq!(stale.ambiguous_command, Some(id));

    // Valid-looking but unpublished history must fail catalog confirmation.
    let mut forged = next.clone();
    forged.history.group = GroupId::new([99; 16])?;
    let mut refused = f.directory.routing_session(
        &f.domain,
        request.clone(),
        routing_limits(4),
        Some(first.cached_route()),
    )?;
    let attempt = refused.begin().await?;
    refused.mark_submitted(&attempt)?;
    let (result, reads) = fault::count_reads(refused.redirect(&attempt, &forged)).await;
    let failure = result.err().unwrap();
    assert!(matches!(failure.reason, CellRoutingFailure::InvalidHint));
    assert!(!reads.is_empty());
    assert_eq!(failure.ambiguous_command, Some(id));
    assert!(matches!(
        refused.retry(&attempt).await.err().unwrap().reason,
        CellRoutingFailure::StaleAttempt
    ));

    // Syntactically valid namespace/schema rebinding is rejected before I/O.
    for field in 0..4 {
        let mut wrong = next.clone();
        match field {
            0 => wrong.history.namespace = NamespaceId::new([91; 16])?,
            1 => wrong.history.cluster = ClusterId::new([92; 16])?,
            2 => wrong.schema_digest = [93; 32],
            _ => wrong.epoch = birth.route().epoch,
        }
        let mut session = f.directory.routing_session(
            &f.domain,
            request.clone(),
            routing_limits(4),
            Some(first.cached_route()),
        )?;
        let attempt = session.begin().await?;
        let (result, reads) = fault::count_reads(session.redirect(&attempt, &wrong)).await;
        assert!(matches!(
            result.err().unwrap().reason,
            CellRoutingFailure::InvalidHint
        ));
        assert!(reads.is_empty());
    }
    assert_eq!(f.store.listing_calls.load(Ordering::Acquire), 0);
    f.domain.shutdown().await;
    Ok(())
}

pub async fn routing_cache_and_budget() -> Result<()> {
    let f = Fixture::new(DirectoryLimits::default()).await?;
    let birth = selected_birth(&f).await?;
    let request = route_request();
    let mut origin =
        f.directory
            .routing_session(&f.domain, request.clone(), routing_limits(2), None)?;
    let first = origin.begin().await?;
    let cached = first.cached_route();
    let next = publish_route_split(&f, birth.route(), &request.cell.cell).await?;
    origin.mark_submitted(&first)?;
    let second = origin.redirect(&first, &next).await?;
    let error = origin.retry(&second).await.err().unwrap();
    assert!(matches!(
        error.reason,
        CellRoutingFailure::AttemptsExhausted
    ));
    assert!(error.ambiguous_command.is_some());

    // Cached attempts can use a historical route during a catalog outage.
    // This grants no serving authority: the destination must check its epoch.
    f.store.fail_read.store(true, Ordering::Release);
    let mut known = f.directory.routing_session(
        &f.domain,
        request.clone(),
        routing_limits(2),
        Some(cached.clone()),
    )?;
    let (attempt, reads) = fault::count_reads(known.begin()).await;
    let attempt = attempt?;
    assert!(reads.is_empty());
    assert!(f.store.fail_read.load(Ordering::Acquire));
    assert_eq!(attempt.route(), birth.route());
    assert_eq!(attempt.request(), &request);
    let (retry, reads) = fault::count_reads(known.retry(&attempt)).await;
    assert!(reads.is_empty());
    assert_eq!(retry?.request(), &request);
    let foreign_ticket = known.mark_submitted(&first).unwrap_err();
    assert!(matches!(
        foreign_ticket.reason,
        CellRoutingFailure::StaleAttempt
    ));
    f.store.fail_read.store(false, Ordering::Release);
    let foreign = f.reopen().await?;
    assert!(matches!(
        foreign
            .routing_session(
                &f.domain,
                request.clone(),
                routing_limits(2),
                Some(cached.clone())
            )
            .err()
            .unwrap()
            .reason,
        CellRoutingFailure::InvalidRequest
    ));
    for field in 0..3 {
        let mut wrong = request.clone();
        match field {
            0 => wrong.cell.cell = CellId::new("another-cell")?,
            1 => wrong.cell.incarnation = IncarnationId::new([93; 16])?,
            _ => wrong.fingerprint = [0; 32],
        }
        assert!(matches!(
            f.directory
                .routing_session(&f.domain, wrong, routing_limits(2), Some(cached.clone()))
                .err()
                .unwrap()
                .reason,
            CellRoutingFailure::InvalidRequest
        ));
    }
    for maximum in [0, 17, 255] {
        assert!(f
            .directory
            .routing_session(&f.domain, request.clone(), routing_limits(maximum), None)
            .is_err());
    }
    f.domain.shutdown().await;
    assert!(matches!(
        origin.retry(&second).await.err().unwrap().reason,
        CellRoutingFailure::StaleAttempt
    ));
    Ok(())
}

#[allow(clippy::disallowed_methods)]
pub async fn routing_deadline_and_cancellation() -> Result<()> {
    let f = Fixture::new(DirectoryLimits::default()).await?;
    let birth = selected_birth(&f).await?;
    let request = route_request();
    let mut initial =
        f.directory
            .routing_session(&f.domain, request.clone(), routing_limits(4), None)?;
    let observed = initial.begin().await?;
    let next = publish_route_split(&f, birth.route(), &request.cell.cell).await?;
    let limits = CellRoutingLimits {
        timeout: Duration::from_secs(5),
        max_attempts: 4,
    };
    let mut session = f.directory.routing_session(
        &f.domain,
        request.clone(),
        limits,
        Some(observed.cached_route()),
    )?;
    let attempt = session.begin().await?;
    session.mark_submitted(&attempt)?;
    // Spend most of the original budget before redirecting. The two-second
    // external guard must beat a fresh five-second timeout, but leaves a full
    // second of scheduling tolerance for the original one-second remainder.
    tokio::time::sleep(Duration::from_secs(4)).await;
    let gate = Arc::new(fault::RegistryGate::default());
    gate.armed.store(true, Ordering::Release);
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        fault::gate_read(
            f.key("pin").to_string(),
            gate.clone(),
            session.redirect(&attempt, &next),
        ),
    )
    .await?;
    assert!(!gate.armed.load(Ordering::Acquire));
    let error = result.err().unwrap();
    assert!(matches!(error.reason, CellRoutingFailure::Deadline));
    assert!(error.ambiguous_command.is_some());
    assert!(matches!(
        session.retry(&attempt).await.err().unwrap().reason,
        CellRoutingFailure::StaleAttempt
    ));

    // Dropping discovery cannot reset its attempt budget or accept its ticket.
    let mut cancelled =
        f.directory
            .routing_session(&f.domain, request.clone(), routing_limits(3), None)?;
    let gate = Arc::new(fault::RegistryGate::default());
    gate.armed.store(true, Ordering::Release);
    {
        let call = fault::gate_read(f.key("pin").to_string(), gate.clone(), cancelled.begin());
        tokio::pin!(call);
        match tokio::time::timeout(
            Duration::from_secs(2),
            futures_util::future::select(&mut call, Box::pin(gate.entered.notified())),
        )
        .await?
        {
            futures_util::future::Either::Left((result, _)) => {
                panic!("stalled discovery completed: {}", result.is_ok())
            }
            futures_util::future::Either::Right(((), _pending)) => {}
        }
    }
    assert!(matches!(
        cancelled.begin().await.err().unwrap().reason,
        CellRoutingFailure::StaleAttempt
    ));
    let mut closed = f.directory.routing_session(
        &f.domain,
        request,
        routing_limits(2),
        Some(observed.cached_route()),
    )?;
    f.domain.shutdown().await;
    assert!(matches!(
        closed.begin().await.err().unwrap().reason,
        CellRoutingFailure::Closed
    ));
    Ok(())
}

#[path = "cell_group_routing_cache.rs"]
mod routing_cache;
pub(crate) use routing_cache::{
    bounded_route_hints, cached_operation_discovery, changed_interval_preserves_unaffected_routes,
    old_proof_cannot_cross_a_fence, repair_deadline_keeps_the_observed_publication,
    repair_failure_invalidates_all, retained_revision_honors_invocation_floor, stale_cache_refill,
};

impl Fixture {
    fn key(&self, name: &str) -> Path {
        Path::from(format!(
            "namespaces/{}/cell-groups/{name}",
            hex::encode(self.config.namespace.bytes())
        ))
    }
}
