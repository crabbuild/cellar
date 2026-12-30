// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Paged initial maps: the group bound, canonical continuation and selection.
use super::*;
use crate::asyncrt::ExecutionDomain;
use crate::raft::catalog::{Catalog, InitialMember, NamespaceConfig};
use cellule_logic::consensus::{ClusterId, MemberId, NodeId};

const GROUPS: u32 = 256;

struct Fixture {
    domain: ExecutionDomain,
    directory: RangeDirectory,
}

fn identity(id: u32) -> ProposalId {
    let mut bytes = [5; 16];
    bytes[..4].copy_from_slice(&id.to_be_bytes());
    ProposalId::new(bytes).unwrap()
}

fn namespace() -> NamespaceId {
    NamespaceId::new([2; 16]).unwrap()
}

fn group(prefix: u8, ordinal: usize) -> [u8; 16] {
    let mut id = [prefix; 16];
    id[..8].copy_from_slice(&(ordinal as u64 + 1).to_be_bytes());
    id
}

/// Contiguous epoch-one routes between the given bounds, split at `keys`.
fn cover(
    lower: CellBound,
    upper: CellBound,
    mut keys: Vec<CellKey>,
    epoch: u64,
    prefix: u8,
) -> Vec<GroupRoute> {
    keys.sort();
    let mut lower = lower;
    let mut routes = Vec::new();
    for (ordinal, bound) in keys
        .into_iter()
        .map(CellBound::Key)
        .chain([upper])
        .enumerate()
    {
        routes.push(GroupRoute {
            history: GroupHistory {
                cluster: ClusterId::new([1; 16]).unwrap(),
                namespace: namespace(),
                group: GroupId::new(group(prefix, ordinal)).unwrap(),
                incarnation: IncarnationId::new(group(prefix, ordinal)).unwrap(),
            },
            range: CellRange::new(lower, bound.clone()).unwrap(),
            epoch: RouteEpoch::new(epoch).unwrap(),
            schema_digest: [9; 32],
            birth_digest: [7; 32],
        });
        lower = bound;
    }
    routes
}

/// `count` contiguous epoch-one routes covering the whole key domain.
fn ranges(count: usize) -> Vec<GroupRoute> {
    let keys = (1..count)
        .map(|i| cell_routing_key(namespace(), &CellId::new(format!("split-{i}")).unwrap()))
        .collect();
    cover(
        CellBound::NegativeInfinity,
        CellBound::PositiveInfinity,
        keys,
        1,
        3,
    )
}

fn records(bytes: &[u8]) -> Vec<&[u8]> {
    let mut records = Vec::new();
    let mut rest = bytes;
    while !rest.is_empty() {
        let (record, tail) = record::split(rest, wire::LIMIT).unwrap();
        records.push(record);
        rest = tail;
    }
    records
}

fn encoded(routes: &[GroupRoute], directory: &RangeDirectory) -> Vec<wire::Route> {
    routes
        .iter()
        .map(|route| wire::Route::encode(route, directory).unwrap())
        .collect()
}

impl Fixture {
    async fn new() -> anyhow::Result<Self> {
        let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
        let catalog = Catalog::new(
            Arc::new(object_store::memory::InMemory::new()),
            Default::default(),
        )?;
        let namespace = domain
            .run(catalog.open_namespace(NamespaceConfig::new(
                ClusterId::new([1; 16])?,
                namespace(),
                cellule_logic::NamespaceMode::Raft,
                [9; 32],
            )))
            .await??;
        let limits = DirectoryLimits {
            max_groups: GROUPS,
            ..Default::default()
        };
        let directory = RangeDirectory::new(namespace, limits)?;
        Ok(Self { domain, directory })
    }

    /// Reserve each route's permanent birth; returns the bound routes.
    async fn reserve(&self, routes: Vec<GroupRoute>) -> anyhow::Result<Vec<GroupRoute>> {
        let mut reserved = Vec::with_capacity(routes.len());
        for route in routes {
            let request = self.directory.prepare_group_birth(CellGroupBirthSpec {
                history: route.history,
                range: route.range,
                epoch: route.epoch,
                creation: ProposalId::new(route.history.group.bytes())?,
                voters: (1..=3)
                    .map(|id| InitialMember {
                        member: MemberId::new(id).unwrap(),
                        node: NodeId::new([id as u8; 16]).unwrap(),
                    })
                    .collect(),
                learners: vec![],
            })?;
            self.domain
                .run(self.directory.reserve_group_birth(&request))
                .await??;
            reserved.push(request.route().clone());
        }
        Ok(reserved)
    }

    async fn observe(&self) -> anyhow::Result<DirectoryView> {
        Ok(self.domain.run(self.directory.observe()).await??)
    }
}

#[tokio::test]
async fn initial_map_admits_the_group_bound_and_refuses_one_more() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let d = &f.directory;
    for count in [GROUPS as usize + 1, GROUPS as usize + 64] {
        assert!(matches!(
            d.prepare_initialization(identity(1), &ranges(count)),
            Err(CatalogError::Limit)
        ));
    }
    let routes = f.reserve(ranges(GROUPS as usize)).await?;
    let mutation = d.prepare_initialization(identity(2), &routes)?;
    // Four request records of 64 routes; every record stays bounded.
    let parts = records(mutation.encode());
    assert_eq!(parts.len(), 4);
    assert!(parts.iter().all(|part| part.len() <= wire::LIMIT));
    assert_eq!(record::digest(parts[0]), mutation.digest());
    let publication = f.domain.run(d.publish(&mutation)).await??;
    assert_eq!(publication.revision(), 1);
    let view = f.observe().await?;
    assert_eq!(view.groups(), GROUPS);
    // A balanced tree: every lookup reads one path of ceil(log2(n + 1)) pages.
    assert_eq!(view.head.tree.as_ref().map(|tree| tree.height), Some(9));
    let mut listed = Vec::new();
    let mut cursor = None;
    loop {
        let page = f
            .domain
            .run(d.group_page(&view, cursor.as_ref(), 100))
            .await??;
        listed.extend(page.routes);
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(listed, routes);
    for i in 0..200 {
        let cell = CellId::new(format!("probe-{i}"))?;
        let key = cell_routing_key(namespace(), &cell);
        let found = f.domain.run(d.lookup(&view, &cell)).await??;
        assert!(found.range.contains(&key));
        assert!(routes.contains(&found));
    }
    f.domain.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn every_initial_birth_must_be_reserved_and_bound() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let d = &f.directory;
    let routes = f.reserve(ranges(100)).await?;
    // One unreserved group or one birth bound to other bytes refuses the map
    // before any tree page, journal or head is written.
    let mut unreserved = routes.clone();
    unreserved[70].history.group = GroupId::new(group(9, 70))?;
    let unreserved = d.prepare_initialization(identity(50), &unreserved)?;
    assert!(matches!(
        f.domain.run(d.publish(&unreserved)).await?,
        Err(CatalogError::Corrupt("missing group birth reservation"))
    ));
    let mut rebound = routes.clone();
    rebound[3].birth_digest = [8; 32];
    let rebound = d.prepare_initialization(identity(51), &rebound)?;
    assert!(matches!(
        f.domain.run(d.publish(&rebound)).await?,
        Err(CatalogError::Conflict("group birth reservation binding"))
    ));
    assert!(f.observe().await.is_err());
    let reserved = d.prepare_initialization(identity(52), &routes)?;
    f.domain.run(d.publish(&reserved)).await??;
    assert_eq!(f.observe().await?.groups(), 100);
    f.domain.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn standby_root_admits_a_paged_first_map() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let d = &f.directory;
    let standby = d.prepare_standby_initialization(identity(10))?;
    f.domain.run(d.publish(&standby)).await??;
    let empty = f.observe().await?;
    assert!(matches!(
        d.prepare_initialization_at(&empty, identity(11), &ranges(GROUPS as usize + 1)),
        Err(CatalogError::Limit)
    ));
    // Previously refused above 64 routes; a standby root now pages like genesis.
    let routes = f.reserve(ranges(GROUPS as usize)).await?;
    let first = d.prepare_initialization_at(&empty, identity(12), &routes)?;
    assert_eq!(records(first.encode()).len(), 4);
    let first = d.decode_mutation(first.encode())?;
    assert_eq!(f.domain.run(d.publish(&first)).await??.revision(), 2);
    assert_eq!(f.observe().await?.groups(), GROUPS);
    f.domain.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn paged_intent_retries_exactly_and_retains_every_record() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let d = &f.directory;
    let routes = f.reserve(ranges(130)).await?;
    let mutation = d.prepare_initialization(identity(20), &routes)?;
    let saved = mutation.encode().to_vec();
    let accepted = f.domain.run(d.publish(&mutation)).await??;
    // A lost response retries the exact persisted bytes and reconciles.
    let retry = d.decode_mutation(&saved)?;
    assert_eq!(f.domain.run(d.publish(&retry)).await??, accepted);
    // Another operation over the same routes cannot replace the genesis.
    let other = d.prepare_initialization(identity(21), &routes)?;
    assert!(matches!(
        f.domain.run(d.publish(&other)).await?,
        Err(CatalogError::Conflict(_))
    ));
    let parts = records(&saved);
    assert_eq!(parts.len(), 3);
    for part in parts {
        let key = format!("changes/{}", hex::encode(record::digest(part)));
        let stored = f.domain.run(d.read(&key)).await??;
        assert_eq!(stored.as_deref(), Some(part));
    }
    f.domain.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn continuation_is_canonical_and_bound_to_its_request() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let d = &f.directory;
    // Decoding validates routes without reading births or the store.
    let routes = ranges(130);
    let mutation = d.prepare_initialization(identity(30), &routes)?;
    let bytes = mutation.encode().to_vec();
    let parts = records(&bytes);
    assert_eq!(parts.len(), 3);
    let decoded = d.decode_mutation(&bytes)?;
    assert_eq!(decoded.encode(), &bytes[..]);
    assert_eq!(decoded.digest(), mutation.digest());
    assert_eq!(decoded.request.children, encoded(&routes, d));

    // Truncation, trailing bytes and reordered pages refuse.
    for end in [
        parts[0].len(),
        parts[0].len() + parts[1].len(),
        bytes.len() - 1,
    ] {
        assert!(matches!(
            d.decode_mutation(&bytes[..end]),
            Err(CatalogError::Corrupt(_))
        ));
    }
    let mut trailing = bytes.clone();
    trailing.push(0);
    assert!(matches!(
        d.decode_mutation(&trailing),
        Err(CatalogError::Corrupt("trailing directory request bytes"))
    ));
    assert!(matches!(
        d.decode_mutation(&[parts[0], parts[2], parts[1]].concat()),
        Err(CatalogError::Corrupt("directory request page digest"))
    ));

    // Pages of another operation cannot continue this request, even when its
    // record names their exact digest.
    let other = d.prepare_initialization(identity(31), &routes)?;
    let foreign = records(other.encode());
    let request = wire::Request {
        namespace: d.namespace.root_digest,
        operation: identity(30).bytes(),
        expected: None,
        parents: vec![],
        children: encoded(&routes[..64], d),
        next: Some(record::digest(foreign[1])),
    };
    let spliced = [
        &record::encode(wire::REQUEST, &request, wire::LIMIT)?[..],
        foreign[1],
        foreign[2],
    ]
    .concat();
    assert!(matches!(
        d.decode_mutation(&spliced),
        Err(CatalogError::Corrupt("directory request page"))
    ));

    // Only a full first page continues, and a replacement never does.
    let short = wire::Request {
        children: request.children[..63].to_vec(),
        ..request
    };
    assert!(matches!(
        d.decode_mutation(&record::encode(wire::REQUEST, &short, wire::LIMIT)?),
        Err(CatalogError::Corrupt("directory request continuation"))
    ));
    let replacement = wire::Request {
        expected: Some([4; 32]),
        parents: short.children[..1].to_vec(),
        ..short
    };
    assert!(matches!(
        d.decode_mutation(&record::encode(wire::REQUEST, &replacement, wire::LIMIT)?),
        Err(CatalogError::Corrupt("directory request continuation"))
    ));
    // A request record never inlines more than one page of children.
    let inline = wire::Request {
        namespace: d.namespace.root_digest,
        operation: identity(32).bytes(),
        expected: None,
        parents: vec![],
        children: encoded(&ranges(65), d),
        next: None,
    };
    assert!(matches!(
        d.decode_mutation(&record::encode(wire::REQUEST, &inline, wire::LIMIT)?),
        Err(CatalogError::Limit)
    ));
    f.domain.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn replacements_keep_one_bounded_record() -> anyhow::Result<()> {
    let f = Fixture::new().await?;
    let d = &f.directory;
    let routes = f.reserve(ranges(2)).await?;
    let initial = d.prepare_initialization(identity(40), &routes)?;
    assert_eq!(records(initial.encode()).len(), 1);
    f.domain.run(d.publish(&initial)).await??;
    let view = f.observe().await?;
    // One parent split into 65 children at epoch two refuses; 64 fit.
    let parent = &routes[0];
    let keys: Vec<_> = (0..1000)
        .map(|i| cell_routing_key(namespace(), &CellId::new(format!("child-{i}")).unwrap()))
        .filter(|key| parent.range.contains(key))
        .collect();
    let cut = |count: usize| {
        cover(
            parent.range.lower().clone(),
            parent.range.upper().clone(),
            keys[..count - 1].to_vec(),
            2,
            8,
        )
    };
    let parents = std::slice::from_ref(parent);
    assert!(matches!(
        d.prepare_replacement(&view, identity(41), parents, &cut(65)),
        Err(CatalogError::Limit)
    ));
    let split = d.prepare_replacement(&view, identity(42), parents, &cut(64))?;
    assert_eq!(records(split.encode()).len(), 1);
    f.domain.shutdown().await;
    Ok(())
}
