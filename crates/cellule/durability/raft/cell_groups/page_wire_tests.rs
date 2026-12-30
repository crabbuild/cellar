// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::raft::cell_groups::EnrollmentRecord;

fn fixture() -> (GroupRoute, Page) {
    let history = CellHistory {
        cluster: ClusterId::new([1; 16]).unwrap(),
        namespace: NamespaceId::new([2; 16]).unwrap(),
        cell: CellId::new("cell").unwrap(),
        incarnation: IncarnationId::new([3; 16]).unwrap(),
    };
    let route = GroupRoute {
        history: GroupHistory {
            cluster: history.cluster,
            namespace: history.namespace,
            group: GroupId::new([4; 16]).unwrap(),
            incarnation: IncarnationId::new([5; 16]).unwrap(),
        },
        range: CellRange::all(),
        epoch: RouteEpoch::new(1).unwrap(),
        birth_digest: [6; 32],
        schema_digest: [7; 32],
    };
    let initial = CellImage {
        epoch: 1,
        txid: 1,
        checksum: 0,
        commitment: CellImageCommitment::Materialized([8; 32]),
    };
    let enrollment = EnrollmentRecord::new(
        history.clone(),
        ProposalId::new([9; 16]).unwrap(),
        route.schema_digest,
        initial,
    )
    .unwrap();
    let witness = CommitWitness {
        group: route.history,
        position: LogPosition {
            index: LogIndex::new(2),
            term: Term::new(1),
        },
        proposal: enrollment.creation(),
    };
    (
        route,
        Page {
            leaf: CellManifestLeaf {
                enrollment,
                version: CellVersion {
                    history,
                    sequence: MutationSequence::new(1).unwrap(),
                    image: initial,
                },
                geometry: CellImageGeometry {
                    length: 512,
                    page_size: 512,
                },
                last_mutation: LogPosition {
                    index: LogIndex::new(2),
                    term: Term::new(1),
                },
                witness,
                effects: EffectSummary::default(),
            },
            left: None,
            right: None,
        },
    )
}

#[test]
fn creation_record_is_required_in_marker_one_pages() {
    let (route, page) = fixture();
    let limits = ManifestLimits::default();
    let (encoded, _) = encode(&page, &route, limits).unwrap();
    assert_eq!(decode(&encoded, &route, limits).unwrap().leaf, page.leaf);
    let original = String::from_utf8(encoded[MAGIC.len()..].to_vec()).unwrap();
    let record = String::from_utf8(page.leaf.enrollment.encode().unwrap()).unwrap();
    let replace = |field: &str, value: serde_json::Value| {
        let parsed: serde_json::Value = serde_json::from_str(&record).unwrap();
        record.replacen(
            &format!("\"{field}\":{}", parsed[field]),
            &format!("\"{field}\":{value}"),
            1,
        )
    };
    // Keep every unaffected field in canonical order. A reordered JSON map
    // must not be the reason these malformed identities refuse.
    for changed in [
        None,
        Some("null".to_owned()),
        Some(replace("cell", "another-cell".into())),
        Some(replace("schema", serde_json::json!(vec![0; 32]))),
        Some(replace("initial_txid", 2.into())),
        Some(replace("creation", serde_json::json!(vec![0; 16]))),
    ] {
        let changed = match changed {
            Some(value) => original.replacen(&record, &value, 1),
            None => original.replacen(&format!("\"enrollment\":{record},"), "", 1),
        };
        assert_ne!(changed, original);
        let mut bytes = MAGIC.to_vec();
        bytes.extend(changed.as_bytes());
        assert!(decode(&bytes, &route, limits).is_err());
    }
}

#[test]
fn creation_binding_survives_later_versions_and_bounds_all_cell_names() {
    let (route, mut page) = fixture();
    let original = page.leaf.enrollment.clone();
    page.leaf.version.sequence = MutationSequence::new(2).unwrap();
    assert!(encode(&page, &route, ManifestLimits::default()).is_err());
    page.leaf.version.image.txid = 2;
    page.leaf.version.image.commitment = CellImageCommitment::Materialized([10; 32]);
    page.leaf.last_mutation.index = LogIndex::new(3);
    page.leaf.witness.position = page.leaf.last_mutation;
    page.leaf.witness.proposal = ProposalId::new([10; 16]).unwrap();
    let (bytes, _) = encode(&page, &route, ManifestLimits::default()).unwrap();
    let restored = decode(&bytes, &route, ManifestLimits::default()).unwrap();
    assert_eq!(restored.leaf.enrollment, original);
    assert_eq!(restored.leaf.version, page.leaf.version);

    let id = CellId::new("\\".repeat(MAX_CELL_ID_BYTES)).unwrap();
    page.leaf.version.history.cell = id;
    page.leaf.enrollment = EnrollmentRecord::new(
        page.leaf.version.history.clone(),
        original.creation(),
        original.schema(),
        original.initial(),
    )
    .unwrap();
    let (bytes, _) = encode(&page, &route, ManifestLimits::default()).unwrap();
    assert!(bytes.len() <= MAX_PAGE_BYTES);
    assert_eq!(
        decode(&bytes, &route, ManifestLimits::default())
            .unwrap()
            .leaf,
        page.leaf
    );
}

#[test]
fn commit_witness_is_required_and_bounded_at_marker_one() {
    let (route, page) = fixture();
    let limits = ManifestLimits::default();
    let (encoded, _) = encode(&page, &route, limits).unwrap();
    let original = String::from_utf8(encoded[MAGIC.len()..].to_vec()).unwrap();
    let witness = serde_json::to_string(&WireWitness::from(page.leaf.witness)).unwrap();
    let replace = |field: &str, value: serde_json::Value| {
        let parsed: serde_json::Value = serde_json::from_str(&witness).unwrap();
        witness.replacen(
            &format!("\"{field}\":{}", parsed[field]),
            &format!("\"{field}\":{value}"),
            1,
        )
    };
    for changed in [
        None,
        Some("null".to_owned()),
        Some(replace("namespace", serde_json::json!(vec![80; 16]))),
        Some(replace("group", serde_json::json!(vec![0; 16]))),
        Some(replace("proposal", serde_json::json!(vec![0; 16]))),
        Some(replace("proposal", serde_json::json!(vec![80; 16]))),
        Some(replace("index", 0.into())),
        Some(replace("index", 3.into())),
        Some(replace("term", 2.into())),
    ] {
        let changed = match changed {
            Some(value) => original.replacen(&witness, &value, 1),
            None => original.replacen(&format!("\"witness\":{witness},"), "", 1),
        };
        assert_ne!(changed, original);
        let mut bytes = MAGIC.to_vec();
        bytes.extend(changed.as_bytes());
        assert!(decode(&bytes, &route, limits).is_err());
    }
}

/// What `encode` gave before it had its own writer.
fn serialized(page: &Page, route: &GroupRoute) -> Vec<u8> {
    let leaf = &page.leaf;
    let history = &leaf.version.history;
    serde_json::to_vec(&WirePage {
        enrollment: leaf.enrollment.clone(),
        schema: route.schema_digest,
        cluster: history.cluster.bytes(),
        namespace: history.namespace.bytes(),
        cell: history.cell.as_str().to_owned(),
        incarnation: history.incarnation.bytes(),
        sequence: leaf.version.sequence.get(),
        commitment: LtxImage::try_from(leaf.version.image).unwrap().commitment,
        epoch: leaf.version.image.epoch,
        txid: leaf.version.image.txid,
        checksum: leaf.version.image.checksum,
        geometry: leaf.geometry,
        mutation_index: leaf.last_mutation.index.get(),
        mutation_term: leaf.last_mutation.term.get(),
        witness: leaf.witness.into(),
        effects: leaf.effects,
        left: page.left,
        right: page.right,
    })
    .unwrap()
}

#[test]
fn direct_pages_match_the_serialized_wire_shape() {
    let (mut route, page) = fixture();
    let (encoded, _) = encode(&page, &route, ManifestLimits::default()).unwrap();
    assert_eq!(encoded, [&MAGIC[..], &serialized(&page, &route)].concat());

    let id = |seed: u8| std::array::from_fn(|i| seed.wrapping_mul(31).wrapping_add(i as u8 * 17));
    let digest =
        |seed: u8| std::array::from_fn(|i| seed.wrapping_mul(89) ^ (i as u8).wrapping_mul(53));
    let commitments = [
        CellImageCommitment::Materialized(digest(1)),
        CellImageCommitment::Extents {
            root: digest(2),
            manifest_bytes: 112 + 32 * 7,
        },
    ];
    let names = [
        "a",
        "tenant/42",
        "quote\" slash\\ tab\t",
        "é漢字🦀",
        "\u{1}\u{7f}",
    ];
    let numbers = [0, 9, 10, 99, 100, 1 << 40, u64::MAX];
    let mut seed = 1;
    for name in names {
        let Ok(cell) = CellId::new(name) else {
            continue;
        };
        for commitment in commitments {
            for number in numbers {
                seed += 1;
                let mut page = fixture().1;
                let leaf = &mut page.leaf;
                route.schema_digest = digest(seed);
                let history = &mut leaf.version.history;
                history.cluster = ClusterId::new(id(seed)).unwrap();
                history.namespace = NamespaceId::new(id(seed + 1)).unwrap();
                history.incarnation = IncarnationId::new(id(seed + 2)).unwrap();
                history.cell = cell.clone();
                let image = CellImage {
                    epoch: number.max(1),
                    txid: number.max(1),
                    checksum: number,
                    commitment,
                };
                leaf.enrollment = EnrollmentRecord::new(
                    history.clone(),
                    ProposalId::new(id(seed + 3)).unwrap(),
                    route.schema_digest,
                    image,
                )
                .unwrap();
                leaf.version.image = image;
                leaf.geometry.length = number;
                leaf.last_mutation.index = LogIndex::new(number);
                leaf.witness.group.group = GroupId::new(id(seed + 4)).unwrap();
                leaf.witness.position.term = Term::new(number);
                leaf.effects = EffectSummary {
                    next_alarm_unix_millis: Some(number),
                    next_outbox_unix_millis: None,
                    next_call_unix_millis: (number > 9).then_some(number),
                    pending_outbox: number,
                    pending_inbox: 0,
                    pending_calls: number,
                };
                let child = PageRef {
                    digest: digest(seed + 5),
                    height: number as u8,
                    cells: number as u32,
                    pending_calls: number,
                    last_mutation_index: number,
                    last_mutation_term: 1,
                    next_due_unix_millis: (number > 99).then_some(number),
                };
                page.left = (number % 2 == 0).then_some(child);
                page.right = (number > 9).then_some(child);
                let mut json = JsonWriter::new(Vec::new());
                let image = LtxImage::try_from(page.leaf.version.image).unwrap();
                write_leaf(&mut json, &page.leaf, image.commitment, &route).unwrap();
                write_children(&mut json, page.children()).unwrap();
                let direct = String::from_utf8(json.into_bytes()).unwrap();
                assert_eq!(
                    direct,
                    String::from_utf8(serialized(&page, &route)).unwrap()
                );
                let mut json = JsonWriter::new(Vec::new());
                page.leaf.enrollment.write_json(&mut json).unwrap();
                assert_eq!(json.into_bytes(), page.leaf.enrollment.encode().unwrap());
            }
        }
    }
}

#[test]
fn a_leaf_hash_gives_the_reference_of_the_whole_page() {
    let (route, mut page) = fixture();
    let limits = ManifestLimits::default();
    let hash = hash_leaf(&page.leaf, &route).unwrap();
    let child = |seed: u8| PageRef {
        digest: [seed; 32],
        height: 1,
        cells: u32::from(seed),
        pending_calls: u64::from(seed) << 40,
        last_mutation_index: 1 + u64::from(seed),
        last_mutation_term: 1,
        next_due_unix_millis: (seed > 9).then_some(u64::from(seed)),
    };
    for (left, right) in [
        (None, None),
        (Some(child(1)), None),
        (None, Some(child(10))),
        (Some(child(255)), Some(child(100))),
    ] {
        (page.left, page.right) = (left, right);
        let (_, whole) = encode(&page, &route, limits).unwrap();
        let reference = page.children().reference(&page.leaf, &hash, limits);
        assert_eq!(reference.unwrap(), whole);
    }
    // It refuses the same shapes, too.
    for refused in [
        PageRef {
            height: 2,
            ..child(1)
        },
        PageRef {
            cells: 0,
            ..child(1)
        },
        PageRef {
            cells: limits.max_cells,
            ..child(1)
        },
        PageRef {
            last_mutation_index: 1,
            last_mutation_term: 2,
            ..child(1)
        },
        PageRef {
            pending_calls: u64::MAX,
            ..child(1)
        },
    ] {
        (page.left, page.right) = (Some(refused), None);
        page.leaf.effects.pending_calls = 1;
        page.leaf.effects.next_call_unix_millis = Some(1);
        let hash = hash_leaf(&page.leaf, &route).unwrap();
        assert!(encode(&page, &route, limits).is_err());
        assert!(page
            .children()
            .reference(&page.leaf, &hash, limits)
            .is_err());
    }
}
