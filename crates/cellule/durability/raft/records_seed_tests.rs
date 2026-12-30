// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Descriptive disk-codec fixtures confer no seed, membership or serving grant.
use super::*;
use crate::raft::{cache, hosting::ImageCommitment, manifest};
use cellule_logic::{
    cell_group::{CellRange, GroupRoute, RouteEpoch},
    consensus::MemberId,
};
use std::sync::Arc;

fn marker(route: GroupRoute, transfer: bool) -> GroupManifest {
    let mut value = serde_json::to_value(GroupManifest::genesis(route).unwrap()).unwrap();
    value["index"] = 5.into();
    value["term"] = 2.into();
    if transfer {
        value["transfer"] = serde_json::json!({
            "operation": vec![7u8; 16], "plan": vec![8u8; 32], "sealed_sources": vec![9u8; 32],
            "activation": {"publication": vec![10u8; 32], "manifest": vec![11u8; 32], "index": 2, "term": 2}
        });
    }
    serde_json::from_value(value).unwrap()
}

fn fixture(transfer: bool) -> (MappingRecord, CachedGroup) {
    let route = GroupRoute {
        history: GroupHistory {
            cluster: ClusterId::new([1; 16]).unwrap(),
            namespace: NamespaceId::new([2; 16]).unwrap(),
            group: GroupId::new([3; 16]).unwrap(),
            incarnation: IncarnationId::new([4; 16]).unwrap(),
        },
        range: CellRange::all(),
        epoch: RouteEpoch::new(1).unwrap(),
        birth_digest: [5; 32],
        schema_digest: [6; 32],
    };
    let conf = ConfState {
        voters: vec![1, 2, 3],
        ..Default::default()
    };
    let bootstrap = CellGroupBootstrap {
        route: route.clone(),
        member: MemberId::new(4).unwrap(),
        voters: (1..=3).map(|id| MemberId::new(id).unwrap()).collect(),
        learners: vec![],
    };
    let mapping = MappingRecord::new_cells(1, &bootstrap, &conf).unwrap();
    let anchor = marker(route, transfer);
    let mut cache = cache::genesis(conf.clone());
    cache.group_manifest = Some(anchor.clone());
    cache.checkpoint_manifest = Some(anchor.clone());
    cache.group_seed = Some(5);
    cache.seed_anchor = Some(Arc::new(anchor.clone()));
    cache.applied.position = anchor.position();
    cache.hard_state.term = 2;
    cache.hard_state.commit = 5;
    cache.snapshot.mut_metadata().index = 5;
    cache.snapshot.mut_metadata().term = 2;
    cache.snapshot.data = serde_json::to_vec(&serde_json::json!({
        "domain": "cellule-cell-group-checkpoint-1", "root": anchor,
        "conf": manifest::encode_conf(&conf).unwrap(),
        "membership": cache.membership, "transition": "active"
    }))
    .unwrap()
    .into();
    cache.validate(10).unwrap();
    (mapping, cache)
}

#[test]
fn seed_lineage_roundtrips_and_cannot_be_replaced() {
    for transfer in [false, true] {
        let (mapping, cache) = fixture(transfer);
        assert!(mapping.validate_cache(&cache).is_err());
        let anchor = cache.seed_anchor.as_ref().unwrap();
        let seeded = mapping.with_seed_anchor(anchor).unwrap();
        let record = GroupRecord::from_cache(seeded.clone(), &cache).unwrap();
        let encoded = encode(&record).unwrap();
        let decoded: GroupRecord = decode(&encoded).unwrap();
        let reopened = decoded.metadata_cache().unwrap();
        reopened.validate(10).unwrap();
        assert_eq!(reopened.seed_anchor, cache.seed_anchor);
        assert_eq!(reopened.group_manifest, cache.group_manifest);
        assert!(seeded.with_seed_anchor(anchor).is_ok());
        let mut changed = serde_json::to_value(anchor.as_ref()).unwrap();
        changed["index"] = 6.into();
        let changed: GroupManifest = serde_json::from_value(changed).unwrap();
        assert!(seeded.with_seed_anchor(&changed).is_err());
        let mut foreign = anchor.route().clone();
        foreign.history.group = GroupId::new([12; 16]).unwrap();
        assert!(mapping
            .with_seed_anchor(&marker(foreign, transfer))
            .is_err());
    }
}

#[test]
fn seed_lineage_requires_original_receipt_and_provenance() {
    for transfer in [false, true] {
        let (mapping, mut cache) = fixture(transfer);
        let anchor = cache.seed_anchor.as_ref().unwrap().clone();
        let seeded = mapping.with_seed_anchor(&anchor).unwrap();
        cache.group_seed = Some(6);
        assert!(seeded.validate_cache(&cache).is_err());
        cache.group_seed = Some(5);
        let mut changed = serde_json::to_value(cache.group_manifest.as_ref().unwrap()).unwrap();
        if transfer {
            changed["transfer"]["operation"] = serde_json::json!(vec![13u8; 16]);
        } else {
            changed["transfer"] = serde_json::to_value(marker(anchor.route().clone(), true))
                .unwrap()["transfer"]
                .clone();
        }
        cache.group_manifest = Some(serde_json::from_value(changed).unwrap());
        assert!(seeded.validate_cache(&cache).is_err());
        assert!(cache.validate(10).is_err());
    }
}

#[test]
fn seeded_mapping_refuses_receipts_without_the_durable_anchor() {
    for transfer in [false, true] {
        let (mapping, cache) = fixture(transfer);
        let seeded = mapping
            .with_seed_anchor(cache.seed_anchor.as_ref().unwrap())
            .unwrap();
        let mut record = GroupRecord::from_cache(seeded, &cache).unwrap();
        record.mapping = mapping;
        let decoded: GroupRecord = decode(&encode(&record).unwrap()).unwrap();
        assert!(decoded.metadata_cache().is_err());
    }
}

fn text(bytes: Vec<u8>) -> String {
    String::from_utf8(bytes).unwrap()
}

/// What `encode_group` gave before it had its own writer.
fn serialized(mapping: &MappingRecord, cache: &CachedGroup) -> String {
    let record = GroupRecord::from_cache(mapping.clone(), cache).unwrap();
    text(encode(&record).unwrap())
}

#[test]
fn direct_group_records_match_the_serialized_wire_shape() {
    for transfer in [false, true] {
        let (mapping, mut cache) = fixture(transfer);
        let anchor = cache.seed_anchor.clone().unwrap();
        let seeded = mapping.with_seed_anchor(&anchor).unwrap();
        for index in 0..3 {
            cache.archive_required = index == 1;
            cache.local_park = (index == 2).then(|| {
                serde_json::from_value(serde_json::json!({
                    "cut": {"generation": 5, "term": 2, "membership_revision": 1},
                    "process": vec![14u8; 16], "phase": "closed",
                }))
                .unwrap()
            });
            cache.hard_state.vote = index;
            let direct = encode_group(&seeded, &cache).unwrap();
            assert_eq!(text(direct), serialized(&seeded, &cache));
        }

        let mut cache = cache::genesis(cache.conf_state.clone());
        cache.group_manifest = Some(GroupManifest::genesis(anchor.route().clone()).unwrap());
        let direct = encode_group(&mapping, &cache).unwrap();
        assert_eq!(text(direct), serialized(&mapping, &cache));
    }

    let history = fixture(false).0.history().unwrap();
    let bootstrap = GroupBootstrap {
        scope: GroupScope {
            cluster: history.cluster,
            namespace: history.namespace,
            group: history.group,
            incarnation: history.incarnation,
            cell: "tenant \"é\\漢\"".into(),
        },
        member: MemberId::new(1).unwrap(),
        birth_digest: [255; 32],
        voters: (1..=3).map(|id| MemberId::new(id).unwrap()).collect(),
        learners: vec![],
    };
    let conf = fixture(false).1.conf_state;
    let mapping = MappingRecord::new(u64::MAX, &bootstrap, &conf).unwrap();
    let mut cache = cache::genesis(conf);
    let image = CommittedImage {
        name: "image-1".into(),
        commitment: ImageCommitment::Sha256([99; 32]),
        length: 4096,
        ltx_epoch: 1,
        txid: 2,
        checksum: u64::MAX,
        page_size: 4096,
    };
    for image in [None, Some(image)] {
        cache.applied.image = image;
        let direct = encode_group(&mapping, &cache).unwrap();
        assert_eq!(text(direct), serialized(&mapping, &cache));
    }
}

#[test]
fn direct_group_markers_match_the_serialized_wire_shape() {
    let route = fixture(false).1.group_manifest.unwrap().route().clone();
    // Range bounds use the namespace's routing order. Preserve both JSON
    // escaping cases regardless of which key comes first.
    let mut bounds = [r#"a "b" \"#, "é🦀"];
    bounds.sort_by_key(|name| {
        let cell = cellule_logic::cell_group::CellId::new(name).unwrap();
        crate::application::consensus::cell_routing_key(route.history.namespace, &cell)
    });
    let genesis = serde_json::to_value(GroupManifest::genesis(route).unwrap()).unwrap();
    let activation = serde_json::json!({
        "publication": vec![21u8; 32], "manifest": vec![22u8; 32], "index": 3, "term": 2
    });
    let page = |due: Option<u64>| {
        serde_json::json!({
            "digest": (0..32).map(|i| i * 8 + 7).collect::<Vec<u8>>(), "height": 9, "cells": 300,
            "pending_calls": 1, "last_mutation_index": 8, "last_mutation_term": 2,
            "next_due_unix_millis": due,
        })
    };
    // Deadline values must fit the signed SQLite clock. Invalid values
    // must fail validation before either serializer is used.
    for due in [i64::MAX as u64 + 1, u64::MAX] {
        let mut invalid = genesis.clone();
        invalid["index"] = 9.into();
        invalid["term"] = 2.into();
        invalid["root"] = page(Some(due));
        assert!(serde_json::from_value::<GroupManifest>(invalid).is_err());
    }
    let changes = [
        serde_json::json!({}),
        serde_json::json!({"root": page(None)}),
        serde_json::json!({"root": page(Some(i64::MAX as u64))}),
        serde_json::json!({
            "lower": {"bound": "Key", "cell": bounds[0]}, "upper": {"bound": "Key", "cell": bounds[1]},
        }),
        serde_json::json!({"recovery": {
            "request": vec![23u8; 32], "operation": vec![24u8; 16], "activation": null
        }}),
        serde_json::json!({"recovery": {
            "request": vec![23u8; 32], "operation": vec![24u8; 16], "activation": activation
        }}),
        serde_json::json!({"seal": {
            "transition": vec![25u8; 16], "authorization": vec![26u8; 32],
            "payload": vec![27u8; 32], "index": 4, "term": 2,
        }}),
        serde_json::json!({"transfer": {
            "operation": vec![7u8; 16], "plan": vec![8u8; 32], "sealed_sources": vec![9u8; 32],
        }}),
        serde_json::json!({"park": {"generation": 5, "term": 2, "membership_revision": 1}}),
    ];
    for change in changes {
        let mut value = genesis.clone();
        value["index"] = 9.into();
        value["term"] = 2.into();
        for (name, field) in change.as_object().unwrap() {
            value[name] = field.clone();
        }
        let marker: GroupManifest = serde_json::from_value(value)
            .unwrap_or_else(|error| panic!("invalid marker fixture {change}: {error}"));
        let mut json = JsonWriter::new(Vec::new());
        marker.write_json(&mut json).unwrap();
        assert_eq!(
            text(json.into_bytes()),
            serde_json::to_string(&marker).unwrap()
        );
    }
}
