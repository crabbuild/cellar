// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

#[test]
fn consumer_only_sources_receive_native_codec_inventory() {
    let contract = Arc::new(
        Contract::from_descriptor(
            include_bytes!("../../tools/rpc/fixtures/counter.binpb"),
            cellule::sdk::rpc::Limits::default(),
        )
        .unwrap(),
    );
    let source = Source::new("", "consumer.py")
        .rpc_contract(contract.clone())
        .unwrap();
    let descriptor = source.descriptor();
    assert!(descriptor["rpc"].is_null());
    assert_eq!(
        descriptor["rpc_contracts"][contract.digest()],
        contract.inventory()
    );
}

#[test]
fn initial_reads_require_registered_events_unique_keys_and_bounded_count() {
    let source = Source::new("x=1", "app.py").cell("Counter");
    assert_eq!(
        source.descriptor(),
        json!({"events":[],"cells":{"Counter":["fetch"]}})
    );
    for invalid in [
        source
            .clone()
            .cell_initial_reads("Unknown", EventKind::Fetch, ["a"]),
        source
            .clone()
            .cell_initial_reads("Counter", EventKind::Alarm, ["a"]),
        source
            .clone()
            .cell_initial_reads("Counter", EventKind::Fetch, ["a", "a"]),
        source
            .clone()
            .cell_initial_reads("Counter", EventKind::Fetch, ["a", "b", "c"]),
    ] {
        assert!(invalid.validate_initial_reads(2).is_err());
    }
    let declared = source.cell_initial_reads("Counter", EventKind::Fetch, ["", "__sys_é"]);
    declared.validate_initial_reads(2).unwrap();
    assert_eq!(
        declared.descriptor()["initial_reads"],
        json!({"Counter":{"fetch":["", "__sys_é"]}})
    );
    assert!(declared.validate_initial_reads(1).is_err());
}

fn declaration() -> SharedCell {
    SharedCell {
        schema_version: 1,
        schema_digest: [5; 32],
        initializer: "CREATE TABLE IF NOT EXISTS visits(id INTEGER PRIMARY KEY);".into(),
    }
}

fn shared_room(events: Vec<EventKind>) -> Source {
    Source::new("class Room: pass", "room.py")
        .cell_events("Room", events)
        .shared_cell("Room", declaration())
        .unwrap()
}

#[test]
fn shared_cells_must_be_registered_once() {
    assert!(Source::new("x=1", "app.py")
        .shared_cell("Room", declaration())
        .is_err());
    assert!(shared_room(vec![EventKind::Fetch])
        .shared_cell("Room", declaration())
        .is_err());
    shared_room(vec![EventKind::Fetch, EventKind::Alarm])
        .validate()
        .unwrap();
}

#[test]
fn shared_sources_refuse_what_shared_groups_cannot_serve() {
    let refused = [
        // In shared mode a Fleet class could never serve.
        shared_room(vec![EventKind::Fetch]).cell("Ledger"),
        // Lease work runs the close callback for every lost session.
        shared_room(vec![EventKind::Fetch, EventKind::WebSocketMessage]),
        // Queue batches and cron occurrences are application-level events.
        shared_room(vec![EventKind::Fetch, EventKind::Queue]),
        // A class with no handler has no shared operation.
        shared_room(vec![]),
    ];
    for source in refused {
        assert!(source.validate().is_err());
    }
    shared_room(vec![
        EventKind::Fetch,
        EventKind::WebSocketMessage,
        EventKind::WebSocketClose,
    ])
    .validate()
    .unwrap();
}

#[test]
fn stateless_raft_opt_in_validates_and_refuses_a_fleet_cell_declaration() {
    let source = Source::new("x=1", "services.py")
        .events([EventKind::Fetch, EventKind::Queue, EventKind::Scheduled])
        .raft_primitives();
    source.validate().unwrap();
    assert!(source.cell("Room").validate().is_err());
}
