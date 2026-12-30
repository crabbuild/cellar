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
    let source = Source::new("", "consumer.js")
        .rpc_contract(contract.clone())
        .unwrap();
    let descriptor = source.descriptor();
    assert!(descriptor["rpc"].is_null());
    assert_eq!(
        descriptor["rpc_contracts"][contract.digest()],
        contract.inventory()
    );
}

const COUNTER: &str = "var CelluleApp = {cells: {Counter: class {
  async fetch() { return {status: 200, headers: [], body: ''}; }
  async alarm() {}
}}, fetch: async function() { return {status: 200, headers: [], body: ''}; }};";

fn declaration() -> SharedCell {
    SharedCell {
        schema_version: 1,
        schema_digest: [3; 32],
        initializer: "CREATE TABLE IF NOT EXISTS visits(id INTEGER PRIMARY KEY);".into(),
    }
}

fn shared_counter() -> Source {
    Source::new(COUNTER, "counter.js")
        .events([EventKind::Fetch])
        .cell_events("Counter", [EventKind::Fetch, EventKind::Alarm])
        .shared_cell("Counter", declaration())
        .unwrap()
}

fn options(classes: &[&str]) -> cellule::engine_api::WorkerConfigOptions {
    cellule::engine_api::WorkerConfigOptions {
        src: String::new(),
        script_name: "counter-app".into(),
        do_classes: classes.iter().map(|class| class.to_string()).collect(),
        bindings: classes
            .iter()
            .map(|class| ("COUNTERS".to_string(), class.to_string()))
            .collect(),
        blob_bindings: vec![],
        sql_bindings: vec![],
        kv_bindings: vec![],
        queue_bindings: vec![],
        stream_bindings: vec![],
        queue_consumers: vec![],
        workflow_bindings: vec![],
        vars: vec![],
        node: "counter-app".into(),
        modules: vec![],
        compat: Default::default(),
    }
}

#[test]
fn shared_cells_must_be_registered_once() {
    assert!(Source::new(COUNTER, "counter.js")
        .shared_cell("Counter", declaration())
        .is_err());
    assert!(shared_counter()
        .shared_cell("Counter", declaration())
        .is_err());
    shared_counter().validate().unwrap();
}

#[test]
fn shared_sources_refuse_what_shared_groups_cannot_serve() {
    let sessions = |events: Vec<EventKind>| {
        Source::new(COUNTER, "room.js")
            .cell_events("Room", events)
            .shared_cell("Room", declaration())
            .unwrap()
    };
    let refused = [
        // Both lifetimes drive work through `wait_until`.
        shared_counter().workers_lifetimes(),
        // In shared mode a Fleet class could never serve.
        shared_counter().cell("Ledger"),
        // Lease work runs the close callback for every lost session.
        sessions(vec![EventKind::Fetch, EventKind::WebSocketMessage]),
        // A shared class declares each operation in advance.
        sessions(vec![EventKind::Fetch, EventKind::CellRpc]),
        // Sessions are accepted only by an upgrade fetch.
        sessions(vec![EventKind::Alarm, EventKind::WebSocketClose]),
        // The application, not the bridge, owns the schema identity.
        Source::new(COUNTER, "counter.js")
            .cell("Counter")
            .shared_cell(
                "Counter",
                SharedCell {
                    schema_digest: [0; 32],
                    ..declaration()
                },
            )
            .unwrap(),
    ];
    for source in refused {
        assert!(source.validate().is_err());
    }
    sessions(vec![
        EventKind::Fetch,
        EventKind::WebSocketMessage,
        EventKind::WebSocketClose,
    ])
    .validate()
    .unwrap();
}

#[cfg(feature = "embed")]
#[test]
fn shared_classes_resolve_through_the_admitted_registry() {
    crate::JavaScriptRuntime::run(crate::Options::default(), shared_counter(), |app| {
        // Managed provisioning refuses a class that also reports a Fleet or
        // workflow factory, and requires the plan's class name.
        assert!(!app.supports_cell("Counter"));
        assert!(!app.supports_workflow("Counter"));
        assert!(Application::uses_raft_primitives(&*app));
        assert_eq!(app.resolve_raft_class("Counter")?.name(), "Counter");
        let raw = app.resolve_raft_class("Counter")?.schema_digest();
        app.validate_configuration(&options(&["Counter"]))?;
        // The admitted configuration digest addresses the cell and joins its schema.
        assert_ne!(app.resolve_raft_class("Counter")?.schema_digest(), raw);
        assert!(app
            .validate_configuration(&options(&["Counter", "Ledger"]))
            .is_err());
        Ok(())
    })
    .unwrap();
}

#[cfg(feature = "embed")]
#[test]
fn fleet_sources_keep_their_raft_refusals() {
    let source = Source::new(COUNTER, "counter.js")
        .events([EventKind::Fetch])
        .cell("Counter");
    crate::JavaScriptRuntime::run(crate::Options::default(), source, |app| {
        assert!(app.supports_cell("Counter"));
        assert!(!Application::uses_raft_primitives(&*app));
        assert!(matches!(
            app.resolve_raft_class("Counter"),
            Err(cellule::sdk::RegistrationError::UnsupportedFactory(_))
        ));
        app.validate_configuration(&options(&["Counter"]))?;
        Ok(())
    })
    .unwrap();
}

#[cfg(feature = "embed")]
#[test]
fn stateless_source_admits_raft_service_bindings() {
    let source = Source::new("var CelluleApp = {fetch() {}};", "raft-services.js")
        .events([EventKind::Fetch])
        .raft_primitives();
    crate::JavaScriptRuntime::run(crate::Options::default(), source, |app| {
        assert!(Application::uses_raft_primitives(&*app));
        let mut deployment = options(&[]);
        deployment.sql_bindings.push(("DB".into(), "db".into()));
        deployment.kv_bindings.push(("KV".into(), "kv".into()));
        deployment
            .queue_bindings
            .push(cellule::engine_api::QueueBinding {
                environment: "QUEUE".into(),
                queue: "queue".into(),
                delivery_delay: 0,
            });
        app.validate_configuration(&deployment)?;
        for class in [
            cellule::deploy::SQL_CLASS,
            cellule::deploy::KV_CLASS,
            cellule::deploy::QUEUE_CLASS,
        ] {
            assert_eq!(app.resolve_raft_class(class)?.name(), class);
        }
        Ok(())
    })
    .unwrap();
}

#[test]
fn stateless_raft_opt_in_refuses_a_fleet_cell_declaration() {
    assert!(Source::new(COUNTER, "counter.js")
        .cell("Counter")
        .raft_primitives()
        .validate()
        .is_err());
}
