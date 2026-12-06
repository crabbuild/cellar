// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::*;
use cellar::engine_api::WorkerConfigOptions;
use cellar::sdk::Application;

const FETCH: Events = Events {
    fetch: true,
    alarm: false,
    websocket_open: false,
    websocket_message: false,
    websocket_close: false,
    rpc: false,
    sse: false,
};

const SESSIONS: Events = Events {
    websocket_message: true,
    websocket_close: true,
    ..FETCH
};

fn declaration() -> SharedCell {
    SharedCell {
        schema_version: 1,
        schema_digest: [7; 32],
        initializer: "CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT NOT NULL);".into(),
    }
}

fn class(declaration: &SharedCell, events: Events) -> Class<'_> {
    Class {
        name: "Counter",
        declaration,
        events,
        filesystem: None,
    }
}

fn digest(class: &Class<'_>, backend: Backend) -> [u8; 32] {
    definition(class, backend).unwrap().schema_digest()
}

fn options(classes: &[&str], vars: &[(&str, &str)]) -> WorkerConfigOptions {
    WorkerConfigOptions {
        src: String::new(),
        script_name: "counter-app".into(),
        do_classes: classes.iter().map(|class| class.to_string()).collect(),
        bindings: classes
            .iter()
            .map(|class| (format!("{}S", class.to_uppercase()), class.to_string()))
            .collect(),
        blob_bindings: vec![],
        sql_bindings: vec![],
        kv_bindings: vec![],
        queue_bindings: vec![],
        stream_bindings: vec![],
        queue_consumers: vec![],
        workflow_bindings: vec![],
        vars: vars
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect(),
        node: "counter-app".into(),
        modules: vec![],
        compat: Default::default(),
    }
}

fn compose(classes: Vec<Class<'_>>, rpc: &[RpcRegistration]) -> Registry {
    let factory: Factory = Arc::new(|_, _| anyhow::bail!("tests create no cells"));
    registry(
        Backend::JavaScriptV8,
        classes,
        rpc,
        |_, _| Box::pin(async { anyhow::bail!("tests invoke no handler") }),
        factory,
    )
    .unwrap()
}

#[test]
fn schema_identity_binds_backend_initializer_version_and_events() {
    let declared = declaration();
    let base = digest(&class(&declared, FETCH), Backend::JavaScriptV8);
    assert_eq!(
        base,
        digest(&class(&declared, FETCH), Backend::JavaScriptV8)
    );
    let changed = [
        digest(&class(&declared, FETCH), Backend::JavaScriptNode),
        digest(&class(&declared, FETCH), Backend::Python),
        digest(
            &class(
                &SharedCell {
                    initializer: "CREATE TABLE notes(id INTEGER PRIMARY KEY);".into(),
                    ..declaration()
                },
                FETCH,
            ),
            Backend::JavaScriptV8,
        ),
        digest(
            &class(
                &SharedCell {
                    schema_version: 2,
                    ..declaration()
                },
                FETCH,
            ),
            Backend::JavaScriptV8,
        ),
        digest(
            &class(
                &declared,
                Events {
                    alarm: true,
                    ..FETCH
                },
            ),
            Backend::JavaScriptV8,
        ),
        digest(&class(&declared, SESSIONS), Backend::JavaScriptV8),
    ];
    for digest in changed {
        assert_ne!(digest, base);
    }
}

#[test]
fn declarations_the_shared_runtime_cannot_serve_are_refused() {
    let invalid = [
        (
            SharedCell {
                schema_version: 0,
                ..declaration()
            },
            FETCH,
        ),
        (
            SharedCell {
                schema_digest: [0; 32],
                ..declaration()
            },
            FETCH,
        ),
        // A class with no handler has no shared operation.
        (declaration(), Events::default()),
        // Lease work needs the close callback to remove a lost session.
        (
            declaration(),
            Events {
                websocket_close: false,
                ..SESSIONS
            },
        ),
        // Sessions are accepted only by an upgrade fetch.
        (
            declaration(),
            Events {
                fetch: false,
                alarm: true,
                ..SESSIONS
            },
        ),
    ];
    for (declared, events) in &invalid {
        assert!(definition(&class(declared, *events), Backend::Python).is_err());
    }
    let declared = declaration();
    let reserved = Class {
        name: "bad:name",
        ..class(&declared, FETCH)
    };
    assert!(definition(&reserved, Backend::Python).is_err());
}

#[test]
fn filesystem_reuses_installed_callbacks() {
    let declared = declaration();
    let policy = Some(filesystem::Policy::default());
    let with_sessions = Class {
        filesystem: policy,
        ..class(
            &declared,
            Events {
                alarm: true,
                ..SESSIONS
            },
        )
    };
    definition(&with_sessions, Backend::JavaScriptV8).unwrap();
    let alone = Class {
        filesystem: policy,
        ..class(&declared, FETCH)
    };
    assert_ne!(
        digest(&alone, Backend::JavaScriptV8),
        digest(&class(&declared, FETCH), Backend::JavaScriptV8)
    );
}

#[test]
fn composed_registry_admits_the_native_configuration() {
    let declared = declaration();
    let registry = compose(vec![class(&declared, FETCH)], &[]);
    assert!(Application::uses_raft_primitives(&registry));
    assert!(!registry.supports_cell("Counter"));
    let raw = registry
        .resolve_raft_class("Counter")
        .unwrap()
        .schema_digest();
    registry
        .validate_configuration(&options(&["Counter"], &[]))
        .unwrap();
    // The admitted configuration digest joins the schema and addresses cells.
    let configured = registry.resolve_raft_class("Counter").unwrap();
    assert_ne!(configured.schema_digest(), raw);
    registry
        .validate_configuration(&options(&["Counter"], &[]))
        .unwrap();
    assert!(registry
        .validate_configuration(&options(&["Counter"], &[("MODE", "other")]))
        .is_err());
}

#[test]
fn shared_mode_refuses_classes_the_registry_does_not_define() {
    let declared = declaration();
    let registry = compose(vec![class(&declared, FETCH)], &[]);
    assert!(registry
        .validate_configuration(&options(&["Counter", "Ledger"], &[]))
        .is_err());
}

#[test]
fn typed_rpc_classes_receive_generated_commands() {
    let contract = Arc::new(
        rpc::Contract::from_descriptor(
            include_bytes!("../../tools/rpc/fixtures/counter.binpb"),
            rpc::Limits::default(),
        )
        .unwrap(),
    );
    let declared = declaration();
    let events = Events {
        rpc: true,
        ..Events::default()
    };
    let services = [RpcRegistration::Service {
        class: "Counter".into(),
        service: "example.counter.v1.Counter".into(),
        contract,
    }];
    let registry = compose(vec![class(&declared, events)], &services);
    assert!(registry
        .rpc_catalog()
        .is_some_and(|catalog| catalog.classes().any(|name| name == "Counter")));
    registry
        .validate_configuration(&options(&["Counter"], &[]))
        .unwrap();
    // Without its methods, an RPC-only class has no shared operation.
    let unbound = compose(vec![class(&declared, events)], &[]);
    assert!(unbound
        .validate_configuration(&options(&["Counter"], &[]))
        .is_err());
}

#[test]
fn sse_requires_fetch_and_close_and_changes_the_deployment_contract() {
    let declared = declaration();
    let backend = Backend::JavaScriptV8;
    assert!(definition(&class(&declared, Events { sse: true, ..FETCH }), backend).is_err());
    let sessions = class(&declared, SESSIONS);
    let sse = class(
        &declared,
        Events {
            sse: true,
            ..SESSIONS
        },
    );
    assert_ne!(digest(&sessions, backend), digest(&sse, backend));
}

#[test]
fn shared_cells_refuse_operations_without_a_shared_owner() {
    for operation in [
        "workers.rpc",
        "workers.callback.begin",
        "container.start",
        "sandbox.get",
        "response.closed",
        "response.upgrade",
    ] {
        assert!(refuses(operation), "{operation}");
    }
    for operation in [
        "storage.apply",
        "websocket.accept",
        "cell.fetch",
        "cell.fetch_stream",
        "http.fetch_stream",
        "response.start",
        "response.write",
        "response.finish",
        "response.read",
        "response.cancel",
    ] {
        assert!(!refuses(operation), "{operation}");
    }
}
