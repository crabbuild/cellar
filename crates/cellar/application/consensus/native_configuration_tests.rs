// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
use super::*;
use crate::application::{rpc, Application, Output, Registry};

#[test]
fn service_routes_and_rpc_codec_policy_are_namespace_contracts() -> anyhow::Result<()> {
    let options = NativeCellConfiguration::default().options("shop");
    let catalog = rpc::Catalog::new();
    let service = |name: &str, target: &str| (name.into(), target.into(), None);
    let first = AdmittedCellConfiguration::from_options(&options)?
        .with_adapters(&[service("A", "one"), service("B", "two")], &catalog)?;
    let reordered = AdmittedCellConfiguration::from_options(&options)?
        .with_adapters(&[service("B", "two"), service("A", "one")], &catalog)?;
    assert_eq!(first.digest(), reordered.digest());
    let changed = AdmittedCellConfiguration::from_options(&options)?
        .with_adapters(&[service("A", "different"), service("B", "two")], &catalog)?;
    assert_ne!(first.digest(), changed.digest());
    assert!(AdmittedCellConfiguration::from_options(&options)?
        .with_adapters(&[service("A", "one"), service("A", "two")], &catalog,)
        .is_err());
    let mut codecs = rpc::Catalog::new();
    let descriptor = include_bytes!("../../../../tools/rpc/fixtures/counter.binpb");
    codecs.add_contract(Arc::new(rpc::Contract::from_descriptor(
        descriptor,
        rpc::Limits::default(),
    )?))?;
    let original = codecs.configuration_digest();
    let mut smaller = rpc::Catalog::new();
    smaller.add_contract(Arc::new(rpc::Contract::from_descriptor(
        descriptor,
        rpc::Limits {
            max_message_bytes: 1024,
            ..Default::default()
        },
    )?))?;
    assert_ne!(original, smaller.configuration_digest());
    Ok(())
}

#[test]
fn generated_provider_methods_compile_without_explicit_untyped_operations() -> anyhow::Result<()> {
    let mut options = NativeCellConfiguration::default().options("shop");
    options.do_classes = vec!["Counter".into()];
    let contract = Arc::new(rpc::Contract::from_descriptor(
        include_bytes!("../../../../tools/rpc/fixtures/counter.binpb"),
        rpc::Limits::default(),
    )?);
    let undeclared = Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_cell(
        super::super::RaftClass::new("Counter", 1, [91; 32])?,
        |_, _| anyhow::bail!("undeclared native routes must not construct code"),
    )?;
    assert!(undeclared.validate_configuration(&options).is_err());
    let app = Registry::new(|_, _| Box::pin(async { Ok(Output::Done) }))
        .raft_cell(
            super::super::RaftClass::new("Counter", 1, [91; 32])?,
            |_, _| anyhow::bail!("configuration must not construct business code"),
        )?
        .rpc_service("Counter", "example.counter.v1.Counter", contract)?;
    app.validate_configuration(&options)?;
    let class = app.resolve_raft_class("Counter")?;
    for method in [
        "example.counter.v1.Counter/Increment",
        "example.counter.v1.Counter/GetCount",
    ] {
        assert!(class.binding_contract(method).is_some());
        assert_eq!(class.binding_json_only(method), Some(false));
        let operation = super::super::native_rpc::binding_operation(method);
        assert!(class.binding_contract(&operation).is_some());
        assert_eq!(class.binding_json_only(&operation), Some(false));
    }
    assert!(class
        .binding_contract("example.counter.v1.Counter/Undeclared")
        .is_none());
    assert_eq!(
        class.binding_json_only("example.counter.v1.Counter/Undeclared"),
        None
    );
    Ok(())
}

#[tokio::test]
async fn shared_service_routes_match_compiled_schemas_and_refuse_replacements() -> anyhow::Result<()>
{
    use crate::generation::{DeploymentGraph, Generation, GenerationOptions};
    let domain = crate::sdk::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let app = |code| -> anyhow::Result<Arc<Registry>> {
                Ok(Arc::new(
                    Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_cell(
                        super::super::RaftClass::new("Counter", 1, [code; 32])?
                            .json_cell_rpc("Probe", [code; 32])?,
                        |_, _| anyhow::bail!("routing must not construct cells"),
                    )?,
                ))
            };
            let mut options = NativeCellConfiguration::default().options("shop");
            options.do_classes = vec!["Counter".into()];
            let deployment = || crate::fleet::LoadedDeployment {
                script_name: "shop".into(),
                version: "test".into(),
                prefix: "test/".into(),
                options: options.clone(),
                native: None,
                event_streams: Vec::new(),
                asset_binding: None,
                assets: None,
                loader_bindings: Vec::new(),
                services: Vec::new(),
                crons: Vec::new(),
                cron_revision: None,
                containers: Vec::new(),
                fence_image: None,
                container_images: Vec::new(),
            };
            let generation = |id, application: Arc<Registry>| {
                application.validate_deployment(&deployment())?;
                Generation::build_native(
                    id,
                    DeploymentGraph {
                        primary: deployment(),
                        cohosted: Vec::new(),
                    },
                    GenerationOptions {
                        node: "test".into(),
                        region: "test".into(),
                    },
                    std::collections::HashMap::from([(
                        "shop".into(),
                        application as Arc<dyn Application>,
                    )]),
                )
            };
            let first = app(101)?;
            let independently_compiled = app(101)?;
            independently_compiled.validate_deployment(&deployment())?;
            let schema = independently_compiled
                .resolve_raft_class("Counter")?
                .schema_digest();
            let root = tempfile::tempdir()?;
            let runtime = crate::runtime::RuntimeManager::start(
                generation(1, first)?,
                crate::engine_api::RuntimeOptions {
                    data_dir: root.path().into(),
                    replication: None,
                    wake: None,
                    alarm_observer: Arc::new(|_, _| {}),
                    node: "test".into(),
                    region: "test".into(),
                    bucket: None,
                },
            )?;
            let host = crate::asyncrt::services();
            assert_eq!(host.raft_service_generation("shop", "Counter", schema)?, 1);
            assert!(host
                .raft_service_generation("other", "Counter", schema)
                .is_err());
            assert!(host
                .raft_service_generation("shop", "Counter", [0; 32])
                .is_err());
            let replacement = app(102)?;
            runtime.adopt(generation(2, replacement.clone())?);
            let new_schema = replacement.resolve_raft_class("Counter")?.schema_digest();
            assert_ne!(schema, new_schema);
            assert_eq!(host.raft_service_generation("shop", "Counter", schema)?, 1);
            assert_eq!(
                host.raft_service_generation("shop", "Counter", new_schema)?,
                2
            );
            drop(runtime);
            Ok::<_, anyhow::Error>(())
        })
        .await?;
    domain.shutdown().await;
    result
}

fn options() -> WorkerConfigOptions {
    WorkerConfigOptions {
        src: String::new(),
        script_name: "configuration-bounds".into(),
        do_classes: vec![],
        bindings: vec![],
        blob_bindings: vec![],
        sql_bindings: vec![],
        kv_bindings: vec![],
        queue_bindings: vec![],
        stream_bindings: vec![],
        queue_consumers: vec![],
        workflow_bindings: vec![],
        vars: vec![],
        node: String::new(),
        modules: vec![],
        compat: Compat::default(),
    }
}

fn queue(ordinal: usize, dead: bool) -> String {
    format!("q-{}{ordinal}", if dead { "dead-" } else { "" })
}

#[test]
fn thousand_cell_service_populations_admit_at_the_entry_bound() {
    let mut sql = options();
    sql.sql_bindings = (0..MAX_CONFIGURATION_ENTRIES)
        .map(|ordinal| (format!("P{ordinal}"), format!("primitive/sql/{ordinal}")))
        .collect();
    let admitted = AdmittedCellConfiguration::from_options(&sql).expect("1,024 SQL bindings");
    assert_eq!(admitted.sql_bindings.len(), MAX_CONFIGURATION_ENTRIES);

    // 512 queues, their 512 dead-letter queues and 512 consumers: 1,024 cells.
    let mut queues = options();
    for ordinal in 0..MAX_CONFIGURATION_ENTRIES / 2 {
        for dead in [false, true] {
            queues.queue_bindings.push(crate::engine_api::QueueBinding {
                environment: format!("{}{ordinal}", if dead { "D" } else { "P" }),
                queue: queue(ordinal, dead),
                delivery_delay: 0,
            });
        }
        queues
            .queue_consumers
            .push(crate::protocol::QueueConsumerConfig {
                queue: queue(ordinal, false),
                max_batch_size: 8,
                max_batch_timeout: 0,
                max_retries: 1,
                dead_letter_queue: Some(queue(ordinal, true)),
                max_concurrency: Some(2),
                retry_delay: Some(1),
            });
    }
    let admitted = AdmittedCellConfiguration::from_options(&queues).expect("1,024 Queue cells");
    assert_eq!(admitted.queue_bindings.len(), MAX_CONFIGURATION_ENTRIES);
    assert_eq!(
        admitted.queue_consumers.len(),
        MAX_CONFIGURATION_ENTRIES / 2
    );
}

#[test]
fn entry_and_byte_bounds_still_refuse_before_activation() {
    let mut entries = options();
    entries.kv_bindings = (0..=MAX_CONFIGURATION_ENTRIES)
        .map(|ordinal| (format!("K{ordinal}"), format!("kv-{ordinal}")))
        .collect();
    assert!(matches!(
        AdmittedCellConfiguration::from_options(&entries),
        Err(RegistrationError::Limit)
    ));

    let mut vars = options();
    vars.vars = (0..=MAX_CONFIGURATION_VARS)
        .map(|ordinal| (format!("V{ordinal}"), String::new()))
        .collect();
    assert!(matches!(
        AdmittedCellConfiguration::from_options(&vars),
        Err(RegistrationError::Limit)
    ));

    // Few entries can still exceed the total encoded configuration bound.
    let mut bytes = options();
    let identity = "x".repeat(1024);
    bytes.sql_bindings = (0..=MAX_CONFIGURATION_BYTES / 1024)
        .map(|ordinal| (format!("S{ordinal}"), identity.clone()))
        .collect();
    assert!(bytes.sql_bindings.len() <= MAX_CONFIGURATION_ENTRIES);
    assert!(matches!(
        AdmittedCellConfiguration::from_options(&bytes),
        Err(RegistrationError::Limit)
    ));
}
