// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
use super::*;
use crate::application::{rpc, Application, Output, Registry};

#[test]
fn assets_binding_is_an_admitted_namespace_contract() -> anyhow::Result<()> {
    let options = NativeCellConfiguration::default().options("shop");
    let plain = AdmittedCellConfiguration::from_options(&options)?;
    let assets = plain.clone().with_assets(Some("ASSETS"))?;
    assert_ne!(plain.digest(), assets.digest());
    assert_ne!(
        assets.digest(),
        plain.clone().with_assets(Some("FILES"))?.digest()
    );
    assert_eq!(plain.digest(), plain.clone().with_assets(None)?.digest());
    for invalid in ["", "bad\nname", &"x".repeat(257)] {
        assert!(plain.clone().with_assets(Some(invalid)).is_err());
    }
    let mut collision = options;
    collision.vars.push(("ASSETS".into(), "value".into()));
    assert!(AdmittedCellConfiguration::from_options(&collision)?
        .with_assets(Some("ASSETS"))
        .is_err());
    assert!(plain
        .with_adapters(
            &[("ASSETS".into(), "target".into(), None)],
            &rpc::Catalog::new()
        )?
        .with_assets(Some("ASSETS"))
        .is_err());
    let provisioned: NativeCellConfiguration =
        serde_json::from_value(serde_json::json!({"asset_binding":"ASSETS"}))?;
    assert_eq!(provisioned.asset_binding.as_deref(), Some("ASSETS"));
    Ok(())
}

#[test]
fn worker_loader_bindings_are_an_admitted_namespace_contract() -> anyhow::Result<()> {
    let options = NativeCellConfiguration::default().options("shop");
    let plain = AdmittedCellConfiguration::from_options(&options)?;
    let names = |names: &[&str]| {
        names
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<Vec<_>>()
    };
    let loaders = plain.clone().with_loaders(&names(&["B", "A"]))?;
    assert_eq!(loaders.loaders, names(&["A", "B"]));
    assert_ne!(plain.digest(), loaders.digest());
    assert_eq!(
        loaders.digest(),
        plain.clone().with_loaders(&names(&["A", "B"]))?.digest()
    );
    assert_ne!(
        loaders.digest(),
        plain.clone().with_loaders(&names(&["A", "C"]))?.digest()
    );
    assert_eq!(plain.digest(), plain.clone().with_loaders(&[])?.digest());
    let long = "x".repeat(257);
    for invalid in [&["A", "A"][..], &[""], &["bad\nname"], &[long.as_str()]] {
        assert!(plain.clone().with_loaders(&names(invalid)).is_err());
    }
    assert!(plain
        .clone()
        .with_loaders(&(0..257).map(|n| n.to_string()).collect::<Vec<_>>())
        .is_err());
    let mut collision = options;
    collision.vars.push(("LOADER".into(), "value".into()));
    assert!(AdmittedCellConfiguration::from_options(&collision)?
        .with_loaders(&names(&["LOADER"]))
        .is_err());
    assert!(plain
        .clone()
        .with_assets(Some("LOADER"))?
        .with_loaders(&names(&["LOADER"]))
        .is_err());
    assert!(plain
        .with_loaders(&names(&["LOADER"]))?
        .with_assets(Some("LOADER"))
        .is_err());
    Ok(())
}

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

#[tokio::test]
async fn shared_assets_refuse_foreign_schema_binding_generation_and_shutdown() -> anyhow::Result<()>
{
    use crate::generation::{DeploymentGraph, Generation, GenerationOptions};
    use crate::protocol::{AssetConfig, AssetEntry, AssetIndex, AssetManifestRef};
    let domain = crate::sdk::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let root = tempfile::tempdir()?;
            let bucket = crate::bucket::Bucket::open_dev(&root.path().join("bucket.sqlite"))?;
            let cache = crate::assets::AssetCache::new(crate::assets::AssetCacheOptions::new(
                root.path().join("cache"),
            ))?;
            let digest = format!("{:x}", Sha256::digest(b"asset"));
            let index = AssetIndex {
                schema_version: 1,
                config: AssetConfig {
                    binding: Some("ASSETS".into()),
                    ..Default::default()
                },
                entries: BTreeMap::from([(
                    "/a".into(),
                    AssetEntry {
                        sha256: digest,
                        bytes: 5,
                        content_type: None,
                    },
                )]),
            };
            let bytes = serde_json::to_vec(&index)?;
            let reference = AssetManifestRef {
                index: "assets.json".into(),
                sha256: format!("{:x}", Sha256::digest(&bytes)),
                file_count: 1,
                total_bytes: 5,
            };
            bucket.put("test/assets.json", bytes).await?;
            let resolver = crate::assets::AssetResolver::load(
                &bucket, "test", &reference, false, None, &cache,
            )
            .await?;
            let app = Arc::new(
                Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_cell(
                    super::super::RaftClass::new("Counter", 1, [199; 32])?
                        .json_cell_rpc("Get", [200; 32])?,
                    |_, _| anyhow::bail!("resolver must not construct cells"),
                )?,
            );
            let mut options = NativeCellConfiguration::default().options("shop");
            options.do_classes = vec!["Counter".into()];
            let deployment = || crate::fleet::LoadedDeployment {
                script_name: "shop".into(),
                version: "test".into(),
                prefix: "test/".into(),
                options: options.clone(),
                native: None,
                event_streams: Vec::new(),
                asset_binding: Some("ASSETS".into()),
                assets: Some(resolver.clone()),
                loader_bindings: Vec::new(),
                services: Vec::new(),
                crons: Vec::new(),
                cron_revision: None,
                containers: Vec::new(),
                fence_image: None,
                container_images: Vec::new(),
            };
            app.validate_deployment(&deployment())?;
            let schema = app.resolve_raft_class("Counter")?.schema_digest();
            let generation = |id| {
                Generation::build_native(
                    id,
                    DeploymentGraph::single(deployment()),
                    GenerationOptions {
                        node: "test".into(),
                        region: "test".into(),
                    },
                    std::collections::HashMap::from([(
                        "shop".into(),
                        app.clone() as Arc<dyn Application>,
                    )]),
                )
            };
            let runtime = crate::runtime::RuntimeManager::start(
                generation(1)?,
                crate::engine_api::RuntimeOptions {
                    data_dir: root.path().join("runtime"),
                    replication: None,
                    wake: None,
                    alarm_observer: Arc::new(|_, _| {}),
                    node: "test".into(),
                    region: "test".into(),
                    bucket: None,
                },
            )?;
            let host = crate::asyncrt::services();
            let authority = host.asset_resolver()?;
            host.raft_assets(&authority, 1, "shop", "Counter", schema, "ASSETS")?;
            for (id, script, class, schema, binding) in [
                (0, "shop", "Counter", schema, "ASSETS"),
                (2, "shop", "Counter", schema, "ASSETS"),
                (1, "other", "Counter", schema, "ASSETS"),
                (1, "shop", "Other", schema, "ASSETS"),
                (1, "shop", "Counter", [0; 32], "ASSETS"),
                (1, "shop", "Counter", schema, "OTHER"),
            ] {
                assert!(host
                    .raft_assets(&authority, id, script, class, schema, binding)
                    .is_err());
            }
            runtime.adopt(generation(2)?);
            host.raft_assets(&authority, 1, "shop", "Counter", schema, "ASSETS")?;
            host.raft_assets(&authority, 2, "shop", "Counter", schema, "ASSETS")?;
            let replacement = crate::runtime::RuntimeManager::start(
                generation(1)?,
                crate::engine_api::RuntimeOptions {
                    data_dir: root.path().join("runtime-replacement"),
                    replication: None,
                    wake: None,
                    alarm_observer: Arc::new(|_, _| {}),
                    node: "test".into(),
                    region: "test".into(),
                    bucket: None,
                },
            )?;
            assert!(host
                .raft_assets(&authority, 1, "shop", "Counter", schema, "ASSETS")
                .is_err());
            let replacement_authority = host.asset_resolver()?;
            host.raft_assets(
                &replacement_authority,
                1,
                "shop",
                "Counter",
                schema,
                "ASSETS",
            )?;
            drop((runtime, replacement));
            Ok::<_, anyhow::Error>((host, replacement_authority, schema))
        })
        .await?;
    domain.shutdown().await;
    let (host, authority, schema) = result?;
    assert!(host
        .raft_assets(&authority, 1, "shop", "Counter", schema, "ASSETS")
        .is_err());
    Ok(())
}
