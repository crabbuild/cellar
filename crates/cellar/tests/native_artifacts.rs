// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Native publication, install, manifest refusal and dependency boundaries.
#![allow(clippy::disallowed_methods)]

use anyhow::Result;
use cellar::bucket::Bucket;
use cellar::generation::{DeploymentGraph, Generation, GenerationOptions};
use cellar::native_deploy::{
    current_target, executable_identity, verify_native_dependencies, ApplicationConfig, Package,
};
use cellar::protocol::{validate_execution_manifest, FEATURE_NATIVE_V1};
use serde_json::json;
use std::collections::BTreeMap;

#[test]
fn native_event_host_protocol_refuses_unsupported_executables() -> Result<()> {
    let mut native = cellar::protocol::NativeDeployment {
        host_protocol: 2,
        application_version: "test".into(),
        pglite_databases: Vec::new(),
        python: Vec::new(),
        node: Vec::new(),
        artifacts: vec![cellar::protocol::NativeArtifact {
            target: current_target().into(),
            sha256: "a".repeat(64),
            bytes: 1,
        }],
    };
    assert!(
        native.validate().is_err(),
        "protocol-2 executable admitted to an event-enabled host"
    );
    native.host_protocol = cellar::protocol::NATIVE_HOST_PROTOCOL;
    native.validate()?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_artifact_publication_install_and_source_refusal() -> Result<()> {
    cellar::asyncrt::set_host_handle(tokio::runtime::Handle::current());
    let directory = tempfile::tempdir()?;
    let asset_cache = cellar::sdk::AssetCache::new(cellar::sdk::AssetCacheOptions::new(
        directory.path().join("asset-cache"),
    ))?;
    let executable = directory.path().join("application");
    std::fs::write(&executable, b"native executable fixture\0payload")?;
    let artifact = executable_identity(&executable, current_target())?;
    let config: ApplicationConfig = serde_json::from_value(json!({
        "script_name":"accounts", "application_version":"code-v1", "cells":["Account"],
        "bindings":[{"type":"durable_object_namespace","name":"ACCOUNTS","class_name":"Account"}],
    }))?;
    let primary = config.manifest(vec![artifact.clone()])?;
    assert_eq!(primary.schema_version, 1);
    assert_eq!(primary.native.as_ref().unwrap().host_protocol, 1);
    assert!(primary.main_module.is_none());
    assert!(primary.modules.is_empty());
    let mut component = config.clone();
    component.script_name = "audit".into();
    component.cells = vec!["Audit".into()];
    component.bindings.clear();
    let package = Package {
        primary,
        cohosted: vec![component.manifest(vec![artifact.clone()])?],
    };
    let bucket = Bucket::open_dev(&directory.path().join("bucket.sqlite"))?;
    let paths = BTreeMap::from([(artifact.sha256.clone(), executable.clone())]);
    let previous = Bucket::open_dev(&directory.path().join("previous.sqlite"))?;
    previous
        .put("cells/Account:old/owner.json", b"{}".to_vec())
        .await?;
    assert!(package.publish(&previous, &paths).await.is_err());
    assert!(previous.get("deploy/current.json").await?.is_none());
    assert!(previous.get("wake/format.json").await?.is_none());
    package.publish(&bucket, &paths).await?;
    let marker = bucket.get("wake/format.json").await?.unwrap().0;
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&marker)?["system"],
        "cellar"
    );
    assert_eq!(
        cellar::fleet::read_current_pointer(&bucket)
            .await?
            .script_name
            .as_deref(),
        Some("accounts")
    );
    assert_eq!(
        cellar::fleet::load_named_worker(&bucket, "audit", "node".into(), &asset_cache)
            .await?
            .script_name,
        "audit"
    );
    let graph = DeploymentGraph::load(&bucket, "node".into(), &asset_cache).await?;
    assert!(graph.primary.native.is_some());
    assert!(graph.primary.options.src.is_empty());
    let error = Generation::build_native(
        1,
        graph,
        GenerationOptions {
            node: "node".into(),
            region: "test".into(),
        },
        Default::default(),
    )
    .err()
    .unwrap();
    assert!(error
        .to_string()
        .contains("no native application registered for script"));
    let installed = directory.path().join("installed");
    package
        .install(&bucket, current_target(), &installed)
        .await?;
    assert_eq!(std::fs::read(&installed)?, std::fs::read(&executable)?);
    assert!(
        package
            .install(&bucket, current_target(), &installed)
            .await
            .is_err(),
        "install must not overwrite an executable"
    );
    assert!(package
        .install(
            &bucket,
            "different-target",
            &directory.path().join("wrong-target")
        )
        .await
        .is_err());
    bucket
        .put(&artifact.key()?, b"corrupted artifact".to_vec())
        .await?;
    assert!(package
        .install(
            &bucket,
            current_target(),
            &directory.path().join("corrupted")
        )
        .await
        .is_err());
    assert!(!directory.path().join("corrupted").exists());
    assert!(
        package.publish(&bucket, &paths).await.is_err(),
        "existing blobs must be verified"
    );
    let mut altered = package.primary.clone();
    altered
        .required_features
        .retain(|feature| feature != FEATURE_NATIVE_V1);
    assert!(validate_execution_manifest(&altered).is_err());
    altered = package.primary.clone();
    altered.main_module = Some("main.js".into());
    assert!(validate_execution_manifest(&altered).is_err());
    altered = package.primary.clone();
    altered.native.as_mut().unwrap().host_protocol += 1;
    assert!(validate_execution_manifest(&altered).is_err());
    let mut altered_package = package.clone();
    altered_package.primary.crons.push("* * * * *".into());
    assert!(
        altered_package.validate().is_err(),
        "configuration mutations change deployment identity"
    );
    // Host channels have one process-wide runtime. Exercise both publication
    // fixtures under that runtime instead of installing competing test handles.
    staged_assets_preserve_shared_protocol_and_refuse_incomplete_publication().await?;
    event_resources_survive_native_publication_and_generation_loading().await?;
    Ok(())
}

fn event_config() -> Result<ApplicationConfig> {
    let resource = json!({"tenant":"tenant","application":"accounts","id":"00000000000000000000000000000001","name":"orders","family":"orders"});
    serde_json::from_value(json!({
        "script_name":"accounts","application_version":"events-v1","cells":["Account"],
        "streams":[{"resource":resource,"revision":1,"retention":"bounded","max_bytes":1048576,"max_records":1000,"max_age_ms":86400000,
            "grants":[{"id":"orders-owner","principal":"accounts","publish":true,"read":true,"administer":true,"subscriptions":["fulfillment"]}],
            "subscriptions":[{"name":"fulfillment","start":{"kind":"earliest"},"required":false}]}],
        "stream_bindings":[{"environment":"ORDERS","resource":resource,"principal":"accounts","grant":"orders-owner",
            "publish":true,"read":true,"subscriptions":["fulfillment"],"administer":false}]
    })).map_err(Into::into)
}

#[test]
fn native_event_configuration_refuses_unmarked_or_inconsistent_authority() -> Result<()> {
    use cellar::protocol::{event_resources_from_manifest, FEATURE_EVENT_DELIVERY_V1};
    let config = event_config()?;
    let artifact = cellar::protocol::NativeArtifact {
        target: current_target().into(),
        sha256: "a".repeat(64),
        bytes: 10,
    };
    let manifest = config.manifest(vec![artifact.clone()])?;
    assert!(manifest
        .required_features
        .iter()
        .any(|feature| feature == FEATURE_EVENT_DELIVERY_V1));
    let limits = cellar::sdk::EventLimits::default();
    let resources = event_resources_from_manifest(&manifest, &limits)?;
    assert_eq!(resources.definitions.len(), 1);
    assert_eq!(resources.bindings[0].environment, "ORDERS");
    let mut named = manifest.clone();
    named.raw_metadata["stream_bindings"][0]["resource"]
        .as_object_mut()
        .unwrap()
        .remove("id");
    let named_resources = event_resources_from_manifest(&named, &limits)?;
    assert!(named_resources.bindings[0].resource.id.is_none());
    let mut malformed = named.clone();
    malformed.raw_metadata["stream_bindings"][0]["resource"]["id"] = json!("");
    assert!(event_resources_from_manifest(&malformed, &limits).is_err());

    for class in [
        cellar::deploy::EVENT_STREAM_CLASS,
        cellar::deploy::EVENT_CATALOG_CLASS,
    ] {
        assert!(manifest.do_classes.iter().any(|declared| declared == class));
        assert!(manifest
            .sqlite_classes
            .iter()
            .any(|declared| declared == class));
    }
    let mut altered = manifest.clone();
    altered
        .required_features
        .retain(|feature| feature != FEATURE_EVENT_DELIVERY_V1);
    assert!(event_resources_from_manifest(&altered, &limits).is_err());
    altered = manifest.clone();
    altered
        .sqlite_classes
        .retain(|class| class != cellar::deploy::EVENT_CATALOG_CLASS);
    assert!(event_resources_from_manifest(&altered, &limits).is_err());
    altered = manifest.clone();
    altered.raw_metadata["stream_bindings"][0]["principal"] = json!("another-application");
    assert!(event_resources_from_manifest(&altered, &limits).is_err());
    altered = manifest.clone();
    altered.raw_metadata["stream_bindings"][0]["resource"]["tenant"] = json!("another-tenant");
    assert!(event_resources_from_manifest(&altered, &limits).is_err());
    altered = manifest.clone();
    altered.raw_metadata["stream_bindings"][0]["grant"] = json!("invented-grant");
    assert!(event_resources_from_manifest(&altered, &limits).is_err());
    altered = manifest.clone();
    altered.raw_metadata["stream_bindings"][0]["subscriptions"] = json!(["ungranted-subscription"]);
    assert!(event_resources_from_manifest(&altered, &limits).is_err());
    altered = manifest.clone();
    altered.raw_metadata["stream_bindings"] = json!({});
    assert!(event_resources_from_manifest(&altered, &limits).is_err());
    altered = manifest.clone();
    altered.raw_metadata["streams"][0]["grants"][0]["administer"] = json!(false);
    assert!(event_resources_from_manifest(&altered, &limits).is_err());
    let mut config = config;
    config
        .bindings
        .push(json!({"type":"plain_text","name":"ORDERS","text":"collision"}));
    assert!(config.manifest(vec![artifact]).is_err());
    let mut lower = limits;
    lower.max_subscriptions = 1;
    altered = manifest;
    altered.raw_metadata["streams"][0]["subscriptions"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"audit","start":{"kind":"latest"},"required":false}));
    assert!(event_resources_from_manifest(&altered, &lower).is_err());
    Ok(())
}

async fn event_resources_survive_native_publication_and_generation_loading() -> Result<()> {
    struct Account;

    impl cellar::sdk::Cell for Account {
        fn invoke(
            self: std::sync::Arc<Self>,
            _: cellar::sdk::Context,
            _: cellar::sdk::Invocation,
        ) -> cellar::sdk::HandlerFuture<cellar::sdk::Output> {
            Box::pin(async { Ok(cellar::sdk::Output::Done) })
        }
    }
    let directory = tempfile::tempdir()?;
    let executable = directory.path().join("events-application");
    std::fs::write(&executable, b"event deployment executable fixture")?;
    let artifact = executable_identity(&executable, current_target())?;
    let config = event_config()?;
    let package = Package {
        primary: config.manifest(vec![artifact.clone()])?,
        cohosted: Vec::new(),
    };
    let bucket = Bucket::open_dev(&directory.path().join("events.sqlite"))?;
    package
        .publish(
            &bucket,
            &BTreeMap::from([(artifact.sha256.clone(), executable)]),
        )
        .await?;
    let cache = cellar::sdk::AssetCache::new(cellar::sdk::AssetCacheOptions::new(
        directory.path().join("cache"),
    ))?;
    let graph = DeploymentGraph::load(&bucket, "test".into(), &cache).await?;
    assert_eq!(graph.primary.event_streams, config.streams);
    assert_eq!(graph.primary.options.stream_bindings.len(), 1);
    assert_eq!(
        graph.primary.options.stream_bindings[0].principal,
        "accounts"
    );
    let application = std::sync::Arc::new(
        cellar::sdk::Registry::new(|_, _| Box::pin(async { Ok(cellar::sdk::Output::Done) }))
            .cell("Account", |_, _| Ok(std::sync::Arc::new(Account)))?,
    ) as std::sync::Arc<dyn cellar::sdk::Application>;
    let applications = std::collections::HashMap::from([("accounts".into(), application)]);
    let generation = Generation::build_native(
        1,
        graph,
        GenerationOptions {
            node: "test".into(),
            region: "test".into(),
        },
        applications.clone(),
    )?;
    assert_eq!(
        generation.event_streams()[0],
        ("accounts".into(), config.streams[0].clone())
    );
    let mut graph = DeploymentGraph::load(&bucket, "test".into(), &cache).await?;
    graph.primary.options.stream_bindings[0].principal = "another-application".into();
    assert!(Generation::build_native(
        2,
        graph,
        GenerationOptions {
            node: "test".into(),
            region: "test".into()
        },
        applications
    )
    .is_err());
    Ok(())
}

#[test]
fn native_dependencies_refuse_runtime_engines_but_retain_dev_oracles() -> Result<()> {
    let graph = |kind: serde_json::Value| {
        json!({
            "packages":[{"id":"app","name":"app"},{"id":"engine","name":"v8"}],
            "resolve":{"nodes":[
                {"id":"app","features":[],"deps":[{"pkg":"engine","dep_kinds":[{"kind":kind}]}]},
                {"id":"engine","features":[],"deps":[]}
            ]}
        })
    };
    assert!(verify_native_dependencies(&graph(serde_json::Value::Null), "app").is_err());
    assert!(verify_native_dependencies(&graph(json!("build")), "app").is_err());
    verify_native_dependencies(&graph(json!("dev")), "app")?;
    Ok(())
}

#[test]
fn native_queue_configuration_installs_its_reserved_class_and_consumer() -> Result<()> {
    let config: ApplicationConfig = serde_json::from_value(json!({
        "script_name":"jobs", "application_version":"v1",
        "bindings":[{"type":"queue","name":"JOBS","queue":"jobs"}],
        "queue_consumers":[{"queue":"jobs","max_batch_size":10,"max_batch_timeout":1,"max_retries":3}]
    }))?;
    let artifact = cellar::protocol::NativeArtifact {
        target: current_target().into(),
        sha256: "a".repeat(64),
        bytes: 10,
    };
    let manifest = config.manifest(vec![artifact])?;
    assert!(manifest
        .required_features
        .iter()
        .any(|f| f == cellar::protocol::FEATURE_QUEUES_V1));
    assert!(manifest
        .do_classes
        .iter()
        .any(|c| c == cellar::deploy::QUEUE_CLASS));
    cellar::protocol::validate_queue_manifest(&manifest)?;
    Ok(())
}

#[test]
fn native_workflow_defaults_schedules_and_existing_feature_are_validated() -> Result<()> {
    let configuration = json!({
        "script_name":"reports", "application_version":"v1",
        "bindings":[{
            "type":"workflow", "name":"REPORTS", "workflow_name":"reports", "class_name":"Report",
            "default_retention":{"success_retention":"7 days","error_retention":"30 days"},
            "schedules":["0 9 * * *"]
        }]
    });
    let artifact = cellar::protocol::NativeArtifact {
        target: current_target().into(),
        sha256: "a".repeat(64),
        bytes: 10,
    };
    let config: ApplicationConfig = serde_json::from_value(configuration.clone())?;
    let manifest = config.manifest(vec![artifact.clone()])?;
    for feature in [
        cellar::protocol::FEATURE_WORKFLOWS_V1,
        cellar::protocol::FEATURE_CRON_V1,
    ] {
        assert!(manifest.required_features.iter().any(|f| f == feature));
    }
    assert_eq!(
        manifest
            .required_features
            .iter()
            .filter(|feature| feature.starts_with("workflows-"))
            .collect::<Vec<_>>(),
        vec![cellar::protocol::FEATURE_WORKFLOWS_V1],
    );
    for (field, value) in [
        ("schedules", json!(["invalid cron"])),
        ("default_retention", json!({"success_retention":-1})),
        ("default_retention", json!({"success_retention":"tomorrow"})),
    ] {
        let mut invalid = configuration.clone();
        invalid["bindings"][0][field] = value;
        let invalid: ApplicationConfig = serde_json::from_value(invalid)?;
        assert!(invalid.manifest(vec![artifact.clone()]).is_err());
    }
    Ok(())
}

async fn staged_assets_preserve_shared_protocol_and_refuse_incomplete_publication() -> Result<()> {
    use cellar::protocol::AssetIndex;
    use http_body_util::BodyExt;
    let root = tempfile::tempdir()?;
    let asset_cache = cellar::sdk::AssetCache::new(cellar::sdk::AssetCacheOptions::new(
        root.path().join("asset-cache"),
    ))?;
    let assets = root.path().join("public");
    std::fs::create_dir(&assets)?;
    std::fs::write(assets.join("index.html"), b"native asset body")?;
    std::fs::write(assets.join("same.txt"), b"native asset body")?;
    std::fs::write(assets.join("_headers"), "/*\n  X-Native-Asset: retained\n")?;
    std::fs::write(assets.join("_redirects"), "/old / 302\n")?;
    let executable = root.path().join("application");
    std::fs::write(&executable, b"native fixture")?;
    let artifact = executable_identity(&executable, current_target())?;
    let config: ApplicationConfig = serde_json::from_value(json!({
        "script_name":"site", "application_version":"v1", "compatibility_date":"2026-01-01",
        "assets":{"directory":"public", "binding":"ASSETS", "run_worker_first":["/api/*"]}
    }))?;
    assert!(config.manifest(vec![artifact.clone()]).is_err());
    let directory = root.path().join("package");
    let primary = config.stage_manifest(vec![artifact.clone()], root.path(), &directory)?;
    let repeated = config.stage_manifest(vec![artifact.clone()], root.path(), &directory)?;
    assert_eq!(primary.version, repeated.version);
    let reference = primary.assets.as_ref().unwrap();
    assert_eq!(
        reference.file_count, 2,
        "directive files are not response bodies"
    );
    assert_eq!(reference.total_bytes, 2 * b"native asset body".len() as u64);
    let index_path = directory.join("assets").join(&reference.sha256);
    let original_index = std::fs::read(&index_path)?;
    let index: AssetIndex = serde_json::from_slice(&original_index)?;
    assert_eq!(
        index.config.compatibility_date.as_deref(),
        Some("2026-01-01")
    );
    assert_eq!(
        index.entries["/index.html"].sha256,
        index.entries["/same.txt"].sha256
    );
    let blob = directory
        .join("assets")
        .join(&index.entries["/index.html"].sha256);
    assert_eq!(std::fs::read_dir(directory.join("assets"))?.count(), 2);
    let mut component = config.clone();
    component.script_name = "static-component".into();
    let component_assets = root.path().join("component-public");
    std::fs::create_dir(&component_assets)?;
    std::fs::write(component_assets.join("index.html"), b"component body")?;
    component.assets.as_mut().unwrap().directory = "component-public".into();
    let component = component.stage_manifest(vec![artifact.clone()], root.path(), &directory)?;
    let component_index: AssetIndex = serde_json::from_slice(&std::fs::read(
        directory
            .join("assets")
            .join(&component.assets.as_ref().unwrap().sha256),
    )?)?;
    let component_blob = directory
        .join("assets")
        .join(&component_index.entries["/index.html"].sha256);
    let package = Package {
        primary,
        cohosted: vec![component],
    };
    let bucket = Bucket::open_dev(&root.path().join("bucket.sqlite"))?;
    let paths = BTreeMap::from([(artifact.sha256.clone(), executable.clone())]);
    assert!(
        package.publish(&bucket, &paths).await.is_err(),
        "assets cannot be dropped by executable-only publication"
    );
    assert!(
        package.publish_staged(&bucket, &directory).await.is_err(),
        "missing executable must refuse publication"
    );
    std::fs::copy(&executable, directory.join(&artifact.sha256))?;
    std::fs::write(&blob, b"corrupt same len!")?;
    assert!(package.publish_staged(&bucket, &directory).await.is_err());
    assert!(bucket.get("deploy/current.json").await?.is_none());
    assert!(bucket
        .get("deploy/static-component/current.json")
        .await?
        .is_none());
    assert!(
        config
            .stage_manifest(vec![artifact.clone()], root.path(), &directory)
            .is_err(),
        "build must not overwrite corrupted staged content"
    );
    std::fs::write(&blob, b"native asset body")?;
    std::fs::write(&index_path, b"corrupted index")?;
    assert!(package.publish_staged(&bucket, &directory).await.is_err());
    std::fs::write(&index_path, &original_index)?;
    std::fs::write(&component_blob, b"bad component!")?;
    assert!(
        package.publish_staged(&bucket, &directory).await.is_err(),
        "cohosted payloads must also be verified before publication"
    );
    assert!(bucket.get("deploy/current.json").await?.is_none());
    assert!(bucket
        .get("deploy/static-component/current.json")
        .await?
        .is_none());
    std::fs::write(&component_blob, b"component body")?;
    #[cfg(unix)]
    {
        std::fs::remove_file(&blob)?;
        std::os::unix::fs::symlink(assets.join("index.html"), &blob)?;
        assert!(
            package.publish_staged(&bucket, &directory).await.is_err(),
            "staged links are not immutable payloads"
        );
        std::fs::remove_file(&blob)?;
        std::fs::write(&blob, b"native asset body")?;
    }
    package.publish_staged(&bucket, &directory).await?;
    // Read immutable publication objects directly as well: a warm host cache
    // must not hide a missing body or index in the fleet bucket.
    for (digest, expected) in [
        (
            &index.entries["/index.html"].sha256,
            &b"native asset body"[..],
        ),
        (
            &component_index.entries["/index.html"].sha256,
            &b"component body"[..],
        ),
    ] {
        let key = cellar::protocol::asset_blob_key(digest).unwrap();
        assert_eq!(bucket.get(&key).await?.unwrap().0, expected);
    }
    let index_key = format!(
        "deploy/{}/{}/assets.json",
        package.primary.script_name, package.primary.version
    );
    assert_eq!(bucket.get(&index_key).await?.unwrap().0, original_index);
    let graph = DeploymentGraph::load(&bucket, "node".into(), &asset_cache).await?;
    let resolver = graph.primary.assets.as_ref().unwrap();
    assert!(
        !resolver.asset_only(),
        "native main_module=None must still dispatch application misses"
    );
    assert_eq!(resolver.binding_name(), Some("ASSETS"));
    assert!(resolver.should_run_worker_first("/api/one"));
    let response = resolver
        .ingress_response("/", None, false, &axum::http::HeaderMap::new())
        .await?
        .unwrap();
    assert_eq!(response.headers()["x-native-asset"], "retained");
    assert_eq!(
        response.into_body().collect().await?.to_bytes(),
        &b"native asset body"[..]
    );
    let response = resolver
        .ingress_response("/old", None, false, &axum::http::HeaderMap::new())
        .await?
        .unwrap();
    assert_eq!(response.status(), 302);
    assert_eq!(response.headers()["location"], "/");
    let component =
        cellar::fleet::load_named_worker(&bucket, "static-component", "node".into(), &asset_cache)
            .await?;
    let resolver = component.assets.unwrap();
    assert_eq!(resolver.binding_name(), Some("ASSETS"));
    let response = resolver
        .ingress_response("/", None, false, &axum::http::HeaderMap::new())
        .await?
        .unwrap();
    assert_eq!(
        response.into_body().collect().await?.to_bytes(),
        &b"component body"[..]
    );
    let mut collision = config.clone();
    collision
        .bindings
        .push(json!({"type":"plain_text","name":"ASSETS","text":"bad"}));
    assert!(collision
        .stage_manifest(vec![artifact.clone()], root.path(), &directory)
        .is_err());
    let mut outside = config.clone();
    outside.assets.as_mut().unwrap().directory = "../public".into();
    assert!(outside
        .stage_manifest(vec![artifact.clone()], root.path(), &directory)
        .is_err());
    std::fs::write(assets.join("_headers"), "  orphan: header\n")?;
    assert!(
        config
            .stage_manifest(vec![artifact.clone()], root.path(), &directory)
            .is_err(),
        "invalid directives must fail before publishing a deployment"
    );
    std::fs::write(assets.join("_headers"), "/*\n  X-Native-Asset: retained\n")?;
    std::fs::write(assets.join("index.html"), "new asset body")?;
    let changed = config.stage_manifest(vec![artifact], root.path(), &directory)?;
    assert_ne!(
        package.primary.version, changed.version,
        "asset changes must change the native revision"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dashboard_crons_compare_revisions_and_load_without_republishing_artifacts() -> Result<()> {
    let domain = cellar::sdk::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain.run(async {
        let directory = tempfile::tempdir()?;
        let cache = cellar::sdk::AssetCache::new(cellar::sdk::AssetCacheOptions::new(directory.path().join("assets")))?;
        let executable = directory.path().join("application");
        std::fs::write(&executable, b"schedule fixture executable")?;
        let artifact = executable_identity(&executable, current_target())?;
        let mut config: ApplicationConfig = serde_json::from_value(json!({"script_name":"scheduler","application_version":"v1","crons":["*/5 * * * *"]}))?;
        let bucket = Bucket::open_dev(&directory.path().join("bucket.sqlite"))?;
        let paths = BTreeMap::from([(artifact.sha256.clone(), executable)]);
        Package { primary: config.manifest(vec![artifact.clone()])?, cohosted: vec![] }.publish(&bucket, &paths).await?;
        let client = cellar::fleet::management::FleetClient::new(bucket.clone(), false);
        let initial = client.cron_configuration("scheduler").await?;
        assert!(initial.primary);
        assert!(initial.revision.is_none());
        assert_eq!(initial.expressions, ["*/5 * * * *"]);
        assert!(client.update_crons("scheduler", "stale-deployment", None, vec![]).await.is_err());
        assert!(client.update_crons("scheduler", &initial.deployment_revision, None, vec!["invalid".into()]).await.is_err());
        let changed = client.update_crons("scheduler", &initial.deployment_revision, None, vec!["0 * * * *".into()]).await?;
        assert!(changed.revision.is_some());
        assert!(client.update_crons("scheduler", &initial.deployment_revision, None, vec![]).await.is_err());
        let graph = DeploymentGraph::load(&bucket, "test".into(), &cache).await?;
        assert_eq!(graph.primary.crons, changed.expressions);
        assert_eq!(graph.primary.cron_revision, changed.revision);
        let empty = client.update_crons("scheduler", &changed.deployment_revision, changed.revision.as_deref(), vec![]).await?;
        let graph = DeploymentGraph::load(&bucket, "test".into(), &cache).await?;
        assert!(graph.primary.crons.is_empty());
        assert_eq!(graph.primary.cron_revision, empty.revision);
        let application = cellar::application::Registry::new(|_, _| Box::pin(async { Ok(cellar::application::Output::Done) }));
        let generation = Generation::build_native(1, graph, GenerationOptions { node: "test".into(), region: "test".into() }, std::collections::HashMap::from([("scheduler".into(), std::sync::Arc::new(application) as std::sync::Arc<dyn cellar::application::Application>)]))?;
        assert_eq!(generation.cron_revision(), empty.revision.as_deref());
        assert!(generation.cron_cell().is_some(), "an empty override retains the scheduler to clear old alarms");
        // Cron declarations retain executable bytes but change the native manifest
        // identity. Publishing them must supersede the previous override.
        config.crons = vec!["0 12 * * *".into()];
        let new_manifest = config.manifest(vec![artifact])?;
        assert_ne!(new_manifest.version, cellar::fleet::read_current_pointer(&bucket).await?.version);
        Package { primary: new_manifest, cohosted: vec![] }.publish(&bucket, &paths).await?;
        let next = client.cron_configuration("scheduler").await?;
        assert_eq!(next.expressions, config.crons);
        assert!(next.revision.is_none());
        assert!(client.update_crons("scheduler", &empty.deployment_revision, empty.revision.as_deref(), vec![]).await.is_err());
        let graph = DeploymentGraph::load(&bucket, "test".into(), &cache).await?;
        assert_eq!(graph.primary.crons, config.crons);
        Ok::<_, anyhow::Error>(())
    }).await?;
    domain.shutdown().await;
    result
}

#[test]
fn python_environment_requires_feature_and_exact_native_executable_pair() -> Result<()> {
    use cellar::protocol::{NativeArtifact, PythonEnvironmentRef, FEATURE_EMBEDDED_PYTHON_V1};
    let config: ApplicationConfig = serde_json::from_value(
        json!({"script_name":"python-metadata","application_version":"v1"}),
    )?;
    let artifact = NativeArtifact {
        target: current_target().into(),
        sha256: "a".repeat(64),
        bytes: 1,
    };
    let mut manifest = config.manifest(vec![artifact.clone()])?;
    let reference = PythonEnvironmentRef {
        format: 1,
        target: artifact.target.clone(),
        executable_sha256: artifact.sha256.clone(),
        inventory_sha256: "b".repeat(64),
        archive_sha256: "c".repeat(64),
        archive_bytes: 1,
        prefix: "/opt/cellar/python-v1".into(),
    };
    manifest
        .native
        .as_mut()
        .unwrap()
        .python
        .push(reference.clone());
    assert!(validate_execution_manifest(&manifest).is_err());
    manifest
        .required_features
        .push(FEATURE_EMBEDDED_PYTHON_V1.into());
    validate_execution_manifest(&manifest)?;
    manifest.native.as_mut().unwrap().python[0].executable_sha256 = "d".repeat(64);
    assert!(validate_execution_manifest(&manifest).is_err());
    manifest.native.as_mut().unwrap().python[0] = reference.clone();
    manifest.native.as_mut().unwrap().python.push(reference);
    assert!(validate_execution_manifest(&manifest).is_err());
    manifest.native.as_mut().unwrap().python.clear();
    assert!(validate_execution_manifest(&manifest).is_err());
    Ok(())
}

#[test]
fn node_environment_requires_feature_and_exact_native_executable_pair() -> Result<()> {
    use cellar::protocol::{NativeArtifact, NodeEnvironmentRef, FEATURE_NODE_V1};
    let config: ApplicationConfig =
        serde_json::from_value(json!({"script_name":"node-metadata","application_version":"v1"}))?;
    let artifact = NativeArtifact {
        target: current_target().into(),
        sha256: "a".repeat(64),
        bytes: 1,
    };
    let mut manifest = config.manifest(vec![artifact.clone()])?;
    let reference = NodeEnvironmentRef {
        format: 1,
        target: artifact.target.clone(),
        executable_sha256: artifact.sha256.clone(),
        inventory_sha256: "b".repeat(64),
        archive_sha256: "c".repeat(64),
        archive_bytes: 1,
        prefix: "/opt/cellar/node-v1".into(),
    };
    manifest
        .native
        .as_mut()
        .unwrap()
        .node
        .push(reference.clone());
    assert!(validate_execution_manifest(&manifest).is_err());
    manifest.required_features.push(FEATURE_NODE_V1.into());
    validate_execution_manifest(&manifest)?;
    manifest.native.as_mut().unwrap().node[0].executable_sha256 = "d".repeat(64);
    assert!(validate_execution_manifest(&manifest).is_err());
    manifest.native.as_mut().unwrap().node[0] = reference.clone();
    manifest.native.as_mut().unwrap().node.push(reference);
    assert!(validate_execution_manifest(&manifest).is_err());
    manifest.native.as_mut().unwrap().node.clear();
    assert!(validate_execution_manifest(&manifest).is_err());
    Ok(())
}

#[test]
fn candidate_checks_pinned_registrations_without_publication() -> Result<()> {
    use sha2::{Digest, Sha256};
    use std::{fs, path::Path, process::Command};
    let directory = tempfile::tempdir()?;
    let root = directory.path();
    let binary = Path::new(env!("CARGO_BIN_EXE_cellar-native-counter"));
    let artifact = executable_identity(binary, current_target())?;
    let staged = root.join(&artifact.sha256);
    fs::copy(binary, &staged)?;
    let config: ApplicationConfig = serde_json::from_value(json!({
        "script_name":"native-counter","application_version":"v1",
        "bindings":[{"name":"PRIVATE","type":"plain_text","text":"must-not-appear"}]
    }))?;
    let mut package = Package {
        primary: config.manifest(vec![artifact.clone()])?,
        cohosted: vec![],
    };
    let write = |candidate: &Package| -> Result<String> {
        let bytes = serde_json::to_vec(candidate)?;
        fs::write(root.join("package.json"), &bytes)?;
        Ok(format!("{:x}", Sha256::digest(&bytes)))
    };
    let invoke = |digest: &str, extra: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_cellar"))
            .arg("candidate")
            .arg(root)
            .args(["--package-sha256", digest])
            .args(extra)
            .env("CELLAR_BUCKET", "forbidden")
            .env("CELLAR_NATIVE_DEV", "invalid")
            .output()
    };
    let pin = write(&package)?;
    let output = invoke(&pin, &[])?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(report["package_sha256"], pin);
    assert_eq!(report["executable_sha256"], artifact.sha256);
    assert_eq!(
        report["registrations"][0]["version"],
        package.primary.version
    );
    assert!(!report.to_string().contains("must-not-appear"));
    assert_eq!(fs::read_dir(root)?.count(), 2);
    assert!(!invoke(&"0".repeat(64), &[])?.status.success());
    assert!(!invoke(&pin, &["--bucket", "forbidden"])?.status.success());
    let mut other = config.clone();
    other.script_name = "unregistered".into();
    package
        .cohosted
        .push(other.manifest(vec![artifact.clone()])?);
    let changed = write(&package)?;
    assert!(!invoke(&pin, &[])?.status.success());
    assert!(!invoke(&changed, &[])?.status.success());
    package.cohosted.clear();
    let pin = write(&package)?;
    // Preserve the file length to exercise the digest check independently.
    std::io::Write::write_all(
        &mut fs::OpenOptions::new().write(true).open(&staged)?,
        b"tampered",
    )?;
    let result = invoke(&pin, &[])?;
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("executable SHA-256 mismatch"));
    fs::write(&staged, b"tampered")?;
    let result = invoke(&pin, &[])?;
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("size mismatch"));
    Ok(())
}

#[test]
fn postgres_requires_an_explicit_compatible_native_binding() -> Result<()> {
    let project = |bindings: serde_json::Value| -> Result<_> {
        let config: ApplicationConfig = serde_json::from_value(json!({
            "script_name":"reports","application_version":"1","bindings":bindings,
        }))?;
        config.manifest(vec![cellar::protocol::NativeArtifact {
            target: current_target().into(),
            sha256: "a".repeat(64),
            bytes: 1,
        }])
    };
    let sqlite = json!({"name":"DB","type":"sql","database_id":"reports"});
    let pg = json!({"name":"REPORTS","type":"sql","database_id":"reports","engine":"pglite"});
    for engine in [json!(null), json!("postgres"), json!(true)] {
        let mut bad = pg.clone();
        bad["engine"] = engine;
        assert!(project(json!([bad])).is_err());
    }
    assert!(project(json!([sqlite, pg])).is_err());
    let mut manifest = project(json!([sqlite]))?;
    validate_execution_manifest(&manifest)?;
    manifest.raw_metadata["bindings"][0]["engine"] = json!("pglite");
    assert!(validate_execution_manifest(&manifest).is_err());
    let result = project(json!([pg]));
    if cfg!(all(feature = "pglite", unix)) {
        let mut manifest = result?;
        validate_execution_manifest(&manifest)?;
        assert_eq!(
            manifest.native.as_ref().unwrap().pglite_databases,
            ["reports"]
        );
        manifest
            .required_features
            .retain(|f| f != cellar::protocol::FEATURE_PGLITE_V1);
        assert!(validate_execution_manifest(&manifest).is_err());
    } else {
        assert!(result.is_err());
    }
    Ok(())
}
