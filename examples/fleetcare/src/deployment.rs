// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use crate::config::*;
use cellule::engine_api::{Compat, QueueBinding, WorkerConfigOptions, WorkflowBinding};
use cellule::fleet::LoadedDeployment;
use cellule::native_deploy::ApplicationConfig;
use cellule::protocol::Manifest;
use cellule::sdk::DeploymentGraph;
use serde_json::json;

pub fn graph(config: &AppConfig) -> DeploymentGraph {
    let counts = config.profile.counts();
    let mut sql = Vec::new();
    let mut kv = Vec::new();
    let mut queues = Vec::new();
    let mut consumers = Vec::new();
    for tenant in 0..counts.tenants {
        for partition in 0..3 {
            sql.push((
                binding("SQL", tenant, partition),
                sql_identity(tenant, partition),
            ));
        }
        kv.push((binding("KV", tenant, 0), kv_identity(tenant)));
    }
    for pair in 0..counts.queues / 2 {
        for dead in [false, true] {
            let queue = queue_identity(pair, dead);
            queues.push(QueueBinding {
                environment: binding(if dead { "DLQ" } else { "Q" }, pair, 0),
                queue: queue.clone(),
                delivery_delay: 0,
            });
            consumers.push(cellule::protocol::QueueConsumerConfig {
                queue,
                max_batch_size: 20,
                max_batch_timeout: 1,
                max_retries: if dead { 10 } else { 2 },
                dead_letter_queue: (!dead).then(|| queue_identity(pair, true)),
                max_concurrency: Some(4),
                retry_delay: Some(if dead { 5 } else { 1 }),
            });
        }
    }
    DeploymentGraph::single(LoadedDeployment {
        event_streams: vec![],
        native: None,
        options: WorkerConfigOptions {
            src: String::new(),
            script_name: SCRIPT.into(),
            do_classes: vec![
                "Device".into(),
                "WorkOrderBook".into(),
                "Inventory".into(),
                cellule::deploy::SQL_CLASS.into(),
                cellule::deploy::KV_CLASS.into(),
                cellule::deploy::QUEUE_CLASS.into(),
                cellule::deploy::workflow_class(SCRIPT),
            ],
            bindings: vec![
                ("DEVICES".into(), "Device".into()),
                ("BOOKS".into(), "WorkOrderBook".into()),
                ("INVENTORY".into(), "Inventory".into()),
            ],
            blob_bindings: vec![("ATTACHMENTS".into(), "fleetcare-attachments".into())],
            sql_bindings: sql,
            kv_bindings: kv,
            queue_bindings: queues,
            stream_bindings: vec![],
            queue_consumers: consumers,
            workflow_bindings: vec![WorkflowBinding {
                environment: "DISPATCH".into(),
                workflow: "dispatch".into(),
                class: "Dispatch".into(),
                settings: Default::default(),
            }],
            vars: Vec::new(),
            node: String::new(),
            modules: Vec::new(),
            compat: Compat::default(),
        },
        script_name: SCRIPT.into(),
        version: VERSION.into(),
        prefix: "fleetcare/v1".into(),
        asset_binding: None,
        loader_bindings: vec!["DIAGNOSTICS".into()],
        assets: None,
        services: vec![("REPORTS".into(), SCRIPT.into(), Some("Reports".into()))],
        crons: vec!["*/1 * * * *".into()],
        cron_revision: None,
        containers: config
            .container_image
            .as_ref()
            .map(|image| {
                vec![cellule::container::ContainerSpec {
                    class_name: "Device".into(),
                    image: image.to_string(),
                    instance_type: Some("lite".into()),
                    max_instances: Some(1),
                    runtime: None,
                    exposed_ports: Vec::new(),
                }]
            })
            .unwrap_or_default(),
        fence_image: config.fence_image.as_ref().map(|image| image.to_string()),
        container_images: Vec::new(),
    })
}

/// The binding records a package publishes, or a host that compiles `graph`
/// declares to its management console.
pub fn application_config(graph: &DeploymentGraph) -> anyhow::Result<ApplicationConfig> {
    let options = &graph.primary.options;
    let mut bindings = Vec::new();
    for (name, class) in &options.bindings {
        bindings.push(json!({"type":"durable_object_namespace", "name":name, "class_name":class}));
    }
    for (name, database) in &options.sql_bindings {
        bindings.push(json!({"type":"sql", "name":name, "database_id":database}));
    }
    for (name, namespace) in &options.kv_bindings {
        bindings.push(json!({"type":"kv", "name":name, "id":namespace}));
    }
    for binding in &options.queue_bindings {
        bindings.push(json!({"type":"queue", "name":binding.environment,
                             "queue":binding.queue, "delivery_delay":binding.delivery_delay}));
    }
    for binding in &options.workflow_bindings {
        bindings.push(json!({"type":"workflow", "name":binding.environment,
                             "workflow_name":binding.workflow, "class_name":binding.class}));
    }
    for (name, bucket) in &options.blob_bindings {
        bindings.push(json!({"type":"blob_bucket", "name":name, "bucket_name":bucket}));
    }
    for (name, service, entrypoint) in &graph.primary.services {
        bindings.push(
            json!({"type":"service", "name":name, "service":service, "entrypoint":entrypoint}),
        );
    }
    for name in &graph.primary.loader_bindings {
        bindings.push(json!({"type":"worker_loader", "name":name}));
    }
    Ok(serde_json::from_value(json!({
        "script_name": graph.primary.script_name,
        "application_version": graph.primary.version,
        "cells": options.do_classes,
        "bindings": bindings,
        "crons": graph.primary.crons,
        "queue_consumers": options.queue_consumers,
        "streams": graph.primary.event_streams,
        "stream_bindings": options.stream_bindings,
    }))?)
}

/// The application manifest a console declares for this process, which
/// compiles `graph` rather than adopting a published package.
pub fn declared_manifest(graph: &DeploymentGraph) -> anyhow::Result<Manifest> {
    let executable = cellule::native_deploy::executable_identity(
        &std::env::current_exe()?,
        cellule::native_deploy::current_target(),
    )?;
    application_config(graph)?.manifest(vec![executable])
}

/// The same bindings on shared cell groups. Cell-group admission refuses
/// containers and fence images, and this host registers neither the Reports
/// service nor the diagnostics loader.
pub fn raft_graph(config: &AppConfig) -> DeploymentGraph {
    let mut graph = graph(config);
    let primary = &mut graph.primary;
    primary.loader_bindings.clear();
    primary.services.clear();
    primary.containers.clear();
    primary.fence_image = None;
    primary.event_streams = vec![crate::events::definition()];
    primary.options.stream_bindings = vec![crate::events::binding().into()];
    graph
}
