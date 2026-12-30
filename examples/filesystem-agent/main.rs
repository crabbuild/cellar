// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use anyhow::{Context as _, Result};
use cellule::sdk::Host;
use cellule_javascript::{EventKind, NodeOptions, NodeRuntime, Options, Source};

const APPLICATION_VERSION: &str = match option_env!("CELLULE_APPLICATION_VERSION") {
    Some(version) => version,
    None => "v1",
};

fn main() -> Result<()> {
    let (node, inventory) = match NodeOptions::packaged()? {
        Some((node, sha)) => (node, Some(sha)),
        None => {
            let entry = std::env::var_os("CELLULE_NODE_ENTRY")
                .context("set CELLULE_NODE_ENTRY to the absolute application module path")?;
            let mut node = NodeOptions::new(std::path::PathBuf::from(entry));
            node.working_directory = node.entry.parent().map(|path| path.to_path_buf());
            if let Some(executable) = std::env::var_os("CELLULE_NODE_EXECUTABLE") {
                node.executable = executable.into();
            }
            (node, None)
        }
    };
    NodeRuntime::run(
        // Session calls, model decisions and internal alarms share bounded
        // native invocation admission with the filesystem's maintenance work.
        Options {
            max_invocations: 128,
            ..Options::default()
        },
        node,
        Source::module()
            .events([EventKind::Fetch])
            .cell_events("AgentSession", [EventKind::Fetch, EventKind::Alarm])
            .filesystem("AgentSession", cellule::sdk::filesystem::Policy::default())?,
        |application| {
            let stop = application.clone();
            let host = if let Some(sha) = inventory {
                Host::fleet().runtime_inventory(cellule::protocol::FEATURE_NODE_V1, sha)?
            } else {
                Host::local(graph())
            };
            host.register("filesystem-agent-example", APPLICATION_VERSION, move || {
                Ok(application.clone())
            })?
            .run_until(async move { stop.stopped().await })
        },
    )
}

fn graph() -> cellule::sdk::DeploymentGraph {
    use cellule::{
        engine_api::{Compat, WorkerConfigOptions},
        fleet::LoadedDeployment,
        sdk::DeploymentGraph,
    };
    DeploymentGraph::single(LoadedDeployment {
        event_streams: Vec::new(),
        native: None,
        options: WorkerConfigOptions {
            stream_bindings: Vec::new(),
            src: String::new(),
            script_name: "filesystem-agent-example".into(),
            do_classes: vec!["AgentSession".into()],
            bindings: vec![("AGENTS".into(), "AgentSession".into())],
            blob_bindings: vec![],
            sql_bindings: vec![],
            kv_bindings: vec![],
            queue_bindings: vec![],
            queue_consumers: vec![],
            workflow_bindings: vec![],
            vars: vec![],
            node: String::new(),
            modules: vec![],
            compat: Compat::default(),
        },
        script_name: "filesystem-agent-example".into(),
        version: APPLICATION_VERSION.into(),
        prefix: "filesystem-agent-example/v1".into(),
        asset_binding: None,
        loader_bindings: vec![],
        assets: None,
        services: vec![],
        crons: vec![],
        cron_revision: None,
        containers: vec![],
        fence_image: None,
        container_images: vec![],
    })
}
