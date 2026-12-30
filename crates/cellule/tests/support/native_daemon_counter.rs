// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Process-level native ingress, routing, bucket restore and reload coverage.

// Process orchestration runs outside the cell execution boundary and uses
// host wall-clock deadlines while child nodes own their execution domains.
use anyhow::{bail, Context as _, Result};
use cellule::fleet::management::{FailedChange, FleetClient, NodeAction, PageRequest};
use cellule::{bucket::Bucket, sdk::ExecutionDomain};
use reqwest::{Client, Method};
use serde_json::{json, Value};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

#[derive(Clone, Copy)]
pub enum DurabilityMode {
    Bucket,
    Fleet,
}

impl DurabilityMode {
    fn as_env(self) -> &'static str {
        match self {
            Self::Bucket => "bucket",
            Self::Fleet => "fleet",
        }
    }
}

struct Node {
    process: Child,
    log: PathBuf,
    diagnostics: PathBuf,
    ingress: String,
    internal: String,
}

impl Drop for Node {
    fn drop(&mut self) {
        if self.process.try_wait().ok().flatten().is_none() {
            let _ = self.process.kill();
        }
        let _ = self.process.wait();
    }
}

impl Node {
    async fn start(root: &Path, name: &str, mode: DurabilityMode) -> Result<Self> {
        Self::start_program(
            root,
            name,
            None,
            env!("CARGO_BIN_EXE_cellule-native-counter"),
            None,
            mode,
        )
        .await
    }

    async fn start_program(
        root: &Path,
        name: &str,
        bucket: Option<&Path>,
        program: &str,
        source: Option<&Path>,
        mode: DurabilityMode,
    ) -> Result<Self> {
        let log = root.join(format!("{name}.log"));
        let stdout = File::create(&log)?;
        // Listener announcements are stdout data. Merging stderr into the
        // same file can splice a concurrent diagnostic into their lines.
        let diagnostics = root.join(format!("{name}-stderr.log"));
        let stderr = File::create(&diagnostics)?;
        let mut command = Command::new(program);
        command
            .env_clear()
            .args([
                "--listen",
                "127.0.0.1:0",
                "--internal-listen",
                "127.0.0.1:0",
            ])
            .env("CELLULE_NODE", name)
            .env("CELLULE_TEST_DATA_DIR", root.join(format!("{name}-data")))
            .env("CELLULE_TOKIO_THREADS", "2")
            .env("CELLULE_PLACEMENT_WEIGHT", "1")
            .env("CELLULE_REBALANCE_INTERVAL_MS", "0")
            .env("CELLULE_DEPLOY_POLL_S", "3600")
            .env("CELLULE_DURABILITY", mode.as_env())
            .env("CELLULE_SHUTDOWN_TOTAL_MS", "8000")
            .env("RUST_LOG", "warn")
            .stdout(Stdio::from(stdout))
            .stderr(Stdio::from(stderr));
        if let Some(bucket) = bucket {
            command
                .env("CELLULE_NATIVE_FLEET", "1")
                .env("CELLULE_BUCKET", "cellule-dev")
                .env("CELLULE_INTERNAL_DEV_STORE", bucket);
        }
        if let Some(source) = source {
            command.env("CELLULE_TEST_SCRIPT_PATH", source);
        }
        let mut node = Self {
            process: command.spawn()?,
            log,
            diagnostics,
            ingress: String::new(),
            internal: String::new(),
        };
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let text = std::fs::read_to_string(&node.log)?;
            let address = |prefix: &str| {
                text.lines().find_map(|line| {
                    line.strip_prefix(prefix)
                        .and_then(|rest| rest.split_whitespace().next())
                        .map(|address| format!("http://{address}"))
                })
            };
            if let (Some(ingress), Some(internal)) = (
                address("cellule listening on "),
                address("cellule internal listening on "),
            ) {
                node.ingress = ingress;
                node.internal = internal;
                return Ok(node);
            }
            if let Some(status) = node.process.try_wait()? {
                bail!(
                    "native node {name} exited during boot: {status}\n{}",
                    node.logs()?
                );
            }
            if Instant::now() >= deadline {
                bail!("native node {name} did not boot\n{}", node.logs()?);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    fn logs(&self) -> Result<String> {
        Ok(format!(
            "stdout:\n{}\nstderr:\n{}",
            std::fs::read_to_string(&self.log)?,
            std::fs::read_to_string(&self.diagnostics)?
        ))
    }

    async fn ready(&mut self, client: &Client) -> Result<()> {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if client
                .get(format!("{}/.well-known/cellule/health", self.ingress))
                .send()
                .await
                .is_ok_and(|response| response.status().is_success())
            {
                return Ok(());
            }
            if let Some(status) = self.process.try_wait()? {
                bail!("node exited before readiness: {status}\n{}", self.logs()?);
            }
            if Instant::now() >= deadline {
                bail!("native readiness timed out\n{}", self.logs()?);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn stop(&mut self, client: &Client) -> Result<()> {
        client
            .post(format!("{}/shutdown", self.internal))
            .send()
            .await?
            .error_for_status()?;
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(status) = self.process.try_wait()? {
                anyhow::ensure!(
                    status.success(),
                    "native shutdown failed: {status}\n{}",
                    self.logs()?
                );
                return Ok(());
            }
            if Instant::now() >= deadline {
                bail!("native node did not complete shutdown");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

async fn counter(client: &Client, node: &Node, name: &str, write: bool) -> Result<(u64, String)> {
    let response = client
        .request(
            if write { Method::POST } else { Method::GET },
            format!("{}/counters/{name}", node.ingress),
        )
        .send()
        .await?;
    let status = response.status();
    let version = response
        .headers()
        .get("x-native-version")
        .context("missing compiled version")?
        .to_str()?
        .to_string();
    let body = response.text().await?;
    anyhow::ensure!(
        status.is_success(),
        "native counter failed: {status} {body}"
    );
    Ok((
        serde_json::from_str::<Value>(&body)?["count"]
            .as_u64()
            .context("missing count")?,
        version,
    ))
}

async fn deployment(
    bucket: &Bucket,
    version: &str,
    executable: &std::path::Path,
) -> Result<String> {
    deployment_with_assets(bucket, version, version, executable).await
}

async fn deployment_with_assets(
    bucket: &Bucket,
    version: &str,
    asset_revision: &str,
    executable: &Path,
) -> Result<String> {
    use cellule::native_deploy::{current_target, executable_identity, ApplicationConfig, Package};
    let artifact = executable_identity(executable, current_target())?;
    let root = executable.parent().context("executable has no directory")?;
    let assets = root.join(format!("assets-{asset_revision}"));
    std::fs::create_dir_all(assets.join("counters"))?;
    std::fs::write(
        assets.join("index.html"),
        format!("native assets {asset_revision}"),
    )?;
    std::fs::write(assets.join("counters/tenant-acme"), "static counter shadow")?;
    std::fs::write(assets.join("counters/static.txt"), "static route exclusion")?;
    std::fs::write(
        assets.join(format!("{asset_revision}-only.txt")),
        format!("only {asset_revision}"),
    )?;
    std::fs::write(
        assets.join("_headers"),
        format!("/*\n  X-Asset-Version: {asset_revision}\n"),
    )?;
    std::fs::write(assets.join("_redirects"), "/old / 302\n")?;
    let config: ApplicationConfig = serde_json::from_value(json!({
        "script_name": "native-counter", "application_version": version,
        "compatibility_date":"2026-01-01",
        "cells": ["Counter"],
        "bindings": [{"type": "durable_object_namespace", "name": "COUNTERS", "class_name": "Counter"}],
        "assets": {"directory":format!("assets-{asset_revision}"), "binding":"ASSETS",
            "not_found_handling":"single-page-application",
            "run_worker_first":["/counters/*","!/counters/static.txt","/assets-binding/*"]},
    }))?;
    let staged = root.join(format!("package-{version}-{asset_revision}"));
    let primary = config.stage_manifest(vec![artifact.clone()], root, &staged)?;
    std::fs::copy(executable, staged.join(&artifact.sha256))?;
    let package = Package {
        primary,
        cohosted: Vec::new(),
    };
    package.publish_staged(bucket, &staged).await?;
    Ok(package.primary.version)
}

pub async fn run(mode: DurabilityMode) -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain.run(exercise(mode)).await;
    domain.shutdown().await;
    result?
}

async fn exercise(mode: DurabilityMode) -> Result<()> {
    let root = tempfile::tempdir()?;
    // Freeze the compiled artifact: another Cargo feature build can replace
    // target/debug binaries while a process test is still exercising reload.
    let executable = root.path().join("compiled-host");
    std::fs::copy(env!("CARGO_BIN_EXE_cellule-native-counter"), &executable)?;
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(15))
        .build()?;
    // Embedded applications use the same listener and Actor without a bucket.
    let mut local = Node::start(root.path(), "native-local", mode).await?;
    local.ready(&client).await?;
    assert_eq!(
        counter(&client, &local, "alice", true).await?,
        (1, "v1".into())
    );
    assert_eq!(counter(&client, &local, "bob", false).await?.0, 0);
    assert_eq!(counter(&client, &local, "alice", false).await?.0, 1);
    assert_eq!(
        client
            .post(format!("{}/reload", local.internal))
            .send()
            .await?
            .status(),
        503
    );
    local.stop(&client).await?;

    // A real local development store backs leases and LTX for two processes.
    // This proves production protocol integration, not cloud failure coverage.
    let database = root.path().join("bucket.sqlite");
    let bucket = Bucket::open_dev(&database)?;
    deployment(&bucket, "v1", &executable).await?;
    let pointer = cellule::fleet::read_current_pointer(&bucket).await?;
    let manifest: cellule::protocol::Manifest = serde_json::from_slice(
        &bucket
            .get(&format!("{}/manifest.json", pointer.prefix))
            .await?
            .unwrap()
            .0,
    )?;
    let package = cellule::native_deploy::Package {
        primary: manifest,
        cohosted: Vec::new(),
    };
    let installed = root.path().join("native-node");
    package
        .install(
            &bucket,
            cellule::native_deploy::current_target(),
            &installed,
        )
        .await?;
    let installed = installed.to_str().unwrap();
    let mut first = Node::start_program(
        root.path(),
        "native-first",
        Some(&database),
        installed,
        None,
        mode,
    )
    .await?;
    let mut second = Node::start_program(
        root.path(),
        "native-second",
        Some(&database),
        installed,
        None,
        mode,
    )
    .await?;
    first.ready(&client).await?;
    second.ready(&client).await?;
    for node in [&first, &second] {
        let response = client
            .get(format!("{}/", node.ingress))
            .send()
            .await?
            .error_for_status()?;
        assert_eq!(response.headers()["x-asset-version"], "v1");
        assert_eq!(response.text().await?, "native assets v1");
        let response = client
            .get(format!("{}/assets-binding/", node.ingress))
            .send()
            .await?
            .error_for_status()?;
        assert_eq!(response.headers()["x-native-version"], "v1");
        assert_eq!(response.text().await?, "native assets v1");
        let response = client
            .get(format!("{}/counters/static.txt", node.ingress))
            .send()
            .await?
            .error_for_status()?;
        assert!(response.headers().get("x-native-version").is_none());
        assert_eq!(response.text().await?, "static route exclusion");
        let response = client
            .get(format!("{}/missing-navigation", node.ingress))
            .header("sec-fetch-mode", "navigate")
            .send()
            .await?
            .error_for_status()?;
        assert_eq!(response.text().await?, "native assets v1");
        let redirect_client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        let response = redirect_client
            .get(format!("{}/old", node.ingress))
            .send()
            .await?;
        assert_eq!(response.status(), 302);
        assert_eq!(response.headers()["location"], "/");
    }
    assert_eq!(counter(&client, &first, "tenant-acme", true).await?.0, 1);
    assert_eq!(counter(&client, &second, "tenant-acme", true).await?.0, 2);
    assert_eq!(counter(&client, &first, "tenant-acme", false).await?.0, 2);

    // Updating assets changes the deployment without compiling new code or
    // requiring another application registration. Business state stays intact.
    let asset_revision = deployment_with_assets(&bucket, "v1", "v1-assets", &executable).await?;
    for node in [&first, &second] {
        let outcome: Value = client
            .post(format!("{}/reload", node.internal))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(outcome["version"], asset_revision);
        let response = client
            .get(format!("{}/assets-binding/", node.ingress))
            .send()
            .await?
            .error_for_status()?;
        assert_eq!(response.headers()["x-native-version"], "v1");
        assert_eq!(response.headers()["x-asset-version"], "v1-assets");
        assert_eq!(response.text().await?, "native assets v1-assets");
        assert_eq!(
            counter(&client, node, "tenant-acme", false).await?,
            (2, "v1".into())
        );
    }

    let v2_deployment = deployment(&bucket, "v2", &executable).await?;
    // Asset version-skew fallback serves a new content path even while the
    // native application still executes its boot generation.
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let response = client
            .get(format!("{}/v2-only.txt", first.ingress))
            .send()
            .await?;
        if response.status().is_success() && response.text().await? == "only v2" {
            break;
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "native asset fallback did not refresh"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        counter(&client, &first, "tenant-acme", false).await?.1,
        "v1"
    );
    for node in [&first, &second] {
        let outcome: Value = client
            .post(format!("{}/reload", node.internal))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(outcome["outcome"], "adopted");
        assert_eq!(outcome["version"], v2_deployment);
        let response = client
            .get(format!("{}/assets-binding/", node.ingress))
            .send()
            .await?
            .error_for_status()?;
        assert_eq!(response.headers()["x-native-version"], "v2");
        assert_eq!(response.headers()["x-asset-version"], "v2");
        assert_eq!(response.text().await?, "native assets v2");
        assert_eq!(
            counter(&client, node, "tenant-acme", false).await?,
            (2, "v2".into())
        );
    }
    let instance = client
        .get(format!("{}/counters/tenant-acme", first.ingress))
        .send()
        .await?
        .error_for_status()?
        .headers()["x-native-instance"]
        .to_str()?
        .to_string();
    client
        .post(format!("{}/reload", first.internal))
        .send()
        .await?
        .error_for_status()?;
    let fresh = client
        .get(format!("{}/counters/tenant-acme", first.ingress))
        .send()
        .await?
        .error_for_status()?
        .headers()["x-native-instance"]
        .to_str()?
        .to_string();
    assert_ne!(
        instance, fresh,
        "forced reload must reconstruct compiled application state"
    );
    // A declared but incompatible executable must not adopt, even when its
    // application code version is registered in the current process.
    let mut artifact = cellule::native_deploy::executable_identity(
        &executable,
        cellule::native_deploy::current_target(),
    )?;
    artifact.target = "different-target".into();
    let config: cellule::native_deploy::ApplicationConfig = serde_json::from_value(json!({
        "script_name": "native-counter", "application_version": "v2", "cells": ["Counter"],
        "bindings": [{"type": "durable_object_namespace", "name": "COUNTERS", "class_name": "Counter"}],
    }))?;
    cellule::native_deploy::Package {
        primary: config.manifest(vec![artifact.clone()])?,
        cohosted: Vec::new(),
    }
    .publish(
        &bucket,
        &std::collections::BTreeMap::from([(artifact.sha256, executable.clone())]),
    )
    .await?;
    for node in [&first, &second] {
        let response = client
            .post(format!("{}/reload", node.internal))
            .send()
            .await?;
        assert_eq!(response.status(), 422);
        let failure: Value = response.json().await?;
        assert!(failure["error"]
            .as_str()
            .unwrap()
            .contains("running executable is not declared"));
        assert_eq!(
            counter(&client, node, "tenant-acme", false).await?,
            (2, "v2".into())
        );
    }
    // Unknown compiled versions fail before adoption and leave v2 serving.
    deployment(&bucket, "v3", &executable).await?;
    for node in [&first, &second] {
        let response = client
            .post(format!("{}/reload", node.internal))
            .send()
            .await?;
        assert_eq!(response.status(), 422);
        let failure: Value = response.json().await?;
        assert!(failure["error"]
            .as_str()
            .unwrap()
            .contains("no compiled application registered"));
        assert_eq!(
            counter(&client, node, "tenant-acme", false).await?,
            (2, "v2".into())
        );
    }
    let fleet = FleetClient::new(bucket.clone(), false);
    let nodes = fleet.nodes(PageRequest::default()).await?.items;
    assert_eq!(nodes.len(), 2);
    for node in nodes {
        let error = fleet
            .node_action(&node.id, &node.generation, NodeAction::Reload)
            .await
            .unwrap_err();
        let text = error.to_string();
        assert!(
            text.contains("no compiled application registered"),
            "{text}"
        );
        assert_eq!(FailedChange::of(&error), FailedChange::Refused);
    }
    // These nodes can run this deployment, but it reads a stream that does not exist.
    // A node notices that while it prepares the streams, and may have made some by then.
    let mut unprepared = config;
    unprepared.stream_bindings = serde_json::from_value(json!([{
        "environment": "ORDERS", "principal": "native-counter", "grant": "orders", "read": true,
        "resource": {
            "tenant": "tenant", "application": "shop", "name": "orders", "family": "orders",
            "id": "00000000000000000000000000000001",
        },
    }]))?;
    let artifact = cellule::native_deploy::executable_identity(
        &executable,
        cellule::native_deploy::current_target(),
    )?;
    cellule::native_deploy::Package {
        primary: unprepared.manifest(vec![artifact.clone()])?,
        cohosted: Vec::new(),
    }
    .publish(
        &bucket,
        &std::collections::BTreeMap::from([(artifact.sha256, executable.clone())]),
    )
    .await?;
    for node in fleet.nodes(PageRequest::default()).await?.items {
        let error = fleet
            .node_action(&node.id, &node.generation, NodeAction::Reload)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("NotInitialized"), "{error}");
        assert_eq!(FailedChange::of(&error), FailedChange::Unknown);
    }
    // Move ownership through the real graceful drain. The surviving process
    // restores the committed SQLite state from the retained replication path.
    first.stop(&client).await?;
    assert_eq!(
        counter(&client, &second, "tenant-acme", true).await?,
        (3, "v2".into())
    );
    second.stop(&client).await?;
    deployment(&bucket, "v2", &executable).await?;
    let mut restarted = Node::start_program(
        root.path(),
        "native-restarted",
        Some(&database),
        installed,
        None,
        mode,
    )
    .await?;
    restarted.ready(&client).await?;
    assert_eq!(
        counter(&client, &restarted, "tenant-acme", false).await?,
        (3, "v2".into())
    );
    restarted.stop(&client).await?;
    for node in ["native-first", "native-second", "native-restarted"] {
        let data = root.path().join(format!("{node}-data"));
        anyhow::ensure!(
            data.is_dir() && !data.join("raft").exists(),
            "ordinary compiled deployment created a Raft directory for {node}"
        );
    }
    Ok(())
}
