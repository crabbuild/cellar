// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Publish the same FleetCare bindings used by the local performance host.
//!
//! This one-shot process owns package files and bootstrap I/O, outside cells.
#![allow(clippy::disallowed_methods)]

use anyhow::Result;
use cellule::native_deploy::{executable_identity, ApplicationConfig, Package};
use fleetcare::{config::AppConfig, deployment};
use serde_json::json;
use std::path::Path;

fn application_config(config: &AppConfig) -> Result<ApplicationConfig> {
    let mut application = deployment::application_config(&deployment::graph(config))?;
    application.assets = Some(serde_json::from_value(json!({
        "directory":"manual", "binding":"ASSETS",
        "run_worker_first":["/api/*", "/diagnostics/*"]
    }))?);
    Ok(application)
}

#[tokio::main]
async fn main() -> Result<()> {
    let config = AppConfig::from_env()?;
    anyhow::ensure!(
        config.container_image.is_none(),
        "console lab does not provision cell containers"
    );
    let directory = Path::new("/data/package");
    let manual = directory.join("manual/assets");
    std::fs::create_dir_all(&manual)?;
    std::fs::write(manual.join("manual.txt"), fleetcare::assets::MANUAL)?;
    let executable = Path::new("/usr/local/bin/fleetcare-daemon");
    let artifact = executable_identity(executable, cellule::native_deploy::current_target())?;
    std::fs::copy(executable, directory.join(&artifact.sha256))?;
    let manifest =
        application_config(&config)?.stage_manifest(vec![artifact], directory, directory)?;
    let package = Package {
        primary: manifest,
        cohosted: Vec::new(),
    };
    let domain = cellule::sdk::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let bucket = cellule::fleet::bucket_client(
                &std::env::var("FLEETCARE_BUCKET")?,
                Some(&std::env::var("FLEETCARE_ENDPOINT")?),
                "us-east-1",
            )?;
            package.publish_staged(&bucket, directory).await
        })
        .await;
    domain.shutdown().await;
    result??;
    cellule::cli_output::Output::new(cellule::cli_output::Format::Text).line(format_args!(
        "Published FleetCare deployment {}",
        package.primary.version
    ))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleetcare::config::Profile;
    use std::sync::Arc;

    #[test]
    fn published_bindings_match_each_profile() {
        for profile in [Profile::Smoke, Profile::Full] {
            let config = AppConfig {
                profile,
                node: Arc::from("node1"),
                token: Arc::from("fixture-token-123456"),
                asynchronous: true,
                simulator: None,
                container_image: None,
                fence_image: None,
                offline_ms: 60_000,
                reservation_ms: 60_000,
            };
            let graph = deployment::graph(&config);
            let published = application_config(&config).unwrap();
            let count = |kind| {
                published
                    .bindings
                    .iter()
                    .filter(|binding| binding["type"] == kind)
                    .count()
            };
            assert_eq!(count("sql"), profile.counts().sql);
            assert_eq!(count("kv"), profile.counts().kv);
            assert_eq!(count("queue"), profile.counts().queues);
            assert_eq!(count("workflow"), 1);
            assert_eq!(published.crons, graph.primary.crons);
            assert_eq!(published.application_version, graph.primary.version);
            let directory = tempfile::tempdir().unwrap();
            std::fs::create_dir_all(directory.path().join("manual/assets")).unwrap();
            std::fs::write(
                directory.path().join("manual/assets/manual.txt"),
                fleetcare::assets::MANUAL,
            )
            .unwrap();
            let manifest = published
                .stage_manifest(
                    vec![cellule::protocol::NativeArtifact {
                        target: cellule::native_deploy::current_target().into(),
                        sha256: "a".repeat(64),
                        bytes: 1,
                    }],
                    directory.path(),
                    directory.path(),
                )
                .unwrap();
            Package {
                primary: manifest,
                cohosted: Vec::new(),
            }
            .validate()
            .unwrap();
        }
    }
}
