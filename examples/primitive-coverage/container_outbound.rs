// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Public outbound requests from the external Docker controller fixture.

use anyhow::{ensure, Context as _, Result};
use cellule::fleet::LoadedDeployment;
use cellule::sdk::{
    containers::{
        BindingJournal, BindingObservation, Container, ExecOptions, FilePath, StartOptions,
    },
    http::Response,
    Application, Context, Invocation, Output, Registry,
};
use cellule_primitive_coverage::{configuration, controller_manifest::BINDING};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::Arc;

pub(crate) const SERVICE: &str = "primitive-outbound-target";
pub(crate) const SERVICE_BINDING: &str = "EGRESS_TARGET";
const HOST: &str = "api.example.test";
const CA_PATH: &str = "/workspace/.cellule-egress-ca.pem";

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum Action {
    Start,
    InstallHttp,
    InstallHttps,
    Http,
    Https,
    Unconfigured,
}

pub(crate) fn deployment() -> LoadedDeployment {
    LoadedDeployment {
        native: None,
        script_name: SERVICE.into(),
        prefix: SERVICE.into(),
        version: configuration::VERSION.into(),
        options: configuration::worker_options(SERVICE),
        event_streams: vec![],
        asset_binding: None,
        loader_bindings: vec![],
        assets: None,
        services: vec![],
        crons: vec![],
        cron_revision: None,
        containers: vec![],
        fence_image: None,
        container_images: vec![],
    }
}

pub(crate) fn application() -> Arc<dyn Application> {
    Arc::new(Registry::new(|context, invocation| {
        Box::pin(async move {
            let Invocation::Fetch(request) = invocation else {
                anyhow::bail!("outbound target accepts HTTP requests");
            };
            ensure!(
                request.method == "POST"
                    && matches!(
                        request.url.as_str(),
                        "http://api.example.test/proxy" | "https://api.example.test/proxy"
                    )
            );
            ensure!(request.into_body_reader(&context)?.bytes(&context).await? == b"request");
            Ok(Output::Http(
                Response::new(202, b"primitive-egress-service".to_vec(), vec![])
                    .into_http(&context)?,
            ))
        })
    }))
}

async fn request(context: &Context, container: &Container, https: bool) -> Result<bool> {
    let (scheme, ca) = if https {
        ("https", "--cacert \"$CELLULE_EGRESS_CA\"")
    } else {
        ("http", "")
    };
    let output = container
        .exec_output(
            context,
            ExecOptions {
                cmd: vec![
                    "/bin/sh".into(),
                    "-ec".into(),
                    format!(
                        "exec /usr/bin/curl -fsS --noproxy '*' --connect-timeout 1 --max-time 3 {ca} \
                         --data-binary request '{scheme}://{HOST}/proxy'"
                    ),
                ],
                ..Default::default()
            },
            1024,
        )
        .await?;
    if output.exit_code != 0 {
        return Ok(false);
    }
    ensure!(output.stdout == b"primitive-egress-service");
    Ok(true)
}

pub(crate) async fn execute(
    context: &Context,
    container: &Container,
    action: Action,
) -> Result<Value> {
    let mut ca = None;
    match action {
        Action::Start => {
            container.start(context, StartOptions::default()).await?;
        }
        Action::InstallHttp => {
            container
                .intercept_outbound_http(context, HOST, &context.service(SERVICE_BINDING)?)
                .await?;
        }
        Action::InstallHttps => {
            container
                .intercept_outbound_https(context, HOST, &context.service(SERVICE_BINDING)?)
                .await?;
        }
        Action::Http => ensure!(
            request(context, container, false).await?,
            "HTTP was not intercepted"
        ),
        Action::Https => {
            ensure!(
                request(context, container, true).await?,
                "HTTPS was not intercepted"
            );
            let pem = container
                .read_file(context, FilePath::new(CA_PATH)?, 4096)
                .await?;
            ensure!(pem.starts_with(b"-----BEGIN CERTIFICATE-----"));
            ca = Some(hex::encode(Sha256::digest(pem)));
        }
        Action::Unconfigured => {
            ensure!(
                !request(context, container, false).await?
                    && !request(context, container, true).await?,
                "an old outbound rule served after claim revocation"
            );
        }
    }
    let record = BindingJournal::open(context, BINDING)?
        .load(context)?
        .context("outbound container binding checkpoint")?
        .record;
    ensure!(record.observation == BindingObservation::Confirmed);
    Ok(json!({
        "generation": record.generation,
        "resource": record.resource_id.context("outbound container resource missing")?,
        "ca_sha256": ca,
    }))
}
