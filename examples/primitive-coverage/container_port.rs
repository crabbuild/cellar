// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use anyhow::{ensure, Context as _, Result};
use cellar::sdk::{
    containers::{BindingJournal, BindingObservation, ExecOptions, FilePath, StartOptions},
    http::OutboundRequest,
    Context, ExecutionDomain,
};
use cellar_container::{
    controller::{
        remote::{ClientTls, RemoteController},
        ControllerProvider, NativeContainerAdapter,
    },
    Limits,
};
use cellar_primitive_coverage::controller_manifest::{
    transport_options, ControllerEndpoint, BINDING, MAX_ENDPOINT_BYTES, PROVIDER, TLS_NAME,
};
use rustls::{
    pki_types::{CertificateDer, PrivatePkcs8KeyDer},
    RootCertStore,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{fs::File, io::Read as _, path::Path, sync::Arc, time::Duration};

pub(crate) const OPERATION: &str = "container-port";
const PORT: u16 = 8080;
const HITS: &str = "/workspace/container-port-hits";

pub(crate) fn adapter(
    domain: Arc<ExecutionDomain>,
    path: &Path,
) -> Result<Arc<NativeContainerAdapter>> {
    let mut bytes = Vec::new();
    File::open(path)
        .context("open container controller manifest")?
        .take(MAX_ENDPOINT_BYTES + 1)
        .read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() as u64 <= MAX_ENDPOINT_BYTES,
        "container controller manifest is too large"
    );
    let endpoint: ControllerEndpoint = serde_json::from_slice(&bytes)?;
    ensure!(
        endpoint.identity.binding == BINDING
            && endpoint.identity.provider == PROVIDER
            && !endpoint.address.ip().is_unspecified(),
        "container controller manifest does not name the Docker fixture"
    );
    let mut server_roots = RootCertStore::empty();
    server_roots.add(CertificateDer::from(endpoint.ca))?;
    let controller = RemoteController::new(
        domain,
        transport_options(endpoint.address),
        endpoint.identity,
        endpoint.limits,
        ClientTls {
            certificates: vec![CertificateDer::from(endpoint.client_certificate)],
            key: PrivatePkcs8KeyDer::from(endpoint.client_key).into(),
            server_roots,
            server_name: TLS_NAME.try_into()?,
            server_certificate_sha256: endpoint.server_pin,
        },
    )?;
    let provider = ControllerProvider::from_endpoint(controller)?;
    Ok(Arc::new(NativeContainerAdapter::new(
        Arc::new(provider),
        Limits {
            max_body_bytes: 4096,
        },
    )?))
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
enum Action {
    Start,
    Fetch,
    Destroy,
}

// The immutable BusyBox scaffold runs its fixed idle command. The normal exec
// API starts a listener whose generation and request count survive a term move.
const SERVE: &str = r#"set -e
cat >/workspace/container-port-http <<'EOF_SERVER'
set -e
read -r method target version
while IFS= read -r line && [ "$line" != "$(printf '\r')" ]; do :; done
printf x >> /workspace/container-port-hits
printf 'HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello'
EOF_SERVER
: > /workspace/container-port-hits
setsid nc -lk -p 8080 -e /bin/sh /workspace/container-port-http </dev/null >/dev/null 2>&1 &
"#;

pub(crate) async fn execute(context: &Context, input: &str) -> Result<Value> {
    let container = context.container()?;
    match serde_json::from_str(input)? {
        Action::Start => {
            container.start(context, StartOptions::default()).await?;
            let output = container
                .exec_output(
                    context,
                    ExecOptions {
                        cmd: vec!["/bin/sh".into(), "-c".into(), SERVE.into()],
                        ..Default::default()
                    },
                    256,
                )
                .await?;
            ensure!(
                output.exit_code == 0,
                "container port listener did not start"
            );
            container
                .port(context, PORT)?
                .wait_ready(context, Duration::from_secs(3))
                .await?;
            Ok(json!({"started":true}))
        }
        Action::Fetch => {
            let response = container
                .port(context, PORT)?
                .fetch(context, OutboundRequest::get("http://container/"))
                .await?;
            ensure!(
                response.status == 200 && response.body == b"hello",
                "unexpected container port response"
            );
            let record = BindingJournal::open(context, BINDING)?
                .load(context)?
                .context("container binding checkpoint")?
                .record;
            ensure!(record.observation == BindingObservation::Confirmed);
            let hits = container
                .read_file(context, FilePath::new(HITS)?, 1024)
                .await?;
            ensure!(
                hits.iter().all(|byte| *byte == b'x'),
                "invalid container request count"
            );
            Ok(json!({
                "generation": record.generation,
                "resource": record.resource_id.context("container resource missing")?,
                "hits": hits.len(),
            }))
        }
        Action::Destroy => {
            container.destroy(context).await?;
            Ok(json!({"destroyed":true}))
        }
    }
}
