// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A Docker controller outside the Raft host process. Only this child uses the
//! Engine for provider operations. The parent may inspect Engine state to
//! compare the physical resource before and after a change of Raft term.

use super::*;
use cellule_container::controller::remote::{
    ClientTls, ControllerServer, Permission, RemoteController, RemoteOptions, ServerTls,
};
use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};
use rustls::{
    pki_types::{CertificateDer, PrivatePkcs8KeyDer},
    RootCertStore,
};
use serde::{Deserialize, Serialize};
use std::{
    net::{Ipv4Addr, SocketAddr},
    path::Path,
    process::Stdio,
};
use tokio::{
    io::AsyncReadExt as _,
    process::{Child, Command},
};

const CHILD_ROOT: &str = "CELLULE_DOCKER_PORT_CONTROLLER_CHILD_ROOT";
const READY: &str = "controller-ready.json";
const TEST: &str = "rustfs_docker_public_ports_use_a_separate_controller";

#[derive(Deserialize, Serialize)]
struct Endpoint {
    address: SocketAddr,
    identity: BackendIdentity,
    limits: ExecutionControllerLimits,
    ca: Vec<u8>,
    server_pin: [u8; 32],
    client_certificate: Vec<u8>,
    client_key: Vec<u8>,
}

pub(super) struct Process {
    child: Child,
    domain: Arc<ExecutionDomain>,
    pub(super) policy: DockerOptions,
    pub(super) provider: ControllerProvider,
}

impl Process {
    /// Handle the child invocation of the exact test. The parent owns the
    /// private root and the pipe. Its closure requests the normal shutdown.
    pub(super) async fn child() -> Result<bool> {
        let Some(root) = std::env::var_os(CHILD_ROOT) else {
            return Ok(false);
        };
        serve(&PathBuf::from(root)).await?;
        Ok(true)
    }

    pub(super) async fn start(root: &Path) -> Result<Self> {
        let policy = docker_policy(root)?;
        let mut child = Command::new(std::env::current_exe()?)
            .args(["--exact", TEST, "--ignored", "--nocapture"])
            .env_clear()
            .env(CHILD_ROOT, root)
            .env("CELLULE_DOCKER_BACKEND_SOCKET", &policy.socket)
            .env("CELLULE_DOCKER_BACKEND_IMAGE", &policy.image)
            .stdin(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let endpoint = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                ensure!(
                    child.try_wait()?.is_none(),
                    "Docker controller exited during setup"
                );
                match tokio::fs::read(root.join(READY)).await {
                    Ok(bytes) => {
                        tokio::fs::remove_file(root.join(READY)).await?;
                        return Ok::<_, anyhow::Error>(serde_json::from_slice::<Endpoint>(&bytes)?);
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
                    Err(error) => return Err(error.into()),
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .context("standalone Docker controller readiness");
        let domain = Arc::new(ExecutionDomain::new(tokio::runtime::Handle::current()));
        let provider = match endpoint
            .and_then(std::convert::identity)
            .and_then(|endpoint| connect(domain.clone(), endpoint))
        {
            Ok(provider) => provider,
            Err(error) => {
                domain.shutdown().await;
                if let Err(close) = close(child).await {
                    return Err(error.context(format!("controller cleanup: {close:#}")));
                }
                return Err(error);
            }
        };
        Ok(Self {
            child,
            domain,
            policy,
            provider,
        })
    }

    pub(super) async fn join(self) -> Result<()> {
        let result = close(self.child).await;
        self.domain.shutdown().await;
        result
    }
}

async fn close(mut child: Child) -> Result<()> {
    drop(child.stdin.take());
    let status = tokio::time::timeout(Duration::from_secs(30), child.wait())
        .await
        .context("standalone Docker controller shutdown")??;
    ensure!(
        status.success(),
        "standalone Docker controller exited: {status}"
    );
    Ok(())
}

fn options(address: SocketAddr) -> RemoteOptions {
    RemoteOptions {
        address,
        max_connections: 16,
        max_frame_bytes: 1024 * 1024,
        timeout_ms: 5000,
    }
}

fn connect(domain: Arc<ExecutionDomain>, endpoint: Endpoint) -> Result<ControllerProvider> {
    let mut roots = RootCertStore::empty();
    roots.add(CertificateDer::from(endpoint.ca))?;
    let client = RemoteController::new(
        domain,
        options(endpoint.address),
        endpoint.identity,
        endpoint.limits,
        ClientTls {
            certificates: vec![CertificateDer::from(endpoint.client_certificate)],
            key: PrivatePkcs8KeyDer::from(endpoint.client_key).into(),
            server_roots: roots,
            server_name: "localhost".try_into()?,
            server_certificate_sha256: endpoint.server_pin,
        },
    )?;
    ControllerProvider::from_endpoint(client)
}

async fn serve(root: &Path) -> Result<()> {
    let mut ca = CertificateParams::new(Vec::<String>::new())?;
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = CertifiedIssuer::self_signed(ca, KeyPair::generate()?)?;
    let server_key = KeyPair::generate()?;
    let server_certificate = CertificateParams::new(vec!["localhost".into()])?
        .signed_by(&server_key, &ca)?
        .der()
        .clone();
    let client_key = KeyPair::generate()?;
    let client_certificate = CertificateParams::new(vec!["cellule-port-voter".into()])?
        .signed_by(&client_key, &ca)?
        .der()
        .clone();
    let mut roots = RootCertStore::empty();
    roots.add(ca.der().clone())?;

    let domain = Arc::new(ExecutionDomain::new(tokio::runtime::Handle::current()));
    let backend = DockerBackend::create(
        domain.clone(),
        docker_policy(root)?,
        Arc::new(docker_execution::NoDisasterAuthority),
    )
    .await?;
    let result = async {
        let controller = ExecutionController::create(
            domain.clone(),
            ExecutionControllerOptions {
                directory: root.join("controller"),
                controller_id: [0; 16],
                backend: backend.identity(),
                limits: ExecutionControllerLimits::default(),
            },
            backend.clone(),
            [223; 32],
        )
        .await?;
        let result = async {
            let server = ControllerServer::bind(
                domain.clone(),
                controller.clone(),
                options(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))),
                ServerTls {
                    certificates: vec![server_certificate.clone()],
                    key: PrivatePkcs8KeyDer::from(server_key.serialize_der()).into(),
                    client_roots: roots,
                    permissions: vec![Permission {
                        certificate_sha256: Sha256::digest(client_certificate.as_ref()).into(),
                        // IDs assigned by the single-namespace ManagedCluster fixture.
                        cluster: [1; 16],
                        namespace: [2; 16],
                    }],
                },
            )
            .await?;
            let run = async {
                let ready = Endpoint {
                    address: server.address(),
                    identity: controller.identity(),
                    limits: controller.options().limits,
                    ca: ca.der().to_vec(),
                    server_pin: Sha256::digest(server_certificate.as_ref()).into(),
                    client_certificate: client_certificate.to_vec(),
                    client_key: client_key.serialize_der(),
                };
                let staging = root.join("controller-ready.pending");
                tokio::fs::write(&staging, serde_json::to_vec(&ready)?).await?;
                tokio::fs::rename(staging, root.join(READY)).await?;
                // The connected parent writes no data. Reading EOF avoids
                // extending the provider's ordinary shutdown deadlines.
                let read = tokio::io::stdin().read(&mut [0]).await?;
                ensure!(read == 0, "unexpected Docker controller input");
                Ok(())
            }
            .await;
            run.and(server.shutdown().await)
        }
        .await;
        result.and(controller.shutdown().await)
    }
    .await;
    let stopped = backend.shutdown().await;
    domain.shutdown().await;
    result.and(stopped)
}
