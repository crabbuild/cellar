// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The process that owns the Docker Engine and durable journals for the
//! external RF3 port diagnostic. Voters receive only the client manifests.
#![allow(clippy::disallowed_methods)]

use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{
    consensus::CellHistory,
    containers::{
        ExecutionController, ExecutionControllerBackend as _, ExecutionControllerLimits,
        ExecutionControllerOptions, ExecutionFenceAuthority as _,
    },
    ExecutionDomain, HandlerFuture,
};
use cellule_container::controller::{
    docker::{DockerBackend, DockerHistoryFence, DockerOptions, DockerOutboundOptions},
    remote::{ControllerServer, Permission, ServerTls},
};
use cellule_primitive_coverage::{
    configuration::{self, Namespace, INITIAL_VOTERS},
    controller_manifest::{
        transport_options, ControllerEndpoint, BINDING, MAX_ENDPOINT_BYTES, TLS_NAME,
    },
};
use rand::RngCore as _;
use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair};
use rustls::{
    pki_types::{CertificateDer, PrivatePkcs8KeyDer},
    RootCertStore,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{DirBuilder, File, OpenOptions},
    io::{Read as _, Write as _},
    net::SocketAddr,
    os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _},
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::signal::unix::{signal, SignalKind};

const MAX_CONFIG_BYTES: u64 = 4096;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    format: u64,
    listen: SocketAddr,
    socket: PathBuf,
    image: String,
    owner: String,
    state_dir: PathBuf,
    helper_image: Option<String>,
    #[serde(default)]
    allow_reopen: bool,
}

impl Config {
    fn load(path: &Path) -> Result<Self> {
        let mut bytes = Vec::new();
        File::open(path)
            .context("open port controller configuration")?
            .take(MAX_CONFIG_BYTES + 1)
            .read_to_end(&mut bytes)?;
        ensure!(
            bytes.len() as u64 <= MAX_CONFIG_BYTES,
            "port controller configuration is too large"
        );
        let config: Self = serde_json::from_slice(&bytes)?;
        ensure!(
            config.format == 1 && !config.listen.ip().is_unspecified(),
            "port controller needs a concrete bind address and configuration format 1"
        );
        ensure!(
            config.state_dir.is_absolute() && config.socket.is_absolute(),
            "port controller state and socket must use absolute paths"
        );
        Ok(config)
    }

    fn policy(&self, limits: ExecutionControllerLimits) -> DockerOptions {
        DockerOptions {
            custody: None,
            directory: self.state_dir.join("backend"),
            socket: self.socket.clone(),
            image: self.image.clone(),
            binding: BINDING.into(),
            owner: self.owner.clone(),
            memory_bytes: 128 * 1024 * 1024,
            nano_cpus: 250_000_000,
            pids: 64,
            max_resources: 8,
            max_operations: 256,
            max_inflight: 8,
            max_sessions: 4,
            max_body_bytes: 4096,
            // Docker receives the same original expiry as the controller.
            max_operation_ms: limits.operation_timeout_ms,
            outbound: self
                .helper_image
                .as_ref()
                .map(|image| DockerOutboundOptions {
                    helper_image: image.clone(),
                    executable: "/opt/cellule-egress/bin/cellule-egress".into(),
                    nft_path: "/usr/sbin/nft".into(),
                    dns: SocketAddr::from(([127, 0, 0, 11], 53)),
                    https: true,
                }),
        }
    }
}

struct NoDisasterAuthority;

impl DockerHistoryFence for NoDisasterAuthority {
    fn fence(self: Arc<Self>, _: CellHistory, _: CellHistory) -> HandlerFuture<()> {
        Box::pin(async { anyhow::bail!("the port fixture cannot authorize a new cell history") })
    }
}

struct VoterCredential {
    certificate: CertificateDer<'static>,
    key: Vec<u8>,
}

struct ClientManifests {
    ca: Vec<u8>,
    pin: [u8; 32],
    voters: Vec<VoterCredential>,
}

/// Private server state used only by the controller restart diagnostic. The
/// voters keep their original manifests and never receive the server key.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ServerCredentials {
    ca: Vec<u8>,
    certificate: Vec<u8>,
    key: Vec<u8>,
    client_pins: Vec<[u8; 32]>,
}

impl ServerCredentials {
    fn tls(self) -> Result<ServerTls> {
        ensure!(
            self.client_pins.len() == INITIAL_VOTERS,
            "port controller must retain its original voter permissions"
        );
        let cluster = configuration::cluster()?.bytes();
        let namespace = Namespace::Probe.id()?.bytes();
        let mut client_roots = RootCertStore::empty();
        client_roots.add(CertificateDer::from(self.ca))?;
        Ok(ServerTls {
            certificates: vec![CertificateDer::from(self.certificate)],
            key: PrivatePkcs8KeyDer::from(self.key).into(),
            client_roots,
            permissions: self
                .client_pins
                .into_iter()
                .map(|certificate_sha256| Permission {
                    certificate_sha256,
                    cluster,
                    namespace,
                })
                .collect(),
        })
    }
}

fn credentials() -> Result<(ServerCredentials, ClientManifests)> {
    let mut ca = CertificateParams::new(Vec::<String>::new())?;
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca.distinguished_name
        .push(DnType::CommonName, "Cellule port diagnostic CA");
    let ca = CertifiedIssuer::self_signed(ca, KeyPair::generate()?)?;
    let server_key = KeyPair::generate()?;
    let certificate = CertificateParams::new(vec![TLS_NAME.into()])?
        .signed_by(&server_key, &ca)?
        .der()
        .clone();
    let pin = Sha256::digest(certificate.as_ref()).into();
    let mut client_pins = Vec::with_capacity(INITIAL_VOTERS);
    let mut voters = Vec::with_capacity(INITIAL_VOTERS);
    for slot in 0..INITIAL_VOTERS {
        let key = KeyPair::generate()?;
        let certificate = CertificateParams::new(vec![format!("cellule-port-voter-{slot}")])?
            .signed_by(&key, &ca)?
            .der()
            .clone();
        client_pins.push(Sha256::digest(certificate.as_ref()).into());
        voters.push(VoterCredential {
            certificate,
            key: key.serialize_der(),
        });
    }
    let tls = ServerCredentials {
        ca: ca.der().to_vec(),
        certificate: certificate.to_vec(),
        key: server_key.serialize_der(),
        client_pins,
    };
    let manifests = ClientManifests {
        ca: ca.der().to_vec(),
        pin,
        voters,
    };
    Ok((tls, manifests))
}

impl ClientManifests {
    fn publish(
        self,
        state_dir: &Path,
        address: SocketAddr,
        controller: &ExecutionController,
        outbound: Option<&DockerOptions>,
    ) -> Result<()> {
        let staging = state_dir.join("clients.pending");
        let ready = state_dir.join("clients");
        DirBuilder::new().mode(0o700).create(&staging)?;
        for (slot, voter) in self.voters.into_iter().enumerate() {
            let manifest = serde_json::to_vec(&ControllerEndpoint {
                address,
                identity: controller.identity(),
                limits: controller.options().limits,
                ca: self.ca.clone(),
                server_pin: self.pin,
                client_certificate: voter.certificate.to_vec(),
                client_key: voter.key,
                outbound: outbound.cloned(),
            })?;
            ensure!(
                manifest.len() as u64 <= MAX_ENDPOINT_BYTES,
                "controller manifest exceeds the voter input bound"
            );
            write_private(&staging.join(format!("slot-{slot}.json")), &manifest)?;
        }
        File::open(&staging)?.sync_all()?;
        std::fs::rename(staging, ready)?;
        File::open(state_dir)?.sync_all()?;
        Ok(())
    }
}

fn write_private(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}

fn read_bounded(path: &Path, limit: u64) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    File::open(path)?.take(limit + 1).read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() as u64 <= limit,
        "retained controller file exceeds its limit"
    );
    Ok(bytes)
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let mut arguments = std::env::args_os().skip(1);
    let path = arguments
        .next()
        .context("usage: cellule-primitive-port-controller CONFIG.json")?;
    ensure!(
        arguments.next().is_none(),
        "port controller takes one configuration path"
    );
    let config = Config::load(Path::new(&path))?;
    let limits = ExecutionControllerLimits::default();
    let policy = config.policy(limits);
    policy.identity()?;
    let outbound = policy.outbound.is_some().then(|| policy.clone());
    let reopen = config.allow_reopen && config.state_dir.join("clients").try_exists()?;
    let (server_credentials, clients, controller_id) = if reopen {
        let bytes = read_bounded(
            &config.state_dir.join("server-credentials.json"),
            MAX_ENDPOINT_BYTES,
        )?;
        let mut id = [0; 16];
        let encoded = read_bounded(&config.state_dir.join("controller-id"), 32)?;
        hex::decode_to_slice(encoded, &mut id)?;
        (serde_json::from_slice(&bytes)?, None, id)
    } else {
        DirBuilder::new()
            .mode(0o700)
            .create(&config.state_dir)
            .context("create fresh private port controller state directory")?;
        let (server, clients) = credentials()?;
        if config.allow_reopen {
            let bytes = serde_json::to_vec(&server)?;
            ensure!(
                bytes.len() as u64 <= MAX_ENDPOINT_BYTES,
                "server credentials exceed their restart bound"
            );
            write_private(&config.state_dir.join("server-credentials.json"), &bytes)?;
        }
        (server, Some(clients), [0; 16])
    };
    let tls = server_credentials.tls()?;
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;

    let domain = Arc::new(ExecutionDomain::new(tokio::runtime::Handle::current()));
    let result = async {
        let backend = if reopen {
            DockerBackend::open(domain.clone(), policy, Arc::new(NoDisasterAuthority)).await?
        } else {
            DockerBackend::create(domain.clone(), policy, Arc::new(NoDisasterAuthority)).await?
        };
        let result = async {
            let options = ExecutionControllerOptions {
                directory: config.state_dir.join("controller"),
                controller_id,
                backend: backend.identity(),
                limits,
            };
            let controller = if reopen {
                ExecutionController::open(domain.clone(), options, backend.clone()).await?
            } else {
                let recovery_secret = domain
                    .run(async {
                        let mut key = [0; 32];
                        cellule::asyncrt::rng("primitive-port-controller-recovery")
                            .fill_bytes(&mut key);
                        key
                    })
                    .await?;
                ExecutionController::create(
                    domain.clone(),
                    options,
                    backend.clone(),
                    recovery_secret,
                )
                .await?
            };
            let result = async {
                if !reopen {
                    write_private(
                        &config.state_dir.join("controller-id"),
                        hex::encode(controller.options().controller_id).as_bytes(),
                    )?;
                }
                let server = ControllerServer::bind(
                    domain.clone(),
                    controller.clone(),
                    transport_options(config.listen),
                    tls,
                )
                .await?;
                let result = async {
                    if let Some(clients) = clients {
                        clients.publish(
                            &config.state_dir,
                            server.address(),
                            &controller,
                            outbound.as_ref(),
                        )?;
                    }
                    cellule::cli_output::Output::new(cellule::cli_output::Format::Text).line(
                        format_args!("Docker port controller listening on {}", server.address()),
                    )?;
                    cellule::asyncrt::select_biased! {
                        "stop the Docker port controller on a process shutdown signal";
                        _ = terminate.recv() => Ok(()),
                        _ = interrupt.recv() => Ok(()),
                    }
                }
                .await;
                result.and(server.shutdown().await)
            }
            .await;
            result.and(controller.shutdown().await)
        }
        .await;
        result.and(backend.shutdown().await)
    }
    .await;
    domain.shutdown().await;
    result
}
