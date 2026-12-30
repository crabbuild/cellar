// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Native RF3 coverage for the provider capability, independent of the proxy.

use super::{
    catalog_fault, configuration, docker_execution, docker_sessions, managed_fixture, rustfs,
};
use anyhow::{ensure, Context as _, Result};
use cellule::{
    engine_api::{RequestBody, RpcData},
    sdk::{consensus::*, containers::*, *},
};
use cellule_container::{
    controller::{
        docker::{DockerBackend, DockerOptions, DockerOutboundOptions},
        ControllerProvider, NativeContainerAdapter,
    },
    Limits,
};
use managed_fixture::{ArchiveSetup, FirstGroupSetup, Fixture, ManagedCluster, TIMEOUT};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};
use std::time::Duration;

const SCRIPT: &str = "container-egress-application";
const SERVICE: &str = "container-egress-target";
const BINDING: &str = "PROVIDER";

fn identity() -> BackendIdentity {
    BackendIdentity {
        binding: BINDING.into(),
        provider: "outbound-fixture".into(),
        configuration_digest: "a1".repeat(32),
    }
}

#[derive(Default)]
struct ProviderState {
    high: Option<ExecutionClaim>,
    ingress: Option<ContainerOutboundIngress>,
}

#[derive(Clone, Default)]
struct Provider(Arc<Mutex<ProviderState>>);

impl ExecutionFenceAuthority for Provider {
    fn identity(&self) -> BackendIdentity {
        identity()
    }

    fn activate(self: Arc<Self>, claim: ExecutionClaim) -> HandlerFuture<()> {
        Box::pin(async move {
            let mut state = self.0.lock().unwrap();
            if let Some(high) = &state.high {
                ensure!(
                    claim.resource_key() == high.resource_key()
                        && claim.sequence() >= high.sequence()
                );
                if claim.sequence() == high.sequence() {
                    ensure!(&claim == high);
                    return Ok(());
                }
            }
            state.ingress = None;
            state.high = Some(claim);
            Ok(())
        })
    }
}

impl ContainerAdapter for Provider {
    fn identity(&self) -> BackendIdentity {
        identity()
    }

    fn max_body_bytes(&self) -> usize {
        4096
    }

    fn outbound_authority(
        &self,
        protocol: ContainerOutboundProtocol,
    ) -> Option<Arc<dyn ExecutionFenceAuthority>> {
        (protocol == ContainerOutboundProtocol::Http).then(|| Arc::new(self.clone()) as _)
    }

    fn prepare_outbound<'a>(
        &'a self,
        context: &'a Context,
        registration: ContainerOutboundRegistration,
        _lifecycle: &'a BindingLifecycleGuard,
    ) -> Result<PreparedContainerCall<'a>> {
        let ingress = registration.ingress();
        let claim = registration.claim().clone();
        let id = registration.id();
        let operation = registration.operation(context, &id)?;
        ensure!(operation.kind == ExecutionOperationKind::Configure);
        let provider = Arc::new(self.clone());
        Ok(Box::new(move || {
            Box::pin(async move {
                provider.clone().activate(claim.clone()).await?;
                let mut state = provider.0.lock().unwrap();
                ensure!(state.high.as_ref() == Some(&claim));
                state.ingress = Some(ingress);
                Ok(ContainerReply::Done)
            })
        }))
    }

    fn prepare<'a>(
        &'a self,
        context: &'a Context,
        request: ContainerRequest,
        _lifecycle: Option<&'a BindingLifecycleGuard>,
    ) -> Result<PreparedContainerCall<'a>> {
        let journal = BindingJournal::open(context, BINDING)?;
        let checkpoint = journal.load(context)?;
        let reply = match request {
            ContainerRequest::Observe => ContainerReply::Running(checkpoint.is_some()),
            ContainerRequest::Start(_) if checkpoint.is_none() => {
                let backend = identity();
                let mut record = BindingRecord {
                    provider: backend.provider,
                    configuration_digest: backend.configuration_digest,
                    parameters_digest: "a2".repeat(32),
                    generation: 1,
                    request_id: "a3".repeat(16),
                    resource_id: None,
                    intent: BindingIntent::Running,
                    observation: BindingObservation::Pending,
                };
                let pending = journal.prepare_exchange(context, None, record.clone())?;
                record.resource_id = Some("fixture-resource".into());
                record.observation = BindingObservation::Confirmed;
                journal.prepare_exchange(context, Some(pending.revision), record)?;
                ContainerReply::Started(1)
            }
            _ => anyhow::bail!("unsupported outbound fixture operation"),
        };
        Ok(Box::new(move || Box::pin(async move { Ok(reply) })))
    }
}

struct Root(Container);

impl Cell for Root {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::CellRpc {
                args: RpcData::Json(args),
                ..
            } = invocation
            else {
                anyhow::bail!("outbound fixture RPC required");
            };
            match serde_json::from_str::<String>(&args)?.as_str() {
                "start" => {
                    self.0.start(&context, StartOptions::default()).await?;
                }
                "install" => {
                    self.0
                        .intercept_outbound_http(
                            &context,
                            "api.example.test",
                            &context.service("TARGET")?,
                        )
                        .await?;
                }
                "install-https" => {
                    self.0
                        .intercept_outbound_https(
                            &context,
                            "api.example.test",
                            &context.service("TARGET")?,
                        )
                        .await?;
                }
                "http" | "https" | "unconfigured" => {
                    let operation: String = serde_json::from_str(&args)?;
                    let scheme = if operation == "https" {
                        "https"
                    } else {
                        "http"
                    };
                    let output = self.0.exec_output(&context, ExecOptions {
                        cmd: vec!["/bin/sh".into(), "-ec".into(), format!(
                            "exec /usr/bin/curl -fsS --noproxy '*' --connect-timeout 1 --max-time 3 {} --data-binary request '{scheme}://api.example.test/proxy'",
                            if scheme == "https" { "--cacert \"$CELLULE_EGRESS_CA\"" } else { "" }
                        )], ..Default::default()
                    }, 4096).await?;
                    if operation == "unconfigured" {
                        ensure!(
                            output.exit_code != 0,
                            "old egress rule served after leader transfer"
                        );
                    } else {
                        ensure!(
                            output.exit_code == 0 && output.stdout == b"service",
                            "Docker outbound {scheme} failed with code {}: {}",
                            output.exit_code,
                            String::from_utf8_lossy(&output.stderr)
                        );
                    }
                }
                "destroy" => self.0.destroy(&context).await?,
                _ => anyhow::bail!("unknown outbound fixture RPC"),
            }
            Ok(Output::Rpc(RpcData::Json("null".into())))
        })
    }
}

async fn start_cluster(
    rooted: bool,
    minimum: Durability,
    adapter: Arc<dyn ContainerAdapter>,
    real_rustfs: bool,
) -> Result<(ManagedCluster, Arc<AtomicUsize>)> {
    let class = RaftClass::new("Counter", 1, [161; 32])?
        .initializer([162; 32], |_, _| Ok(()))?
        .json_cell_rpc("Run", [163; 32])?
        .container_adapter(adapter)?;
    let app = Arc::new(
        Registry::new(|_, _| Box::pin(async { Ok(Output::Done) }))
            .raft_cell(class, |context, _| Ok(Arc::new(Root(context.container()?))))?,
    );
    let mut options = configuration::options(SCRIPT);
    options.do_classes = vec!["Counter".into()];
    let mut deployment = configuration::deployment(options.clone());
    deployment.services = vec![("TARGET".into(), SERVICE.into(), None)];
    app.validate_deployment(&deployment)?;
    let class = app.resolve_raft_class("Counter")?;
    let mut fixture = Fixture::with_definition_policies(
        rooted,
        vec![(class, minimum)],
        app,
        if real_rustfs {
            Arc::new(catalog_fault::Store::around(rustfs::store(
                if minimum == Durability::S3 {
                    "docker-egress-s3"
                } else {
                    "docker-egress-quorum"
                },
                rooted,
            )?))
        } else {
            Arc::new(catalog_fault::Store::default())
        },
    )
    .await?;
    fixture.configuration = Some(options);
    fixture.services = deployment.services;
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let service = Registry::new(move |context, invocation| {
        let observed = observed.clone();
        Box::pin(async move {
            let Invocation::Fetch(request) = invocation else {
                anyhow::bail!("outbound fixture HTTP required");
            };
            ensure!(
                request.method == "POST"
                    && matches!(
                        request.url.as_str(),
                        "http://api.example.test/proxy" | "https://api.example.test/proxy"
                    )
            );
            let bytes = request.into_body_reader(&context)?.bytes(&context).await?;
            ensure!(bytes == b"request");
            observed.fetch_add(1, Ordering::AcqRel);
            Ok(Output::Http(
                http::Response::new(202, b"service".to_vec(), vec![]).into_http(&context)?,
            ))
        })
    });
    fixture.cohosted = vec![(configuration::options(SERVICE), Arc::new(service))];
    let cluster = Box::pin(ManagedCluster::start_with_applications(
        fixture,
        &[],
        ArchiveSetup::Initialized,
        false,
        None,
        FirstGroupSetup::Normal,
    ))
    .await?;
    Ok((cluster, calls))
}

async fn run(rooted: bool, minimum: Durability) -> Result<()> {
    let provider = Arc::new(Provider::default());
    let (mut cluster, calls) = start_cluster(rooted, minimum, provider.clone(), false).await?;
    let domain = cluster.fixtures[0].domain.clone();
    let result = domain
        .run(exercise(&cluster, minimum, &provider, &calls))
        .await
        .map_err(anyhow::Error::from)
        .and_then(std::convert::identity);
    let closed =
        managed_fixture::close_group_nodes(std::mem::take(&mut cluster.nodes), &cluster.hosts)
            .await;
    domain.shutdown().await;
    result.and(closed)
}

async fn exercise(
    cluster: &ManagedCluster,
    minimum: Durability,
    provider: &Provider,
    calls: &AtomicUsize,
) -> Result<()> {
    let history = CellHistory {
        cluster: cluster.history.cluster,
        namespace: cluster.history.namespace,
        cell: CellId::new("Counter:outbound")?,
        incarnation: IncarnationId::new([164; 16])?,
    };
    let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
    let cell = cluster.hosts[leader].cell(history.clone())?;
    cell.enroll(
        CellEnrollmentRequest {
            creation: ProposalId::new([165; 16])?,
            durability: minimum,
        },
        TIMEOUT,
    )
    .await?;
    ensure!(cell.contract("__sys_raft_container_outbound").is_err());
    let rpc = async |sequence, operation| {
        let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
        let cell = cluster.hosts[leader].cell(history.clone())?;
        let receipt = cell
            .command(
                &cell.contract("Run")?,
                serde_json::to_vec(operation)?,
                CommandOptions {
                    durability: minimum,
                    timeout: TIMEOUT,
                    ..CommandOptions::new(
                        CommandId::new(ClientId::new([166; 16])?, sequence)?,
                        u64::try_from(cellule::asyncrt::wall_ms())? + 60_000,
                    )
                },
            )
            .await?;
        ensure!(receipt.durability >= minimum);
        Ok::<_, anyhow::Error>(())
    };
    let ingress = || {
        provider
            .0
            .lock()
            .unwrap()
            .ingress
            .clone()
            .context("installed outbound rule")
    };
    let send = |ingress: ContainerOutboundIngress, url: &str| {
        ingress.fetch(
            "192.0.2.41:80".parse().unwrap(),
            Request {
                url: url.into(),
                method: "POST".into(),
                headers: vec![],
                body: RequestBody::Bytes(bytes::Bytes::from_static(b"request")),
                entrypoint: None,
            },
            TIMEOUT,
        )
    };
    let check = async |ingress: ContainerOutboundIngress| {
        let response = send(ingress, "http://api.example.test/proxy").await?;
        ensure!(response.status == 202 && response.body == b"service");
        Ok::<_, anyhow::Error>(())
    };
    rpc(1, "start").await?;
    rpc(2, "install").await?;
    let first = ingress()?;
    ensure!(send(first.clone(), "http://other.example.test/proxy")
        .await
        .is_err());
    check(first.clone()).await?;
    check(first.clone()).await?;
    ensure!(calls.load(Ordering::Acquire) == 2);
    rpc(3, "install").await?;
    let replaced = ingress()?;
    ensure!(send(first, "http://api.example.test/proxy").await.is_err());
    check(replaced.clone()).await?;
    docker_sessions::transfer_leadership(cluster).await?;
    ensure!(send(replaced, "http://api.example.test/proxy")
        .await
        .is_err());
    rpc(4, "install").await?;
    check(ingress()?).await?;
    ensure!(calls.load(Ordering::Acquire) == 4);
    Ok(())
}

async fn exercise_docker(
    cluster: &ManagedCluster,
    minimum: Durability,
    calls: &AtomicUsize,
) -> Result<()> {
    let history = CellHistory {
        cluster: cluster.history.cluster,
        namespace: cluster.history.namespace,
        cell: CellId::new("Counter:docker-outbound")?,
        incarnation: IncarnationId::new([171; 16])?,
    };
    let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
    cluster.hosts[leader]
        .cell(history.clone())?
        .enroll(
            CellEnrollmentRequest {
                creation: ProposalId::new([172; 16])?,
                durability: minimum,
            },
            TIMEOUT,
        )
        .await?;
    let mut sequence = 0;
    for (moved, operations) in [
        (
            false,
            &["start", "install", "http", "install-https", "https"][..],
        ),
        (
            true,
            &[
                "unconfigured",
                "install",
                "http",
                "install-https",
                "https",
                "destroy",
            ][..],
        ),
    ] {
        if moved {
            docker_sessions::transfer_leadership(cluster).await?;
        }
        for operation in operations {
            let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
            let cell = cluster.hosts[leader].cell(history.clone())?;
            sequence += 1;
            let receipt = cell
                .command(
                    &cell.contract("Run")?,
                    serde_json::to_vec(operation)?,
                    CommandOptions {
                        durability: minimum,
                        timeout: Duration::from_secs(15),
                        ..CommandOptions::new(
                            CommandId::new(ClientId::new([173; 16])?, sequence)?,
                            u64::try_from(cellule::asyncrt::wall_ms())? + 60_000,
                        )
                    },
                )
                .await
                .with_context(|| format!("Docker egress {operation}"))?;
            ensure!(receipt.durability >= minimum);
        }
    }
    ensure!(
        calls.load(Ordering::Acquire) == 4,
        "expected four provider HTTP(S) requests"
    );
    Ok(())
}

async fn real_docker(rooted: bool, minimum: Durability, rustfs: bool) -> Result<()> {
    let root = tempfile::tempdir()?.keep();
    let owner = {
        use sha2::{Digest, Sha256};
        hex::encode(&Sha256::digest(root.as_os_str().as_encoded_bytes())[..16])
    };
    let domain = Arc::new(ExecutionDomain::new(tokio::runtime::Handle::current()));
    let policy = DockerOptions {
        custody: None,
        directory: root.join("backend"),
        socket: std::env::var("CELLULE_DOCKER_BACKEND_SOCKET")?.into(),
        image: std::env::var("CELLULE_DOCKER_OUTBOUND_APP_IMAGE")?,
        binding: BINDING.into(),
        owner,
        memory_bytes: 128 * 1024 * 1024,
        nano_cpus: 250_000_000,
        pids: 64,
        max_resources: 4,
        max_operations: 256,
        max_inflight: 8,
        max_sessions: 4,
        max_body_bytes: 4096,
        max_operation_ms: 30_000,
        outbound: Some(DockerOutboundOptions {
            helper_image: std::env::var("CELLULE_EGRESS_ENGINE_IMAGE")?,
            executable: "/opt/cellule-egress/bin/cellule-egress".into(),
            nft_path: "/usr/sbin/nft".into(),
            dns: "127.0.0.11:53".parse()?,
            https: true,
        }),
    };
    let backend = DockerBackend::create(
        domain.clone(),
        policy,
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
            [176; 32],
        )
        .await?;
        let result = async {
            let adapter = Arc::new(NativeContainerAdapter::new(
                Arc::new(ControllerProvider::new(controller.clone())?),
                Limits {
                    max_body_bytes: 4096,
                },
            )?);
            let (mut cluster, calls) = start_cluster(rooted, minimum, adapter, rustfs).await?;
            let owned = cluster.fixtures[0].domain.clone();
            let outcome = owned
                .run(exercise_docker(&cluster, minimum, &calls))
                .await
                .map_err(anyhow::Error::from)
                .and_then(std::convert::identity);
            let closed = managed_fixture::close_group_nodes(
                std::mem::take(&mut cluster.nodes),
                &cluster.hosts,
            )
            .await;
            owned.shutdown().await;
            outcome.and(closed)
        }
        .await;
        result.and(controller.shutdown().await)
    }
    .await;
    let stopped = backend.shutdown().await;
    domain.shutdown().await;
    result.and(stopped)
}

pub(super) async fn qualify_docker(rustfs: bool) -> Result<()> {
    for rooted in [false, true] {
        for minimum in [Durability::Quorum, Durability::S3] {
            Box::pin(real_docker(rooted, minimum, rustfs))
                .await
                .with_context(|| format!("Docker egress extents={rooted} minimum={minimum:?}"))?;
        }
    }
    Ok(())
}

pub(super) async fn qualify() -> Result<()> {
    for rooted in [false, true] {
        for minimum in [Durability::Quorum, Durability::S3] {
            Box::pin(run(rooted, minimum))
                .await
                .with_context(|| format!("extents={rooted} minimum={minimum:?}"))?;
        }
    }
    Ok(())
}
