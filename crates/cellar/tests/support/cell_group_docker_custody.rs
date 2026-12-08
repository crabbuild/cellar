// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Provider-volume custody on a real Engine. The Engine discovers the custody
//! authority as a legacy volume plugin through a spec file, so every
//! attachment it makes consults the authority. The fixture runs as root: the
//! authority owns each fresh mount on behalf of the scaffold's user.
//!
//! The Engine keeps a legacy plugin it has used registered until the daemon
//! restarts. After this case stops its authority, volume lookups on that
//! Engine wait on the absent socket, so run it last on a shared Engine or
//! restart the daemon after it.
use super::{operation, payload, process_state, read, result, RefuseHistory};
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellar::{
    application::consensus::verification::cell_groups::cell_image_history_digest,
    sdk::{consensus::*, containers::*, ExecutionDomain, HandlerFuture},
};
use cellar_container::{
    controller::{
        docker::{
            DockerBackend, DockerOptions, DockerVolumeCheckpoint, DockerVolumeCustody,
            DockerVolumeRestore,
        },
        volume::{
            CheckpointStatus, CustodyFailure, CustodyLimits, CustodyOptions, CustodyServer,
            RestoreStatus, VolumeCustody, VolumeOwnership, VolumeProfile,
        },
    },
    Operation,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

/// The Engine's legacy plugin spec directory, writable by this fixture.
const PLUGINS: &str = "CELLAR_DOCKER_CUSTODY_PLUGINS";
const OWNER_LABEL: &str = "cellar.execution.owner";
const SOURCE: &str = "Counter:custody";
const DESTINATION: &str = "Counter:restored";

/// The controller reports any backend failure as an unknown operation. Keep
/// the backend's own cause in the case log; every call is forwarded as is.
struct Logged(Arc<DockerBackend>);

fn logged<T: Send + 'static>(call: String, future: HandlerFuture<T>) -> HandlerFuture<T> {
    Box::pin(async move {
        let result = future.await;
        if let Err(error) = &result {
            eprintln!("Docker backend {call} failed: {error:#}");
        }
        result
    })
}

impl ExecutionControllerBackend for Logged {
    fn supports_outbound(&self, protocol: ContainerOutboundProtocol) -> bool {
        self.0.supports_outbound(protocol)
    }

    fn identity(&self) -> BackendIdentity {
        self.0.identity()
    }

    fn revoke(
        self: Arc<Self>,
        previous: Option<ExecutionClaim>,
        successor: Option<ExecutionClaim>,
        unresolved: Vec<ExecutionPendingOperation>,
    ) -> HandlerFuture<()> {
        let future = self.0.clone().revoke(previous, successor, unresolved);
        logged("revoke".into(), future)
    }

    fn restore_fence(
        self: Arc<Self>,
        previous: Option<ExecutionClaim>,
        successor: Option<ExecutionClaim>,
        unresolved: Vec<ExecutionPendingOperation>,
    ) -> HandlerFuture<()> {
        let future = self
            .0
            .clone()
            .restore_fence(previous, successor, unresolved);
        logged("fence restoration".into(), future)
    }

    fn revoke_history(
        self: Arc<Self>,
        old: CellHistory,
        successor: CellHistory,
        previous: Option<ExecutionClaim>,
        unresolved: Vec<ExecutionPendingOperation>,
    ) -> HandlerFuture<()> {
        let future = self
            .0
            .clone()
            .revoke_history(old, successor, previous, unresolved);
        logged("history revocation".into(), future)
    }

    fn execute(
        self: Arc<Self>,
        claim: ExecutionClaim,
        operation: ExecutionOperation,
        payload: Vec<u8>,
    ) -> HandlerFuture<ExecutionOutcome> {
        let name = serde_json::from_slice::<Value>(&payload)
            .ok()
            .and_then(|request| request["operation"].as_str().map(str::to_owned))
            .unwrap_or_default();
        let call = format!("{name} {}", hex::encode(operation.id));
        logged(call, self.0.clone().execute(claim, operation, payload))
    }

    fn reconcile(
        self: Arc<Self>,
        current: ExecutionClaim,
        original: ExecutionPendingOperation,
    ) -> HandlerFuture<Option<ExecutionOutcome>> {
        let call = format!("reconciliation {}", hex::encode(original.operation.id));
        logged(call, self.0.clone().reconcile(current, original))
    }

    fn session(
        self: Arc<Self>,
        claim: ExecutionClaim,
        opening: [u8; 16],
        payload: Vec<u8>,
    ) -> HandlerFuture<Vec<u8>> {
        self.0.clone().session(claim, opening, payload)
    }

    fn leased_session(
        self: Arc<Self>,
        claim: ExecutionClaim,
        opening: [u8; 16],
        token: [u8; 32],
        payload: Vec<u8>,
    ) -> HandlerFuture<Vec<u8>> {
        self.0
            .clone()
            .leased_session(claim, opening, token, payload)
    }

    fn configured_session(
        self: Arc<Self>,
        claim: ExecutionClaim,
        opening: [u8; 16],
        payload: Vec<u8>,
    ) -> HandlerFuture<Vec<u8>> {
        self.0.clone().configured_session(claim, opening, payload)
    }
}

fn claim(
    identity: &BackendIdentity,
    cell: &str,
    sequence: u64,
    resource: Option<&str>,
    parameters: &str,
) -> Result<ExecutionClaim> {
    let history = CellHistory {
        cluster: ClusterId::new([1; 16])?,
        namespace: NamespaceId::new([2; 16])?,
        cell: CellId::new(cell)?,
        incarnation: IncarnationId::new([3; 16])?,
    };
    let mut key = Sha256::new();
    key.update(b"cellar-provider-execution-resource-1");
    key.update(cell_image_history_digest(&history));
    key.update((identity.binding.len() as u16).to_be_bytes());
    key.update(identity.binding.as_bytes());
    let key: [u8; 32] = key.finalize().into();
    Ok(serde_json::from_value(json!({
        "format":1,"cluster":history.cluster.bytes(),"namespace":history.namespace.bytes(),
        "cell":history.cell.as_str(),"incarnation":history.incarnation.bytes(),
        "binding":identity.binding,"key":key,"sequence":sequence,"owner":hex::encode([31;32]),
        "checkpoint":{"revision":if resource.is_some(){2}else{1},"activation_epoch":1,"record":{
            "provider":identity.provider,"configuration_digest":identity.configuration_digest,
            "parameters_digest":parameters,"generation":1,"request_id":hex::encode([32;16]),
            "resource_id":resource,"intent":"running",
            "observation":if resource.is_some(){"confirmed"}else{"pending"}
        }}
    }))?)
}

fn deleting(
    identity: &BackendIdentity,
    cell: &str,
    sequence: u64,
    resource: &str,
    parameters: &str,
) -> Result<ExecutionClaim> {
    let mut value =
        serde_json::to_value(claim(identity, cell, sequence, Some(resource), parameters)?)?;
    value["checkpoint"]["revision"] = json!(3);
    value["checkpoint"]["record"]["intent"] = json!("deleted");
    value["checkpoint"]["record"]["observation"] = json!("pending");
    Ok(serde_json::from_value(value)?)
}

/// One Engine call: its status and JSON body, if any.
async fn engine(
    domain: &ExecutionDomain,
    socket: &Path,
    method: &'static str,
    path: String,
    body: Option<Value>,
) -> Result<(u16, Value)> {
    let socket = socket.to_path_buf();
    domain
        .run(async move {
            let reply = cellar::docker::Docker::new(socket)
                .call_bounded(method, &path, body, 1024 * 1024)
                .await?;
            Ok::<_, anyhow::Error>((reply.status.as_u16(), reply.json().unwrap_or(Value::Null)))
        })
        .await?
}

async fn deadline(domain: &ExecutionDomain) -> Result<u64> {
    let now = domain.run(async { cellar::asyncrt::wall_ms() }).await?;
    Ok(u64::try_from(now)? + 60_000)
}

async fn shell(
    controller: &Arc<ExecutionController>,
    domain: &ExecutionDomain,
    claim: &ExecutionClaim,
    id: u8,
    script: &str,
) -> Result<Vec<u8>> {
    let body = payload(
        Operation::ExecOutput,
        json!({"options":{"cmd":["/bin/sh","-c",script]},"max_bytes":4096}),
    )?;
    let request = operation(domain, id, ExecutionOperationKind::Execute, &body).await?;
    let reply = result(controller, claim, request, body).await?;
    ensure!(
        reply.value["exit_code"].as_i64() == Some(0),
        "scaffold command failed: {}",
        reply.value
    );
    Ok(STANDARD.decode(
        reply.value["stdout"]
            .as_str()
            .context("scaffold stdout missing")?,
    )?)
}

/// The workspace volume the Engine mounted for a scaffold.
async fn volume_of(
    domain: &ExecutionDomain,
    options: &DockerOptions,
    resource: &str,
) -> Result<String> {
    let (status, value) = engine(
        domain,
        &options.socket,
        "GET",
        format!("/containers/{resource}/json"),
        None,
    )
    .await?;
    ensure!(status == 200, "scaffold inspection refused: {value}");
    Ok(value["Mounts"][0]["Name"]
        .as_str()
        .context("scaffold workspace volume missing")?
        .to_owned())
}

/// Bytes at a path of an instance's mount, read on the host.
async fn host_read(
    domain: &ExecutionDomain,
    custody: &VolumeCustody,
    instance: &[u8; 32],
    path: &str,
) -> Result<Vec<u8>> {
    let path = custody.mountpoint(instance).join(path);
    Ok(domain
        .blocking(move || cellar::asyncrt::fs().read(&path))?
        .await??)
}

/// Attach the volume from a container this controller never started, as a
/// separately started workload would. Returns the Engine's refusal.
async fn intrude(
    domain: &ExecutionDomain,
    options: &DockerOptions,
    volume: &str,
) -> Result<String> {
    let (status, created) = engine(
        domain,
        &options.socket,
        "POST",
        "/containers/create".into(),
        Some(json!({
            "Image": options.image, "Entrypoint": ["/bin/sh"],
            "Cmd": ["-c", "printf intruder > /data/state"], "User": "0:0",
            "HostConfig": {"NetworkMode": "none",
                "Mounts": [{"Type": "volume", "Source": volume, "Target": "/data"}]},
        })),
    )
    .await?;
    ensure!(
        status == 201,
        "unmanaged container create failed: {created}"
    );
    let id = created["Id"]
        .as_str()
        .context("unmanaged container ID missing")?
        .to_owned();
    let (started, refusal) = engine(
        domain,
        &options.socket,
        "POST",
        format!("/containers/{id}/start"),
        None,
    )
    .await?;
    let (removed, _) = engine(
        domain,
        &options.socket,
        "DELETE",
        format!("/containers/{id}?force=true"),
        None,
    )
    .await?;
    ensure!(removed == 204, "unmanaged container cleanup failed");
    ensure!(
        started >= 400,
        "the Engine attached a custody volume without a lease"
    );
    Ok(refusal["message"].as_str().unwrap_or_default().to_owned())
}

pub async fn qualify() -> Result<()> {
    let root = tempfile::tempdir()?.keep();
    eprintln!("retained Docker custody qualification: {}", root.display());
    let plugins = PathBuf::from(std::env::var(PLUGINS)?);
    let digest = Sha256::digest(root.as_os_str().as_encoded_bytes());
    let driver = format!("cellar-custody-{}", hex::encode(&digest[..6]));
    let run = root.join("run");
    let plugin = run.join("plugin.sock");
    let spec = plugins.join(format!("{driver}.spec"));
    let domain = Arc::new(ExecutionDomain::new(tokio::runtime::Handle::current()));
    {
        let (root, run, spec, plugin) = (root.clone(), run.clone(), spec.clone(), plugin.clone());
        domain
            .blocking(move || {
                let fs = cellar::asyncrt::fs();
                fs.create_dir_all(&root.join("volumes"))?;
                fs.create_dir_all(&run)?;
                fs.write(&spec, format!("unix://{}\n", plugin.display()).as_bytes())?;
                Ok::<_, anyhow::Error>(())
            })?
            .await??;
    }
    let custody = VolumeCustody::create(
        domain.clone(),
        CustodyOptions {
            directory: root.join("custody"),
            volumes: root.join("volumes"),
            driver: driver.clone(),
            store_prefix: "docker-custody-qualification".into(),
            ownership: Some(VolumeOwnership { uid: 0, gid: 0 }),
            profile: VolumeProfile {
                chunk_bytes: 4096,
                ..VolumeProfile::default()
            },
            limits: CustodyLimits::default(),
        },
        Arc::new(object_store::memory::InMemory::new()),
    )
    .await?;
    let server =
        CustodyServer::start(custody.clone(), plugin.clone(), run.join("control.sock")).await?;
    let options = DockerOptions {
        custody: Some(DockerVolumeCustody {
            control: run.join("control.sock"),
            driver,
            authority: hex::encode(custody.authority()),
            profile: hex::encode(custody.options().profile.digest()),
        }),
        directory: root.join("backend"),
        socket: PathBuf::from(std::env::var("CELLAR_DOCKER_BACKEND_SOCKET")?),
        image: std::env::var("CELLAR_DOCKER_BACKEND_IMAGE")?,
        binding: "DOCKER".into(),
        owner: hex::encode(&digest[..16]),
        memory_bytes: 128 * 1024 * 1024,
        nano_cpus: 250_000_000,
        pids: 64,
        max_resources: 8,
        max_operations: 256,
        max_inflight: 8,
        max_sessions: 4,
        max_body_bytes: 4096,
        max_operation_ms: 5000,
        outbound: None,
    };
    let outcome = scenario(&domain, &root, &custody, &options).await;
    let cleaned = cleanup(&domain, &custody, &options).await;
    server.shutdown().await;
    let removed = domain
        .blocking(move || cellar::asyncrt::fs().remove_file(&spec))?
        .await?;
    domain.shutdown().await;
    if let (Err(_), Err(error)) = (&outcome, &cleaned) {
        // The scenario's failure is the result. Fixture volumes left on the
        // shared Engine also affect the cases that follow.
        eprintln!("Docker custody cleanup failed: {error:#}");
    }
    outcome?;
    cleaned?;
    Ok(removed?)
}

async fn scenario(
    domain: &Arc<ExecutionDomain>,
    root: &Path,
    custody: &Arc<VolumeCustody>,
    options: &DockerOptions,
) -> Result<()> {
    let backend =
        DockerBackend::create(domain.clone(), options.clone(), Arc::new(RefuseHistory)).await?;
    let controller = ExecutionController::create(
        domain.clone(),
        ExecutionControllerOptions {
            directory: root.join("controller"),
            controller_id: [0; 16],
            backend: backend.identity(),
            limits: ExecutionControllerLimits::default(),
        },
        Arc::new(Logged(backend.clone())),
        [33; 32],
    )
    .await?;
    let configuration = controller.options();
    let identity = controller.identity();
    let start = payload(
        Operation::Start,
        json!({"options":{"entrypoint":null,"env":[],"labels":[],"enable_internet":false}}),
    )?;
    let destroy = payload(Operation::Destroy, json!({}))?;
    let parameters = hex::encode(
        ExecutionOperation::new([1; 16], ExecutionOperationKind::Create, &start, 1)?.payload_digest,
    );
    let pending = claim(&identity, SOURCE, 1, None, &parameters)?;
    controller.clone().activate(pending.clone()).await?;
    let create = operation(domain, 1, ExecutionOperationKind::Create, &start).await?;
    let resource = result(&controller, &pending, create, start.clone())
        .await?
        .resource_id;
    let current = claim(&identity, SOURCE, 2, Some(&resource), &parameters)?;
    controller.clone().activate(current.clone()).await?;
    shell(
        &controller,
        domain,
        &current,
        2,
        "printf original > /workspace/state && mkdir /workspace/dir && printf nested > /workspace/dir/file",
    )
    .await?;
    let volume = volume_of(domain, options, &resource).await?;
    let started = custody.inspect(volume.clone()).await?;
    ensure!(
        started.verified && started.presented && started.mounts.len() == 1 && started.refusals == 0,
        "unexpected custody state after the scaffold started: {started:?}"
    );
    let (status, described) = engine(
        domain,
        &options.socket,
        "GET",
        format!("/volumes/{volume}"),
        None,
    )
    .await?;
    ensure!(
        status == 200
            && described["Driver"].as_str()
                == options
                    .custody
                    .as_ref()
                    .map(|custody| custody.driver.as_str()),
        "the Engine does not describe the custody volume: {described}"
    );

    // While the controller is offline, a separately started container cannot
    // attach the volume, and the authority journals the attempt.
    controller.shutdown().await?;
    backend.shutdown().await?;
    drop(controller);
    drop(backend);
    let offline = intrude(domain, options, &volume).await?;
    let after = custody.inspect(volume.clone()).await?;
    ensure!(
        after.refusals == 1 && after.mounts.is_empty() && after.instance == started.instance,
        "custody did not refuse the offline attachment: {after:?}; Engine: {offline}"
    );
    ensure!(
        host_read(domain, custody, &after.instance, "state").await? == b"original",
        "an offline writer changed the volume"
    );

    // The reopened controller verifies the same instance and restarts the
    // scaffold under a fresh lease.
    let backend =
        DockerBackend::open(domain.clone(), options.clone(), Arc::new(RefuseHistory)).await?;
    let controller = ExecutionController::open(
        domain.clone(),
        configuration.clone(),
        Arc::new(Logged(backend.clone())),
    )
    .await?;
    let successor = claim(&identity, SOURCE, 3, Some(&resource), &parameters)?;
    controller.clone().activate(successor.clone()).await?;
    ensure!(read(&controller, domain, &successor, 3, "/workspace/state").await? == b"original");

    // A checkpoint stops the binding, seals and captures its quiescent cut.
    let checkpoint = DockerVolumeCheckpoint {
        operation: [7; 16],
        durability: "quorum".into(),
        expires_unix_ms: deadline(domain).await?,
    };
    let status = backend
        .checkpoint_volume(successor.clone(), checkpoint.clone())
        .await?;
    let CheckpointStatus::Captured { receipt } = status else {
        anyhow::bail!("checkpoint did not capture: {status:?}");
    };
    ensure!(
        process_state(domain, options, &resource).await?["Running"] == false,
        "the checkpoint left the scaffold running"
    );
    ensure!(
        backend
            .checkpoint_volume(successor.clone(), checkpoint)
            .await?
            == CheckpointStatus::Captured {
                receipt: receipt.clone()
            },
        "a lost checkpoint reply did not reconcile the same receipt"
    );
    let held = intrude(domain, options, &volume).await?;
    ensure!(
        custody.inspect(volume.clone()).await?.refusals == 2,
        "custody did not refuse an attachment during the checkpoint: {held}"
    );
    let released = backend
        .release_volume(successor.clone(), [7; 16], "qualification-cut".into())
        .await?;
    ensure!(released == receipt, "release returned another receipt");

    // Writes after the cut belong to a later checkpoint.
    let later = claim(&identity, SOURCE, 4, Some(&resource), &parameters)?;
    controller.clone().activate(later.clone()).await?;
    shell(
        &controller,
        domain,
        &later,
        4,
        "printf later > /workspace/state",
    )
    .await?;

    // Another cell's fresh binding installs the cut before its first start.
    let fresh = claim(&identity, DESTINATION, 1, None, &parameters)?;
    controller.clone().activate(fresh.clone()).await?;
    let restore = DockerVolumeRestore {
        operation: [8; 16],
        manifest: receipt.manifest,
        checkpoint: [7; 16],
        source: receipt.scope.clone(),
        durability: "quorum".into(),
        expires_unix_ms: deadline(domain).await?,
    };
    let status = backend
        .restore_volume(fresh.clone(), restore.clone())
        .await?;
    let RestoreStatus::Installed { receipt: installed } = status else {
        anyhow::bail!("restore did not install: {status:?}");
    };
    ensure!(
        backend.restore_volume(fresh.clone(), restore).await?
            == RestoreStatus::Installed {
                receipt: installed.clone()
            },
        "a lost restore reply did not reconcile the same receipt"
    );
    let activated = backend
        .activate_restored_volume(fresh.clone(), [8; 16])
        .await?;
    ensure!(activated.instance == installed.instance);
    let create = operation(domain, 21, ExecutionOperationKind::Create, &start).await?;
    let restored = result(&controller, &fresh, create, start.clone())
        .await?
        .resource_id;
    let running = claim(&identity, DESTINATION, 2, Some(&restored), &parameters)?;
    controller.clone().activate(running.clone()).await?;
    ensure!(
        read(&controller, domain, &running, 22, "/workspace/state").await? == b"original"
            && read(&controller, domain, &running, 23, "/workspace/dir/file").await? == b"nested",
        "the restored binding does not hold the selected cut"
    );
    let restored_volume = volume_of(domain, options, &restored).await?;
    let attached = custody.inspect(restored_volume.clone()).await?;
    ensure!(
        restored_volume == installed.volume
            && restored_volume != volume
            && attached.instance == installed.instance
            && attached.presented
            && attached.mounts.len() == 1,
        "the restored scaffold did not attach the installed instance: {attached:?}"
    );
    shell(
        &controller,
        domain,
        &running,
        24,
        "printf restored > /workspace/state",
    )
    .await?;
    ensure!(
        read(&controller, domain, &later, 5, "/workspace/state").await? == b"later",
        "the restore changed its source binding"
    );

    // Deleting the restored binding retires its instance before the Engine
    // forgets the name.
    let removing = deleting(&identity, DESTINATION, 3, &restored, &parameters)?;
    controller.clone().activate(removing.clone()).await?;
    let delete = operation(domain, 25, ExecutionOperationKind::Delete, &destroy).await?;
    result(&controller, &removing, delete, destroy).await?;
    ensure!(custody.inspect(restored_volume.clone()).await.is_err());
    let (status, _) = engine(
        domain,
        &options.socket,
        "GET",
        format!("/volumes/{restored_volume}"),
        None,
    )
    .await?;
    ensure!(
        status == 404,
        "the Engine still names a deleted custody volume"
    );

    // While the controller is offline, the source volume's instance is
    // replaced under the same name, driver and labels. The reopened
    // controller refuses it and never attaches the replacement.
    controller.shutdown().await?;
    backend.shutdown().await?;
    drop(controller);
    drop(backend);
    let original = custody.inspect(volume.clone()).await?.instance;
    custody.remove_volume(volume.clone(), original).await?;
    let replacement = custody.create_volume(volume.clone(), [9; 16]).await?;
    ensure!(replacement != original);
    // The backend's own reconciliation or the controller's may refuse;
    // either way nothing reattaches.
    let refused =
        match DockerBackend::open(domain.clone(), options.clone(), Arc::new(RefuseHistory)).await {
            Ok(backend) => {
                let refused = ExecutionController::open(
                    domain.clone(),
                    configuration,
                    Arc::new(Logged(backend.clone())),
                )
                .await
                .err()
                .context("a replaced custody instance must refuse reopening");
                backend.shutdown().await?;
                refused?
            }
            Err(refused) => refused,
        };
    ensure!(
        refused
            .chain()
            .any(|cause| cause.downcast_ref::<CustodyFailure>()
                == Some(&CustodyFailure::InstanceChanged)),
        "reopening refused for another reason: {refused:#}"
    );
    ensure!(
        process_state(domain, options, &resource).await?["Running"] == false,
        "the scaffold attached the replacement instance"
    );
    let replaced = custody.inspect(volume.clone()).await?;
    ensure!(
        replaced.attachments == 0,
        "the replacement admitted an attachment: {replaced:?}"
    );
    eprintln!(
        "docker_custody_observations {}",
        json!({
            "offline_refusal": offline,
            "checkpoint_refusal": held,
            "engine_volume": described,
            "checkpoint": {"entries": receipt.entries, "chunks": receipt.chunks,
                "total_bytes": receipt.total_bytes, "manifest": hex::encode(receipt.manifest.sha256)},
            "restored_instance": hex::encode(installed.instance),
            "replacement_refusal": format!("{refused:#}"),
        })
    );
    Ok(())
}

/// Remove every container and volume of this fixture's owner, retiring
/// custody instances first so the Engine's driver forgets them.
async fn cleanup(
    domain: &ExecutionDomain,
    custody: &Arc<VolumeCustody>,
    options: &DockerOptions,
) -> Result<()> {
    let filters =
        serde_json::to_string(&json!({"label":[format!("{OWNER_LABEL}={}", options.owner)]}))?;
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("all", "true")
        .append_pair("filters", &filters)
        .finish();
    let (_, containers) = engine(
        domain,
        &options.socket,
        "GET",
        format!("/containers/json?{query}"),
        None,
    )
    .await?;
    for container in containers.as_array().into_iter().flatten() {
        let id = container["Id"].as_str().context("container ID missing")?;
        engine(
            domain,
            &options.socket,
            "DELETE",
            format!("/containers/{id}?force=true"),
            None,
        )
        .await?;
    }
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("filters", &filters)
        .finish();
    let (_, volumes) = engine(
        domain,
        &options.socket,
        "GET",
        format!("/volumes?{query}"),
        None,
    )
    .await?;
    let mut remaining = Vec::new();
    for volume in volumes["Volumes"].as_array().into_iter().flatten() {
        let name = volume["Name"].as_str().context("volume name missing")?;
        if let Ok(inspection) = custody.inspect(name.to_owned()).await {
            custody
                .remove_volume(name.to_owned(), inspection.instance)
                .await?;
        }
        let (status, value) = engine(
            domain,
            &options.socket,
            "DELETE",
            format!("/volumes/{name}"),
            None,
        )
        .await?;
        if status != 204 {
            remaining.push(format!("{name}: {value}"));
        }
    }
    ensure!(
        remaining.is_empty(),
        "fixture volumes remain: {remaining:?}"
    );
    Ok(())
}
