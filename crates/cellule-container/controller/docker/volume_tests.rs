// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A fake Engine that, like Docker, consults the custody volume driver
//! through its plugin socket whenever a volume is looked up, created,
//! attached, detached or removed. Like Docker, it remembers a volume that a
//! lookup finds through the driver without labels, creates through the
//! driver only a name the driver does not report, and forgets a stored name
//! that the driver no longer reports, refusing its removal.
use super::*;
#[path = "../../../../tools/qualification/provider_contract.rs"]
mod provider_contract;
use crate::controller::volume::{
    CheckpointStatus, CustodyFailure, CustodyLimits, CustodyOptions, CustodyServer, RestoreStatus,
    VolumeCustody, VolumeProfile,
};
use cellule::asyncrt::TaskHandle;
use cellule::sdk::consensus::{CellId, ClusterId, IncarnationId, NamespaceId};
use cellule_ltx::{host::DirectFileSystem, FileSystem as _};
use http_body_util::{BodyExt as _, Full};
use hyper::{body::Bytes, Request as HttpRequest, Response};
use serde_json::{json, Value};
use std::{convert::Infallible, path::Path};
use tokio::net::UnixListener;

const RESOURCE: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const OWNER: &str = "cccccccccccccccccccccccccccccccc";
const IMAGE: &str = "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
const REQUEST: &str = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
const DRIVER: &str = "cellule-custody-fake";

#[derive(Default)]
struct FakeEngine {
    contract: provider_contract::Contract,
    inventory_reads: Vec<String>,
    plugin: PathBuf,
    container: Option<Value>,
    volume: Option<Value>,
    running: bool,
    mount: Option<String>,
    mounts: u32,
    starts: u32,
    kills: u32,
}

enum Plugin {
    None,
    Call(&'static str, Value),
}

impl FakeEngine {
    fn container(&self) -> Value {
        let created = self.container.clone().unwrap_or_default();
        let mounts: Vec<Value> = created["HostConfig"]["Mounts"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|mount| json!({"Type": "volume", "Name": mount["Source"], "Destination": mount["Target"]}))
            .collect();
        json!({
            "Id": RESOURCE,
            "Config": {"Labels": created["Labels"], "Image": IMAGE, "Entrypoint": ["/bin/sleep"],
                "Cmd": ["2147483647"], "Env": ["PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"]},
            "HostConfig": {"RestartPolicy": {"Name": "no"}, "ReadonlyRootfs": true, "Privileged": false,
                "CapDrop": ["ALL"], "NetworkMode": "none"},
            "Mounts": mounts,
            "State": {"Running": self.running, "Pid": if self.running { 100 + self.starts } else { 0 }},
        })
    }

    fn volume_name(&self) -> Option<String> {
        self.volume
            .as_ref()
            .and_then(|volume| volume["Name"].as_str().map(str::to_owned))
    }

    /// Decide a request; plugin calls run outside the lock, then `finish`.
    /// `found` is whether the driver reports the volume a lookup or create
    /// names.
    fn plan(
        &mut self,
        method: &str,
        path: &str,
        query: &str,
        body: &Value,
        found: bool,
    ) -> (u16, Value, Plugin) {
        let volume = self.volume_name();
        let named = |prefix: &str| {
            volume
                .as_ref()
                .is_some_and(|name| path == format!("{prefix}{name}"))
        };
        match (method, path) {
            ("GET", "/info") => (
                200,
                json!({"ID": "fixture-engine", "OSType": "linux", "MemoryLimit": true,
                    "SwapLimit": true, "CpuCfsQuota": true, "PidsLimit": true}),
                Plugin::None,
            ),
            ("GET", "/containers/json") => match &self.container {
                Some(created) if labelled(&created["Labels"], query) => (
                    200,
                    json!([{"Id": RESOURCE, "Labels": created["Labels"]}]),
                    Plugin::None,
                ),
                _ => (200, json!([]), Plugin::None),
            },
            ("GET", "/volumes") => (
                200,
                json!({"Volumes": self
                    .volume
                    .iter()
                    .filter(|volume| labelled(&volume["Labels"], query))
                    .collect::<Vec<_>>()}),
                Plugin::None,
            ),
            ("GET", path) if path == format!("/images/{IMAGE}/json") => {
                (200, json!({"Id": IMAGE}), Plugin::None)
            }
            ("GET", _) if named("/volumes/") => {
                if found {
                    (200, self.volume.clone().unwrap_or_default(), Plugin::None)
                } else {
                    self.volume = None;
                    (404, json!({"message": "no such volume"}), Plugin::None)
                }
            }
            ("GET", path) if path.starts_with("/volumes/") && found => {
                let discovered = json!({
                    "Name": &path["/volumes/".len()..], "Driver": DRIVER, "Labels": null,
                });
                if self.volume.is_none() {
                    self.volume = Some(discovered.clone());
                }
                (200, discovered, Plugin::None)
            }
            ("POST", "/volumes/create") => {
                if found && volume.as_deref() == body["Name"].as_str() {
                    return (201, self.volume.clone().unwrap_or_default(), Plugin::None);
                }
                if volume.as_deref() == body["Name"].as_str() {
                    self.volume = None;
                }
                let created = json!({
                    "Name": body["Name"], "Driver": body["Driver"], "Labels": body["Labels"],
                });
                if found {
                    self.volume = Some(created.clone());
                    return (201, created, Plugin::None);
                }
                (
                    201,
                    created,
                    Plugin::Call(
                        "/VolumeDriver.Create",
                        json!({"Name": body["Name"], "Opts": body["DriverOpts"]}),
                    ),
                )
            }
            ("POST", "/containers/create") => {
                self.container = Some(body.clone());
                (201, json!({"Id": RESOURCE}), Plugin::None)
            }
            ("GET", path)
                if path == format!("/containers/{RESOURCE}/json") && self.container.is_some() =>
            {
                (200, self.container(), Plugin::None)
            }
            ("POST", path) if path == format!("/containers/{RESOURCE}/start") => {
                if self.running {
                    return (304, Value::Null, Plugin::None);
                }
                self.mounts += 1;
                let id = format!("mount-{}", self.mounts);
                self.mount = Some(id.clone());
                (
                    204,
                    Value::Null,
                    Plugin::Call(
                        "/VolumeDriver.Mount",
                        json!({"Name": volume.unwrap_or_default(), "ID": id}),
                    ),
                )
            }
            ("POST", path) if path == format!("/containers/{RESOURCE}/kill") && self.running => {
                self.running = false;
                self.kills += 1;
                let id = self.mount.take().unwrap_or_default();
                (
                    204,
                    Value::Null,
                    Plugin::Call(
                        "/VolumeDriver.Unmount",
                        json!({"Name": volume.unwrap_or_default(), "ID": id}),
                    ),
                )
            }
            ("POST", path) if path == format!("/containers/{RESOURCE}/wait") && !self.running => {
                (200, json!({"StatusCode": 137}), Plugin::None)
            }
            ("DELETE", path) if path == format!("/containers/{RESOURCE}") && !self.running => {
                self.container = None;
                (204, Value::Null, Plugin::None)
            }
            // A stored name the driver no longer reports is dropped, and its
            // removal refused, without calling the driver's remove.
            ("DELETE", _) if named("/volumes/") && !found => {
                self.volume = None;
                (
                    404,
                    json!({"message": format!("get {}: no such volume", volume.unwrap_or_default())}),
                    Plugin::None,
                )
            }
            ("DELETE", _) if named("/volumes/") && self.container.is_none() => (
                204,
                Value::Null,
                Plugin::Call("/VolumeDriver.Remove", json!({"Name": volume})),
            ),
            _ => (
                404,
                json!({"message": "no matching fake Engine resource"}),
                Plugin::None,
            ),
        }
    }

    /// Apply a decided request once its driver call succeeded.
    fn finish(&mut self, method: &str, path: &str, reply: &Value) {
        match (method, path) {
            ("POST", "/volumes/create") => self.volume = Some(reply.clone()),
            ("POST", path) if path.ends_with("/start") => {
                self.running = true;
                self.starts += 1;
            }
            ("DELETE", path) if path.starts_with("/volumes/") => self.volume = None,
            _ => {}
        }
    }

    fn refused(&mut self, path: &str) {
        if path.ends_with("/start") {
            self.mount = None;
        }
    }
}

/// Whether labels satisfy every `label` filter of a Docker list query.
fn labelled(labels: &Value, query: &str) -> bool {
    let filters = url::form_urlencoded::parse(query.as_bytes())
        .find(|(name, _)| name == "filters")
        .and_then(|(_, value)| serde_json::from_str::<Value>(&value).ok())
        .unwrap_or_default();
    filters["label"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .all(|filter| match filter.split_once('=') {
            Some((label, value)) => labels[label].as_str() == Some(value),
            None => !labels[filter].is_null(),
        })
}

async fn driver(socket: &Path, path: &str, body: Value) -> Result<Value> {
    let reply = cellule::docker::Docker::new(socket.to_path_buf())
        .call_bounded("POST", path, Some(body), 64 * 1024)
        .await?;
    reply.json()
}

fn serve(
    domain: &ExecutionDomain,
    socket: &Path,
    engine: Arc<Mutex<FakeEngine>>,
) -> Result<TaskHandle<()>> {
    let listener = UnixListener::bind(socket)?;
    let task = domain.spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let handler =
                hyper::service::service_fn(|request: HttpRequest<hyper::body::Incoming>| {
                    let engine = engine.clone();
                    async move {
                        let method = request.method().as_str().to_owned();
                        let path = request.uri().path().to_owned();
                        let query = request.uri().query().unwrap_or_default().to_owned();
                        let headers = request.headers().clone();
                        let bytes = request
                            .into_body()
                            .collect()
                            .await
                            .map(|body| body.to_bytes())
                            .unwrap_or_default();
                        let body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
                        {
                            let mut state = engine.lock().unwrap();
                            state
                                .contract
                                .observe(&method, &path, &query, &headers, &body);
                            if method == "GET"
                                && matches!(path.as_str(), "/containers/json" | "/volumes")
                            {
                                state.inventory_reads.push(format!("{path}?{query}"));
                            }
                        }
                        // Docker asks its drivers about a volume it looks up
                        // by name, creates or removes.
                        let lookup = match (method.as_str(), path.as_str()) {
                            ("POST", "/volumes/create") => body["Name"].as_str().map(str::to_owned),
                            ("GET" | "DELETE", path) => {
                                path.strip_prefix("/volumes/").map(str::to_owned)
                            }
                            _ => None,
                        };
                        let mut found = false;
                        if let Some(name) = lookup {
                            let socket = engine.lock().unwrap().plugin.clone();
                            found = driver(&socket, "/VolumeDriver.Get", json!({"Name": name}))
                                .await
                                .is_ok_and(|reply| {
                                    reply["Err"].as_str().unwrap_or_default().is_empty()
                                });
                        }
                        let (mut status, mut reply, plugin) = engine
                            .lock()
                            .unwrap()
                            .plan(&method, &path, &query, &body, found);
                        if let Plugin::Call(call, request) = plugin {
                            let socket = engine.lock().unwrap().plugin.clone();
                            let answered = driver(&socket, call, request).await;
                            let refusal = match &answered {
                                Ok(value) => value["Err"].as_str().unwrap_or_default().to_owned(),
                                Err(error) => format!("{error:#}"),
                            };
                            if refusal.is_empty() {
                                engine.lock().unwrap().finish(&method, &path, &reply);
                            } else {
                                engine.lock().unwrap().refused(&path);
                                (status, reply) = (500, json!({"message": refusal}));
                            }
                        }
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(status)
                                .body(Full::new(Bytes::from(if reply.is_null() {
                                    String::new()
                                } else {
                                    reply.to_string()
                                })))
                                .unwrap(),
                        )
                    }
                });
            let _ = hyper::server::conn::http1::Builder::new()
                .keep_alive(false)
                .serve_connection(hyper_util::rt::TokioIo::new(stream), handler)
                .await;
        }
    })?;
    Ok(task)
}

struct RefuseHistory;

impl DockerHistoryFence for RefuseHistory {
    fn fence(self: Arc<Self>, _: CellHistory, _: CellHistory) -> HandlerFuture<()> {
        Box::pin(async { anyhow::bail!("volume fixture has no infrastructure fence") })
    }
}

fn start_request() -> Request {
    Request::new(crate::Operation::Start, json!({"options": {}}))
}

fn claim(
    identity: &BackendIdentity,
    sequence: u64,
    resource: Option<&str>,
) -> Result<ExecutionClaim> {
    claim_for(identity, "Counter:volume", sequence, resource)
}

/// A claim on one cell's binding.
fn claim_for(
    identity: &BackendIdentity,
    cell: &str,
    sequence: u64,
    resource: Option<&str>,
) -> Result<ExecutionClaim> {
    let history = CellHistory {
        cluster: ClusterId::new([1; 16])?,
        namespace: NamespaceId::new([2; 16])?,
        cell: CellId::new(cell)?,
        incarnation: IncarnationId::new([3; 16])?,
    };
    let mut key = Sha256::new();
    key.update(b"cellule-provider-execution-resource-1");
    key.update(cellule::raft::verification::cell_groups::cell_image_history_digest(&history));
    key.update((identity.binding.len() as u16).to_be_bytes());
    key.update(identity.binding.as_bytes());
    let key: [u8; 32] = key.finalize().into();
    Ok(serde_json::from_value(json!({
        "format":1, "cluster":history.cluster.bytes(), "namespace":history.namespace.bytes(),
        "cell":history.cell.as_str(), "incarnation":history.incarnation.bytes(),
        "binding":identity.binding, "key":key, "sequence":sequence,
        "owner":hex(&[u8::try_from(sequence)?;32]),
        "checkpoint":{
            "revision":if resource.is_some() {2} else {1}, "activation_epoch":1,
            "record": {
                "provider":identity.provider, "configuration_digest":identity.configuration_digest,
                "parameters_digest":start_request().parameters()?, "generation":1,
                "request_id":REQUEST, "resource_id":resource, "intent":"running",
                "observation":if resource.is_none() {"pending"} else {"confirmed"},
            },
        },
    }))?)
}

/// The claim that deletes the started binding.
fn deleting(identity: &BackendIdentity, sequence: u64) -> Result<ExecutionClaim> {
    let mut value = serde_json::to_value(claim(identity, sequence, Some(RESOURCE))?)?;
    value["checkpoint"]["revision"] = json!(3);
    value["checkpoint"]["record"]["intent"] = json!("deleted");
    value["checkpoint"]["record"]["observation"] = json!("pending");
    Ok(serde_json::from_value(value)?)
}

async fn execute(
    domain: &ExecutionDomain,
    controller: &Arc<ExecutionController>,
    claim: &ExecutionClaim,
    id: u8,
    kind: ExecutionOperationKind,
    request: Request,
) -> Result<Value> {
    let bytes = serde_json::to_vec(&request)?;
    let expires = domain.run(async { cellule::asyncrt::wall_ms() }).await? + 5000;
    let operation = ExecutionOperation::new([id; 16], kind, &bytes, u64::try_from(expires)?)?;
    let ExecutionOutcome::Completed(reply) =
        controller.execute(claim.clone(), operation, bytes).await?
    else {
        anyhow::bail!("fake Engine operation did not complete");
    };
    Ok(serde_json::from_slice::<Reply>(&reply)?.value)
}

struct Fixture {
    directory: tempfile::TempDir,
    domain: Arc<ExecutionDomain>,
    engine: Arc<Mutex<FakeEngine>>,
    server: TaskHandle<()>,
    custody: Arc<VolumeCustody>,
    sockets: CustodyServer,
    options: DockerOptions,
}

fn custody_options(root: &Path) -> CustodyOptions {
    CustodyOptions {
        directory: root.join("custody"),
        volumes: root.join("volumes"),
        driver: DRIVER.into(),
        store_prefix: "docker-volume-test".into(),
        ownership: None,
        profile: VolumeProfile {
            chunk_bytes: 4096,
            ..VolumeProfile::default()
        },
        limits: CustodyLimits::default(),
    }
}

impl Fixture {
    async fn new() -> Result<Self> {
        let directory = tempfile::Builder::new()
            .prefix("cellule-volume-")
            .tempdir_in("/tmp")?;
        let root = directory.path();
        DirectFileSystem.create_dir_all(&root.join("volumes"))?;
        DirectFileSystem.create_dir_all(&root.join("run"))?;
        let domain = Arc::new(ExecutionDomain::new(tokio::runtime::Handle::current()));
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let custody = VolumeCustody::create(domain.clone(), custody_options(root), store).await?;
        let sockets = CustodyServer::start(
            custody.clone(),
            root.join("run/plugin.sock"),
            root.join("run/control.sock"),
        )
        .await?;
        let engine = Arc::new(Mutex::new(FakeEngine {
            plugin: root.join("run/plugin.sock"),
            ..FakeEngine::default()
        }));
        let server = serve(&domain, &root.join("engine.sock"), engine.clone())?;
        let options = DockerOptions {
            directory: root.join("backend"),
            socket: root.join("engine.sock"),
            image: IMAGE.into(),
            binding: "DOCKER".into(),
            owner: OWNER.into(),
            memory_bytes: 128 * 1024 * 1024,
            nano_cpus: 250_000_000,
            pids: 64,
            max_resources: 8,
            max_operations: 32,
            max_inflight: 4,
            max_sessions: 2,
            max_body_bytes: 4096,
            max_operation_ms: 5000,
            outbound: None,
            custody: Some(DockerVolumeCustody {
                control: root.join("run/control.sock"),
                driver: DRIVER.into(),
                authority: hex(&custody.authority()),
                profile: hex(&custody.options().profile.digest()),
            }),
        };
        Ok(Self {
            directory,
            domain,
            engine,
            server,
            custody,
            sockets,
            options,
        })
    }

    async fn controller(
        &self,
        backend: &Arc<DockerBackend>,
        retained: Option<ExecutionControllerOptions>,
    ) -> Result<Arc<ExecutionController>> {
        match retained {
            Some(options) => {
                ExecutionController::open(self.domain.clone(), options, backend.clone()).await
            }
            None => {
                ExecutionController::create(
                    self.domain.clone(),
                    ExecutionControllerOptions {
                        directory: self.directory.path().join("controller"),
                        controller_id: [0; 16],
                        backend: backend.identity(),
                        limits: ExecutionControllerLimits::default(),
                    },
                    backend.clone(),
                    [23; 32],
                )
                .await
            }
        }
    }

    /// Start the binding's workspace and return its running claim.
    async fn started(
        &self,
        backend: &Arc<DockerBackend>,
        controller: &Arc<ExecutionController>,
    ) -> Result<ExecutionClaim> {
        let identity = controller.identity();
        let pending = claim(&identity, 1, None)?;
        controller.clone().activate(pending.clone()).await?;
        let started = execute(
            &self.domain,
            controller,
            &pending,
            1,
            ExecutionOperationKind::Create,
            start_request(),
        )
        .await?;
        assert_eq!(started, json!("1"));
        let running = claim(&identity, 2, Some(RESOURCE))?;
        controller.clone().activate(running.clone()).await?;
        let _ = backend;
        Ok(running)
    }

    fn volume(&self) -> String {
        self.engine
            .lock()
            .unwrap()
            .volume_name()
            .unwrap_or_default()
    }

    async fn finish(self) -> Result<()> {
        self.sockets.shutdown().await;
        self.server.abort();
        let _ = self.server.await;
        self.domain.shutdown().await;
        Ok(())
    }
}

fn deadline() -> u64 {
    u64::try_from(cellule::asyncrt::wall_ms()).unwrap() + 60_000
}

#[tokio::test(flavor = "multi_thread")]
async fn custody_volume_checkpoint_holds_the_binding_until_release() -> Result<()> {
    let fixture = Fixture::new().await?;
    let result = async {
        let backend = DockerBackend::create(
            fixture.domain.clone(),
            fixture.options.clone(),
            Arc::new(RefuseHistory),
        )
        .await?;
        let controller = fixture.controller(&backend, None).await?;
        let running = fixture.started(&backend, &controller).await?;
        let volume = fixture.volume();
        let inspection = fixture.custody.inspect(volume.clone()).await?;
        assert!(inspection.verified);
        // The start and the namespace fence of the running claim each
        // consumed one lease; one attachment is live.
        assert_eq!((inspection.attachments, inspection.mounts.len()), (2, 1));
        let starts = fixture.engine.lock().unwrap().starts;

        // An attachment the controller did not arm is refused and journaled,
        // whatever Docker or another process presents.
        let refused = driver(
            &fixture.directory.path().join("run/plugin.sock"),
            "/VolumeDriver.Mount",
            json!({"Name": volume, "ID": "unmanaged"}),
        )
        .await?;
        assert!(!refused["Err"].as_str().unwrap_or_default().is_empty());
        assert_eq!(fixture.custody.inspect(volume.clone()).await?.refusals, 1);

        // The checkpoint stops the scaffold, seals and captures.
        let request = DockerVolumeCheckpoint {
            operation: [7; 16],
            durability: "quorum".into(),
            expires_unix_ms: deadline(),
        };
        let status = backend
            .checkpoint_volume(running.clone(), request.clone())
            .await?;
        let CheckpointStatus::Captured { receipt } = status else {
            anyhow::bail!("checkpoint did not capture: {status:?}");
        };
        assert_eq!(receipt.volume, volume);
        assert!(!fixture.engine.lock().unwrap().running);
        // A lost reply reconciles the same operation; other bytes refuse.
        assert_eq!(
            backend
                .checkpoint_volume(running.clone(), request.clone())
                .await?,
            CheckpointStatus::Captured {
                receipt: receipt.clone()
            }
        );
        assert!(backend
            .checkpoint_volume(
                running.clone(),
                DockerVolumeCheckpoint {
                    durability: "s3".into(),
                    ..request.clone()
                },
            )
            .await
            .is_err());
        // Every provider effect of the binding refuses while held, and the
        // scaffold cannot be attached.
        assert!(execute(
            &fixture.domain,
            &controller,
            &running,
            3,
            ExecutionOperationKind::Inspect,
            Request::new(crate::Operation::Running, json!({})),
        )
        .await
        .is_err());
        let blocked = driver(
            &fixture.directory.path().join("run/plugin.sock"),
            "/VolumeDriver.Mount",
            json!({"Name": volume, "ID": "during-checkpoint"}),
        )
        .await?;
        assert!(!blocked["Err"].as_str().unwrap_or_default().is_empty());

        // Release after the cut retains the manifest; a retry returns the
        // same receipt, and the binding serves again.
        let released = backend
            .release_volume(running.clone(), [7; 16], "cut-1".into())
            .await?;
        assert_eq!(released, receipt);
        assert_eq!(
            backend
                .release_volume(running.clone(), [7; 16], "cut-1".into())
                .await?,
            receipt
        );
        assert_eq!(
            execute(
                &fixture.domain,
                &controller,
                &running,
                4,
                ExecutionOperationKind::Inspect,
                Request::new(crate::Operation::Running, json!({})),
            )
            .await?,
            json!(false)
        );

        // A successor starts the scaffold by consuming a fresh lease.
        let identity = controller.identity();
        let successor = claim(&identity, 3, Some(RESOURCE))?;
        controller.clone().activate(successor.clone()).await?;
        {
            let engine = fixture.engine.lock().unwrap();
            assert!(engine.running);
            assert_eq!(engine.starts, starts + 1);
        }
        assert_eq!(
            fixture.custody.inspect(volume.clone()).await?.attachments,
            3
        );

        // Deletion retires the custody instance before Docker forgets it.
        // Docker still finds the name when it removes it, and its removal
        // through the driver withdraws the name from later lookups.
        let deleting = deleting(&identity, 4)?;
        controller.clone().activate(deleting.clone()).await?;
        execute(
            &fixture.domain,
            &controller,
            &deleting,
            5,
            ExecutionOperationKind::Delete,
            Request::new(crate::Operation::Destroy, json!({})),
        )
        .await?;
        assert!(fixture.engine.lock().unwrap().volume.is_none());
        let plugin = fixture.engine.lock().unwrap().plugin.clone();
        let lookup = driver(&plugin, "/VolumeDriver.Get", json!({"Name": volume})).await?;
        assert!(!lookup["Err"].as_str().unwrap_or_default().is_empty());
        assert!(fixture.custody.inspect(volume).await.is_err());
        controller.shutdown().await?;
        backend.shutdown().await
    }
    .await;
    let engine = fixture.engine.clone();
    fixture.finish().await?;
    result?;
    let checked = engine.lock().unwrap().contract.verify("docker-controller");
    checked
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_custody_instance_refuses_after_restart() -> Result<()> {
    let fixture = Fixture::new().await?;
    let result = async {
        let backend = DockerBackend::create(
            fixture.domain.clone(),
            fixture.options.clone(),
            Arc::new(RefuseHistory),
        )
        .await?;
        let controller = fixture.controller(&backend, None).await?;
        let retained = controller.options();
        fixture.started(&backend, &controller).await?;
        let volume = fixture.volume();
        controller.shutdown().await?;
        drop(controller);
        drop(backend);

        // The original instance reopens and verifies.
        let reopened = DockerBackend::open(
            fixture.domain.clone(),
            fixture.options.clone(),
            Arc::new(RefuseHistory),
        )
        .await?;
        let controller = fixture
            .controller(&reopened, Some(retained.clone()))
            .await?;
        let identity = controller.identity();
        controller
            .clone()
            .activate(claim(&identity, 3, Some(RESOURCE))?)
            .await?;
        assert!(fixture.engine.lock().unwrap().running);
        controller.shutdown().await?;
        drop(controller);
        drop(reopened);

        // While the controller is offline, its scaffold is stopped and the
        // same name is deleted and recreated. Name, driver and labels still
        // match; the instance does not.
        let killed = cellule::docker::Docker::new(fixture.directory.path().join("engine.sock"))
            .call_bounded(
                "POST",
                &format!("/containers/{RESOURCE}/kill"),
                None,
                64 * 1024,
            )
            .await?;
        assert!(killed.status.is_success());
        let original = fixture.custody.inspect(volume.clone()).await?.instance;
        fixture
            .custody
            .remove_volume(volume.clone(), original)
            .await?;
        let replacement = fixture
            .custody
            .create_volume(volume.clone(), [9; 16])
            .await?;
        assert_ne!(replacement, original);
        let reopened = DockerBackend::open(
            fixture.domain.clone(),
            fixture.options.clone(),
            Arc::new(RefuseHistory),
        )
        .await?;
        // Reopening reconciles the binding, which now refuses with the typed
        // custody failure; the scaffold is never attached to the replacement.
        let refused = fixture
            .controller(&reopened, Some(retained))
            .await
            .err()
            .context("a replaced custody instance must refuse reopening")?;
        assert!(refused.chain().any(|cause| {
            cause.downcast_ref::<crate::controller::volume::CustodyFailure>()
                == Some(&crate::controller::volume::CustodyFailure::InstanceChanged)
        }));
        assert!(!fixture.engine.lock().unwrap().running);
        assert_eq!(
            fixture.custody.inspect(volume).await?.attachments,
            0,
            "the replacement admitted no attachment"
        );
        reopened.shutdown().await
    }
    .await;
    fixture.finish().await?;
    result
}

#[tokio::test(flavor = "multi_thread")]
async fn a_checkpoint_restores_into_a_fresh_binding_before_its_first_start() -> Result<()> {
    let fixture = Fixture::new().await?;
    let result = async {
        let backend = DockerBackend::create(
            fixture.domain.clone(),
            fixture.options.clone(),
            Arc::new(RefuseHistory),
        )
        .await?;
        let controller = fixture.controller(&backend, None).await?;
        let identity = controller.identity();
        let running = fixture.started(&backend, &controller).await?;
        let source = fixture.volume();
        let original = fixture.custody.inspect(source.clone()).await?.instance;
        let mount = fixture.custody.mountpoint(&original);
        DirectFileSystem.create_dir_all(&mount.join("dir"))?;
        DirectFileSystem.write(&mount.join("dir/file"), b"checkpointed")?;
        let status = backend
            .checkpoint_volume(
                running.clone(),
                DockerVolumeCheckpoint {
                    operation: [7; 16],
                    durability: "quorum".into(),
                    expires_unix_ms: deadline(),
                },
            )
            .await?;
        let CheckpointStatus::Captured { receipt } = status else {
            anyhow::bail!("checkpoint did not capture: {status:?}");
        };
        backend
            .release_volume(running.clone(), [7; 16], "cut-1".into())
            .await?;
        // Writes after the cut belong to a later checkpoint. The source
        // binding is then deleted, as after the loss of its host.
        DirectFileSystem.write(&mount.join("dir/file"), b"after the cut")?;
        let deleting = deleting(&identity, 3)?;
        controller.clone().activate(deleting.clone()).await?;
        execute(
            &fixture.domain,
            &controller,
            &deleting,
            5,
            ExecutionOperationKind::Delete,
            Request::new(crate::Operation::Destroy, json!({})),
        )
        .await?;
        assert!(fixture.custody.inspect(source.clone()).await.is_err());

        // Another cell's fresh binding installs the selected cut before its
        // first start.
        let fresh = claim_for(&identity, "Counter:restored", 1, None)?;
        controller.clone().activate(fresh.clone()).await?;
        let request = DockerVolumeRestore {
            operation: [8; 16],
            manifest: receipt.manifest,
            checkpoint: [7; 16],
            source: receipt.scope.clone(),
            durability: "quorum".into(),
            expires_unix_ms: deadline(),
        };
        let status = backend
            .restore_volume(fresh.clone(), request.clone())
            .await?;
        let RestoreStatus::Installed { receipt: installed } = status else {
            anyhow::bail!("restore did not install: {status:?}");
        };
        // A lost reply reconciles the same installation; other bytes refuse.
        assert_eq!(
            backend
                .restore_volume(fresh.clone(), request.clone())
                .await?,
            RestoreStatus::Installed {
                receipt: installed.clone()
            }
        );
        assert!(backend
            .restore_volume(
                fresh.clone(),
                DockerVolumeRestore {
                    durability: "s3".into(),
                    ..request.clone()
                },
            )
            .await
            .is_err());
        // The binding cannot start, and Docker cannot attach the instance,
        // until the restore is activated.
        let start = serde_json::to_vec(&start_request())?;
        let original = ExecutionOperation::new(
            [9; 16],
            ExecutionOperationKind::Create,
            &start,
            u64::try_from(cellule::asyncrt::wall_ms())? + 4_000,
        )?;
        let refused = backend
            .clone()
            .execute(fresh.clone(), original.clone(), start.clone())
            .await
            .err()
            .context("a start before restore activation must refuse")?;
        assert!(refused.chain().any(|cause| {
            cause.downcast_ref::<ExecutionControllerFailure>()
                == Some(&ExecutionControllerFailure::RecoveryPending)
        }));
        assert!(fixture.engine.lock().unwrap().container.is_none());
        let refused = driver(
            &fixture.directory.path().join("run/plugin.sock"),
            "/VolumeDriver.Mount",
            json!({"Name": installed.volume, "ID": "before-activation"}),
        )
        .await?;
        assert!(!refused["Err"].as_str().unwrap_or_default().is_empty());

        let activated = backend
            .activate_restored_volume(fresh.clone(), [8; 16])
            .await?;
        assert_eq!(activated.instance, installed.instance);
        assert_eq!(
            backend
                .activate_restored_volume(fresh.clone(), [8; 16])
                .await?,
            activated
        );
        // The start, which never entered, now attaches the restored
        // instance, which holds the bytes of the selected cut.
        let outcome = controller.execute(fresh.clone(), original, start).await?;
        assert!(matches!(outcome, ExecutionOutcome::Completed(_)));
        let restored = fixture.volume();
        assert_eq!(restored, installed.volume);
        assert_ne!(restored, source);
        let inspection = fixture.custody.inspect(restored).await?;
        assert_eq!(inspection.instance, installed.instance);
        assert_eq!(inspection.mounts.len(), 1);
        assert!(fixture.engine.lock().unwrap().running);
        assert_eq!(
            DirectFileSystem.read(
                &fixture
                    .custody
                    .mountpoint(&installed.instance)
                    .join("dir/file")
            )?,
            b"checkpointed"
        );

        // A restore that is never activated is discarded whole, and its
        // original operation refuses forever.
        let other = claim_for(&identity, "Counter:abandoned", 1, None)?;
        controller.clone().activate(other.clone()).await?;
        let abandoned = DockerVolumeRestore {
            operation: [11; 16],
            ..request
        };
        let status = backend
            .restore_volume(other.clone(), abandoned.clone())
            .await?;
        let RestoreStatus::Installed { receipt: discarded } = status else {
            anyhow::bail!("second restore did not install: {status:?}");
        };
        backend
            .abandon_volume_restore(other.clone(), [11; 16])
            .await?;
        assert!(fixture.custody.inspect(discarded.volume).await.is_err());
        let replay = backend
            .restore_volume(other, abandoned)
            .await
            .err()
            .context("an abandoned restore must refuse its original operation")?;
        assert!(replay.chain().any(|cause| {
            cause.downcast_ref::<CustodyFailure>() == Some(&CustodyFailure::Abandoned)
        }));
        controller.shutdown().await?;
        backend.shutdown().await
    }
    .await;
    fixture.finish().await?;
    result
}

/// Exercise the same inventory requests against an explicitly selected Docker
/// or Podman socket. Never forward a mutation or a caller-provided selector.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn engine_inventory_contract() -> Result<()> {
    let fixture = Fixture::new().await?;
    let result = fixture
        .domain
        .run(async {
            let engine = Engine::new(&fixture.options)?;
            ensure!(engine.resources(None).await?.is_empty());
            ensure!(engine.volumes().await?.is_empty());
            let reads = {
                let peer = fixture.engine.lock().unwrap();
                peer.contract.verify("engine-inventory")?;
                peer.inventory_reads.clone()
            };
            ensure!(reads.len() == 2);
            for read in &reads {
                let (path, query) = read.split_once('?').context("unfiltered inventory")?;
                ensure!(matches!(path, "/containers/json" | "/volumes"));
                let filters = url::form_urlencoded::parse(query.as_bytes())
                    .filter(|(key, _)| key == "filters")
                    .map(|(_, value)| serde_json::from_str::<Value>(&value))
                    .collect::<serde_json::Result<Vec<_>>>()?;
                ensure!(filters == [json!({"label":[format!("{}={OWNER}", engine::OWNER)]})]);
            }
            if let Some(socket) = std::env::var_os("CELLULE_PROVIDER_ENGINE_SOCKET") {
                let docker = cellule::docker::Docker::new(socket);
                for read in &reads {
                    let response = cellule::asyncrt::timeout(
                        std::time::Duration::from_secs(10),
                        docker.call_bounded("GET", read, None, 1024 * 1024),
                    )
                    .await??;
                    ensure!(
                        response.status.is_success(),
                        "inventory request refused: {}",
                        response.status
                    );
                    let value: Value = serde_json::from_slice(&response.body)?;
                    if read.starts_with("/containers/") {
                        ensure!(
                            value.as_array().is_some_and(Vec::is_empty),
                            "expected empty owner inventory"
                        );
                    } else {
                        ensure!(
                            value.get("Volumes").is_some()
                                && (value["Volumes"].is_null()
                                    || value["Volumes"].as_array().is_some_and(Vec::is_empty)),
                            "expected empty volume inventory"
                        );
                    }
                }
            }
            Ok::<_, anyhow::Error>(())
        })
        .await;
    fixture.finish().await?;
    result?
}
