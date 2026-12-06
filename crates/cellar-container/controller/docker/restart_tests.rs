// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::*;
use cellar::asyncrt::TaskHandle;
use cellar::sdk::consensus::{CellId, ClusterId, IncarnationId, NamespaceId};
use http_body_util::Full;
use hyper::{body::Bytes, Request as HttpRequest, Response};
use serde_json::{json, Value};
use std::{convert::Infallible, path::Path};
use tokio::net::UnixListener;

const RESOURCE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const OWNER: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const IMAGE: &str = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const REQUEST: &str = "ffffffffffffffffffffffffffffffff";

#[derive(Default)]
struct FakeEngine {
    labels: Value,
    volume: String,
    resource: bool,
    has_volume: bool,
    running: bool,
    starts: u32,
    kills: u32,
}

impl FakeEngine {
    fn allocate(&mut self, claim: &ExecutionClaim) {
        let key = journal::key(claim);
        self.volume = format!("cellar-{OWNER}-{key}-{REQUEST}");
        self.labels = json!({
            (engine::OWNER): OWNER,
            (engine::KEY): key,
            (engine::GENERATION): "1",
            (engine::REQUEST): REQUEST,
            "cellar.execution.volume": self.volume,
        });
        self.resource = true;
        self.has_volume = true;
    }

    fn answer(&mut self, method: &str, path: &str) -> (u16, Value) {
        match (method, path) {
            ("GET", "/info") => (
                200,
                json!({
                    "ID": "fixture-engine", "OSType": "linux", "MemoryLimit": true,
                    "SwapLimit": true, "CpuCfsQuota": true, "PidsLimit": true,
                }),
            ),
            ("GET", "/containers/json") if self.resource => {
                (200, json!([{"Id": RESOURCE, "Labels": self.labels}]))
            }
            ("GET", "/containers/json") => (200, json!([])),
            ("GET", "/volumes") => (200, json!({"Volumes": []})),
            ("GET", path) if path == format!("/images/{IMAGE}/json") => (200, json!({"Id": IMAGE})),
            ("GET", path) if path == format!("/containers/{RESOURCE}/json") && self.resource => (
                200,
                json!({
                    "Id": RESOURCE,
                    "Config": {"Labels": self.labels, "Image": IMAGE, "Entrypoint": ["/bin/sleep"],
                        "Cmd": ["2147483647"], "Env": ["PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"]},
                    "HostConfig": {"RestartPolicy": {"Name": "no"}, "ReadonlyRootfs": true, "Privileged": false,
                        "CapDrop": ["ALL"], "NetworkMode": "none"},
                    "Mounts": [{"Type": "volume", "Name": self.volume, "Destination": "/workspace"}],
                    "State": {"Running": self.running, "Pid": if self.running { 100 + self.starts } else { 0 }},
                }),
            ),
            ("GET", path) if path == format!("/volumes/{}", self.volume) && self.has_volume => (
                200,
                json!({"Name": self.volume, "Driver": "local", "Labels": self.labels}),
            ),
            ("POST", path) if path == format!("/containers/{RESOURCE}/start") && self.resource => {
                self.running = true;
                self.starts += 1;
                (200, Value::Null)
            }
            ("POST", path) if path == format!("/containers/{RESOURCE}/kill") && self.running => {
                self.running = false;
                self.kills += 1;
                (200, Value::Null)
            }
            ("POST", path) if path == format!("/containers/{RESOURCE}/wait") && !self.running => {
                (200, json!({"StatusCode": 137}))
            }
            ("DELETE", path) if path == format!("/containers/{RESOURCE}") && !self.running => {
                self.resource = false;
                (200, Value::Null)
            }
            ("DELETE", path) if path == format!("/volumes/{}", self.volume) && !self.resource => {
                self.has_volume = false;
                (200, Value::Null)
            }
            _ => (404, json!({"message": "no matching fake Engine resource"})),
        }
    }
}

fn serve(
    domain: &ExecutionDomain,
    socket: &Path,
    engine: Arc<Mutex<FakeEngine>>,
) -> Result<TaskHandle<()>> {
    let listener = UnixListener::bind(socket)?;
    let task = domain.spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let handler = hyper::service::service_fn(|request: HttpRequest<_>| {
                let engine = engine.clone();
                async move {
                    let (status, body) = engine
                        .lock()
                        .unwrap()
                        .answer(request.method().as_str(), request.uri().path());
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(status)
                            .body(Full::new(Bytes::from(body.to_string())))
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
        Box::pin(async { anyhow::bail!("restart fixture has no infrastructure fence") })
    }
}

fn claim(
    identity: &BackendIdentity,
    sequence: u64,
    resource: Option<&str>,
) -> Result<ExecutionClaim> {
    let history = CellHistory {
        cluster: ClusterId::new([1; 16])?,
        namespace: NamespaceId::new([2; 16])?,
        cell: CellId::new("Counter:restart")?,
        incarnation: IncarnationId::new([3; 16])?,
    };
    let mut key = Sha256::new();
    key.update(b"cellar-provider-execution-resource-1");
    key.update(
        cellar::application::consensus::verification::cell_groups::cell_image_history_digest(
            &history,
        ),
    );
    key.update((identity.binding.len() as u16).to_be_bytes());
    key.update(identity.binding.as_bytes());
    let key: [u8; 32] = key.finalize().into();
    let deleted = sequence == 5;
    Ok(serde_json::from_value(json!({
        "format":1, "cluster":history.cluster.bytes(), "namespace":history.namespace.bytes(),
        "cell":history.cell.as_str(), "incarnation":history.incarnation.bytes(),
        "binding":identity.binding, "key":key, "sequence":sequence,
        "owner":hex(&[u8::try_from(sequence)?;32]),
        "checkpoint":{
            "revision":if deleted {3} else if resource.is_some() {2} else {1}, "activation_epoch":1,
            "record": {
                "provider":identity.provider, "configuration_digest":identity.configuration_digest,
                "parameters_digest":"e".repeat(64), "generation":1, "request_id":REQUEST,
                "resource_id":resource, "intent":if deleted {"deleted"} else {"running"},
                "observation":if resource.is_none() || deleted {"pending"} else {"confirmed"},
            },
        },
    }))?)
}

async fn execute(
    domain: &ExecutionDomain,
    controller: &Arc<ExecutionController>,
    claim: &ExecutionClaim,
    kind: ExecutionOperationKind,
    method: crate::Operation,
) -> Result<Value> {
    let bytes = serde_json::to_vec(&Request::new(method, json!({})))?;
    let expires = domain.run(async { cellar::asyncrt::wall_ms() }).await? + 5000;
    let operation = ExecutionOperation::new(
        [u8::try_from(claim.sequence())?; 16],
        kind,
        &bytes,
        u64::try_from(expires)?,
    )?;
    let ExecutionOutcome::Completed(reply) =
        controller.execute(claim.clone(), operation, bytes).await?
    else {
        anyhow::bail!("fake Engine operation did not complete");
    };
    Ok(serde_json::from_slice::<Reply>(&reply)?.value)
}

#[tokio::test]
async fn reopening_keeps_scaffold_stopped_until_a_fresh_activation() -> Result<()> {
    let directory = tempfile::Builder::new()
        .prefix("cellar-engine-restore-")
        .tempdir_in("/tmp")?;
    let engine = Arc::new(Mutex::new(FakeEngine::default()));
    let socket = directory.path().join("engine.sock");
    let domain = Arc::new(ExecutionDomain::new(tokio::runtime::Handle::current()));
    let server = serve(&domain, &socket, engine.clone())?;
    let result = async {
        let options = DockerOptions {
            custody: None,
            directory: directory.path().join("backend"),
            socket,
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
        };
        let backend =
            DockerBackend::create(domain.clone(), options.clone(), Arc::new(RefuseHistory)).await?;
        let controller = ExecutionController::create(
            domain.clone(),
            ExecutionControllerOptions {
                directory: directory.path().join("controller"),
                controller_id: [0; 16],
                backend: backend.identity(),
                limits: ExecutionControllerLimits::default(),
            },
            backend.clone(),
            [23; 32],
        )
        .await?;
        let retained = controller.options();
        let identity = controller.identity();
        controller
            .clone()
            .activate(claim(&identity, 1, None)?)
            .await?;
        let running = claim(&identity, 2, Some(RESOURCE))?;
        engine.lock().unwrap().allocate(&running);
        controller.clone().activate(running).await?;
        let transferred = claim(&identity, 3, Some(RESOURCE))?;
        controller.clone().activate(transferred.clone()).await?;
        {
            let state = engine.lock().unwrap();
            assert_eq!((state.running, state.starts, state.kills), (true, 1, 0));
        }

        controller.shutdown().await?;
        drop(controller);
        drop(backend);
        let reopened =
            DockerBackend::open(domain.clone(), options.clone(), Arc::new(RefuseHistory)).await?;
        let controller =
            ExecutionController::open(domain.clone(), retained.clone(), reopened.clone()).await?;
        {
            let state = engine.lock().unwrap();
            assert_eq!((state.running, state.starts, state.kills), (false, 1, 1));
        }
        // Public reconciliation repeats the exact activation before Inspect.
        controller.clone().activate(transferred.clone()).await?;
        assert_eq!(
            execute(
                &domain,
                &controller,
                &transferred,
                ExecutionOperationKind::Inspect,
                crate::Operation::Running
            )
            .await?,
            json!(false)
        );

        let retaken = claim(&identity, 4, Some(RESOURCE))?;
        controller.clone().activate(retaken).await?;
        {
            let state = engine.lock().unwrap();
            assert_eq!((state.running, state.starts, state.kills), (true, 2, 1));
        }

        controller.shutdown().await?;
        drop(controller);
        drop(reopened);
        let reopened =
            DockerBackend::open(domain.clone(), options, Arc::new(RefuseHistory)).await?;
        let controller =
            ExecutionController::open(domain.clone(), retained, reopened.clone()).await?;
        let deleting = claim(&identity, 5, Some(RESOURCE))?;
        controller.clone().activate(deleting.clone()).await?;
        assert_eq!(
            execute(
                &domain,
                &controller,
                &deleting,
                ExecutionOperationKind::Delete,
                crate::Operation::Destroy
            )
            .await?,
            Value::Null
        );
        {
            let state = engine.lock().unwrap();
            assert_eq!(
                (state.resource, state.has_volume, state.starts, state.kills),
                (false, false, 2, 2)
            );
        }
        controller.shutdown().await?;
        reopened.shutdown().await
    }
    .await;
    server.abort();
    let _ = server.await;
    domain.shutdown().await;
    result
}
