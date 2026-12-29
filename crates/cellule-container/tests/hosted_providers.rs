// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Original native invocations, durable restart and actual image-local helper
//! commands against the hosted provider protocols.
#![allow(clippy::disallowed_methods)]
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellule::sdk::*;
use cellule_container::{
    cloudflare, daytona, modal, runloop, Adapter, Limits, Operation, Ownership, Validation,
};
use http_body_util::{BodyExt, Full};
use hyper::{
    body::{Bytes, Incoming},
    Request, Response,
};
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use std::{
    convert::Infallible,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{net::TcpListener, process::Command, task::JoinSet};

#[path = "../../cellule-javascript/tests/support/native.rs"]
mod native;
#[path = "../../../tools/qualification/provider_contract.rs"]
mod provider_contract;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Vendor {
    Cloudflare,
    Daytona,
    Modal,
    Runloop,
}

impl Vendor {
    fn gateway(self) -> bool {
        matches!(self, Self::Cloudflare | Self::Modal)
    }
}

#[derive(Default)]
struct Remote {
    record: Option<Value>,
    creates: usize,
    deletes: usize,
    execs: usize,
    lost_create: bool,
    lost_delete: bool,
    hidden: bool,
    mismatch: bool,
}

struct Peer {
    contract: Mutex<provider_contract::Contract>,
    vendor: Vendor,
    state: Mutex<Remote>,
    toolbox: String,
    python: String,
}

type Reply = Response<Full<Bytes>>;

fn response(status: u16, body: impl Into<Bytes>) -> Reply {
    Response::builder()
        .status(status)
        .body(Full::new(body.into()))
        .unwrap()
}

impl Peer {
    async fn serve(
        self: &Arc<Self>,
        listener: TcpListener,
        stop: tokio::sync::oneshot::Receiver<()>,
    ) -> Result<()> {
        let mut stop = stop;
        let mut tasks = JoinSet::new();
        loop {
            cellule::asyncrt::select! {
                _ = &mut stop => break,
                accepted = listener.accept() => {
                    let (conn, _) = accepted?;
                    let peer = self.clone();
                    tasks.spawn(async move {
                        let service = hyper::service::service_fn(|req| async {
                            Ok::<_, Infallible>(match peer.handle(req).await {
                                Ok(value) => value,
                                Err(error) => response(500, error.to_string()),
                            })
                        });
                        let _ = hyper::server::conn::http1::Builder::new()
                            .serve_connection(TokioIo::new(conn), service).await;
                    });
                }
            }
        }
        tasks.shutdown().await;
        Ok(())
    }

    async fn handle(&self, request: Request<Incoming>) -> Result<Reply> {
        ensure!(request.headers().get("authorization").unwrap() == "Bearer test-key");
        let method = request.method().clone();
        let uri = request.uri().clone();
        let path = uri.path();
        let segments = path.trim_start_matches('/').split('/').collect::<Vec<_>>();
        let proof = request
            .headers()
            .get("x-cellule-proof")
            .map(|value| value.to_str().unwrap().to_owned());
        if self.vendor.gateway() {
            ensure!(request.headers()["x-cellule-profile"] == "test-image");
        }
        let exact_id = request
            .headers()
            .get("x-cellule-resource")
            .map(|value| value.to_str().unwrap().to_owned());
        let headers = request.headers().clone();
        let body = request.into_body().collect().await?.to_bytes();
        let input: Value = if body.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&body)?
        };
        self.contract.lock().unwrap().observe(
            method.as_str(),
            path,
            uri.query().unwrap_or_default(),
            &headers,
            &input,
        );
        if let ["v1", "sandboxes", id, action @ ..] = segments.as_slice() {
            if matches!(action, ["ports", "8080", "wait"] | ["snapshots"]) {
                ensure!(self.vendor == Vendor::Cloudflare && method == "POST");
                let state = self.state.lock().unwrap();
                let record = state.record.as_ref().context("no sandbox")?;
                ensure!(record["id"] == *id && record["proof"].as_str() == proof.as_deref());
                if action == ["snapshots"] {
                    ensure!(input["name"] == "qualification");
                    return Ok(response(
                        201,
                        json!({"name":input["name"],"size":42,"id":"snapshot-1"}).to_string(),
                    ));
                }
                ensure!(input["wait_ms"].is_u64());
                return Ok(response(200, json!({"ready":true}).to_string()));
            }
        }
        if path == "/v1/network-policies/np_test" {
            ensure!(self.vendor == Vendor::Runloop && method == "GET");
            let mismatch = self.state.lock().unwrap().mismatch;
            return Ok(response(200, json!({"id":"np_test", "egress":{
                "allow_all":mismatch, "allow_agent_gateway":false,"allow_devbox_to_devbox":false,
                "allow_mcp_gateway":false,"allow_runloop_mirrors":false,"allowed_cidrs":[],"allowed_hostnames":[]
            }}).to_string()));
        }
        if path == "/v1/devboxes" && method == "GET" {
            ensure!(self.vendor == Vendor::Runloop);
            let query = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                .collect::<std::collections::BTreeMap<_, _>>();
            ensure!(query.get("limit").is_some_and(|value| value == "16"));
            if !query.contains_key("starting_after") {
                return Ok(response(
                    200,
                    json!({"devboxes":[{"id":"db_other"}],"has_more":true}).to_string(),
                ));
            }
            ensure!(query["starting_after"] == "db_other");
            let state = self.state.lock().unwrap();
            let devboxes = state
                .record
                .as_ref()
                .filter(|_| !state.hidden)
                .into_iter()
                .cloned()
                .collect::<Vec<_>>();
            return Ok(response(
                200,
                json!({"devboxes":devboxes,"has_more":false}).to_string(),
            ));
        }
        let (create, id, exec, read) = match segments.as_slice() {
            ["v1", "devboxes"] => (true, "", false, false),
            ["v1", "devboxes", id, "execute_sync"] => (false, *id, true, false),
            ["v1", "devboxes", id, "shutdown"] => (false, *id, false, false),
            ["v1", "devboxes", id] => (false, *id, false, false),
            ["v1", "sandboxes", id, "exec"] => (false, *id, true, false),
            ["v1", "sandboxes", id] => (method == "POST", *id, false, false),
            ["sandbox"] => (true, "", false, false),
            ["sandbox", id] => (false, *id, false, false),
            ["toolbox", id, "process", "execute"] => (false, *id, true, false),
            ["toolbox", id, "files", "download"] => (false, *id, false, true),
            _ => anyhow::bail!("unexpected provider route {path}"),
        };
        if exec || read {
            {
                let mut state = self.state.lock().unwrap();
                let record = state.record.as_ref().context("no sandbox")?;
                if self.vendor == Vendor::Modal {
                    ensure!(record["name"] == id && record["id"].as_str() == exact_id.as_deref());
                } else {
                    ensure!(record["id"] == id);
                }
                if self.vendor.gateway() {
                    ensure!(record["proof"].as_str() == proof.as_deref());
                }
                state.execs += 1;
            }
            if read {
                let raw = uri.query().context("no file path")?;
                let (_, file) = url::form_urlencoded::parse(raw.as_bytes()).next().unwrap();
                return Ok(response(200, tokio::fs::read(file.as_ref()).await?));
            }
            if matches!(self.vendor, Vendor::Daytona | Vendor::Runloop) {
                let output = Command::new("/bin/sh")
                    .arg("-c")
                    .arg(input["command"].as_str().unwrap())
                    .output()
                    .await?;
                if self.vendor == Vendor::Runloop {
                    return Ok(response(200, json!({
                        "devbox_id":id,"exit_status":output.status.code(),
                        "stdout":String::from_utf8(output.stdout)?,"stderr":String::from_utf8(output.stderr)?
                    }).to_string()));
                }
                return Ok(response(
                    200,
                    json!({
                        "exitCode":output.status.code(),"result":String::from_utf8(output.stdout)?
                    })
                    .to_string(),
                ));
            }
            let cmd = input["cmd"].as_array().unwrap();
            let mut child = Command::new(cmd[0].as_str().unwrap());
            child.args(cmd[1..].iter().map(|arg| arg.as_str().unwrap()));
            child
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped());
            let mut child = child.spawn()?;
            if let Some(stdin) = input["stdin"].as_str() {
                use tokio::io::AsyncWriteExt;
                child
                    .stdin
                    .take()
                    .unwrap()
                    .write_all(&STANDARD.decode(stdin)?)
                    .await?;
            }
            let output = child.wait_with_output().await?;
            if output.stdout.len() + output.stderr.len()
                > input["max_bytes"].as_u64().unwrap() as usize
            {
                return Ok(response(502, "bounded output exceeded"));
            }
            return Ok(response(
                200,
                json!({"exit_code":output.status.code(),
                "stdout":STANDARD.encode(output.stdout),"stderr":STANDARD.encode(output.stderr)})
                .to_string(),
            ));
        }

        let mut state = self.state.lock().unwrap();
        if create {
            ensure!(state
                .record
                .as_ref()
                .is_none_or(|record| record["state"] == "destroyed"));
            state.creates += 1;
            let record = match self.vendor {
                Vendor::Cloudflare => {
                    ensure!(input["internet"] == false && input["lifetime_ms"] == 300_000);
                    json!({"id":id,"proof":proof,"profile":"test-image","state":"pending"})
                }
                Vendor::Modal => {
                    ensure!(input["internet"] == false && input["lifetime_seconds"] == 300);
                    json!({"id":format!("sb-{}",state.creates),"name":id,"proof":proof,
                        "profile":"test-image","state":"pending"})
                }
                Vendor::Daytona => {
                    ensure!(
                        input["networkBlockAll"] == true
                            && input["public"] == false
                            && input["ttlMinutes"] == 5
                    );
                    json!({"id":format!("sandbox-{}",state.creates),"name":input["name"],
                        "organizationId":"test-org","labels":input["labels"],"state":"creating",
                        "sandboxClass":"linux-vm","public":false,"toolboxProxyUrl":self.toolbox,
                        "networkBlockAll":true,"autoDestroyAt":"2026-12-02T18:05:00Z"})
                }
                Vendor::Runloop => {
                    ensure!(
                        input["entrypoint"] == "exec /bin/sleep 300"
                            && input["launch_parameters"]["network_policy_id"] == "np_test"
                            && input["launch_parameters"]["keep_alive_time_seconds"] == 300
                    );
                    json!({"id":format!("db_{}",state.creates),"name":input["name"],
                        "blueprint_id":input["blueprint_id"],"metadata":input["metadata"],
                        "launch_parameters":input["launch_parameters"],"status":"running"})
                }
            };
            state.record = Some(record.clone());
            if std::mem::take(&mut state.lost_create) {
                return Ok(response(503, "create acknowledgement lost"));
            }
            return Ok(response(
                if self.vendor.gateway() { 201 } else { 200 },
                record.to_string(),
            ));
        }
        if state.hidden || state.record.is_none() {
            return Ok(response(404, r#"{"error":"unknown_sandbox"}"#));
        }
        let mut record = state.record.clone().unwrap();
        if self.vendor == Vendor::Modal {
            ensure!(record["name"] == id);
            ensure!(exact_id
                .as_deref()
                .is_none_or(|known| record["id"] == known));
        } else {
            ensure!(record["id"] == id || (method == "GET" && record["name"] == id));
        }
        if self.vendor.gateway() {
            ensure!(record["proof"].as_str() == proof.as_deref());
        }
        if method == "DELETE" || path.ends_with("/shutdown") {
            if self.vendor == Vendor::Modal {
                ensure!(record["id"].as_str() == exact_id.as_deref());
            } else {
                ensure!(record["id"] == id);
            }
            state.deletes += 1;
            if self.vendor.gateway() {
                record["state"] = json!("destroyed");
                state.record = Some(record);
            } else {
                state.record = None;
            }
            return Ok(if std::mem::take(&mut state.lost_delete) {
                response(503, "delete acknowledgement lost")
            } else {
                response(204, "")
            });
        }
        match self.vendor {
            Vendor::Cloudflare | Vendor::Modal => {
                if record["state"] != "destroyed" {
                    record["state"] = json!("running");
                }
                if state.mismatch {
                    record["proof"] = json!("wrong");
                }
            }
            Vendor::Daytona => {
                record["state"] = json!("started");
                if state.mismatch {
                    record["toolboxProxyUrl"] = json!("https://unconfigured.invalid/toolbox");
                }
            }
            Vendor::Runloop => {}
        }
        Ok(response(200, record.to_string()))
    }
}

struct Root {
    adapter: Adapter,
    path: PathBuf,
    python: String,
}

impl Cell for Root {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let session = self.adapter.session();
            let limits = Limits {
                max_body_bytes: 65_536,
            };
            let path = self.path.to_str().unwrap();
            let parent = self.path.parent().unwrap().to_str().unwrap();
            let run = |operation, input| session.execute(&context, operation, input, &limits);
            let value = match request.url.rsplit('/').next().unwrap() {
                "refuse" => {
                    for (op, input) in [
                        (Operation::Start, json!({"options":{"enable_internet":true}})),
                        (Operation::Connect, json!({"port":8080})),
                    ] {
                        ensure!(run(op, input).await.unwrap_err().is::<Validation>());
                    }
                    json!(true)
                }
                "port" => run(Operation::WaitPort, json!({"port":8080,"timeout_ms":5000})).await?,
                "snapshot" => run(Operation::Snapshot, json!({"name":"qualification"})).await?,
                "start" => run(Operation::Start, json!({"options":{}})).await?,
                "reconcile" => run(Operation::Reconcile, json!({})).await?,
                "destroy" => run(Operation::Destroy, json!({})).await?,
                "running" => run(Operation::Running, json!({})).await?,
                "file" => {
                    run(Operation::WriteFile, json!({"path":path,"data":"AP8q","mode":384})).await?;
                    let stat = run(Operation::StatFile, json!({"path":path})).await?;
                    ensure!(stat["mode"] == 384 && stat["size"] == 3 && stat["kind"] == "file");
                    ensure!(run(Operation::ListFiles, json!({"path":parent,"max_bytes":1024,"max_entries":10})).await?
                        == json!([stat]));
                    ensure!(run(Operation::ReadFile, json!({"path":path,"max_bytes":2})).await.is_err());
                    json!(true)
                }
                "read" => run(Operation::ReadFile, json!({"path":path,"max_bytes":3})).await?,
                "command" => run(Operation::ExecOutput, json!({"options":{"cmd":[self.python,"-I","-c",
                    "import os, sys; sys.stdout.buffer.write(b'\\x00\\xff'); sys.stderr.write(sys.argv[1]); sys.exit(7)",
                    "a'\";\n$HOME"]},"max_bytes":64})).await?,
                "too-small" => run(Operation::ExecOutput, json!({"options":{"cmd":[self.python,"-I","-c",
                    "print('overflow')"]},"max_bytes":2})).await?,
                _ => anyhow::bail!("unknown test route"),
            };
            Ok(Output::Http(
                http::Response::from_json(&value)?.into_http(&context)?,
            ))
        })
    }
}

struct App(Arc<Root>);

impl Application for App {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let response = context
                .namespace("COUNTERS")?
                .get_by_name("alice")
                .fetch(&context, request)
                .await?;
            Ok(Output::Http(response))
        })
    }

    fn supports_cell(&self, class: &str) -> bool {
        class == "Counter"
    }

    fn create_cell(&self, _: Context, _: &CellIdentity) -> Result<Arc<dyn Cell>> {
        Ok(self.0.clone())
    }
}

async fn exercise(vendor: Vendor) -> Result<()> {
    let db = tempfile::tempdir()?;
    let files = tempfile::tempdir()?;
    let python = Command::new("python3")
        .args(["-c", "import sys; print(sys.executable)"])
        .output()
        .await?;
    ensure!(
        python.status.success(),
        "python3 required for image-local helper peer"
    );
    let python = String::from_utf8(python.stdout)?.trim().to_owned();
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}/", listener.local_addr()?);
    let peer = Arc::new(Peer {
        contract: Mutex::default(),
        vendor,
        state: Mutex::new(Remote::default()),
        toolbox: format!("{base}toolbox/"),
        python: python.clone(),
    });
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let service = tokio::spawn({
        let peer = peer.clone();
        async move { peer.serve(listener, stopped).await }
    });
    let ownership = Ownership::LocalChecksAndExpiry;
    let provider: Arc<dyn cellule_container::Provider> = match vendor {
        Vendor::Cloudflare => Arc::new(cloudflare::Cloudflare::new(
            cloudflare::Config::new(&base, "test", "test-key", "test-image", ownership)?
                .helper_python(&peer.python)?,
        )),
        Vendor::Daytona => Arc::new(daytona::Daytona::new(
            daytona::Config::new("test-org", "test", "test-key", "test-snapshot", ownership)?
                .endpoints(&base, &peer.toolbox)?
                .helper_python(&peer.python)?,
        )),
        Vendor::Modal => Arc::new(modal::Modal::new(
            modal::Config::new(&base, "test", "test-key", "test-image", ownership)?
                .helper_python(&peer.python)?,
        )),
        Vendor::Runloop => Arc::new(runloop::Runloop::new(
            runloop::Config::new("test", "test-key", "bp_test", "np_test", ownership)?
                .api_endpoint(&base)?
                .helper_python(&peer.python)?,
        )),
    };
    let adapter = Adapter::new(provider);
    let caps = adapter.capabilities(&Limits {
        max_body_bytes: 65_536,
    });
    // Only the Cloudflare gateway carries interactive processes, terminals,
    // ports and snapshots; the other hosted backends keep the bounded set.
    let interactive = vendor == Vendor::Cloudflare;
    ensure!(caps.fencing == cellule_container::Fencing::LocalChecksAndExpiry);
    ensure!(caps.exec_pty == interactive);
    ensure!(caps.max_resources == Some(if interactive { 32 } else { 0 }));
    ensure!(caps
        .operations
        .contains(&"container.exec_output".to_string()));
    for operation in [
        "container.exec",
        "container.port.fetch_stream",
        "container.snapshot",
    ] {
        ensure!(caps.operations.contains(&operation.to_string()) == interactive);
    }
    ensure!(!caps
        .operations
        .contains(&"container.port.connect".to_string()));
    let root = Arc::new(Root {
        adapter,
        path: files.path().join("a'é ?.bin"),
        python,
    });
    let http = reqwest::Client::new();
    let (node, address) =
        native::start_configured(db.path(), Arc::new(App(root.clone())), |config, _, _| {
            config.runtime.handler_budget = Duration::from_secs(10);
        })
        .await?;
    let result = async {
        ensure!(call(&http, &address, "refuse").await? == true);
        ensure!(peer.state.lock().unwrap().creates == 0);
        peer.state.lock().unwrap().lost_create = true;
        ensure!(call(&http, &address, "start").await.is_err());
        peer.state.lock().unwrap().hidden = true;
        ensure!(call(&http, &address, "reconcile").await.is_err());
        ensure!(call(&http, &address, "start").await.is_err());
        ensure!(peer.state.lock().unwrap().creates == 1);
        Ok::<_, anyhow::Error>(())
    }
    .await;
    node.shutdown(ShutdownMode::Preserve).await?;
    result?;

    let (node, address) =
        native::start_configured(db.path(), Arc::new(App(root)), |config, _, _| {
            config.runtime.handler_budget = Duration::from_secs(10);
        })
        .await?;
    let result = async {
        peer.state.lock().unwrap().hidden = false;
        ensure!(
            call(&http, &address, "reconcile").await?
                == json!({"state":"running","generation":"1"})
        );
        peer.state.lock().unwrap().mismatch = true;
        ensure!(call(&http, &address, "read").await.is_err());
        ensure!(peer.state.lock().unwrap().execs == 0);
        peer.state.lock().unwrap().mismatch = false;
        ensure!(call(&http, &address, "file").await? == true);
        ensure!(call(&http, &address, "read").await? == "AP8q");
        ensure!(
            call(&http, &address, "command").await?
                == json!({
                    "exit_code":7,"stdout":"AP8=", "stderr":STANDARD.encode("a'\";\n$HOME")
                })
        );
        ensure!(call(&http, &address, "too-small").await.is_err());
        if interactive {
            call(&http, &address, "port").await?;
            ensure!(
                call(&http, &address, "snapshot").await?
                    == json!({"id":"snapshot-1","size":42,"name":"qualification"})
            );
        }
        peer.state.lock().unwrap().lost_delete = true;
        ensure!(call(&http, &address, "destroy").await.is_err());
        ensure!(
            call(&http, &address, "reconcile").await?
                == json!({"state":"deleted","generation":"1"})
        );
        ensure!(peer.state.lock().unwrap().deletes == 1);
        ensure!(call(&http, &address, "start").await? == "2");
        ensure!(call(&http, &address, "running").await? == true);
        ensure!(call(&http, &address, "destroy").await?.is_null());
        Ok::<_, anyhow::Error>(())
    }
    .await;
    node.shutdown(ShutdownMode::Preserve).await?;
    let _ = stop.send(());
    service.await??;
    result?;
    let profile = match vendor {
        Vendor::Cloudflare => "cloudflare",
        Vendor::Modal => "modal",
        Vendor::Runloop => "runloop",
        Vendor::Daytona => "daytona",
    };
    let checked = peer.contract.lock().unwrap().verify(profile);
    checked
}

async fn call(client: &reqwest::Client, address: &str, route: &str) -> Result<Value> {
    let reply = client.get(format!("{address}/{route}")).send().await?;
    let status = reply.status();
    let body = reply.text().await?;
    ensure!(status.is_success(), "{route}: {status} {body}");
    Ok(serde_json::from_str(&body)?)
}

#[tokio::test(flavor = "multi_thread")]
async fn cloudflare_binding_recovery_and_bounded_io() -> Result<()> {
    exercise(Vendor::Cloudflare).await
}

#[tokio::test(flavor = "multi_thread")]
async fn daytona_binding_recovery_and_bounded_io() -> Result<()> {
    exercise(Vendor::Daytona).await
}

#[tokio::test(flavor = "multi_thread")]
async fn modal_binding_recovery_and_bounded_io() -> Result<()> {
    exercise(Vendor::Modal).await
}

#[tokio::test(flavor = "multi_thread")]
async fn runloop_binding_recovery_and_bounded_io() -> Result<()> {
    exercise(Vendor::Runloop).await
}

#[test]
fn provider_contract_redacts_values_and_detects_policy_drift() -> Result<()> {
    let capture = |id: &str, token: &str, internet: bool| {
        let mut contract = provider_contract::Contract::default();
        let mut headers = hyper::HeaderMap::new();
        headers.insert("authorization", token.parse().unwrap());
        headers.insert("x-cellule-proof", token.parse().unwrap());
        let body = json!({
            "internet":internet, "cmd":["sh",token], "envVars":{(token):token},
            "tags":{(token):token}, "environment_variables":{(token):token}
        });
        for _ in 0..2 {
            contract.observe(
                "POST",
                &format!("/v1/sandboxes/{id}/exec"),
                &format!("cursor={token}"),
                &headers,
                &body,
            );
        }
        contract.canonical()
    };
    let observed = capture("private-id", "secret-sentinel", false);
    ensure!(!observed.contains("private-id") && !observed.contains("secret-sentinel"));
    ensure!(observed.lines().count() == 1);
    ensure!(observed == capture("different", "another", false));
    ensure!(observed != capture("different", "another", true));
    let mut contract = provider_contract::Contract::default();
    contract.observe(
        "POST",
        "/unknown/secret-sentinel",
        "",
        &hyper::HeaderMap::new(),
        &Value::Null,
    );
    let failure = contract.verify("unrecognized").unwrap_err();
    ensure!(failure.to_string().contains("unrecognized request route"));
    ensure!(!failure.to_string().contains("secret-sentinel"));
    Ok(())
}
