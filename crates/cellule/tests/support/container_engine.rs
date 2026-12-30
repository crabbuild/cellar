// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Deterministic Docker Engine API peer shared by native and adapter tests.
#[path = "../../../../tools/qualification/provider_contract.rs"]
mod provider_contract;
use anyhow::{Context as _, Result};
use http_body_util::{BodyExt, Full};
use hyper::{
    body::{Bytes, Incoming},
    Request as HttpRequest, Response,
};
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::watch,
};

#[path = "container_files.rs"]
mod files;

#[derive(Default)]
pub struct Engine {
    pub contract: Mutex<provider_contract::Contract>,
    pub api_minor: AtomicUsize,
    /// The runtime `/info` reports as the daemon default; `runc` when unset.
    pub default_runtime: Mutex<Option<String>>,
    pub(super) files: files::Files,
    pub startup_gate: Mutex<Option<watch::Receiver<bool>>>,
    pub start_entered: AtomicBool,
    pub destroy_gate: Mutex<Option<watch::Receiver<bool>>>,
    pub destroy_entered: AtomicBool,
    pub fail_next_start: AtomicBool,
    pub lose_next_create: AtomicBool,
    pub lose_next_wait: AtomicBool,
    pub hide_containers: AtomicBool,
    pub lost_responses: AtomicUsize,
    pub exit_on_sigterm: AtomicBool,
    pub refuse_remove: AtomicBool,
    /// Refuse terminal resizes the way containerd refuses a finished process.
    pub refuse_resize: AtomicBool,
    pub defer_remove: AtomicBool,
    pub app_image_loaded: AtomicBool,
    pub containers: Mutex<HashMap<String, watch::Sender<Option<i64>>>>,
    pub(super) ids: Mutex<HashMap<String, String>>,
    pub(super) next_container: AtomicUsize,
    pub(super) processes: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    pub labels: Mutex<HashMap<String, Value>>,
    pub networks: Mutex<HashMap<String, Value>>,
    pub exec_gate: Mutex<Option<watch::Receiver<bool>>>,
    pub execs: Mutex<HashMap<String, Arc<AtomicBool>>>,
    pub(super) terminal_execs: Mutex<HashSet<String>>,
    pub calls: Mutex<Vec<(String, String, Value)>>,
    pub network_ip: Option<String>,
    pub http_port: u16,
    pub tcp_port: u16,
}

impl Engine {
    pub async fn join_processes(&self) -> Result<()> {
        let processes = std::mem::take(&mut *self.processes.lock().unwrap());
        for process in processes {
            process.await?;
        }
        Ok(())
    }

    pub fn resource_id(&self, name: &str) -> String {
        self.ids
            .lock()
            .unwrap()
            .entry(name.to_owned())
            .or_insert_with(|| {
                format!(
                    "{:064x}",
                    self.next_container.fetch_add(1, Ordering::SeqCst) + 1
                )
            })
            .clone()
    }

    pub fn assert_immutable_effects(&self) -> Result<()> {
        for (method, path, _) in self.calls.lock().unwrap().iter() {
            let Some(rest) = path.strip_prefix("/containers/") else {
                continue;
            };
            let (route, _) = rest.split_once('?').unwrap_or((rest, ""));
            let target = route.split('/').next().unwrap();
            if matches!(target, "create" | "json" | "fence")
                || (method == "GET" && route.ends_with("/json"))
            {
                continue;
            }
            anyhow::ensure!(
                cellule::docker::ContainerId::new(target).is_ok(),
                "container effect used a reusable name: {method} {path}"
            );
        }
        Ok(())
    }

    pub async fn answer(
        self: Arc<Self>,
        mut request: HttpRequest<Incoming>,
    ) -> Result<Response<Full<Bytes>>> {
        let mut path = request
            .uri()
            .path()
            .strip_prefix("/v1.43")
            .unwrap_or(request.uri().path())
            .to_string();
        let query = request.uri().query().unwrap_or("").to_string();
        let method = request.method().as_str().to_string();
        let raw_body = request.body_mut().collect().await?.to_bytes();
        let body = &raw_body;
        let archive = path.starts_with("/containers/") && path.ends_with("/archive");
        let body: Value = if path == "/images/load" || archive {
            json!({"bytes":body.len()})
        } else if body.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(body)?
        };
        self.contract
            .lock()
            .unwrap()
            .observe(&method, &path, &query, request.headers(), &body);
        self.calls
            .lock()
            .unwrap()
            .push((method.clone(), format!("{path}?{query}"), body.clone()));
        // Log the wire identity, then resolve an ID to exactly the resource
        // present at request admission. Deleted IDs cannot reach a replacement
        // that later reuses the same name. Waits retain their captured sender.
        let mut identity_exit = None;
        let mut resource_identity = None;
        if let Some(rest) = path.strip_prefix("/containers/") {
            let (target, suffix) = rest
                .split_once('/')
                .map_or((rest, ""), |(target, suffix)| (target, suffix));
            if target.len() == 64 && target.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                resource_identity = Some(target.to_owned());
                let resolved = {
                    // Rename moves both maps under this same lock order. An
                    // immutable-ID waiter must not observe the old name in one
                    // map and the new name in the other and invent a 404.
                    let containers = self.containers.lock().unwrap();
                    let ids = self.ids.lock().unwrap();
                    ids.iter()
                        .find(|(_, id)| id.as_str() == target)
                        .and_then(|(name, _)| {
                            containers
                                .get(name)
                                .cloned()
                                .map(|exit| (name.clone(), exit))
                        })
                };
                let Some((name, exit)) = resolved else {
                    return Ok(Response::builder().status(404).body(Full::new(
                        Bytes::from_static(b"{\"message\":\"No such container\"}"),
                    ))?);
                };
                let separator = if suffix.is_empty() { "" } else { "/" };
                path = format!("/containers/{name}{separator}{suffix}");
                identity_exit = Some(exit);
            }
        }
        if archive {
            let name = path
                .strip_prefix("/containers/")
                .unwrap()
                .strip_suffix("/archive")
                .unwrap();
            if !self.containers.lock().unwrap().contains_key(name) {
                return Ok(Response::builder()
                    .status(404)
                    .body(Full::new(Bytes::new()))?);
            }
            let id = resource_identity.unwrap_or_else(|| self.resource_id(name));
            return self.files.answer(
                &method,
                &format!("/containers/{id}/archive"),
                &query,
                &raw_body,
            );
        }
        let mut status = 200;
        let value = if path == "/version" {
            let minor = self.api_minor.load(Ordering::SeqCst);
            json!({"ApiVersion":format!("1.{}", if minor == 0 { 43 } else { minor })})
        } else if path == "/info" {
            let runtime = self.default_runtime.lock().unwrap().clone();
            json!({"DefaultRuntime":runtime.as_deref().unwrap_or("runc")})
        } else if path == "/containers/json" {
            let filters = url::form_urlencoded::parse(query.as_bytes())
                .find(|(key, _)| key == "filters")
                .unwrap()
                .1;
            let filters: Value = serde_json::from_str(&filters)?;
            let labels = self.labels.lock().unwrap();
            let containers = self.containers.lock().unwrap();
            json!(containers
                .keys()
                .filter(|name| !self.hide_containers.load(Ordering::SeqCst)
                    && filters["label"].as_array().unwrap().iter().all(|filter| {
                        let (key, value) = filter.as_str().unwrap().split_once('=').unwrap();
                        labels
                            .get(*name)
                            .and_then(|labels| labels.get(key))
                            .and_then(Value::as_str)
                            == Some(value)
                    }))
                .map(|name| json!({"Id":self.resource_id(name),"Labels":labels.get(name)}))
                .collect::<Vec<_>>())
        } else if path == "/images/load" {
            self.app_image_loaded.store(true, Ordering::SeqCst);
            json!({"stream":"Loaded image"})
        } else if path.starts_with("/images/") {
            if path
                == format!(
                    "/images/{}/json",
                    cellule::container::image_reference(&"a".repeat(64))
                )
                && !self.app_image_loaded.load(Ordering::SeqCst)
            {
                status = 404;
            }
            json!({"Config":{}})
        } else if path == "/networks/create" {
            self.networks
                .lock()
                .unwrap()
                .insert(body["Name"].as_str().unwrap().into(), body.clone());
            json!({"Id":body["Name"]})
        } else if path.starts_with("/networks/") && method == "GET" {
            match self
                .networks
                .lock()
                .unwrap()
                .get(path.trim_start_matches("/networks/"))
                .cloned()
            {
                Some(network) => network,
                None => {
                    status = 404;
                    json!({})
                }
            }
        } else if path == "/containers/create" {
            if query.is_empty() {
                json!({"Id":"fence"})
            } else {
                let name = query.strip_prefix("name=").unwrap().to_string();
                if self.containers.lock().unwrap().contains_key(&name) {
                    status = 409;
                    json!({"message":"container name is already in use"})
                } else {
                    let id = self.resource_id(&name);
                    self.labels
                        .lock()
                        .unwrap()
                        .insert(name.clone(), body["Labels"].clone());
                    self.containers
                        .lock()
                        .unwrap()
                        .insert(name.clone(), watch::channel(None).0);
                    if self.lose_next_create.swap(false, Ordering::SeqCst) {
                        self.lost_responses.fetch_add(1, Ordering::SeqCst);
                        anyhow::bail!("injected lost create acknowledgement");
                    }
                    json!({"Id":id})
                }
            }
        } else if path.starts_with("/containers/") && path.ends_with("/rename") {
            let name = path
                .strip_prefix("/containers/")
                .unwrap()
                .strip_suffix("/rename")
                .unwrap();
            let next = query.strip_prefix("name=").context("rename destination")?;
            let mut labels = self.labels.lock().unwrap();
            let mut containers = self.containers.lock().unwrap();
            let mut ids = self.ids.lock().unwrap();
            if containers.contains_key(next) {
                status = 409;
            } else if let Some(exit) = containers.remove(name) {
                containers.insert(next.to_owned(), exit);
                if let Some(id) = ids.remove(name) {
                    ids.insert(next.to_owned(), id);
                }
                if let Some(value) = labels.remove(name) {
                    labels.insert(next.to_owned(), value);
                }
            } else {
                status = 404;
            }
            json!({})
        } else if path.starts_with("/containers/")
            && path.ends_with("/start")
            && path != "/containers/fence/start"
        {
            if self.fail_next_start.swap(false, Ordering::SeqCst) {
                status = 500;
                json!({"message":"startup failed after submission"})
            } else {
                let gate = self.startup_gate.lock().unwrap().clone();
                if let Some(mut gate) = gate {
                    self.start_entered.store(true, Ordering::SeqCst);
                    while !*gate.borrow_and_update() {
                        gate.changed().await?;
                    }
                }
                json!({})
            }
        } else if path == "/containers/fence/wait" {
            json!({"StatusCode":0})
        } else if path.ends_with("/wait") {
            if self.lose_next_wait.swap(false, Ordering::SeqCst) {
                self.lost_responses.fetch_add(1, Ordering::SeqCst);
                anyhow::bail!("injected lost wait response");
            }
            let name = path
                .trim_start_matches("/containers/")
                .trim_end_matches("/wait");
            let sender =
                identity_exit.or_else(|| self.containers.lock().unwrap().get(name).cloned());
            if let Some(sender) = sender {
                let mut receiver = sender.subscribe();
                let code = loop {
                    if let Some(code) = *receiver.borrow_and_update() {
                        break code;
                    }
                    receiver.changed().await?;
                };
                json!({"StatusCode":code})
            } else {
                status = 404;
                json!({"message":"No such container"})
            }
        } else if path.starts_with("/containers/") && path.ends_with("/json") {
            let name = path
                .trim_start_matches("/containers/")
                .trim_end_matches("/json");
            let running = self
                .containers
                .lock()
                .unwrap()
                .get(name)
                .filter(|_| !self.hide_containers.load(Ordering::SeqCst))
                .map(|sender| sender.borrow().is_none());
            match running {
                Some(running) => {
                    json!({
                        "Id": self.resource_id(name),
                        "Config": {"Labels": self.labels.lock().unwrap().get(name).cloned()},
                        "State": {"Running": running},
                        "NetworkSettings": {
                            "Networks": {"fixture": {"IPAddress": self.network_ip.as_deref().unwrap_or("127.0.0.1")}},
                            "Ports": {
                                "8080/tcp": [{"HostPort": self.http_port.to_string()}],
                                format!("{}/tcp", self.http_port): [{"HostPort": self.http_port.to_string()}],
                                format!("{}/tcp", self.tcp_port): [{"HostPort": self.tcp_port.to_string()}]
                            }
                        }
                    })
                }
                None => {
                    status = 404;
                    json!({})
                }
            }
        } else if path.starts_with("/containers/")
            && (method == "DELETE" || path.ends_with("/kill"))
        {
            let name = path
                .trim_start_matches("/containers/")
                .trim_end_matches("/kill");
            if method == "DELETE" || query.contains("SIGKILL") || query.ends_with("=9") {
                if let Some(sender) = self.containers.lock().unwrap().get(name) {
                    sender.send_replace(Some(137));
                }
            }
            if self.exit_on_sigterm.load(Ordering::SeqCst)
                && (query.contains("SIGTERM") || query.ends_with("=15"))
            {
                if let Some(sender) = self.containers.lock().unwrap().get(name) {
                    sender.send_replace(Some(0));
                }
            }
            if method == "DELETE" {
                if self.refuse_remove.load(Ordering::SeqCst) {
                    status = 500;
                } else if !self.defer_remove.load(Ordering::SeqCst) {
                    let id = resource_identity.unwrap_or_else(|| self.resource_id(name));
                    self.labels.lock().unwrap().remove(name);
                    self.containers.lock().unwrap().remove(name);
                    self.ids.lock().unwrap().remove(name);
                    self.files.remove(&id);
                }
                let gate = self.destroy_gate.lock().unwrap().clone();
                if let Some(mut gate) = gate {
                    self.destroy_entered.store(true, Ordering::SeqCst);
                    while !*gate.borrow_and_update() {
                        gate.changed().await?;
                    }
                }
            }
            json!({})
        } else if path.starts_with("/containers/") && path.ends_with("/exec") {
            let mut execs = self.execs.lock().unwrap();
            let id = format!("exec{}", execs.len() + 1);
            execs.insert(id.clone(), Arc::new(AtomicBool::new(false)));
            if body["Tty"] == true {
                self.terminal_execs.lock().unwrap().insert(id.clone());
            }
            json!({"Id":id})
        } else if path.starts_with("/exec/") && path.ends_with("/resize") {
            let id = path
                .trim_start_matches("/exec/")
                .trim_end_matches("/resize");
            anyhow::ensure!(
                self.terminal_execs.lock().unwrap().contains(id),
                "resize requires a terminal exec"
            );
            if self.refuse_resize.load(Ordering::SeqCst) {
                status = 500;
                json!({"message":"cannot resize a stopped container: unknown"})
            } else {
                status = 201;
                json!({})
            }
        } else if path.starts_with("/exec/") && path.ends_with("/json") {
            let id = path.trim_start_matches("/exec/").trim_end_matches("/json");
            let ended = self
                .execs
                .lock()
                .unwrap()
                .get(id)
                .unwrap()
                .load(Ordering::SeqCst);
            json!({"Pid":77,"Running":!ended,"ExitCode":7})
        } else if path.starts_with("/exec/") && path.ends_with("/start") && body["Detach"] == false
        {
            let id = path.trim_start_matches("/exec/").trim_end_matches("/start");
            let ended = self.execs.lock().unwrap().get(id).unwrap().clone();
            let upgrade = hyper::upgrade::on(&mut request);
            let gate = self.exec_gate.lock().unwrap().clone();
            let terminal = body["Tty"] == true;
            let process = tokio::spawn(async move {
                let mut stream = TokioIo::new(upgrade.await.unwrap());
                let mut stdin = Vec::new();
                stream.read_to_end(&mut stdin).await.unwrap();
                if terminal {
                    let _ = stream.write_all(&stdin).await;
                    let _ = stream.write_all(b"stderr").await;
                    ended.store(true, Ordering::SeqCst);
                    let _ = stream.shutdown().await;
                    return;
                }
                for (channel, bytes) in [(1u8, stdin.as_slice()), (2, b"stderr".as_slice())] {
                    let mut header = [0u8; 8];
                    header[0] = channel;
                    header[4..].copy_from_slice(&(bytes.len() as u32).to_be_bytes());
                    if stream.write_all(&header).await.is_err()
                        || stream.write_all(bytes).await.is_err()
                    {
                        break;
                    }
                }
                if let Some(mut gate) = gate {
                    while !*gate.borrow_and_update() {
                        if gate.changed().await.is_err() {
                            break;
                        }
                    }
                }
                ended.store(true, Ordering::SeqCst);
                let _ = stream.shutdown().await;
            });
            self.processes.lock().unwrap().push(process);
            return Ok(Response::builder()
                .status(101)
                .header("connection", "Upgrade")
                .header("upgrade", "tcp")
                .body(Full::new(Bytes::new()))?);
        } else {
            json!({"Id":"network"})
        };
        Ok(Response::builder()
            .status(status)
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from(serde_json::to_vec(&value)?)))?)
    }

    pub fn app_creates(&self) -> usize {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, path, _)| path.starts_with("/containers/create?name="))
            .count()
    }
}
