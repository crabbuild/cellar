// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Exercise the public Worker binding without a Raft catalog or gossip.
use super::*;
use reqwest::Method;
use std::sync::atomic::{AtomicUsize, Ordering};

pub(super) fn identity(ca: &Issuer) -> Result<FleetServiceCredentials> {
    let key = rcgen::KeyPair::generate()?;
    let cert = rcgen::CertificateParams::new(vec!["localhost".into()])?.signed_by(&key, ca)?;
    FleetServiceCredentials::new(
        vec![ca.der().clone()],
        vec![cert.der().clone()],
        rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
    )
}

fn frontend() -> Result<CompiledApplications> {
    CompiledApplications::default().register("team-api", "test", || {
        Ok(Arc::new(Registry::new(|context, event| {
            Box::pin(async move {
                let Invocation::Fetch(request) = event else {
                    return Ok(Output::Done);
                };
                let binding = if request.url.ends_with("/count") {
                    "LEDGER"
                } else if request.url.ends_with("/other") {
                    "OTHER"
                } else {
                    "ECHO"
                };
                let service = context.service(binding)?;
                let result = if request.url.ends_with("/rpc") {
                    service
                        .rpc(
                            &context,
                            cellule::WorkerRpcOperation::Get {
                                path: vec!["id".into()],
                            },
                        )
                        .await
                        .map(|bytes| response(String::from_utf8_lossy(&bytes)))
                } else {
                    service.fetch(&context, request).await.map(Output::Http)
                };
                match result {
                    Err(error) if error.is::<FleetBindingError>() => Ok(response(format!(
                        "{:?}",
                        error.downcast::<FleetBindingError>()?
                    ))),
                    other => other,
                }
            })
        })))
    })
}

fn backend(label: &'static str, mutations: Arc<AtomicUsize>) -> Result<Arc<dyn Application>> {
    Ok(Arc::new(Registry::new(move |context, event| {
        let mutations = mutations.clone();
        Box::pin(async move {
            match event {
                Invocation::Fetch(request) if request.url.ends_with("/lost") => {
                    mutations.fetch_add(1, Ordering::SeqCst);
                    anyhow::bail!("handler failed after mutation")
                }
                Invocation::Fetch(request) if request.url.ends_with("/stream") => {
                    ensure!(
                        request.body.stream_id().is_some(),
                        "provider expected a streaming request"
                    );
                    let stream = context.take_body(request.body)?;
                    Ok(Output::Http(HttpResponse {
                        status: 200,
                        body: vec![],
                        headers: vec![],
                        stream: Some(stream),
                        websocket: None,
                        write_position: None,
                        observed_position: None,
                    }))
                }
                Invocation::Fetch(request) if request.url.ends_with("/broken") => {
                    let stream = futures_util::stream::iter([
                        Ok(b"first".to_vec()),
                        Err("stream aborted".to_owned()),
                    ]);
                    Ok(Output::Http(HttpResponse {
                        status: 200,
                        body: vec![],
                        headers: vec![],
                        stream: Some(Box::pin(stream)),
                        websocket: None,
                        write_position: None,
                        observed_position: None,
                    }))
                }
                Invocation::Fetch(request) if request.url.ends_with("/body") => {
                    let cellule::engine_api::RequestBody::Bytes(bytes) = request.body else {
                        anyhow::bail!("expected a bounded request")
                    };
                    Ok(response(String::from_utf8_lossy(&bytes)))
                }
                Invocation::Fetch(_) => Ok(response(label)),
                Invocation::Rpc { entrypoint, .. } if entrypoint == "default" => {
                    Ok(Output::Bytes(label.as_bytes().to_vec()))
                }
                _ => anyhow::bail!("unexpected invocation"),
            }
        })
    })))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fleet_workers_share_a_listener_with_independent_grants_and_drain() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let root = tempfile::tempdir()?;
            let bucket = store(root.path(), false)?;
            let core = Executor::new("worker-bindings")?;
            let ca = issuer()?;
            let ledger = FleetServiceTarget::new("team", "ledger", [1; 32])?;
            let echo = FleetServiceTarget::new("team", "echo", [2; 32])?;
            let other = FleetServiceTarget::new("team", "echo", [3; 32])?;
            let graph_for_api = || {
                let mut deployment = fixture::graph("team-api", "", vec![]);
                deployment.primary.services = vec![
                    ledger.binding("LEDGER"),
                    echo.binding("ECHO"),
                    other.binding("OTHER"),
                ];
                deployment
            };
            let mut deployment = graph();
            let mut apps = applications("ledger", None)?;
            let mutations = Arc::new(AtomicUsize::new(0));
            for label in ["blue", "green"] {
                deployment
                    .cohosted
                    .push(fixture::graph(label, "", vec![]).primary);
                let count = mutations.clone();
                apps = apps.register(label, "test", move || backend(label, count.clone()))?;
            }
            let (config, services) = owner_inputs("provider", root.path(), &core, &bucket).await?;
            let mut provider = Node::start(config, services, deployment, apps).await?;
            let (config, services) = owner_inputs("caller", root.path(), &core, &bucket).await?;
            let mut caller = Node::start(config, services, graph_for_api(), frontend()?).await?;
            let (config, services) = owner_inputs("reader", root.path(), &core, &bucket).await?;
            let mut reader = Node::start(config, services, graph_for_api(), frontend()?).await?;
            for node in [&provider, &caller, &reader] {
                ready(node).await?;
            }
            let client = client()?;
            let server = identity(&ca)?;
            let pin = server.fingerprint();
            let a = identity(&ca)?;
            let b = identity(&ca)?;
            let allow = [a.fingerprint(), b.fingerprint()];
            let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let address = socket.local_addr()?;
            drop(socket);
            let exports = FleetServiceBindings::new(server)
                .listen(address, "localhost")?
                .export(&ledger, "counts", "embedded-node", [a.fingerprint()])?
                .export(&echo, "blue", "blue", allow)?
                .export(&echo, "green", "green", allow)?;
            provider.set_fleet_services(Some(exports)).await?;
            assert_eq!(
                call(&client, &caller, Method::GET, "/").await?,
                "Unavailable"
            );
            for (node, cert) in [(&mut caller, a), (&mut reader, b)] {
                let imports = FleetServiceBindings::new(cert)
                    .import(&ledger, [pin])?
                    .import(&echo, [pin])?
                    .import(&other, [pin])?;
                node.set_fleet_services(Some(imports)).await?;
            }
            assert_eq!(
                call(&client, &caller, Method::GET, "/other").await?,
                "Unavailable"
            );
            assert_eq!(
                call(&client, &reader, Method::POST, "/count").await?,
                "Unavailable"
            );
            assert_eq!(
                call(&client, &caller, Method::POST, "/count").await?,
                "ledger:1"
            );
            assert_eq!(
                call(&client, &caller, Method::POST, "/lost").await?,
                "Unknown"
            );
            assert_eq!(mutations.load(Ordering::SeqCst), 1);
            let reply = client
                .post(format!("http://{}/body", caller.info().public_address))
                .body("forwarded")
                .send()
                .await?
                .error_for_status()?;
            assert_eq!(reply.text().await?, "forwarded");
            let payload = (0..2_100_013usize)
                .map(|i| (i % 251) as u8)
                .collect::<Vec<_>>();
            let reply = client
                .post(format!("http://{}/stream", caller.info().public_address))
                .body(payload.clone())
                .send()
                .await?
                .error_for_status()?;
            let bytes = reply.bytes().await?;
            ensure!(
                bytes.as_ref() == payload.as_slice(),
                "stream mismatch, received {} bytes",
                bytes.len()
            );
            let broken = client
                .get(format!("http://{}/broken", caller.info().public_address))
                .send()
                .await;
            if let Ok(reply) = broken {
                ensure!(
                    !reply.status().is_success() || reply.bytes().await.is_err(),
                    "truncated stream became a successful response"
                );
            }
            let mut seen = std::collections::BTreeSet::new();
            for _ in 0..8 {
                seen.insert(call(&client, &reader, Method::GET, "/").await?);
            }
            assert_eq!(seen, ["blue".to_owned(), "green".to_owned()].into());
            provider.set_service_ready("blue", false).await?;
            assert_eq!(call(&client, &caller, Method::GET, "/rpc").await?, "green");
            assert_eq!(call(&client, &reader, Method::GET, "/").await?, "green");
            // Damage just the active echo page. The counter has a separate
            // authority path even when its hash selects the same shard number.
            let mut echo_page = None;
            for page in bucket.list("fleet/services-v1/").await? {
                let key = page.location.to_string();
                let (body, _) = bucket.get(&key).await?.context("missing page")?;
                let rows: Vec<serde_json::Value> = serde_json::from_slice(&body)?;
                if rows
                    .iter()
                    .any(|row| row["endpoint"]["instance"] == "green")
                {
                    echo_page = Some((key, body));
                }
            }
            let (key, previous) = echo_page.context("no green registration")?;
            bucket.put(&key, vec![0; 65_537]).await?;
            assert_eq!(
                call(&client, &reader, Method::GET, "/").await?,
                "Unavailable"
            );
            assert_eq!(
                call(&client, &caller, Method::POST, "/count").await?,
                "ledger:2"
            );
            assert!(provider.set_service_ready("green", false).await.is_err());
            // An enable retry also fails while the page is unreadable.
            // It must not replace the only saved nonce for the live row.
            assert!(provider.set_service_ready("green", true).await.is_err());
            bucket.put(&key, previous.clone()).await?;
            assert_eq!(
                call(&client, &caller, Method::GET, "/").await?,
                "Unavailable"
            );
            provider.set_service_ready("green", false).await?;
            let (withdrawn, _) = bucket.get(&key).await?.context("withdrawn page")?;
            let rows: Vec<serde_json::Value> = serde_json::from_slice(&withdrawn)?;
            ensure!(rows
                .iter()
                .all(|row| row["endpoint"]["instance"] != "green"));
            provider.set_service_ready("green", true).await?;
            let (new, _) = bucket
                .get(&key)
                .await?
                .context("missing republished page")?;
            assert_ne!(new, previous);
            bucket.put(&key, previous).await?;
            assert_eq!(
                call(&client, &reader, Method::GET, "/").await?,
                "Unavailable"
            );
            bucket.put(&key, new).await?;
            assert_eq!(call(&client, &caller, Method::GET, "/").await?, "green");
            provider.set_service_ready("green", false).await?;
            provider.set_service_ready("blue", true).await?;
            assert_eq!(call(&client, &caller, Method::GET, "/").await?, "blue");
            caller.adopt(graph_for_api(), frontend()?).await?;
            assert_eq!(
                call(&client, &caller, Method::GET, "/").await?,
                "Unavailable"
            );
            provider.set_fleet_services(None).await?;
            let _released = tokio::net::TcpListener::bind(address).await?;
            assert_eq!(
                call(&client, &reader, Method::GET, "/").await?,
                "Unavailable"
            );
            stopped(caller).await?;
            stopped(reader).await?;
            stopped(provider).await?;
            Ok::<_, anyhow::Error>(())
        })
        .await;
    domain.shutdown().await;
    result?
}

fn ids_in_shard(node: &str, shard: u8, count: usize) -> Vec<String> {
    use sha2::{Digest, Sha256};
    (0..10_000)
        .map(|n| format!("slot{n}"))
        .filter(|id| {
            Sha256::new()
                .chain_update(node.as_bytes())
                .chain_update([0])
                .chain_update(id.as_bytes())
                .finalize()[0]
                % 8
                == shard
        })
        .take(count)
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn saturated_shard_preserves_live_instances_and_reclaims_expired_slots() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let root = tempfile::tempdir()?;
            let bucket = store(root.path(), false)?;
            let core = Executor::new("partition-pressure")?;
            let ca = issuer()?;
            let mut full = owner("full", root.path(), &core, &bucket).await?;
            let mut next = owner("next", root.path(), &core, &bucket).await?;
            ready(&full).await?;
            ready(&next).await?;
            let target = FleetServiceTarget::new("team", "ledger", [9; 32])?;
            let caller = identity(&ca)?.fingerprint();
            let config = |node, shard, count| -> Result<_> {
                let mut grants = FleetServiceBindings::new(identity(&ca)?)
                    .listen("127.0.0.1:0".parse()?, "localhost")?;
                for id in ids_in_shard(node, shard, count) {
                    grants = grants.export(&target, &id, "embedded-node", [caller])?;
                }
                Ok(grants)
            };
            full.set_fleet_services(Some(config("full", 0, 64)?))
                .await?;
            let pages = bucket.list("fleet/services-v1/").await?;
            assert_eq!(pages.len(), 1);
            let key = pages[0].location.as_ref();
            let (original, _) = bucket.get(key).await?.context("full page")?;
            assert!(original.len() <= 64 * 1024);
            assert_eq!(
                serde_json::from_slice::<Vec<serde_json::Value>>(&original)?.len(),
                64
            );
            // When neither publication nor rollback can read the page,
            // the failed host stays private and retirement must retry.
            bucket.put(key, vec![0; 65_537]).await?;
            let slot = ids_in_shard("next", 0, 1).remove(0);
            let failed = next
                .set_fleet_services(Some(config("next", 0, 1)?))
                .await
                .unwrap_err();
            ensure!(
                failed.to_string().contains("withdrawal is pending"),
                "{failed:#}"
            );
            assert!(next.set_service_ready(&slot, true).await.is_err());
            assert!(next.set_fleet_services(None).await.is_err());
            bucket.put(key, original.clone()).await?;
            next.set_fleet_services(None).await?;
            let error = next
                .set_fleet_services(Some(config("next", 0, 1)?.split_depth(0)?))
                .await
                .unwrap_err();
            ensure!(error.to_string().contains("partition full"), "{error:#}");
            next.set_fleet_services(Some(config("next", 1, 1)?)).await?;
            assert_eq!(bucket.list("fleet/services-v1/").await?.len(), 2);
            assert_eq!(
                bucket.get(key).await?.context("preserved page")?.0,
                original
            );
            full.cancel().await?;
            let expires = lease(&bucket, "full").await?["expires_ms"]
                .as_i64()
                .context("expiry")?;
            tokio::time::timeout(Duration::from_secs(10), async {
                while cellule::asyncrt::wall_ms() <= expires {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            })
            .await?;
            next.set_fleet_services(Some(config("next", 0, 1)?.split_depth(0)?))
                .await?;
            let (reclaimed, _) = bucket.get(key).await?.context("reclaimed page")?;
            let rows: Vec<serde_json::Value> = serde_json::from_slice(&reclaimed)?;
            assert_eq!(rows.len(), 64);
            assert_eq!(
                rows.iter()
                    .filter(|r| r["endpoint"]["process"]["node"] == "next")
                    .count(),
                1
            );
            stopped(next).await
        })
        .await;
    domain.shutdown().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn split_publication_preserves_live_rows_and_recovers_interrupted_fanout() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(Box::pin(async {
            let root = tempfile::tempdir()?;
            let bucket = store(root.path(), false)?;
            let core = Executor::new("partition-split")?;
            let ca = issuer()?;
            let mut full = owner("full", root.path(), &core, &bucket).await?;
            let mut next = owner("next", root.path(), &core, &bucket).await?;
            ready(&full).await?;
            ready(&next).await?;
            let target = FleetServiceTarget::new("team", "ledger", [9; 32])?;
            let caller = identity(&ca)?.fingerprint();
            let config = |node, count| -> Result<_> {
                let mut grants = FleetServiceBindings::new(identity(&ca)?)
                    .listen("127.0.0.1:0".parse()?, "localhost")?;
                for id in ids_in_shard(node, 0, count) {
                    grants = grants.export(&target, &id, "embedded-node", [caller])?;
                }
                Ok(grants)
            };
            full.set_fleet_services(Some(config("full", 64)?)).await?;
            next.set_fleet_services(Some(config("next", 1)?)).await?;
            let pages = bucket.list("fleet/services-v1/").await?;
            assert_eq!(pages.len(), 3);
            let mut rows = vec![];
            let mut parent = None;
            for page in pages {
                let key = page.location.as_ref();
                let (bytes, _) = bucket.get(key).await?.context("existing partition")?;
                ensure!(bytes.len() <= 65536);
                let data: serde_json::Value = serde_json::from_slice(&bytes)?;
                if let Some(leaf) = data.as_array() {
                    ensure!(!leaf.is_empty() && leaf.len() <= 64);
                    rows.extend(leaf.iter().cloned());
                } else {
                    ensure!(data["branch"] == true);
                    parent = Some(key.to_owned());
                }
            }
            ensure!(
                rows.len() == 65
                    && rows
                        .iter()
                        .filter(|r| r["endpoint"]["process"]["node"] == "full")
                        .count()
                        == 64
            );
            let slot = ids_in_shard("next", 0, 1).remove(0);
            next.set_service_ready(&slot, false).await?;
            // Simulate a crash after creating both children, before committing
            // the branch. The helper must never overwrite an existing child.
            rows.retain(|r| r["endpoint"]["process"]["node"] == "full");
            let key = parent.context("split parent")?;
            bucket
                .put(
                    &key,
                    serde_json::to_vec(&serde_json::json!({"split":rows}))?,
                )
                .await?;
            next.set_service_ready(&slot, true).await?;
            let marker: serde_json::Value =
                serde_json::from_slice(&bucket.get(&key).await?.unwrap().0)?;
            ensure!(marker["branch"] == true);
            stopped(full).await?;
            stopped(next).await?;
            for page in bucket.list("fleet/services-v1/").await? {
                if page.location.as_ref() != key {
                    ensure!(
                        bucket
                            .get(page.location.as_ref())
                            .await?
                            .unwrap()
                            .0
                            .as_ref()
                            == b"[]"
                    );
                }
            }
            Ok::<_, anyhow::Error>(())
        }))
        .await;
    domain.shutdown().await;
    result?
}
