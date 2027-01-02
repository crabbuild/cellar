// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Ordinary Fleet nodes, no Raft catalog and no configured peer map.
use super::*;
#[path = "node_fleet_bindings.rs"]
mod fleet_bindings;
#[path = "../../../../examples/team-services/fleet.rs"]
mod team_fleet;
use cellule::raft::hosting::RaftFocaOptions;
use std::net::SocketAddr;
use tokio::sync::watch;

type Issuer = rcgen::CertifiedIssuer<'static, rcgen::KeyPair>;

fn issuer() -> Result<Issuer> {
    let mut params = rcgen::CertificateParams::new(Vec::<String>::new())?;
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    Ok(Issuer::self_signed(params, rcgen::KeyPair::generate()?)?)
}

fn store(root: &Path, remote: bool) -> Result<Bucket> {
    if !remote {
        return Bucket::open_dev(&root.join("fleet.sqlite"));
    }
    let config = discovery_store::StoreConfig::load("fleet-discovery", false)?;
    let address: SocketAddr = config
        .endpoint
        .strip_prefix("http://")
        .context("loopback RustFS")?
        .parse()?;
    ensure!(
        address.ip().is_loopback() && address.port() != 0,
        "private RustFS required"
    );
    Bucket::open(
        &format!("s3://{}/{}/", config.bucket, config.prefix),
        Some(&config.endpoint),
        "us-east-1",
        Some(cellule::bucket::StaticCredentials {
            access_key_id: config.access,
            secret_access_key: config.secret,
            session_token: None,
        }),
        None,
    )
}

fn listener(ca: &Issuer, address: SocketAddr) -> Result<FleetLeaseDiscovery> {
    named_listener(ca, address, "localhost")
}

fn named_listener(ca: &Issuer, address: SocketAddr, name: &str) -> Result<FleetLeaseDiscovery> {
    FleetLeaseDiscovery::new(
        credentials(ca, address, "localhost")?,
        name.into(),
        std::num::NonZeroU16::MIN,
    )
}

fn credentials(ca: &Issuer, address: SocketAddr, name: &str) -> Result<RaftFocaOptions> {
    let key = rcgen::KeyPair::generate()?;
    let cert = rcgen::CertificateParams::new(vec![name.into()])?.signed_by(&key, ca)?;
    RaftFocaOptions::new(
        address,
        address,
        vec![ca.der().clone()],
        vec![cert.der().clone()],
        rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
    )
}

async fn owner_inputs(
    name: &str,
    root: &Path,
    core: &Executor,
    bucket: &Bucket,
) -> Result<(NodeConfig, NodeServices)> {
    let (mut config, mut services) =
        inputs(name, &root.join(name), core, Some(bucket.clone()), 0).await?;
    if bucket.backend() == cellule::bucket::StorageBackend::S3 {
        use_remote_store_lease(&mut config);
        config.maintenance.fleet_sample_period =
            NodeMaintenancePolicy::default().fleet_sample_period;
        config.startup.bootstrap_timeout = Duration::from_secs(60);
    } else {
        config.actor.lease_ttl_ms = 3000;
        config.startup.recovery_retry_backoff = Duration::from_secs(3);
        config.maintenance.fleet_sample_period = Duration::from_millis(250);
    }
    services.fleet.as_mut().unwrap().replication.flush_interval = Duration::from_millis(300);
    Ok((config, services))
}

async fn owner(name: &'static str, root: &Path, core: &Executor, bucket: &Bucket) -> Result<Node> {
    let (config, services) = owner_inputs(name, root, core, bucket).await?;
    Node::start(config, services, graph(), applications(name, None)?).await
}

async fn lease(bucket: &Bucket, name: &str) -> Result<serde_json::Value> {
    let (body, _) = bucket
        .get(&format!("nodes/{name}.json"))
        .await?
        .context("missing lease")?;
    Ok(serde_json::from_slice(&body)?)
}

async fn observe(listeners: &[(&FleetLeaseDiscovery, &[&str])]) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(15), async {
        while !listeners
            .iter()
            .all(|(d, peers)| d.observed_peers() == *peers)
        {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .with_context(|| {
        format!(
            "unexpected Fleet observations {:?}",
            listeners
                .iter()
                .map(|(d, _)| d.observed_peers())
                .collect::<Vec<_>>()
        )
    })?;
    Ok(())
}

async fn observe_pair(
    left: (&str, &FleetLeaseDiscovery),
    right: (&str, &FleetLeaseDiscovery),
) -> Result<()> {
    observe(&[(left.1, &[right.0]), (right.1, &[left.0])]).await?;
    let a = (
        left.0.to_owned(),
        left.1.published_session().context("left session absent")?,
    );
    let b = (
        right.0.to_owned(),
        right
            .1
            .published_session()
            .context("right session absent")?,
    );
    tokio::time::timeout(Duration::from_secs(15), async {
        while left.1.last_inbound_session().as_ref() != Some(&b)
            || right.1.last_inbound_session().as_ref() != Some(&a)
        {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .context("missing bidirectional requests on the new Fleet sessions")?;
    ensure!(left.1.published_session() == Some(a.1) && right.1.published_session() == Some(b.1));
    Ok(())
}

async fn wait_status(node: &Node, expected: FleetLeaseDiscoveryStatus) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(10), async {
        while node.lease_discovery_status() != expected {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .with_context(|| {
        format!(
            "expected {expected:?}, saw {:?}",
            node.lease_discovery_status()
        )
    })
}

async fn rotate_published_leaf(
    ca: &Issuer,
    addr: SocketAddr,
    bucket: &Bucket,
    alpha: &FleetLeaseDiscovery,
    beta: &FleetLeaseDiscovery,
) -> Result<()> {
    let initial = lease(bucket, "alpha").await?;
    let session = alpha
        .published_session()
        .context("original Fleet session")?;
    ensure!(initial["discovery"]["nonce"] == serde_json::json!(session));
    let next = || credentials(ca, addr, "localhost");
    for invalid in [
        credentials(ca, addr, "wrong.invalid")?,
        credentials(&issuer()?, addr, "localhost")?,
        next()?.observe_only(),
        credentials(ca, "127.0.0.1:1".parse()?, "localhost")?,
        next()?.with_rotation().0,
    ] {
        ensure!(alpha.rotate_at(session, 0, invalid).await.is_err());
        ensure!(alpha.published_session() == Some(session));
        ensure!(lease(bucket, "alpha").await?["discovery"] == initial["discovery"]);
    }
    // Submit and drop the issuer future. The listener owns the activation
    // now and must keep serving until the scheduled wall instant.
    let at = u64::try_from(cellule::asyncrt::wall_ms())? + 1000;
    {
        let mut scheduled = Box::pin(alpha.rotate_at(session, at, next()?));
        ensure!(futures_util::poll!(&mut scheduled).is_pending());
    }
    let busy = alpha.rotate_at(session, 0, next()?).await.unwrap_err();
    ensure!(busy.to_string().contains("already staged"));
    let installed = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let current = alpha.published_session();
            if u64::try_from(cellule::asyncrt::wall_ms())? < at {
                ensure!(current == Some(session), "premature leaf handoff");
            }
            if let Some(fresh) = current.filter(|n| *n != session) {
                return Ok::<_, anyhow::Error>(fresh);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .context("scheduled Fleet rotation")??;
    let changed = lease(bucket, "alpha").await?;
    ensure!(changed["discovery"]["nonce"] == serde_json::json!(installed));
    ensure!(changed["discovery"]["ad"]["certificate"] != initial["discovery"]["ad"]["certificate"]);
    ensure!(
        changed["generation"] == initial["generation"] && changed["lineage"] == initial["lineage"]
    );
    observe_pair(("alpha", alpha), ("beta", beta)).await?;
    ensure!(alpha.rotate_at(session, 0, next()?).await.is_err());
    let receipt = tokio::time::timeout(
        Duration::from_secs(15),
        alpha.rotate_at(installed, 0, next()?),
    )
    .await
    .context("confirm Fleet rotation")??;
    let current = lease(bucket, "alpha").await?;
    ensure!(receipt != installed && alpha.published_session() == Some(receipt));
    ensure!(current["discovery"]["nonce"] == serde_json::json!(receipt));
    ensure!(current["discovery"]["ad"]["certificate"] != changed["discovery"]["ad"]["certificate"]);
    ensure!(
        current["generation"] == initial["generation"] && current["lineage"] == initial["lineage"]
    );
    observe_pair(("alpha", alpha), ("beta", beta)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn node_owns_fleet_discovery_rotation_fallback_and_shutdown() -> Result<()> {
    lifecycle(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a private versioned loopback RustFS bucket"]
async fn rustfs_node_owns_fleet_discovery_rotation_fallback_and_shutdown() -> Result<()> {
    lifecycle(true).await
}

async fn lifecycle(remote: bool) -> Result<()> {
    use tokio::net::TcpListener;
    use FleetLeaseDiscoveryStatus::{Disabled, Published, Unavailable};

    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let root = tempfile::tempdir()?;
            let bucket = store(root.path(), remote)?;
            let core = Executor::new("owned-discovery")?;
            let ca = issuer()?;
            let occupied = TcpListener::bind("127.0.0.1:0").await?;
            let addr = occupied.local_addr()?;
            let a_leaf = Arc::new(listener(&ca, addr)?);
            let (config, services) = owner_inputs("alpha", root.path(), &core, &bucket).await?;
            let mut a = Node::start_with_lease_discovery(
                config,
                services,
                graph(),
                applications("alpha", None)?,
                a_leaf.clone(),
            )
            .await?;
            let mut b = owner("beta", root.path(), &core, &bucket).await?;
            let c = owner("gamma", root.path(), &core, &bucket).await?;
            for node in [&a, &b, &c] {
                ready(node).await?;
            }
            wait_status(&a, Unavailable).await?;
            ensure!(b.lease_discovery_status() == Disabled);
            ensure!(lease(&bucket, "alpha").await?.get("discovery").is_none());
            let client = client()?;
            let first = call(&client, &a, reqwest::Method::POST, "/write").await?;
            let writer = first.strip_suffix(":1").context("targeted write")?;

            drop(occupied);
            a.set_lease_discovery(Some(a_leaf.clone())).await?;
            wait_status(&a, Published).await?;
            let second = TcpListener::bind("127.0.0.1:0").await?;
            let beta = second.local_addr()?;
            let b_leaf = Arc::new(listener(&ca, beta)?);
            drop(second);
            b.set_lease_discovery(Some(b_leaf.clone())).await?;
            observe_pair(("alpha", &a_leaf), ("beta", &b_leaf)).await?;
            let initial = lease(&bucket, "alpha").await?;
            let wrong = Arc::new(named_listener(&ca, addr, "mismatch.invalid")?);
            ensure!(a.set_lease_discovery(Some(wrong)).await.is_err());
            ensure!(a.lease_discovery_status() == Published);
            ensure!(lease(&bucket, "alpha").await?["discovery"] == initial["discovery"]);
            let replacement = Arc::new(listener(&ca, addr)?);
            a.set_lease_discovery(Some(replacement.clone())).await?;
            ensure!(a_leaf.observed_peers().is_empty());
            wait_status(&a, Published).await?;
            observe_pair(("alpha", &replacement), ("beta", &b_leaf)).await?;
            let current = lease(&bucket, "alpha").await?;
            ensure!(current["generation"] == initial["generation"]);
            ensure!(current["discovery"]["nonce"] != initial["discovery"]["nonce"]);
            ensure!(
                current["discovery"]["ad"]["certificate"]
                    != initial["discovery"]["ad"]["certificate"]
            );
            let (finished, done) = watch::channel(false);
            let rotate = async {
                Box::pin(rotate_published_leaf(
                    &ca,
                    addr,
                    &bucket,
                    &replacement,
                    &b_leaf,
                ))
                .await?;
                finished.send_replace(true);
                Ok::<_, anyhow::Error>(())
            };
            // Issue commands through beta and verify each acknowledgement
            // independently through gamma, which has no gossip listener.
            let traffic = async {
                let mut acknowledged = 1;
                while !*done.borrow() {
                    acknowledged += 1;
                    let expected = format!("{writer}:{acknowledged}");
                    ensure!(call(&client, &b, reqwest::Method::POST, "/write").await? == expected);
                    ensure!(call(&client, &c, reqwest::Method::GET, "/read").await? == expected);
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
                ensure!(acknowledged > 1, "no writes during rotation");
                Ok::<_, anyhow::Error>(acknowledged)
            };
            let ((), acknowledged) = tokio::try_join!(rotate, traffic)?;
            ensure!(a.lease_discovery_status() == Published);
            let expected = format!("{writer}:{}", acknowledged + 1);
            ensure!(call(&client, &b, reqwest::Method::POST, "/write").await? == expected);

            let mut pending = Box::pin(b_leaf.rotate_at(
                b_leaf.published_session().context("beta session")?,
                u64::MAX,
                credentials(&ca, beta, "localhost")?,
            ));
            ensure!(futures_util::poll!(&mut pending).is_pending());
            b.set_lease_discovery(None).await?;
            ensure!(tokio::time::timeout(Duration::from_secs(1), pending)
                .await?
                .is_err());
            ensure!(b_leaf.published_session().is_none());
            ensure!(b.lease_discovery_status() == Disabled && b_leaf.observed_peers().is_empty());
            let _released = TcpListener::bind(beta).await?;
            // The socket can close before the lease writer gets its next turn.
            tokio::time::timeout(Duration::from_secs(10), async {
                while lease(&bucket, "beta").await?.get("discovery").is_some() {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Ok::<_, anyhow::Error>(())
            })
            .await??;
            observe(&[(&replacement, &[])]).await?;
            ensure!(replacement.last_inbound_session().is_none());
            ensure!(lease(&bucket, "beta").await?.get("discovery").is_none());
            ensure!(call(&client, &c, reqwest::Method::GET, "/read").await? == expected);
            stopped(a).await?;
            let _joined = TcpListener::bind(addr).await?;
            ensure!(replacement.observed_peers().is_empty());
            stopped(b).await?;
            stopped(c).await?;
            Ok::<_, anyhow::Error>(())
        })
        .await;
    domain.shutdown().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lease_discovery_replaces_a_crashed_writer_at_the_same_address() -> Result<()> {
    replace_writer(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a private versioned loopback RustFS bucket"]
async fn rustfs_lease_discovery_replaces_a_crashed_writer_at_the_same_address() -> Result<()> {
    replace_writer(true).await
}

async fn replace_writer(remote: bool) -> Result<()> {
    use tokio::net::TcpListener;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let root = tempfile::tempdir()?;
            let bucket = store(root.path(), remote)?;
            let core = Executor::new("replace-discovery")?;
            let ca = issuer()?;
            let first = TcpListener::bind("127.0.0.1:0").await?;
            let second = TcpListener::bind("127.0.0.1:0").await?;
            let addr = first.local_addr()?;
            let di = Arc::new(listener(&ca, addr)?);
            let dj = Arc::new(listener(&ca, second.local_addr()?)?);
            let next = Arc::new(listener(&ca, addr)?);
            drop((first, second));
            let (config, services) = owner_inputs("leader", root.path(), &core, &bucket).await?;
            let leader = Node::start_with_lease_discovery(
                config,
                services,
                graph(),
                applications("leader", None)?,
                di.clone(),
            )
            .await?;
            let (config, services) = owner_inputs("follower", root.path(), &core, &bucket).await?;
            let follower = Node::start_with_lease_discovery(
                config,
                services,
                graph(),
                applications("follower", None)?,
                dj.clone(),
            )
            .await?;
            ready(&leader).await?;
            ready(&follower).await?;
            observe_pair(("leader", &di), ("follower", &dj)).await?;
            let client = client()?;
            ensure!(call(&client, &leader, reqwest::Method::POST, "/write").await? == "leader:1");
            ensure!(call(&client, &follower, reqwest::Method::GET, "/read").await? == "leader:1");
            let old = lease(&bucket, "leader").await?;
            ensure!(old["discovery"]["nonce"].is_array());
            ensure!(old["discovery"]["ad"]["address"] == addr.to_string());
            leader.cancel().await?;
            ensure!(di.observed_peers().is_empty() && di.last_inbound_session().is_none());
            let fresh = root.path().join("fresh");
            let (config, services) = owner_inputs("leader", &fresh, &core, &bucket).await?;
            let recovered = Node::start_with_lease_discovery(
                config,
                services,
                graph(),
                applications("recovered", None)?,
                next.clone(),
            )
            .await?;
            ready(&recovered).await?;
            wait_status(&recovered, FleetLeaseDiscoveryStatus::Published).await?;
            observe_pair(("leader", &next), ("follower", &dj)).await?;
            let new = lease(&bucket, "leader").await?;
            ensure!(
                new["generation"] == recovered.info().lease_generation
                    && new["generation"] != old["generation"]
            );
            ensure!(new["discovery"]["ad"]["address"] == old["discovery"]["ad"]["address"]);
            ensure!(new["discovery"]["nonce"] != old["discovery"]["nonce"]);
            ensure!(new["discovery"]["ad"]["certificate"] != old["discovery"]["ad"]["certificate"]);
            ensure!(
                call(&client, &recovered, reqwest::Method::GET, "/read").await? == "recovered:1"
            );
            ensure!(
                call(&client, &follower, reqwest::Method::POST, "/write").await? == "recovered:2"
            );
            stopped(recovered).await?;
            stopped(follower).await?;
            Ok::<_, anyhow::Error>(())
        })
        .await;
    domain.shutdown().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_fleet_discovers_lease_peers_rotates_and_serves_without_gossip() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let root = tempfile::tempdir()?;
            let bucket = Bucket::open_dev(&root.path().join("fleet.sqlite"))?;
            let core = Executor::new("fleet-discovery")?;
            let a = owner("alpha", root.path(), &core, &bucket).await?;
            let b = owner("beta", root.path(), &core, &bucket).await?;
            let c = owner("gamma", root.path(), &core, &bucket).await?;
            for node in [&a, &b, &c] {
                ready(node).await?;
                ensure!(lease(&bucket, &node.info().node)
                    .await?
                    .get("discovery")
                    .is_none());
            }
            let ca = issuer()?;
            let mut sockets = Vec::new();
            for _ in 0..3 {
                sockets.push(tokio::net::TcpListener::bind("127.0.0.1:0").await?);
            }
            let da = listener(&ca, sockets[0].local_addr()?)?;
            let db = listener(&ca, sockets[1].local_addr()?)?;
            let third = sockets[2].local_addr()?;
            let dc = listener(&ca, third)?;
            let replacement = listener(&ca, third)?;
            drop(sockets);
            let client = client()?;
            let (stop, rx) = watch::channel(false);
            let wrong = named_listener(&ca, third, "mismatch.invalid")?;
            let denied = tokio::time::timeout(
                Duration::from_secs(3),
                c.run_lease_discovery(&wrong, rx.clone()),
            )
            .await?;
            ensure!(denied.is_err() && wrong.observed_peers().is_empty());
            ensure!(lease(&bucket, "gamma").await?.get("discovery").is_none());
            let work = async {
                let (pause, pause_rx) = watch::channel(false);
                let first = async {
                    observe(&[
                        (&da, &["beta", "gamma"]),
                        (&db, &["alpha", "gamma"]),
                        (&dc, &["alpha", "beta"]),
                    ])
                    .await?;
                    let initial = lease(&bucket, "gamma").await?;
                    ensure!(initial["generation"] == c.info().lease_generation);
                    ensure!(initial["discovery"]["nonce"].is_array());
                    // Stay connected beyond the first lease. Neither the sample
                    // nor Foca alone can extend a binding.
                    tokio::time::sleep(Duration::from_millis(3200)).await;
                    let next = lease(&bucket, "gamma").await?;
                    ensure!(next["discovery"] == initial["discovery"]);
                    ensure!(
                        next["expires_ms"].as_u64().context("next deadline")?
                            > initial["expires_ms"].as_u64().context("initial deadline")?
                    );
                    observe(&[
                        (&da, &["beta", "gamma"]),
                        (&db, &["alpha", "gamma"]),
                        (&dc, &["alpha", "beta"]),
                    ])
                    .await?;
                    tokio::time::timeout(Duration::from_secs(10), async {
                        loop {
                            let log = &lease(&bucket, "alpha").await?["log"];
                            if log["state"] == "open"
                                && log["ensemble"]
                                    .as_array()
                                    .is_some_and(|members| !members.is_empty())
                            {
                                return Ok::<_, anyhow::Error>(());
                            }
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                    })
                    .await
                    .context("no installed Fleet ensemble")??;
                    let answer = call(&client, &a, reqwest::Method::POST, "/write").await?;
                    let writer = answer
                        .strip_suffix(":1")
                        .context("first Fleet write")?
                        .to_owned();
                    tokio::time::timeout(Duration::from_secs(10), async {
                        while lease(&bucket, &writer).await?["log"]["may_have_fleet_acks"] != true {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                        Ok::<_, anyhow::Error>(())
                    })
                    .await
                    .context("write never reached installed Fleet followers")??;
                    pause.send_replace(true);
                    Ok::<_, anyhow::Error>((initial, writer))
                };
                let ((), (prior, writer)) =
                    tokio::try_join!(c.run_lease_discovery(&dc, pause_rx), first)?;
                ensure!(dc.observed_peers().is_empty());
                observe(&[(&da, &["beta"]), (&db, &["alpha"])]).await?;
                ensure!(lease(&bucket, "gamma").await?.get("discovery").is_none());
                let resumed = async {
                    observe(&[
                        (&da, &["beta", "gamma"]),
                        (&db, &["alpha", "gamma"]),
                        (&replacement, &["alpha", "beta"]),
                    ])
                    .await?;
                    let current = lease(&bucket, "gamma").await?;
                    ensure!(
                        current["generation"] == prior["generation"]
                            && current["lineage"] == prior["lineage"]
                    );
                    ensure!(current["discovery"]["nonce"] != prior["discovery"]["nonce"]);
                    ensure!(
                        current["discovery"]["ad"]["certificate"]
                            != prior["discovery"]["ad"]["certificate"]
                    );
                    ensure!(
                        call(&client, &b, reqwest::Method::POST, "/write").await?
                            == format!("{writer}:2")
                    );
                    stop.send_replace(true);
                    Ok::<_, anyhow::Error>(())
                };
                tokio::try_join!(c.run_lease_discovery(&replacement, rx.clone()), resumed)?;
                Ok::<_, anyhow::Error>(writer)
            };
            let ((), (), writer) = tokio::try_join!(
                a.run_lease_discovery(&da, rx.clone()),
                b.run_lease_discovery(&db, rx.clone()),
                work
            )?;
            tokio::time::timeout(Duration::from_secs(8), async {
                for node in [&a, &b, &c] {
                    while lease(&bucket, &node.info().node)
                        .await?
                        .get("discovery")
                        .is_some()
                    {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                }
                Ok::<_, anyhow::Error>(())
            })
            .await??;
            ensure!(
                call(&client, &c, reqwest::Method::POST, "/write").await? == format!("{writer}:3")
            );
            ensure!(
                call(&client, &a, reqwest::Method::GET, "/read").await? == format!("{writer}:3")
            );
            for node in [c, b, a] {
                stopped(node).await?;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await;
    domain.shutdown().await;
    result?
}
