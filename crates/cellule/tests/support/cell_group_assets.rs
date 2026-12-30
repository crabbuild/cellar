// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Public Assets calls retain source proof, bounded bytes and deployment ownership.
use super::*;
use cellule::{
    assets::{AssetCache, AssetCacheOptions},
    bucket::{Bucket, StorageBackend},
    sdk::{assets::Fetcher, Request},
};

#[derive(Default)]
struct Control {
    calls: AtomicUsize,
    retained: Mutex<Option<(Context, Fetcher)>>,
}

struct Assets(Arc<Control>);

impl Cell for Assets {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::CellRpc { method, .. } = invocation else {
                anyhow::bail!("cell RPC required")
            };
            self.0.calls.fetch_add(1, Ordering::AcqRel);
            let storage = context.storage()?;
            storage.put_json("before", &json!(method))?;
            let asset = context.assets("ASSETS")?;
            ensure!(context.assets("missing").is_err());
            if method == "Stale" {
                let (old, retained) = self
                    .0
                    .retained
                    .lock()
                    .unwrap()
                    .clone()
                    .context("retained capability")?;
                ensure!(asset
                    .fetch_url(&old, "https://assets/plain.txt")
                    .await
                    .is_err());
                ensure!(
                    retained
                        .fetch_url(&context, "https://assets/plain.txt")
                        .await
                        .is_err(),
                    "old host capability retargeted to replacement"
                );
            } else if method == "Discard" {
                let pipe = cellule::sdk::streams::IdentityTransformStream::new();
                let writer = pipe.writable.get_writer()?;
                let request = Request::with_byte_stream(
                    &context,
                    "https://assets/plain.txt",
                    "POST",
                    &cellule::sdk::http::Headers::new(),
                    &pipe.readable,
                )?;
                // This producer never supplies a byte or EOF. Polling it
                // would hang the unchanged original command deadline.
                let response = asset.fetch(&context, request).await?;
                ensure!(response.status == 405 && response.stream.is_none());
                ensure!(
                    writer.closed().await.is_err(),
                    "ignored producer was not cancelled"
                );
            } else if method == "Atomic" {
                let current = context.clone();
                storage
                    .transaction(&context, move |_| async move {
                        let call = asset.fetch_url(&current, "https://assets/plain.txt");
                        // The future must refuse before any external poll inside
                        // the transaction. The existing writer can continue.
                        let error = call.await.err().context("nested assets I/O accepted")?;
                        ensure!(matches!(
                            error.downcast_ref::<CommandFailure>(),
                            Some(CommandFailure::UnsupportedCapability)
                        ));
                        Ok(())
                    })
                    .await?;
            } else {
                let (path, verb, headers, expected, body) = match method.as_str() {
                    "Get" => ("/plain.txt", "GET", vec![], 200, b"shared asset".as_slice()),
                    "Head" => ("/plain.txt", "HEAD", vec![], 200, b"".as_slice()),
                    "Range" => (
                        "/plain.txt",
                        "GET",
                        vec![("range".into(), "bytes=0-5".into())],
                        206,
                        b"shared".as_slice(),
                    ),
                    "Post" => (
                        "/plain.txt",
                        "POST",
                        vec![],
                        405,
                        b"Method not allowed".as_slice(),
                    ),
                    "Missing" => ("/absent", "GET", vec![], 404, b"absent".as_slice()),
                    "Fresh" => ("/雪.txt", "GET", vec![], 200, b"snow".as_slice()),
                    "Proof" => ("/gone.txt", "GET", vec![], 200, b"".as_slice()),
                    _ => anyhow::bail!("unexpected assets method"),
                };
                let response = asset
                    .fetch(
                        &context,
                        Request {
                            url: format!("https://assets{path}"),
                            method: verb.into(),
                            headers,
                            body: cellule::engine_api::RequestBody::Bytes(
                                b"ignored request body".to_vec().into(),
                            ),
                            entrypoint: None,
                        },
                    )
                    .await?;
                ensure!(
                    response.status == expected
                        && response.body == body
                        && response.stream.is_none(),
                    "unbounded or incorrect assets response"
                );
                if method == "Get" {
                    *self.0.retained.lock().unwrap() = Some((context.clone(), asset));
                }
            }
            ensure!(
                storage.get_json("before")? == Some(json!(method)),
                "source writer was not resumed"
            );
            storage.put_json("after", &json!(method))?;
            Ok(Output::Rpc(RpcData::Json("\"checked\"".into())))
        })
    }
}

pub async fn qualify(real: bool) -> Result<()> {
    let mut failures = Vec::new();
    for rooted in [false, true] {
        for minimum in [Durability::Quorum, Durability::S3] {
            if let Err(error) = run(rooted, minimum, real).await {
                failures.push(format!("extents={rooted} minimum={minimum:?}: {error:#}"));
            }
        }
    }
    ensure!(
        failures.is_empty(),
        "Assets profiles failed: {}",
        failures.join("; ")
    );
    Ok(())
}

async fn run(rooted: bool, minimum: Durability, real: bool) -> Result<()> {
    let control = Arc::new(Control::default());
    let observed = control.clone();
    let mut class = RaftClass::new("Counter", 1, [161; 32])?.initializer([162; 32], |_, tx| {
        tx.storage()?.put_json("before", &json!(null))
    })?;
    for (i, method) in [
        "Get", "Head", "Range", "Post", "Missing", "Fresh", "Stale", "Atomic", "Proof", "Discard",
    ]
    .iter()
    .enumerate()
    {
        class = class.json_cell_rpc(*method, [163 + i as u8; 32])?;
    }
    let application = Arc::new(
        Registry::new(|_, _| Box::pin(async { Ok(Output::Done) }))
            .raft_cell(class, move |_, _| Ok(Arc::new(Assets(observed.clone()))))?,
    );
    let deployment = asset_fixture::graph("shared-assets", "", None, Vec::new()).primary;
    let config = deployment.options.clone();
    application.validate_deployment(&deployment)?;
    let backing: Arc<dyn object_store::ObjectStore> = if real {
        rustfs::store(
            if minimum == Durability::S3 {
                "assets-s3"
            } else {
                "assets-quorum"
            },
            rooted,
        )?
    } else {
        Arc::new(object_store::memory::InMemory::new())
    };
    let store = Arc::new(catalog_fault::Store::around(backing.clone()));
    let asset_store = Arc::new(catalog_fault::Store::around(backing));
    let bucket = Bucket::from_clients(
        asset_store.clone(),
        asset_store.clone(),
        Arc::new(managed_fixture::NoListing),
        StorageBackend::S3,
        "assets".into(),
        "asset-fixture/".into(),
    )?;
    let cache_root = tempfile::tempdir()?;
    let cache = AssetCache::new(AssetCacheOptions::new(cache_root.path().join("cache")))?;
    let mut fixture =
        Fixture::with_application(rooted, "Counter", application, store.clone()).await?;
    let domain = fixture.domain.clone();
    let resolver = domain
        .run(async {
            asset_fixture::resolver(
                &bucket,
                "asset-fixture/deploy",
                b"shared asset",
                "404-page",
                &cache,
            )
            .await
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(std::convert::identity);
    fixture.assets = Some(match resolver {
        Ok(resolver) => resolver,
        Err(error) => {
            domain.shutdown().await;
            return Err(error).context("prepare Assets deployment");
        }
    });
    fixture.configuration = Some(config);
    fixture.sql_workers = 1;
    let started = Box::pin(ManagedCluster::start_with_applications(
        fixture,
        &[],
        ArchiveSetup::Initialized,
        false,
        None,
        FirstGroupSetup::Normal,
    ))
    .await;
    let mut cluster = match started {
        Ok(cluster) => cluster,
        Err(error) => {
            domain.shutdown().await;
            return Err(error).context("start Assets voters");
        }
    };
    let work = domain
        .run(async {
            let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
            let history = CellHistory {
                cluster: cluster.history.cluster,
                namespace: cluster.history.namespace,
                cell: CellId::new("Counter:assets")?,
                incarnation: IncarnationId::new([163; 16])?,
            };
            let cell = cluster.hosts[leader].cell(history.clone())?;
            cell.enroll(
                CellEnrollmentRequest {
                    creation: ProposalId::new([164; 16])?,
                    durability: minimum,
                },
                TIMEOUT,
            )
            .await?;
            let original_options = interleaving::command(165, 1, minimum)?;
            ensure!(original_options.timeout == Duration::from_secs(5));
            let original = cell
                .command(
                    &cell.contract("Get")?,
                    b"{}".to_vec(),
                    original_options.clone(),
                )
                .await?;
            ensure!(original.result == b"\"checked\"" && original.durability == minimum);
            for (sequence, method) in [
                (2, "Head"),
                (3, "Range"),
                (4, "Post"),
                (5, "Missing"),
                (6, "Atomic"),
                (7, "Discard"),
            ] {
                cell.command(
                    &cell.contract(method)?,
                    b"{}".to_vec(),
                    interleaving::command(165, sequence, minimum)?,
                )
                .await
                .with_context(|| format!("Assets {method}{sequence}"))?;
            }
            let before = control.calls.load(Ordering::Acquire);
            Box::pin(bindings::restart(&mut cluster)).await?;
            let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
            let cell = cluster.hosts[leader].cell(history)?;
            let replay = cell
                .command(&cell.contract("Get")?, b"{}".to_vec(), original_options)
                .await?;
            ensure!(
                replay.id == original.id
                    && replay.result == original.result
                    && replay.witness.group == original.witness.group
                    && replay.version.history == original.version.history
                    && replay.durability == original.durability
            );
            ensure!(
                control.calls.load(Ordering::Acquire) == before,
                "retained receipt repeated assets work"
            );
            for (sequence, method) in [(8, "Stale"), (9, "Fresh")] {
                cell.command(
                    &cell.contract(method)?,
                    b"{}".to_vec(),
                    interleaving::command(165, sequence, minimum)?,
                )
                .await?;
            }
            if minimum == Durability::S3 {
                // This indexed, uncached object must never be requested when the
                // source checkpoint cannot acquire its required archive proof.
                *asset_store.denied_prefix.lock().unwrap() =
                    Some(object_store::path::Path::from(""));
                let before = asset_store.denied_prefix_reads.load(Ordering::Acquire);
                store
                    .deny_group_archive_writes
                    .store(true, Ordering::Release);
                let calls_before = control.calls.load(Ordering::Acquire);
                let result = cell
                    .command(
                        &cell.contract("Proof")?,
                        b"{}".to_vec(),
                        interleaving::command(165, 10, minimum)?,
                    )
                    .await;
                store
                    .deny_group_archive_writes
                    .store(false, Ordering::Release);
                ensure!(
                    result.is_err(),
                    "asset fetch acknowledged without source S3 proof"
                );
                ensure!(
                    control.calls.load(Ordering::Acquire) == calls_before + 1,
                    "source-proof control refused before its public callback"
                );
                ensure!(store.denied_group_archive_writes.load(Ordering::Acquire) > 0);
                ensure!(
                    asset_store.denied_prefix_reads.load(Ordering::Acquire) == before,
                    "asset bytes requested before source S3 proof"
                );
                // Keep the read trap armed through shutdown: restoring the archive
                // must not let an expired original caller enter Assets later.
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(std::convert::identity);
    control.retained.lock().unwrap().take();
    let joined =
        managed_fixture::close_group_nodes(std::mem::take(&mut cluster.nodes), &cluster.hosts)
            .await;
    if work.is_err() || joined.is_err() {
        for root in std::mem::take(&mut cluster.roots) {
            eprintln!("retained Assets voter: {}", root.keep().display());
        }
    }
    domain.shutdown().await;
    if minimum == Durability::S3 {
        ensure!(
            asset_store.denied_prefix_reads.load(Ordering::Acquire) == 0,
            "expired source performed a late asset read"
        );
    }
    match (work, joined) {
        (Ok(()), Ok(())) => {
            eprintln!("CG17_ASSETS_PROFILE extents={rooted} minimum={minimum:?} real_rustfs={real} PASSED");
            Ok(())
        }
        (work, joined) => anyhow::bail!("Assets work={work:?}; shutdown={joined:?}"),
    }
}
