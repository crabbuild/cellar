// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Shared-group critical sections and HTML rewriting through the ordinary SDK.
use super::*;
use cellule::sdk::html_rewriter::{ElementHandlers, HtmlRewriter};
use cellule::sdk::http::Response;

#[derive(Default)]
struct Control {
    constructions: AtomicUsize,
    probes: AtomicUsize,
    entered: Notify,
    release: Notify,
}

struct Auxiliary {
    storage: Storage,
    control: Arc<Control>,
}

fn html() -> Response {
    Response::new(
        200,
        "<a href=\"old\">link</a>",
        vec![("content-type".into(), "text/html".into())],
    )
}

fn rewriter() -> HtmlRewriter {
    HtmlRewriter::new().on(
        "a",
        ElementHandlers::new().element(|context, element| {
            Box::pin(async move {
                // Handlers share the invocation's storage and authority.
                let storage = context.storage()?;
                let count = storage
                    .get_json("rewritten")?
                    .and_then(|value| value.as_u64())
                    .unwrap_or(0)
                    + 1;
                storage.put_json("rewritten", &json!(count))?;
                element.set_attribute("href", "new")
            })
        }),
    )
}

impl Cell for Auxiliary {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::CellRpc { method, .. } = invocation else {
                anyhow::bail!("ordinary RPC required")
            };
            match method.as_str() {
                "Initialized" => ensure!(
                    self.storage.get_json("initialized")? == Some(json!(true)),
                    "handler ran before its constructor's critical section"
                ),
                "Hold" => {
                    // A proven root lets an ordinary wait park; the critical
                    // section is the only difference from "Wait".
                    self.storage.sync().await?;
                    let control = self.control.clone();
                    context
                        .block_concurrency_while(move |context| async move {
                            // No private write precedes the wait, so only this
                            // active block keeps the writer installed.
                            control.entered.notify_one();
                            control.release.notified().await;
                            context.storage()?.put_json("held", &json!(true))?;
                            Ok(())
                        })
                        .await?;
                }
                // The same wait without a critical section lets the writer park.
                "Wait" => {
                    self.storage.sync().await?;
                    self.control.entered.notify_one();
                    self.control.release.notified().await;
                }
                "Probe" => {
                    self.control.probes.fetch_add(1, Ordering::AcqRel);
                }
                "Dropped" => {
                    // Scheduled before the first poll, then joined by the command.
                    drop(context.block_concurrency_while(|context| async move {
                        context.storage()?.put_json("dropped", &json!(true))?;
                        Ok(())
                    }));
                }
                "Nested" => {
                    let value = context
                        .block_concurrency_while(|context| async move {
                            let child = context.clone();
                            // Started without awaiting: the parent still waits.
                            drop(context.block_concurrency_while(move |_| async move {
                                child.storage()?.put_json("child", &json!(true))?;
                                Ok(())
                            }));
                            Ok(7)
                        })
                        .await?;
                    ensure!(
                        value == 7 && self.storage.get_json("child")? == Some(json!(true)),
                        "parent returned before its nested block"
                    );
                }
                "Fail" => {
                    self.storage.put_json("failed", &json!(true))?;
                    let error = context
                        .block_concurrency_while(|_| async move {
                            Err::<(), _>(anyhow::anyhow!("injected critical-section failure"))
                        })
                        .await
                        .err()
                        .context("failed critical section succeeded")?;
                    ensure!(format!("{error:#}").contains("injected critical-section failure"));
                    // Returning success cannot keep the reset invocation's writes.
                }
                "Rewrite" => {
                    let mut rewritten = rewriter().transform(&context, html())?;
                    let body = rewritten.bytes(&context).await?;
                    ensure!(
                        body == b"<a href=\"new\">link</a>",
                        "rewritten body: {}",
                        String::from_utf8_lossy(&body)
                    );
                    ensure!(self.storage.get_json("rewritten")? == Some(json!(1)));
                    // A fetch handler may return the streamed output, which its
                    // invocation drains into the receipt. Dropping it here
                    // cancels the pump, which the command still joins.
                    let streamed = HtmlRewriter::new()
                        .transform(&context, html())?
                        .into_http(&context)?;
                    ensure!(
                        streamed.stream.is_some(),
                        "rewritten output lost its stream"
                    );
                    drop(streamed);
                }
                _ => anyhow::bail!("unknown auxiliary method"),
            }
            Ok(Output::Rpc(RpcData::Json("\"ok\"".into())))
        })
    }
}

async fn read(cell: &RaftCellHandle, key: &str, id: u8) -> Result<serde_json::Value> {
    let result = cell
        .query(
            ProposalId::new([id; 16])?,
            &cell.contract("Read")?,
            key.as_bytes().to_vec(),
            QueryOptions {
                consistency: QueryConsistency::Linearizable,
                ..Default::default()
            },
        )
        .await?;
    Ok(serde_json::from_slice(&result.result)?)
}

async fn run(rooted: bool, minimum: Durability, store: Arc<catalog_fault::Store>) -> Result<()> {
    let control = Arc::new(Control::default());
    let mut class = RaftClass::new("Auxiliary", 1, [221; 32])?
        .initializer([222; 32], |_, tx| {
            tx.storage()?.put_json("initialized", &json!(false))
        })?
        .query("Read", [223; 32], |query, input| {
            let key = std::str::from_utf8(input)?;
            Ok(serde_json::to_vec(
                &query.storage().get_json(key)?.unwrap_or(json!(null)),
            )?)
        })?;
    for (i, method) in [
        "Initialized",
        "Hold",
        "Wait",
        "Probe",
        "Dropped",
        "Nested",
        "Fail",
        "Rewrite",
    ]
    .iter()
    .enumerate()
    {
        class = class.json_cell_rpc(*method, [224 + i as u8; 32])?;
    }
    let observed = control.clone();
    let application = Arc::new(
        Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_cell(
            class,
            move |context, _| {
                observed.constructions.fetch_add(1, Ordering::AcqRel);
                let storage = context.storage()?;
                let initialize = storage.clone();
                // A constructor block gates every invocation of its instance.
                drop(context.block_concurrency_while(move |_| async move {
                    cellule::asyncrt::sleep(Duration::from_millis(20)).await;
                    initialize.put_json("initialized", &json!(true))?;
                    Ok(())
                }));
                Ok(Arc::new(Auxiliary {
                    storage,
                    control: observed.clone(),
                }))
            },
        )?,
    );
    let config = configuration::options("shared-auxiliary");
    application.validate_configuration(&config)?;
    let mut fixture = Fixture::with_application(rooted, "Auxiliary", application, store).await?;
    fixture.configuration = Some(config);
    fixture.sql_workers = 1;
    let domain = fixture.domain.clone();
    let mut cluster = Box::pin(ManagedCluster::start_with_applications(
        fixture,
        &[],
        ArchiveSetup::Initialized,
        false,
        None,
        FirstGroupSetup::Normal,
    ))
    .await?;
    let work = domain
        .run(async {
            let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
            let cell = cluster.hosts[leader].cell(CellHistory {
                cluster: cluster.history.cluster,
                namespace: cluster.history.namespace,
                cell: CellId::new("Auxiliary:critical")?,
                incarnation: IncarnationId::new([221; 16])?,
            })?;
            cell.enroll(
                CellEnrollmentRequest {
                    creation: ProposalId::new([222; 16])?,
                    durability: minimum,
                },
                TIMEOUT,
            )
            .await?;
            // Capture a reference, so concurrent callers can share this closure.
            let handle = &cell;
            let call = move |method: &'static str, client: u8, sequence: u64| {
                let contract = handle.contract(method);
                let options = interleaving::command(client, sequence, minimum);
                async move {
                    handle
                        .command(&contract?, b"{}".to_vec(), options?)
                        .await
                        .with_context(|| format!("auxiliary {method}"))
                }
            };
            call("Initialized", 223, 1).await?;
            ensure!(read(&cell, "initialized", 231).await? == json!(true));

            // Control: an ordinary pending invocation parks its writer, so a
            // probe of the same cell enters while it waits.
            let (waited, parked) = tokio::join!(call("Wait", 223, 2), async {
                cellule::asyncrt::timeout(TIMEOUT, control.entered.notified()).await?;
                let mut probed = Box::pin(call("Probe", 223, 3));
                let early = cellule::asyncrt::timeout(Duration::from_secs(2), &mut probed).await;
                control.release.notify_one();
                match early {
                    Ok(result) => result.map(|_| true),
                    Err(_) => probed.await.map(|_| false),
                }
            });
            waited?;
            ensure!(parked?, "an ordinary pending invocation kept its writer");
            ensure!(control.probes.load(Ordering::Acquire) == 1);

            // A critical section keeps the writer: the probe waits for it.
            let (held, probed) = tokio::join!(call("Hold", 223, 4), async {
                cellule::asyncrt::timeout(TIMEOUT, control.entered.notified()).await?;
                let mut probed = Box::pin(call("Probe", 223, 5));
                let early =
                    cellule::asyncrt::timeout(Duration::from_millis(500), &mut probed).await;
                let entered = control.probes.load(Ordering::Acquire);
                control.release.notify_one();
                ensure!(
                    early.is_err() && entered == 1,
                    "a probe entered a held critical section"
                );
                probed.await
            });
            held?;
            probed?;
            ensure!(control.probes.load(Ordering::Acquire) == 2);
            ensure!(read(&cell, "held", 232).await? == json!(true));

            call("Dropped", 223, 6).await?;
            ensure!(read(&cell, "dropped", 233).await? == json!(true));
            call("Nested", 223, 7).await?;
            ensure!(read(&cell, "child", 234).await? == json!(true));

            let constructions = control.constructions.load(Ordering::Acquire);
            ensure!(
                call("Fail", 223, 8).await.is_err(),
                "a failed critical section committed its invocation"
            );
            ensure!(read(&cell, "failed", 235).await? == json!(null));
            // The failed invocation recorded no receipt, so sequence 8 is still
            // this client's next one. Later calls use a fresh client.
            call("Probe", 224, 1).await?;
            ensure!(
                control.constructions.load(Ordering::Acquire) == constructions + 1,
                "a reset instance was reused"
            );

            call("Rewrite", 224, 2).await?;
            ensure!(read(&cell, "rewritten", 236).await? == json!(1));
            eprintln!(
                "CG17_AUXILIARY_PROFILE extents={rooted} minimum={minimum:?} constructions={} PASSED",
                control.constructions.load(Ordering::Acquire)
            );
            Ok::<_, anyhow::Error>(())
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(std::convert::identity);
    let joined =
        managed_fixture::close_group_nodes(std::mem::take(&mut cluster.nodes), &cluster.hosts)
            .await;
    if work.is_err() || joined.is_err() {
        for root in std::mem::take(&mut cluster.roots) {
            eprintln!("retained auxiliary voter disk: {}", root.keep().display());
        }
    }
    domain.shutdown().await;
    work?;
    joined
}

pub async fn qualify(real_rustfs: bool) -> Result<()> {
    let mut failures = Vec::new();
    for rooted in [false, true] {
        for minimum in [Durability::Quorum, Durability::S3] {
            let store = Arc::new(if real_rustfs {
                catalog_fault::Store::around(rustfs::store(
                    if minimum == Durability::S3 {
                        "auxiliary-s3"
                    } else {
                        "auxiliary-quorum"
                    },
                    rooted,
                )?)
            } else {
                catalog_fault::Store::default()
            });
            if let Err(error) = Box::pin(run(rooted, minimum, store)).await {
                eprintln!("auxiliary extents={rooted} minimum={minimum:?}: FAILED: {error:?}");
                failures.push(error.context(format!(
                    "auxiliary RustFS={real_rustfs} extents={rooted} minimum={minimum:?}"
                )));
            }
        }
    }
    let count = failures.len();
    match failures.into_iter().next() {
        None => Ok(()),
        Some(error) => {
            Err(error.context(format!("{count} of four auxiliary configurations failed")))
        }
    }
}
