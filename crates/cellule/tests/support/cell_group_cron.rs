// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The public cron declaration arms itself, checkpoints before handler entry,
//! and resumes the same occurrence after every voter has joined shutdown.

use super::*;
use cellule::raft::hosting::{LogOpenMode, NodeRaft};
use cellule::sdk::ShutdownMode;

const SCRIPT: &str = "shared-cron-service";
const RETRY: &str = "* * * * *";
const NO_RETRY: &str = "*/1 * * * *";

#[derive(Default)]
struct Observed {
    calls: Mutex<Vec<(String, i64)>>,
    changed: Notify,
    dropped: Notify,
    previous: Mutex<Option<Context>>,
}

struct Dropped(Arc<Observed>);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.dropped.notify_one();
    }
}

pub fn validate_contracts() -> Result<()> {
    let workflow_only = Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_workflow(
        "Orders",
        [236; 32],
        |_, _, _| Box::pin(async { Ok(cellule_native::clone::StructuredValue::undefined()) }),
    )?;
    let mut workflow_deployment = managed_fixture::graph::graph(SCRIPT, "", Vec::new()).primary;
    workflow_deployment.options.do_classes = vec![cellule::deploy::workflow_class(SCRIPT)];
    workflow_deployment.options.workflow_bindings = vec![cellule::engine_api::WorkflowBinding {
        environment: "WF".into(),
        workflow: "orders".into(),
        class: "Orders".into(),
        settings: Default::default(),
    }];
    workflow_deployment.crons = vec![RETRY.into()];
    workflow_only.validate_deployment(&workflow_deployment)?;
    workflow_only.resolve_raft_class(cellule_logic::cron::RESERVED_CLASS)?;
    let scheduled_only = Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_workflow(
        "Orders",
        [236; 32],
        |_, _, _| Box::pin(async { Ok(cellule_native::clone::StructuredValue::undefined()) }),
    )?;
    workflow_deployment.crons.clear();
    workflow_deployment.options.workflow_bindings[0]
        .settings
        .schedules = vec![RETRY.into()];
    scheduled_only.validate_deployment(&workflow_deployment)?;
    scheduled_only.resolve_raft_class(cellule_logic::cron::RESERVED_CLASS)?;
    workflow_deployment.options.workflow_bindings[0]
        .settings
        .schedules
        .clear();
    ensure!(
        scheduled_only
            .validate_deployment(&workflow_deployment)
            .is_err(),
        "Workflow schedule removal discarded the installed cron contract"
    );
    ensure!(RaftClass::new(cellule_logic::cron::RESERVED_CLASS, 1, [237; 32]).is_err());
    let make = || -> Result<Registry> {
        Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_primitives()
    };
    let mut deployment = managed_fixture::graph::graph(SCRIPT, "", Vec::new()).primary;
    deployment.crons = vec![RETRY.into()];
    let fleet = Registry::new(|_, _| Box::pin(async { Ok(Output::Done) }));
    fleet.validate_deployment(&deployment)?;
    ensure!(
        fleet
            .resolve_raft_class(cellule_logic::cron::RESERVED_CLASS)
            .is_err(),
        "ordinary cron selected a Raft backend without opting in"
    );
    let application = make()?;
    application.validate_deployment(&deployment)?;
    let digest = application
        .resolve_raft_class(cellule_logic::cron::RESERVED_CLASS)?
        .schema_digest();
    application.validate_deployment(&deployment)?;
    deployment.crons = vec![NO_RETRY.into()];
    ensure!(
        application.validate_deployment(&deployment).is_err(),
        "changed cron contract was admitted"
    );
    ensure!(
        application
            .resolve_raft_class(cellule_logic::cron::RESERVED_CLASS)?
            .schema_digest()
            == digest
    );
    deployment.crons.clear();
    ensure!(
        application.validate_deployment(&deployment).is_err(),
        "cron removal silently discarded obligations"
    );
    deployment.crons = vec!["invalid".into()];
    let invalid = make()?;
    ensure!(invalid.validate_deployment(&deployment).is_err());
    ensure!(invalid
        .resolve_raft_class(cellule_logic::cron::RESERVED_CLASS)
        .is_err());
    ensure!(
        application.raft_primitives().is_err(),
        "backend selection changed after admission"
    );
    deployment.crons = vec![RETRY.into()];
    deployment.options.src = "unimplemented adapter".into();
    let unavailable = make()?;
    ensure!(unavailable.validate_deployment(&deployment).is_err());
    ensure!(unavailable
        .resolve_raft_class(cellule_logic::cron::RESERVED_CLASS)
        .is_err());
    let services = make()?;
    let mut options = configuration::options(SCRIPT);
    options.sql_bindings.push(("SQL".into(), "db".into()));
    options.kv_bindings.push(("KV".into(), "kv".into()));
    options
        .queue_bindings
        .push(cellule::engine_api::QueueBinding {
            environment: "QUEUE".into(),
            queue: "Queue:work".into(),
            delivery_delay: 0,
        });
    services.validate_configuration(&options)?;
    for class in [
        "__SQLDatabase",
        cellule_logic::kv::RESERVED_CLASS,
        cellule_logic::queue::RESERVED_CLASS,
    ] {
        ensure!(services.resolve_raft_class(class)?.name() == class);
    }
    let combined = make()?.raft_workflow("Orders", [236; 32], |_, _, _| {
        Box::pin(async { Ok(cellule_native::clone::StructuredValue::undefined()) })
    })?;
    options
        .do_classes
        .push(cellule::deploy::workflow_class(SCRIPT));
    options.workflow_bindings = workflow_deployment.options.workflow_bindings.clone();
    options.workflow_bindings[0].settings.schedules = vec![RETRY.into()];
    let mut combined_deployment = managed_fixture::graph::graph(SCRIPT, "", Vec::new()).primary;
    combined_deployment.options = options;
    combined_deployment.crons = vec![NO_RETRY.into()];
    combined.validate_deployment(&combined_deployment)?;
    for class in [
        "__SQLDatabase".into(),
        cellule_logic::kv::RESERVED_CLASS.into(),
        cellule_logic::queue::RESERVED_CLASS.into(),
        cellule::deploy::workflow_class(SCRIPT),
        cellule_logic::cron::RESERVED_CLASS.into(),
    ] {
        ensure!(combined.resolve_raft_class(&class)?.name() == class);
    }
    ensure!(
        combined
            .raft_workflow("Later", [238; 32], |_, _, _| {
                Box::pin(async { Ok(cellule_native::clone::StructuredValue::undefined()) })
            })
            .is_err(),
        "Workflow registration changed after shared service admission"
    );
    let mut missing = configuration::options(SCRIPT);
    missing.do_classes.push("Absent".into());
    ensure!(
        make()?.validate_configuration(&missing).is_err(),
        "selected primitives fell back to an ordinary cell factory"
    );
    Ok(())
}

async fn entries(
    observed: &Observed,
    count: usize,
    timeout: Duration,
) -> Result<Vec<(String, i64)>> {
    cellule::asyncrt::timeout(timeout, async {
        loop {
            let changed = observed.changed.notified();
            let calls = observed.calls.lock().unwrap().clone();
            if calls.len() >= count {
                return calls;
            }
            changed.await;
        }
    })
    .await
    .map_err(Into::into)
}

async fn page(cell: &RaftCellHandle, serial: u8) -> Result<serde_json::Value> {
    let result = cell
        .query(
            ProposalId::new([serial; 16])?,
            &cell.contract("__cronHistory")?,
            b"{}".to_vec(),
            QueryOptions {
                consistency: QueryConsistency::Linearizable,
                ..Default::default()
            },
        )
        .await?;
    Ok(serde_json::from_slice(&result.result)?)
}

async fn operator_page(cluster: &ManagedCluster, index: usize) -> Result<serde_json::Value> {
    let node = &cluster.nodes[index];
    let path = format!(
        "/runtime/{}?inspection=cron_history_v1",
        cellule_logic::cron::reserved_cell(SCRIPT)
    );
    let body = b"{}".to_vec();
    let auth = cellule::peer_auth::PeerAuth::new([11; 32], "cron-operator")?;
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(TIMEOUT)
        .build()?;
    let response = auth
        .sign(
            http.post(format!("http://{}{path}", node.info().internal_address)),
            "POST",
            &path,
            &body,
            &node.info().node,
        )?
        .body(body)
        .send()
        .await?;
    let status = response.status();
    let value: serde_json::Value = response.json().await?;
    ensure!(
        status == reqwest::StatusCode::OK,
        "cron history operator: {status} {value}"
    );
    Ok(value["result"].clone())
}

pub async fn qualify(real: bool) -> Result<()> {
    for rooted in [false, true] {
        for minimum in [Durability::Quorum, Durability::S3] {
            case(real, rooted, minimum).await.with_context(|| {
                format!("cron RustFS={real} extents={rooted} minimum={minimum:?}")
            })?;
        }
    }
    Ok(())
}

async fn case(real: bool, rooted: bool, minimum: Durability) -> Result<()> {
    let backend = real
        .then(|| {
            rustfs::StoreConfig::load(
                if minimum == Durability::S3 {
                    "cron-s3"
                } else {
                    "cron-quorum"
                },
                rooted,
            )
        })
        .transpose()?;
    let store = Arc::new(match &backend {
        Some(config) => catalog_fault::Store::around(config.open(None)?),
        None => catalog_fault::Store::default(),
    });
    let observed = Arc::new(Observed::default());
    let captured = observed.clone();
    let application = Arc::new(
        Registry::new(move |context, invocation| {
            let observed = captured.clone();
            Box::pin(async move {
                let Invocation::Scheduled(controller) = invocation else {
                    anyhow::bail!("expected scheduled invocation")
                };
                ensure!(context.identity().is_none() && context.storage().is_err());
                ensure!(context.var("CRON_VALUE") == Some("admitted"));
                if let Some(previous) = observed.previous.lock().unwrap().replace(context) {
                    ensure!(
                        previous.wait_until(async { Ok(()) }).is_err(),
                        "retired scheduled Context survived"
                    );
                }
                let attempt = {
                    let mut calls = observed.calls.lock().unwrap();
                    calls.push((controller.cron.clone(), controller.scheduled_ms));
                    calls
                        .iter()
                        .filter(|(expression, _)| expression == RETRY)
                        .count()
                };
                observed.changed.notify_one();
                if controller.cron == NO_RETRY {
                    controller.no_retry();
                    anyhow::bail!("this expression declines retry");
                }
                ensure!(controller.cron == RETRY);
                match attempt {
                    1 => {
                        let _dropped = Dropped(observed);
                        std::future::pending::<Result<Output>>().await
                    }
                    2 => anyhow::bail!("retry the interrupted occurrence's known handler error"),
                    _ => Ok(Output::Done),
                }
            })
        })
        .raft_primitives()?,
    );
    let mut options = configuration::options(SCRIPT);
    options.vars.push(("CRON_VALUE".into(), "admitted".into()));
    let crons = vec![RETRY.into(), NO_RETRY.into()];
    let mut deployment = managed_fixture::graph::graph(SCRIPT, "", Vec::new()).primary;
    deployment.options = options.clone();
    deployment.crons = crons.clone();
    application.validate_deployment(&deployment)?;
    let class = application.resolve_raft_class(cellule_logic::cron::RESERVED_CLASS)?;
    let mut fixture =
        Fixture::with_definition_policies(rooted, vec![(class, minimum)], application, store)
            .await?;
    fixture.configuration = Some(options);
    fixture.crons = crons;
    fixture.sql_workers = 1;
    fixture.effects = Some(RaftEffectOptions {
        callback_timeout_ms: 30_000,
        ..Default::default()
    });
    let mut cluster = Box::pin(ManagedCluster::start_with_applications(
        fixture,
        &[],
        ArchiveSetup::Initialized,
        false,
        None,
        FirstGroupSetup::Normal,
    ))
    .await?;
    let domain = cluster.fixtures[0].domain.clone();
    let work = domain
        .run(async {
            // No application traffic initializes the schedule or causes discovery.
            let first = entries(&observed, 1, Duration::from_secs(75)).await?;
            let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
            let id = CellId::new(cellule_logic::cron::reserved_cell(SCRIPT))?;
            let history = cluster.hosts[leader]
                .resolve_cell_history(
                    cluster.history.cluster,
                    cluster.history.namespace,
                    id.clone(),
                    QueryOptions {
                        consistency: QueryConsistency::Linearizable,
                        ..Default::default()
                    },
                )
                .await?
                .context("autonomous cron enrollment")?;
            let cell = cluster.hosts[leader].cell(history.clone())?;
            let started = page(&cell, 240).await?;
            ensure!(
                started["items"]
                    .as_array()
                    .context("cron history")?
                    .iter()
                    .any(|row| { row["scheduled_at"] == first[0].1 && row["status"] == "started" }),
                "handler entry preceded committed occurrence/history"
            );
            let inspected = operator_page(&cluster, (leader + 1) % 3).await?;
            ensure!(inspected["items"]
                .as_array()
                .context("operator cron history")?
                .iter()
                .any(|row| { row["scheduled_at"] == first[0].1 && row["status"] == "started" }));
            let hosts = std::mem::take(&mut cluster.hosts);
            managed_fixture::close_group_nodes(std::mem::take(&mut cluster.nodes), &hosts).await?;
            cellule::asyncrt::timeout(TIMEOUT, observed.dropped.notified()).await?;
            ensure!(
                observed.calls.lock().unwrap().len() == 1,
                "old quorum retried before joined shutdown"
            );
            cluster.peers.clear();
            for (index, fixture) in cluster.fixtures.iter().enumerate() {
                let node = fixture.start_node(cluster.roots[index].path()).await?;
                let (mut config, services) = fixture
                    .config(&node, LogOpenMode::Resume, 141 + index as u8)
                    .await?;
                managed_fixture::archives::configure(&mut config);
                let peer = config.peers[0].clone();
                let started = NodeRaft::new(&node)
                    .start_raft_cells(config, services)
                    .await;
                match started {
                    Ok(host) => {
                        cluster.nodes.push(node);
                        cluster.hosts.push(host);
                        cluster.peers.push(peer);
                    }
                    Err(error) => {
                        node.shutdown(ShutdownMode::Preserve).await?;
                        return Err(error);
                    }
                }
            }
            let calls = entries(&observed, 4, Duration::from_secs(45)).await?;
            ensure!(
                calls[..4]
                    .iter()
                    .all(|(_, occurrence)| *occurrence == first[0].1),
                "restart changed the owed occurrence"
            );
            ensure!(
                calls[..4]
                    .iter()
                    .filter(|(expression, _)| expression == NO_RETRY)
                    .count()
                    == 1
            );
            ensure!(
                calls[..4]
                    .iter()
                    .filter(|(expression, _)| expression == RETRY)
                    .count()
                    == 3
            );
            let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
            let cell = cluster.hosts[leader].cell(history)?;
            cellule::asyncrt::timeout(TIMEOUT, async {
                loop {
                    let history = page(&cell, 241).await?;
                    let rows = history["items"].as_array().context("cron history")?;
                    let completed = rows.iter().any(|row| {
                        row["scheduled_at"] == first[0].1
                            && row["expression"] == RETRY
                            && row["status"] == "completed"
                            && row["attempt"] == 3
                    });
                    let declined = rows.iter().any(|row| {
                        row["scheduled_at"] == first[0].1
                            && row["expression"] == NO_RETRY
                            && row["status"] == "failed_no_retry"
                    });
                    if completed && declined {
                        return Ok::<_, anyhow::Error>(());
                    }
                    cellule::asyncrt::sleep(Duration::from_millis(10)).await;
                }
            })
            .await??;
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
            eprintln!("retained failed cron disk: {}", root.keep().display());
        }
    }
    domain.shutdown().await;
    work?;
    joined
}
