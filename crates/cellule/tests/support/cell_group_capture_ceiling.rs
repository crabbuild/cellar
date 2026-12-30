// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use cellule::raft::verification::cell_groups::{dispatch_fault, DispatchFault};
use std::sync::atomic::AtomicBool;

const CAPTURE_PAGES: u64 = 32;
const IMAGE_BYTES: u64 = 256 * 1024;
const BODY_PAGES: u64 = 6;
const BODY_BYTES: u64 = BODY_PAGES * (4096 - 4);
const CHUNKS: u64 = 7;
const SCRIPT: &str = "capture-ceiling-service";
const TARGET: &str = "capture-target";

struct CaptureCell {
    storage: Storage,
    attempted: Option<Arc<Notify>>,
    final_sql_complete: AtomicBool,
}

impl Drop for CaptureCell {
    fn drop(&mut self) {
        if let Some(attempted) = &self.attempted {
            if self.final_sql_complete.load(Ordering::Relaxed) {
                // The host discards the failed private capture before retiring
                // this activation. The live call can no longer publish it.
                attempted.notify_one();
            }
        }
    }
}

impl Cell for CaptureCell {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::CellRpc { method, .. } = invocation else {
                anyhow::bail!("cell RPC required");
            };
            match method.as_str() {
                "Seed" => {
                    self.storage.sql(
                        "INSERT INTO pressure(body) VALUES(zeroblob(?1))",
                        &[json!(BODY_BYTES)],
                    )?;
                }
                "Capture" => {
                    self.storage.put_json("value", &json!(1))?;
                    self.storage.sync().await?;
                    let before = self.storage.sql_database_size()?;
                    ensure!(before < IMAGE_BYTES);
                    // Each same-width row owns six overflow pages. Each seed
                    // fits alone, but replacing all seven dirties 42 pages in
                    // one final transaction, plus the counter and receipt.
                    let (_, _, changed) = self.storage.sql(
                        "UPDATE pressure SET body=CAST(printf('%.*c',length(body),'r') AS BLOB)",
                        &[],
                    )?;
                    ensure!(changed == CHUNKS && changed * BODY_PAGES > CAPTURE_PAGES);
                    self.storage.put_json("value", &json!(2))?;
                    ensure!(self.storage.sql_database_size()? == before);
                    self.final_sql_complete.store(true, Ordering::Relaxed);
                }
                "Relay" => {
                    let response = context
                        .namespace("CAPTURE_TARGET")?
                        .get_by_name(TARGET)
                        .rpc(&context, "Capture", RpcData::Json("{}".into()))
                        .await?;
                    return Ok(Output::Rpc(response));
                }
                "Noop" => (),
                _ => anyhow::bail!("unknown method {method}"),
            }
            Ok(Output::Rpc(RpcData::Json("true".into())))
        })
    }
}

pub(super) async fn qualify(rooted: bool) -> Result<()> {
    qualify_profile(rooted, None).await
}

pub(super) async fn qualify_binding() -> Result<()> {
    qualify_profile(false, Some(Arc::new(Notify::new()))).await
}

async fn qualify_profile(rooted: bool, attempted: Option<Arc<Notify>>) -> Result<()> {
    let mut class = RaftClass::new("Counter", 1, [101; 32])?
        .initializer([102; 32], |_, tx| {
            tx.execute_batch("CREATE TABLE pressure(id INTEGER PRIMARY KEY,body BLOB NOT NULL);")?;
            tx.storage()?.put_json("value", &json!(0))
        })?
        .json_cell_rpc("Seed", [103; 32])?
        .json_cell_rpc("Noop", [104; 32])?
        .query("Read", [106; 32], |query, _| {
            let storage = query.storage();
            let (_, untouched, _) = storage.sql(
                "SELECT count(*) FROM pressure WHERE body=zeroblob(length(body))",
                &[],
            )?;
            Ok(serde_json::to_vec(&json!({
                "value": storage.get_json("value")?,
                "untouched": untouched[0][0],
                "bytes": storage.sql_database_size()?,
            }))?)
        })?;
    if attempted.is_some() {
        class = class
            .cell_rpc("Capture", [105; 32])?
            .json_cell_rpc("Relay", [107; 32])?;
    } else {
        class = class.json_cell_rpc("Capture", [105; 32])?;
    }
    let observer = attempted.clone();
    let application = Arc::new(
        Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_cell(
            class,
            move |context, _| {
                Ok(Arc::new(CaptureCell {
                    storage: context.storage()?,
                    attempted: observer.clone(),
                    final_sql_complete: AtomicBool::new(false),
                }))
            },
        )?,
    );
    let mut configuration = configuration::options(SCRIPT);
    configuration.do_classes = vec!["Counter".into()];
    if attempted.is_some() {
        configuration.bindings = vec![("CAPTURE_TARGET".into(), "Counter".into())];
    }
    application.validate_deployment(&configuration::deployment(configuration.clone()))?;
    let mut fixture = Fixture::with_application(
        rooted,
        "Counter",
        application,
        Arc::new(catalog_fault::Store::default()),
    )
    .await?;
    fixture.configuration = Some(configuration);
    fixture.sql_workers = 1;
    fixture.max_capture_pages = Some(CAPTURE_PAGES);
    fixture.max_cell_image_bytes = Some(IMAGE_BYTES);
    fixture.max_retained_receipts = Some(12);
    fixture.max_client_identities = 3;

    let mut cluster = Box::pin(ManagedCluster::start_with_applications(
        fixture,
        &[],
        ArchiveSetup::Disabled,
        false,
        None,
        FirstGroupSetup::Normal,
    ))
    .await?;
    let domain = cluster.fixtures[0].domain.clone();
    let outcome = domain
        .run(async {
            match attempted {
                Some(attempted) => exercise_binding(&cluster, attempted).await,
                None => exercise(&cluster, rooted).await,
            }
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(std::convert::identity);
    let closed =
        managed_fixture::close_group_nodes(std::mem::take(&mut cluster.nodes), &cluster.hosts)
            .await;
    if outcome.is_err() || closed.is_err() {
        for root in std::mem::take(&mut cluster.roots) {
            eprintln!("retained WAL capture voter: {}", root.keep().display());
        }
    }
    domain.shutdown().await;
    outcome?;
    closed
}

async fn exercise(cluster: &ManagedCluster, rooted: bool) -> Result<()> {
    let group = cluster.history;
    let leader = managed_fixture::leader(&cluster.hosts, group).await?;
    let cell = cluster.hosts[leader].cell(CellHistory {
        cluster: group.cluster,
        namespace: group.namespace,
        cell: CellId::new("Counter:capture-ceiling")?,
        incarnation: IncarnationId::new([152; 16])?,
    })?;
    cell.enroll(
        CellEnrollmentRequest {
            creation: ProposalId::new([153; 16])?,
            durability: Durability::Quorum,
        },
        TIMEOUT,
    )
    .await?;
    let noop = cell.contract("Noop")?;
    let input = b"{}".to_vec();
    seed_target(&cell).await?;
    let mut other = bindings::options(1, Durability::Quorum)?;
    other.id = CommandId::new(ClientId::new([154; 16])?, 1)?;
    let base = cell.command(&noop, input.clone(), other).await?;
    let read = cell.contract("Read")?;
    let prior = cell
        .query(
            ProposalId::new([155; 16])?,
            &read,
            vec![],
            QueryOptions::default(),
        )
        .await?;
    let prior: serde_json::Value = serde_json::from_slice(&prior.result)?;
    ensure!(prior["value"] == 0 && prior["untouched"] == CHUNKS);

    let command = cell.contract("Capture")?;
    let original = bindings::options(10, Durability::Quorum)?;
    let error = cell
        .command(&command, input.clone(), original.clone())
        .await
        .err()
        .context("over-budget private capture returned a result")?;
    ensure!(error.command == original.id && error.ambiguous);
    ensure!(
        matches!(dispatch_fault(error.cause.as_ref()), Some(DispatchFault::Execution(ExecutionError::Storage(cause))) if cause.chain().any(|reason| reason.to_string().contains("capture decoded output exceeds its bounds"))),
        "expected WAL capture refusal before preparing the final mutation: {error}"
    );

    let checkpoint = cell
        .query(
            ProposalId::new([156; 16])?,
            &read,
            vec![],
            QueryOptions::default(),
        )
        .await?;
    ensure!(checkpoint.version.sequence.get() == base.version.sequence.get() + 1);
    let committed: serde_json::Value = serde_json::from_slice(&checkpoint.result)?;
    ensure!(committed["value"] == 1 && committed["untouched"] == CHUNKS);
    ensure!(committed["bytes"] == prior["bytes"]);

    let refusal = binding_recovery::interrupted_receipt(
        &cell,
        &CellReceiptRequest {
            id: original.id,
            contract: command.clone(),
            input: input.clone(),
            durability: original.durability,
        },
    )
    .await?;
    ensure!(
        refusal
            == CommandFailure::Interrupted {
                command: original.id,
                checkpoints: 1
            },
        "capture settlement must preserve the original command and first checkpoint"
    );
    let error = cell
        .command(&command, input, original)
        .await
        .err()
        .context("interrupted capture produced a successful replay")?;
    ensure!(!error.ambiguous && error.cause.refusal() == Some(&refusal));
    let settled = cell
        .query(
            ProposalId::new([157; 16])?,
            &read,
            vec![],
            QueryOptions::default(),
        )
        .await?;
    ensure!(settled.result == checkpoint.result);
    ensure!(settled.version.sequence.get() == checkpoint.version.sequence.get() + 1);
    ensure!(
        matches!(
            settled.version.image.commitment,
            cellule::raft::verification::cell_groups::CellImageCommitment::Extents { .. }
        ) == rooted
    );
    Ok(())
}

async fn seed_target(cell: &RaftCellHandle) -> Result<CommandReceipt> {
    let seed = cell.contract("Seed")?;
    let noop = cell.contract("Noop")?;
    let input = b"{}".to_vec();
    let mut last = None;
    for sequence in 1..=9 {
        let contract = if sequence <= CHUNKS { &seed } else { &noop };
        last = Some(
            cell.command(
                contract,
                input.clone(),
                bindings::options(sequence, Durability::Quorum)?,
            )
            .await?,
        );
    }
    last.context("target must retain its exact initial receipts")
}

async fn exercise_binding(cluster: &ManagedCluster, attempted: Arc<Notify>) -> Result<()> {
    let group = cluster.history;
    let leader = managed_fixture::leader(&cluster.hosts, group).await?;
    let host = &cluster.hosts[leader];
    let namespace = cellule_native::cell_id::Namespace::new(
        "Counter",
        format!("cells:v1:{}:{SCRIPT}:Counter", SCRIPT.len()),
    );
    let source_history = CellHistory {
        cluster: group.cluster,
        namespace: group.namespace,
        cell: CellId::new("Counter:capture-source")?,
        incarnation: IncarnationId::new([158; 16])?,
    };
    let source = host.cell(source_history.clone())?;
    let target = host.cell(CellHistory {
        cell: CellId::new(namespace.id_from_name(TARGET).scope())?,
        incarnation: IncarnationId::new([159; 16])?,
        ..source_history.clone()
    })?;
    for (cell, creation) in [(&source, 160), (&target, 161)] {
        cell.enroll(
            CellEnrollmentRequest {
                creation: ProposalId::new([creation; 16])?,
                durability: Durability::Quorum,
            },
            TIMEOUT,
        )
        .await?;
    }
    let base = seed_target(&target).await?;
    let original = bindings::options(1, Durability::Quorum)?;
    let contract = source.contract("Relay")?;
    let input = b"{}".to_vec();
    let call = source
        .command(&contract, input.clone(), original.clone())
        .boxed();
    let call = cellule::asyncrt::timeout(TIMEOUT, async {
        match futures_util::future::select(attempted.notified().boxed(), call).await {
            futures_util::future::Either::Left(((), pending)) => Ok(pending),
            futures_util::future::Either::Right((result, _)) => {
                anyhow::bail!("binding returned before its final capture attempt: {result:?}")
            }
        }
    })
    .await
    .context("dependent capture within its original deadline")??;
    let error = call
        .await
        .err()
        .context("over-budget child captured a successful result")?;
    ensure!(error.ambiguous);
    binding_recovery::interrupted(&source, &contract, input, original).await?;
    let request = binding_recovery::first_binding_receipt(
        &target,
        &source_history,
        TARGET,
        "Capture",
        Durability::Quorum,
    )?;
    ensure!(
        binding_recovery::interrupted_receipt(&target, &request).await?
            == CommandFailure::Interrupted {
                command: request.id,
                checkpoints: 1
            },
    );
    let settled = target
        .query(
            ProposalId::new([162; 16])?,
            &target.contract("Read")?,
            vec![],
            QueryOptions::default(),
        )
        .await?;
    let value: serde_json::Value = serde_json::from_slice(&settled.result)?;
    ensure!(value["value"] == 1 && value["untouched"] == CHUNKS);
    // Only Reserve, the real child checkpoint and its exact retirement may
    // have advanced the target. The over-budget final turn cannot propose.
    ensure!(settled.version.sequence.get() == base.version.sequence.get() + 3);
    Ok(())
}
