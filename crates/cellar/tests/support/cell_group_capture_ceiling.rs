// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::*;

const CAPTURE_PAGES: u64 = 32;
const IMAGE_BYTES: u64 = 256 * 1024;
const BODY_PAGES: u64 = 6;
const BODY_BYTES: u64 = BODY_PAGES * (4096 - 4);
const CHUNKS: u64 = 7;

struct CaptureCell(Storage);

impl Cell for CaptureCell {
    fn invoke(self: Arc<Self>, _: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::CellRpc { method, .. } = invocation else {
                anyhow::bail!("cell RPC required");
            };
            match method.as_str() {
                "Seed" => {
                    self.0.sql(
                        "INSERT INTO pressure(body) VALUES(zeroblob(?1))",
                        &[json!(BODY_BYTES)],
                    )?;
                }
                "Capture" => {
                    self.0.put_json("value", &json!(1))?;
                    self.0.sync().await?;
                    let before = self.0.sql_database_size()?;
                    ensure!(before < IMAGE_BYTES);
                    // Each same-width row owns six overflow pages. Each seed
                    // fits alone, but replacing all seven dirties 42 pages in
                    // one final transaction, plus the counter and receipt.
                    let (_, _, changed) = self.0.sql(
                        "UPDATE pressure SET body=CAST(printf('%.*c',length(body),'r') AS BLOB)",
                        &[],
                    )?;
                    ensure!(changed == CHUNKS && changed * BODY_PAGES > CAPTURE_PAGES);
                    self.0.put_json("value", &json!(2))?;
                    ensure!(self.0.sql_database_size()? == before);
                }
                "Noop" => (),
                _ => anyhow::bail!("unknown method {method}"),
            }
            Ok(Output::Rpc(RpcData::Json("true".into())))
        })
    }
}

pub(super) async fn qualify(rooted: bool) -> Result<()> {
    let class = RaftClass::new("Counter", 1, [101; 32])?
        .initializer([102; 32], |_, tx| {
            tx.execute_batch("CREATE TABLE pressure(id INTEGER PRIMARY KEY,body BLOB NOT NULL);")?;
            tx.storage()?.put_json("value", &json!(0))
        })?
        .json_cell_rpc("Seed", [103; 32])?
        .json_cell_rpc("Noop", [104; 32])?
        .json_cell_rpc("Capture", [105; 32])?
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
    let application = Arc::new(
        Registry::new(|_, _| Box::pin(async { Ok(Output::Done) }))
            .raft_cell(class, |context, _| {
                Ok(Arc::new(CaptureCell(context.storage()?)))
            })?,
    );
    let mut configuration = configuration::options("capture-ceiling-service");
    configuration.do_classes = vec!["Counter".into()];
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
        .run(exercise(&cluster, rooted))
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
    let seed = cell.contract("Seed")?;
    let noop = cell.contract("Noop")?;
    let input = b"{}".to_vec();
    for sequence in 1..=9 {
        let contract = if sequence <= CHUNKS { &seed } else { &noop };
        cell.command(
            contract,
            input.clone(),
            bindings::options(sequence, Durability::Quorum)?,
        )
        .await?;
    }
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
        matches!(error.cause.as_ref(), CellDispatchError::Execution(ExecutionError::Storage(cause))
            if cause.chain().any(|reason| reason.to_string().contains("capture decoded output exceeds its bounds"))),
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
            cellar::application::consensus::verification::cell_groups::CellImageCommitment::Extents { .. }
        ) == rooted
    );
    Ok(())
}
