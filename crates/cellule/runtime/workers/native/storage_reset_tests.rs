// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A transaction that SQLite destroys, or that a failed instance leaves open,
//! costs the instance. The cell goes on from its committed state.

use super::*;
use crate::application::storage::SqlValue;
use crate::application::Storage;

const SCOPE: &str = "Ledger:reset";

struct Ledger(Storage);

fn answer(value: i64) -> Result<Output> {
    Ok(Output::Http(HttpResponse {
        status: 200,
        body: value.to_string().into_bytes(),
        stream: None,
        headers: Vec::new(),
        websocket: None,
        write_position: None,
        observed_position: None,
    }))
}

fn insert(storage: &Storage, bytes: i64) -> Result<()> {
    storage.sql("INSERT INTO entries VALUES (zeroblob(?))", &[bytes.into()])?;
    Ok(())
}

fn entries(storage: &Storage) -> Result<i64> {
    let row = storage
        .sql_cursor("SELECT count(*) AS n FROM entries", &[])?
        .one()?;
    let SqlValue::Integer(count) = row["n"] else {
        anyhow::bail!("count is not an integer");
    };
    Ok(count)
}

impl Cell for Ledger {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = invocation else {
                anyhow::bail!("expected a fetch");
            };
            match request.url.rsplit('/').next().unwrap() {
                "write" => {
                    self.0.tx(|tx| insert(tx, 10))?;
                    answer(entries(&self.0)?)
                }
                "fill" => {
                    // The handler hides the error. Its answer must not.
                    let _ = self.0.tx(|tx| {
                        insert(tx, 10)?;
                        insert(tx, 100_000)
                    });
                    answer(-1)
                }
                "hold" => {
                    self.0
                        .transaction(&context, |tx| async move {
                            insert(&tx, 10)?;
                            std::future::pending::<()>().await;
                            Ok(())
                        })
                        .await?;
                    answer(-1)
                }
                other => anyhow::bail!("unexpected path {other}"),
            }
        })
    }
}

type Reply = oneshot::Receiver<Result<HttpResponse>>;

fn begin(
    worker: &mut NativeWorker,
    name: Option<&str>,
    path: &str,
) -> (Option<InFlight>, Vec<Op>, Reply) {
    let (reply, receive) = oneshot::channel();
    let (entry, ops) = worker.begin_cell(
        CellJob::Fetch {
            request_id: Some(crate::engine_api::next_request_id()),
            scope: SCOPE.into(),
            name: name.map(str::to_owned),
            url: format!("http://ledger/{path}"),
            method: "POST".into(),
            body: Vec::new().into(),
            headers: Vec::new(),
            reply,
            order: None,
        },
        None,
        None,
    );
    (entry, ops, receive)
}

fn finish(worker: &mut NativeWorker, mut entry: InFlight) {
    worker.retire(&entry);
    entry.abandon();
}

/// Run an event that ends in its first turn.
fn request(worker: &mut NativeWorker, path: &str) -> Result<String> {
    named_request(worker, None, path)
}

fn named_request(worker: &mut NativeWorker, name: Option<&str>, path: &str) -> Result<String> {
    let (entry, _ops, mut reply) = begin(worker, name, path);
    if let Some(entry) = entry {
        finish(worker, entry);
    }
    Ok(String::from_utf8(reply.try_recv()??.body)?)
}

/// A resident ledger with one entry, and the number of its instances so far.
fn ledger(path: &std::path::Path) -> Result<(NativeWorker, Arc<AtomicUsize>)> {
    let instances = Arc::new(AtomicUsize::new(0));
    let constructed = instances.clone();
    let application = Registry::new(|_, _| Box::pin(async { answer(-1) })).cell(
        "Ledger",
        move |context, _| {
            constructed.fetch_add(1, Ordering::SeqCst);
            let storage = context.storage()?;
            storage.sql("CREATE TABLE IF NOT EXISTS entries(value BLOB)", &[])?;
            Ok(Arc::new(Ledger(storage)))
        },
    )?;
    let mut configuration = config(Arc::new(Signals::default()));
    Arc::get_mut(&mut configuration).unwrap().native_application = Some(Arc::new(application));
    let mut worker = NativeWorker::new(configuration)?;
    worker.own_cell(
        SCOPE,
        Some(CellStorage {
            path: path.to_str().unwrap(),
            epoch: 1,
            replicated_wake: false,
            replicated: false,
            vfs: None,
        }),
    )?;
    assert_eq!(request(&mut worker, "write")?, "1");
    assert_eq!(instances.load(Ordering::SeqCst), 1);
    Ok((worker, instances))
}

async fn in_a_domain(test: impl Future<Output = Result<()>> + Send + 'static) -> Result<()> {
    let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain.run(test).await;
    domain.shutdown().await;
    result?
}

#[tokio::test]
async fn a_full_disk_costs_one_event_and_not_the_cell() -> Result<()> {
    in_a_domain(async {
        let directory = tempfile::tempdir()?;
        let (mut worker, instances) = ledger(&directory.path().join("cell.sqlite"))?;
        let disk = |worker: &NativeWorker, full| {
            let _cells = worker.cells.install();
            storage::fill_disk_for_test(SCOPE, full)
        };

        disk(&worker, true)?;
        for _ in 0..2 {
            let error = format!("{:#}", request(&mut worker, "fill").unwrap_err());
            assert!(error.contains("disk is full"), "unexpected: {error}");
        }
        disk(&worker, false)?;

        assert_eq!(request(&mut worker, "write")?, "2");
        assert_eq!(request(&mut worker, "write")?, "3");
        assert_eq!(
            instances.load(Ordering::SeqCst),
            3,
            "each failure replaces the instance, and a success keeps it"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_reset_ends_the_transaction_that_a_failed_instance_left_open() -> Result<()> {
    in_a_domain(async {
        let directory = tempfile::tempdir()?;
        let (mut worker, instances) = ledger(&directory.path().join("cell.sqlite"))?;
        let (held, _ops, mut reply) = begin(&mut worker, None, "hold");
        let mut held = held.expect("the event waits inside its transaction");
        assert!(reply.try_recv().is_err());

        // The next event arrives before the failed one has had its last turn.
        {
            let _cells = worker.cells.install();
            assert!(storage::sync_sample(SCOPE)?.unwrap().in_transaction);
            worker.activations[SCOPE].fail("the instance failed".into());
        }
        assert_eq!(named_request(&mut worker, Some("reset"), "write")?, "2");
        assert_eq!(instances.load(Ordering::SeqCst), 2);
        {
            let _cells = worker.cells.install();
            let name = storage::get_actor_name(SCOPE)?;
            assert_eq!(name.as_deref(), Some("reset"), "the rollback took the name");
        }

        worker.poll(&mut held);
        assert!(reply.try_recv()?.is_err());
        finish(&mut worker, held);
        assert_eq!(request(&mut worker, "write")?, "3");
        assert_eq!(instances.load(Ordering::SeqCst), 2);
        Ok(())
    })
    .await
}
