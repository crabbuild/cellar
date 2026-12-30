// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Per-cell log authority and transaction behavior through native ingress.
#![recursion_limit = "256"]

#[path = "../../cellule-javascript/tests/support/native.rs"]
mod native;

use anyhow::{bail, Result};
use cellule::sdk::{
    event_log::{Cursor, Error, EventLog, Policy},
    http::Response,
    Cell, Context, HandlerFuture, Invocation, NodeOutcome, Output, Registry, ShutdownMode,
};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Default)]
struct Counter {
    retained: Mutex<Option<(EventLog, Cursor)>>,
}

impl Cell for Counter {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let url = url::Url::parse(&request.url)?;
            let storage = context.storage()?;
            if url.path() == "/disabled" {
                assert!(matches!(storage.event_log(), Err(Error::CapabilityMissing)));
                return ok(&context);
            }
            let log = context.event_log()?;
            match url.path() {
                "/write" => {
                    assert_eq!(log.read(None, 1)?.next, None);
                    assert!(matches!(log.read(None, 0), Err(Error::InvalidLimit)));
                    assert!(matches!(
                        log.append(b"too large"),
                        Err(Error::PayloadTooLarge { limit: 4 })
                    ));
                    let (cursor, escaped) = storage.tx(|tx| {
                        assert!(matches!(log.read(None, 1), Err(Error::WrongTransaction)));
                        let writer = tx.event_log()?;
                        tx.put_json("business", &serde_json::json!("committed"))?;
                        assert_eq!(writer.append(b"one")?, 1);
                        let cursor = writer.read(None, 1)?.next.unwrap();
                        let rolled_back = tx.tx(|child| -> Result<()> {
                            assert!(matches!(
                                writer.append(b"bad"),
                                Err(Error::WrongTransaction)
                            ));
                            assert_eq!(child.event_log()?.append(b"bad")?, 2);
                            bail!("rollback the child savepoint")
                        });
                        assert!(rolled_back.is_err());
                        assert_eq!(writer.append(b"two")?, 2);
                        assert_eq!(writer.append(b"tri")?, 3);
                        Ok((cursor, writer))
                    })?;
                    assert!(matches!(
                        escaped.read(None, 1),
                        Err(Error::WrongTransaction)
                    ));
                    assert!(storage
                        .sql("SELECT payload FROM __sys_cell_event_log_records", &[])
                        .is_err());
                    let rolled_back = storage.tx(|tx| -> Result<()> {
                        tx.put_json("business", &serde_json::json!("rollback"))?;
                        assert_eq!(tx.event_log()?.append(b"bad")?, 4);
                        bail!("rollback the append and its pruning")
                    });
                    assert!(rolled_back.is_err());
                    assert_eq!(
                        storage.get_json("business")?,
                        Some(serde_json::json!("committed"))
                    );
                    let page = log.read(Some(&cursor), 1)?;
                    assert_eq!(page.records[0].payload, b"two");
                    assert!(page.has_more);
                    assert_eq!(log.append(b"four")?, 4);
                    assert!(matches!(
                        log.read(Some(&cursor), 1),
                        Err(Error::CursorExpired { first_available: 3 })
                    ));
                    let tail = log.read(None, 2)?.next.unwrap();
                    assert_eq!(Cursor::decode(&tail.encode())?, tail);
                    *self.retained.lock().unwrap() = Some((log, tail));
                }
                "/erase" => {
                    let (previous, cursor) = self.retained.lock().unwrap().take().unwrap();
                    assert!(matches!(
                        previous.read(None, 1),
                        Err(Error::WrongInvocation)
                    ));
                    assert_eq!(log.read(Some(&cursor), 1)?.next, Some(cursor.clone()));
                    storage.delete_all()?;
                    assert_eq!(log.append(b"new")?, 1);
                    assert!(matches!(
                        log.read(Some(&cursor), 1),
                        Err(Error::InvalidCursor)
                    ));
                }
                _ => bail!("unexpected test operation"),
            }
            ok(&context)
        })
    }
}

fn ok(context: &Context) -> Result<Output> {
    Ok(Output::Http(
        Response::new(200, "OK", vec![]).into_http(context)?,
    ))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_event_log_transactions_and_authority() -> Result<()> {
    let registry = Registry::new(|context, event| {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let path = url::Url::parse(&request.url)?;
            let binding = match path.path() {
                "/stateless" => {
                    assert!(matches!(context.event_log(), Err(Error::UnsupportedScope)));
                    return ok(&context);
                }
                "/disabled" => "DISABLED",
                _ => "COUNTERS",
            };
            let cell = context.namespace(binding)?.get_by_name("one");
            Ok(Output::Http(cell.fetch(&context, request).await?))
        })
    })
    .cell("Counter", |_, _| Ok(Arc::new(Counter::default())))?
    .cell("Disabled", |_, _| Ok(Arc::new(Counter::default())))?
    .event_log(
        "Counter",
        Policy {
            retained_records: 2,
            max_record_bytes: 4,
        },
    )?;
    let directory = tempfile::tempdir()?;
    let (node, base) = native::start_with_configuration(
        directory.path(),
        Arc::new(registry),
        vec!["Counter".into(), "Disabled".into()],
        vec![
            ("COUNTERS".into(), "Counter".into()),
            ("DISABLED".into(), "Disabled".into()),
        ],
        |config, _, _| config.runtime.handler_budget = Duration::from_secs(4),
    )
    .await?;
    let requests = async {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?;
        for path in ["/stateless", "/disabled", "/write", "/erase"] {
            let response = client.get(format!("{base}{path}")).send().await?;
            let status = response.status();
            let body = response.text().await?;
            anyhow::ensure!(
                status.is_success() && body == "OK",
                "{path}: {status} {body}"
            );
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let outcome = node.shutdown(ShutdownMode::Preserve).await?;
    requests?;
    assert!(matches!(outcome, NodeOutcome::Stopped(_)));
    Ok(())
}
