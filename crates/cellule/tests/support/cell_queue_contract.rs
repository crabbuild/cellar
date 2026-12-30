// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The same business cell and transactions run on ordinary nodes and RF3.
use anyhow::{bail, ensure, Context as _, Result};
use cellule::engine_api::RpcData;
use cellule::sdk::{
    cell_queue::{Error, Policy, Receipt, Stats},
    http::Response,
    Cell, Context, HandlerFuture, Invocation, Output, RaftClass, Registry,
};
use serde_json::json;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};
use tokio::sync::Notify;

#[derive(Default)]
pub struct Observed {
    pub claimed: Notify,
    pub done: Notify,
    previous: Mutex<Option<Receipt>>,
    retried: AtomicBool,
    pub attempts: Mutex<Vec<u32>>,
}

impl Observed {
    pub fn has_retried(&self) -> bool {
        self.retried.load(Ordering::Acquire)
    }
}

pub fn application(raft: bool, observed: Arc<Observed>) -> Result<Registry> {
    let registry = Registry::new(move |context, event| {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                bail!("expected fetch")
            };
            let namespace = if raft {
                context.exported_namespace("Counter")?
            } else {
                context.namespace("ACCOUNTS")?
            };
            let method = if !raft && request.url.ends_with("/ready") {
                "Ready"
            } else if request.url.ends_with("/start") {
                "Start"
            } else {
                "Verify"
            };
            let result = namespace
                .get_by_name("one")
                .rpc(&context, method, RpcData::Json("null".into()))
                .await;
            // A cold runtime can still be starting after its first route
            // timed out. Only the read-only probe may ask again.
            if method == "Ready"
                && matches!(
                    result
                        .as_ref()
                        .err()
                        .and_then(|error| error
                            .downcast_ref::<cellule::cell_dispatch::RoutedRequestError>()),
                    Some(cellule::cell_dispatch::RoutedRequestError(
                        cellule_logic::RequestError::RuntimeFailed
                    ))
                )
            {
                return Ok(Output::Http(
                    Response::new(200, "false", vec![]).into_http(&context)?,
                ));
            }
            let RpcData::Json(body) = result? else {
                bail!("expected JSON")
            };
            Ok(Output::Http(
                Response::new(200, body, vec![]).into_http(&context)?,
            ))
        })
    });
    register(registry, raft, observed)
}

pub fn register(registry: Registry, raft: bool, observed: Arc<Observed>) -> Result<Registry> {
    let policy = Policy {
        max_messages: 2,
        max_attempts: 3,
        visibility_timeout_ms: 2500,
        ..Default::default()
    };
    let manual = Policy {
        automatic: false,
        max_message_bytes: 8,
        ..policy
    };
    if raft {
        let class = RaftClass::new("Counter", 1, [51; 32])?
            .initializer([52; 32], |_, _| Ok(()))?
            .cell_rpc("Start", [53; 32])?
            .cell_rpc("Verify", [54; 32])?
            .cell_queue("jobs", policy)?
            .cell_queue("local", manual)?;
        registry.raft_cell(class, move |_, _| Ok(observed.clone()))
    } else {
        registry
            .cell("Account", move |_, _| Ok(observed.clone()))?
            .cell_queue("Account", "jobs", policy)?
            .cell_queue("Account", "local", manual)
    }
}

impl Cell for Observed {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            // Guest front doors use the SDK cell fetch binding. Both routes
            // execute the same account transactions and automatic callbacks.
            if let Invocation::Fetch(request) = event {
                let method = match request.url.rsplit('/').next() {
                    Some("ready") => "Ready",
                    Some("start") => "Start",
                    Some("read") => "Verify",
                    _ => bail!("unexpected account request"),
                };
                let reply = self
                    .invoke(
                        context.clone(),
                        Invocation::CellRpc {
                            method: method.into(),
                            args: RpcData::Json("null".into()),
                        },
                    )
                    .await?;
                let Output::Rpc(RpcData::Json(body)) = reply else {
                    bail!("expected account result")
                };
                return Ok(Output::Http(
                    Response::new(200, body, vec![]).into_http(&context)?,
                ));
            }
            let storage = context.storage()?;
            match event {
                Invocation::CellRpc { method, .. } if method == "Ready" => {
                    ensure!(storage.get_json("expected")?.is_none());
                    ensure!(storage.cell_queue("jobs")?.stats()? == Stats::default());
                    Ok(Output::Rpc(RpcData::Json("true".into())))
                }
                Invocation::CellRpc { method, .. } if method == "Start" => {
                    ensure!(storage.cell_queue("missing").is_err());
                    ensure!(storage.cell_queue("jobs")?.enqueue(b"unscoped").is_err());
                    let rolled: Result<()> = storage.tx(|tx| {
                        tx.queue("jobs")?.enqueue(b"rolled")?;
                        tx.put_json("rolled", &json!(true))?;
                        bail!("rollback")
                    });
                    ensure!(rolled.is_err() && storage.get_json("rolled")?.is_none());
                    ensure!(storage.cell_queue("jobs")?.stats()? == Stats::default());
                    storage.tx(|tx| {
                        let local = tx.queue("local")?;
                        ensure!(matches!(
                            local.enqueue_at(b"invalid", -1),
                            Err(Error::InvalidDeadline)
                        ));
                        ensure!(matches!(tx.queue("jobs")?.pop(), Err(Error::WrongMode)));
                        ensure!(matches!(
                            local.enqueue_json(&json!("1234567")),
                            Err(Error::PayloadTooLarge)
                        ));
                        local.enqueue(b"first")?;
                        local.enqueue(b"second")?;
                        ensure!(matches!(local.enqueue(b"full"), Err(Error::Capacity)));
                        let rolled: Result<()> = tx.tx(|nested| {
                            ensure!(local.pop().is_err());
                            ensure!(
                                nested.queue("local")?.pop()?.context("missing first")?.body
                                    == b"first"
                            );
                            bail!("rollback pop")
                        });
                        ensure!(rolled.is_err());
                        ensure!(local.pop()?.context("missing first")?.body == b"first");
                        ensure!(local.pop()?.context("missing second")?.body == b"second");
                        ensure!(local.pop()?.is_none());
                        tx.set_alarm(cellule::asyncrt::wall_ms() + 120_000)?;
                        let queue = tx.queue("jobs")?;
                        ensure!(matches!(queue.pop(), Err(Error::WrongMode)));
                        ensure!(matches!(
                            queue.enqueue(&vec![0; 65537]),
                            Err(Error::PayloadTooLarge)
                        ));
                        let id = queue.enqueue_at(b"confirm", cellule::asyncrt::wall_ms() + 100)?;
                        tx.put_json("expected", &json!(id))?;
                        Ok(())
                    })?;
                    ensure!(storage.sql("SELECT * FROM __sys_cell_queue", &[]).is_err());
                    Ok(Output::Rpc(RpcData::Json("true".into())))
                }
                Invocation::CellQueue(job) => {
                    ensure!(job.queue == "jobs" && job.message.body == b"confirm");
                    ensure!(storage.get_json("expected")? == Some(json!(job.message.id)));
                    ensure!(storage.get_alarm()?.is_some());
                    ensure!(context.cell_queue("jobs")?.stats()?.leased == 1);
                    self.attempts.lock().unwrap().push(job.attempt);
                    match job.attempt {
                        1 if storage.get_json("redriven")?.is_some() => {
                            storage.tx(|tx| {
                                tx.put_json("done", &json!(true))?;
                                tx.queue("jobs")?.ack(&job.receipt)?;
                                Ok(())
                            })?;
                            storage.sync().await?;
                            self.done.notify_one();
                        }
                        1 => {
                            ensure!(
                                self.previous.lock().unwrap().replace(job.receipt).is_none(),
                                "duplicate first attempt"
                            );
                            self.claimed.notify_one();
                            // Lose the acknowledgement. The durable lease must wake the cell.
                        }
                        2 => {
                            ensure!(
                                !self.retried.swap(true, Ordering::AcqRel),
                                "duplicate second attempt"
                            );
                            storage.tx(|tx| {
                                let q = tx.queue("jobs")?;
                                let previous = self.previous.lock().unwrap();
                                let stale = previous.as_ref().context("first claim")?;
                                ensure!(matches!(q.ack(stale), Err(Error::StaleReceipt)));
                                ensure!(matches!(q.retry(stale, 0), Err(Error::StaleReceipt)));
                                ensure!(matches!(q.dead_letter(stale), Err(Error::StaleReceipt)));
                                ensure!(q.stats()?.leased == 1);
                                q.retry(&job.receipt, 100)?;
                                Ok(())
                            })?;
                        }
                        3 => {
                            let rolled: Result<()> = storage.tx(|tx| {
                                tx.queue("jobs")?.ack(&job.receipt)?;
                                tx.put_json("rolled", &json!(true))?;
                                bail!("rollback settlement")
                            });
                            ensure!(rolled.is_err());
                            storage.tx(|tx| {
                                ensure!(tx.get_json("rolled")?.is_none());
                                let queue = tx.queue("jobs")?;
                                tx.tx(|child| {
                                    let nested = child.queue("jobs")?;
                                    nested.dead_letter(&job.receipt)?;
                                    nested.discard_dead_letter(job.message.id)?;
                                    ensure!(nested.stats()? == Stats::default());
                                    child.rollback()
                                })?;
                                ensure!(queue.stats()?.leased == 1);
                                queue.retry(&job.receipt, 0)?;
                                ensure!(queue.stats()?.dead == 1);
                                ensure!(
                                    queue.oldest_dead_letter()?.context("dead letter")?
                                        == job.message
                                );
                                queue.redrive(job.message.id)?;
                                tx.put_json("redriven", &json!(true))?;
                                Ok(())
                            })?;
                        }
                        _ => bail!("unexpected attempt"),
                    }
                    Ok(Output::Done)
                }
                Invocation::CellRpc { method, .. } if method == "Verify" => {
                    ensure!(storage.cell_queue("jobs")?.stats()? == Stats::default());
                    ensure!(storage.get_alarm()?.is_some());
                    // Even with no automatic wake, a pending job protects its cell.
                    let id = storage
                        .tx(|tx| Ok(tx.queue("local")?.enqueue_json(&json!("123456"))?))?;
                    let refusal = storage
                        .delete_all()
                        .err()
                        .context("cleared a pending queue")?;
                    ensure!(format!("{refusal:#}").contains("PendingDelivery"));
                    storage.tx(|tx| {
                        let job = tx.queue("local")?.pop()?.context("pending job lost")?;
                        ensure!(job.id == id && job.body == br#""123456""#);
                        Ok(())
                    })?;
                    Ok(Output::Rpc(RpcData::Json(
                        storage
                            .get_json("done")?
                            .context("missing completion")?
                            .to_string(),
                    )))
                }
                _ => bail!("unexpected invocation"),
            }
        })
    }
}
